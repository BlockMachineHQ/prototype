//! Per-level shared measurement state: everything a fleet of virtual users
//! appends into during one staircase level, plus the snapshot/percentile
//! math used by the report.
//!
//! Contention discipline: the hot per-event paths are atomics
//! (`fetch_add`/`fetch_max`); the Mutexed collections are appended at event
//! cadence (thousands/s worst case — the crossbeam-style short critical
//! sections keep this well inside what a mutex handles).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::status::StatusKey;

/// One live subscriber's per-VU slot frontier (for fleet slot-gap math).
pub struct VuSlot {
    pub latest: AtomicU64,
    /// Still delivering: false once evicted, ended, or never connected.
    /// Set by the first delivered update of ANY kind (slot or account).
    pub live: AtomicBool,
    /// True only for slot-subscription VUs: only they carry a meaningful
    /// `latest` for the gap distribution.
    pub slot_based: bool,
    /// Latest slot this VU counted, per status index: duplicate
    /// re-delivery detection that does not assume cross-status ordering
    /// (interslot delivers `completed` before `processed`).
    pub last_slot_by_status: Mutex<[u64; 8]>,
}

/// Nearest-rank percentile over an already-sorted slice. `p` is in `[0,100]`.
pub fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p / 100.0).round() as usize;
    Some(sorted[idx.min(sorted.len() - 1)])
}

/// Render a percentile in whole milliseconds (`-` when absent).
pub fn ms(sorted: Option<f64>) -> String {
    match sorted {
        Some(value) => format!("{value:.0}"),
        None => "-".to_string(),
    }
}

/// Everything one level's fleet writes into. Cheap to build; the Vecs are
/// pre-reserved from the level parameters to keep appends allocation-free.
pub struct Samples {
    pub started_at: Instant,
    // ---- slot streams ----
    /// Fleet first arrival per `(slot, status)` — the cross-client
    /// reference every delivered update's relative lag is measured against.
    pub first_arrivals: Mutex<HashMap<(u64, u8), Instant>>,
    /// Relative delivery lag (ms): arrival − fleet-first arrival. The
    /// fleet-first client itself records nothing (lag 0 by construction).
    pub slot_lag_ms: Mutex<Vec<f64>>,
    /// Slot updates received, indexed by [`StatusKey::idx`].
    pub slot_updates: [AtomicU64; 8],
    /// Re-deliveries of a `(slot, status)` a VU already counted. bm's
    /// transition-era design publishes two `SlotConfirmed` events per slot
    /// (the 52% gate latch and the freeze-keyed >2/3 cluster confirmation
    /// both map to `SlotConfirmed` on the wire); real Yellowstone peers
    /// emit one. Counted, never treated as lag.
    pub slot_duplicates: AtomicU64,
    /// Per-subscriber latest observed slot + liveness (subscriber VUs only).
    pub vu_slots: Vec<VuSlot>,
    // ---- account streams ----
    pub account_updates: AtomicU64,
    pub account_bytes: AtomicU64,
    // ---- lifecycle counters ----
    pub evictions: AtomicU64,
    pub stream_ended_other: AtomicU64,
    pub connect_attempts: AtomicU64,
    pub connect_failures: AtomicU64,
    /// Capped sample of stream-fatal error strings (first few, for the
    /// report; never unbounded).
    pub stream_errors: Mutex<Vec<String>>,
    // ---- unary gRPC pollers ----
    pub grpc_lat_ms: Mutex<Vec<f64>>,
    pub grpc_completed: AtomicU64,
    pub grpc_errors: AtomicU64,
    // ---- JSON-RPC pollers ----
    pub rpc_lat_ms: Mutex<Vec<f64>>,
    pub rpc_completed: AtomicU64,
    pub rpc_errors: AtomicU64,
    // ---- churn ----
    pub churn_ok: AtomicU64,
    pub churn_fail: AtomicU64,
    /// Time from subscribe-accepted to first slot update, per churn client.
    pub churn_ttfu_ms: Mutex<Vec<f64>>,
}

const STREAM_ERROR_CAP: usize = 8;

impl Samples {
    /// `subscribers` carries one flag per subscriber VU: whether it is a
    /// slot subscription (participates in the gap distribution) or an
    /// account subscription.
    pub fn new(subscribers: &[bool]) -> Arc<Self> {
        Arc::new(Self {
            started_at: Instant::now(),
            first_arrivals: Mutex::new(HashMap::new()),
            slot_lag_ms: Mutex::new(Vec::new()),
            slot_updates: Default::default(),
            slot_duplicates: AtomicU64::new(0),
            vu_slots: subscribers
                .iter()
                .map(|slot_based| VuSlot {
                    latest: AtomicU64::new(0),
                    live: AtomicBool::new(false),
                    slot_based: *slot_based,
                    last_slot_by_status: Mutex::new([0; 8]),
                })
                .collect(),
            account_updates: AtomicU64::new(0),
            account_bytes: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            stream_ended_other: AtomicU64::new(0),
            connect_attempts: AtomicU64::new(0),
            connect_failures: AtomicU64::new(0),
            stream_errors: Mutex::new(Vec::new()),
            grpc_lat_ms: Mutex::new(Vec::new()),
            grpc_completed: AtomicU64::new(0),
            grpc_errors: AtomicU64::new(0),
            rpc_lat_ms: Mutex::new(Vec::new()),
            rpc_completed: AtomicU64::new(0),
            rpc_errors: AtomicU64::new(0),
            churn_ok: AtomicU64::new(0),
            churn_fail: AtomicU64::new(0),
            churn_ttfu_ms: Mutex::new(Vec::new()),
        })
    }

    /// Record one delivered slot update: per-status counter, per-VU
    /// frontier, and relative lag against the fleet first arrival.
    ///
    /// Duplicate re-delivery of a `(slot, status)` this VU already counted
    /// (bm's dual confirmed publication) is counted in
    /// [`Samples::slot_duplicates`] and otherwise ignored — lag measures
    /// cross-client fan-out skew of the FIRST delivery only.
    pub fn note_slot(&self, vu: usize, slot: u64, key: StatusKey, now: Instant) {
        if let Some(vu_slot) = self.vu_slots.get(vu) {
            vu_slot.latest.fetch_max(slot, Ordering::Relaxed);
            vu_slot.live.store(true, Ordering::Relaxed);
            let mut last_slots = vu_slot.last_slot_by_status.lock().unwrap();
            if slot <= last_slots[key.idx()] {
                drop(last_slots);
                self.slot_duplicates.fetch_add(1, Ordering::Relaxed);
                return;
            }
            last_slots[key.idx()] = slot;
        }
        self.slot_updates[key.idx()].fetch_add(1, Ordering::Relaxed);
        let first = {
            let mut arrivals = self.first_arrivals.lock().unwrap();
            *arrivals.entry((slot, key as u8)).or_insert(now)
        };
        if now > first {
            let lag = (now - first).as_secs_f64() * 1e3;
            self.slot_lag_ms.lock().unwrap().push(lag);
        }
    }

    /// Record one delivered account update (payload bytes included). Marks
    /// the VU live; account VUs carry no slot frontier.
    pub fn note_account(&self, vu: usize, payload_bytes: u64) {
        if let Some(vu_slot) = self.vu_slots.get(vu) {
            vu_slot.live.store(true, Ordering::Relaxed);
        }
        self.account_updates.fetch_add(1, Ordering::Relaxed);
        self.account_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
    }

    /// Record a stream-fatal error, capped at [`STREAM_ERROR_CAP`] strings.
    pub fn note_stream_error(&self, error: String) {
        let mut errors = self.stream_errors.lock().unwrap();
        if errors.len() < STREAM_ERROR_CAP {
            errors.push(error);
        }
    }

    /// Record one latency sample (ms) into `into` if it has room.
    fn push_lat(into: &Mutex<Vec<f64>>, value: f64, cap: usize) {
        let mut samples = into.lock().unwrap();
        if samples.len() < cap {
            samples.push(value);
        }
    }

    pub fn note_grpc_lat(&self, ms: f64) {
        Self::push_lat(&self.grpc_lat_ms, ms, LAT_SAMPLE_CAP);
        self.grpc_completed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_rpc_lat(&self, ms: f64) {
        Self::push_lat(&self.rpc_lat_ms, ms, f64::MAX as usize);
        self.rpc_completed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_churn_ttfu(&self, ms: f64) {
        Self::push_lat(&self.churn_ttfu_ms, ms, LAT_SAMPLE_CAP);
    }
}

/// Cap for streams that grow per event (lag samples, churn TTFU): 2M
/// samples ≈ 16 MB per level, far beyond any SLO-relevant tail while
/// bounding generator memory.
const LAT_SAMPLE_CAP: usize = 2_000_000;

/// Immutable per-level aggregates, computed once after the fleet stops.
pub struct SamplesSnapshot {
    pub observed_secs: f64,
    pub slot_updates: [u64; 8],
    pub slot_duplicates: u64,
    pub slot_lag_sorted: Vec<f64>,
    /// Per-live-VU gap (slots) behind the fleet's latest observed slot.
    pub slot_gaps_sorted: Vec<f64>,
    pub live_subscribers: usize,
    pub evictions: u64,
    pub stream_ended_other: u64,
    pub connect_attempts: u64,
    pub connect_failures: u64,
    pub stream_errors: Vec<String>,
    pub account_updates: u64,
    pub account_bytes: u64,
    pub grpc_lat_sorted: Vec<f64>,
    pub grpc_completed: u64,
    pub grpc_errors: u64,
    pub rpc_lat_sorted: Vec<f64>,
    pub rpc_completed: u64,
    pub rpc_errors: u64,
    pub churn_ok: u64,
    pub churn_fail: u64,
    pub churn_ttfu_sorted: Vec<f64>,
}

impl Samples {
    /// Freeze the level: sort the latency vectors, compute the per-VU gap
    /// distribution over live subscribers, and drain the counters.
    pub fn snapshot(self: &Arc<Self>) -> SamplesSnapshot {
        let observed = self.started_at.elapsed().as_secs_f64();
        let mut slot_lag = std::mem::take(&mut *self.slot_lag_ms.lock().unwrap());
        slot_lag.sort_by(|a, b| a.total_cmp(b));

        let mut gaps: Vec<f64> = Vec::with_capacity(self.vu_slots.len());
        let mut live = 0usize;
        let mut fleet_max: u64 = 0;
        for vu in &self.vu_slots {
            if vu.live.load(Ordering::Relaxed) {
                live += 1;
                if vu.slot_based {
                    fleet_max = fleet_max.max(vu.latest.load(Ordering::Relaxed));
                }
            }
        }
        for vu in &self.vu_slots {
            if vu.live.load(Ordering::Relaxed) && vu.slot_based {
                gaps.push((fleet_max - vu.latest.load(Ordering::Relaxed)) as f64);
            }
        }
        gaps.sort_by(|a, b| a.total_cmp(b));

        let mut grpc = std::mem::take(&mut *self.grpc_lat_ms.lock().unwrap());
        grpc.sort_by(|a, b| a.total_cmp(b));
        let mut rpc = std::mem::take(&mut *self.rpc_lat_ms.lock().unwrap());
        rpc.sort_by(|a, b| a.total_cmp(b));
        let mut ttfu = std::mem::take(&mut *self.churn_ttfu_ms.lock().unwrap());
        ttfu.sort_by(|a, b| a.total_cmp(b));

        SamplesSnapshot {
            observed_secs: observed,
            slot_updates: {
                let mut updates = [0u64; 8];
                for (dst, src) in updates.iter_mut().zip(&self.slot_updates) {
                    *dst = src.load(Ordering::Relaxed);
                }
                updates
            },
            slot_duplicates: self.slot_duplicates.load(Ordering::Relaxed),
            slot_lag_sorted: slot_lag,
            slot_gaps_sorted: gaps,
            live_subscribers: live,
            evictions: self.evictions.load(Ordering::Relaxed),
            stream_ended_other: self.stream_ended_other.load(Ordering::Relaxed),
            connect_attempts: self.connect_attempts.load(Ordering::Relaxed),
            connect_failures: self.connect_failures.load(Ordering::Relaxed),
            stream_errors: self.stream_errors.lock().unwrap().clone(),
            account_updates: self.account_updates.load(Ordering::Relaxed),
            account_bytes: self.account_bytes.load(Ordering::Relaxed),
            grpc_lat_sorted: grpc,
            grpc_completed: self.grpc_completed.load(Ordering::Relaxed),
            grpc_errors: self.grpc_errors.load(Ordering::Relaxed),
            rpc_lat_sorted: rpc,
            rpc_completed: self.rpc_completed.load(Ordering::Relaxed),
            rpc_errors: self.rpc_errors.load(Ordering::Relaxed),
            churn_ok: self.churn_ok.load(Ordering::Relaxed),
            churn_fail: self.churn_fail.load(Ordering::Relaxed),
            churn_ttfu_sorted: ttfu,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_rank_basics() {
        let empty: Vec<f64> = Vec::new();
        assert_eq!(percentile(&empty, 99.0), None);
        let one = vec![7.0];
        assert_eq!(percentile(&one, 0.0), Some(7.0));
        assert_eq!(percentile(&one, 100.0), Some(7.0));
        let ten: Vec<f64> = (1..=10).map(|v| v as f64).collect();
        assert_eq!(percentile(&ten, 0.0), Some(1.0));
        assert_eq!(percentile(&ten, 50.0), Some(6.0));
        assert_eq!(percentile(&ten, 95.0), Some(10.0));
        assert_eq!(percentile(&ten, 100.0), Some(10.0));
    }

    #[test]
    fn first_arrival_sets_reference_and_later_arrivals_lag() {
        let samples = Samples::new(&[true, true]);
        let t0 = Instant::now();
        samples.note_slot(0, 100, StatusKey::Processed, t0);
        samples.note_slot(1, 100, StatusKey::Processed, t0 + Duration::from_millis(40));
        let lag = samples.slot_lag_ms.lock().unwrap().clone();
        assert_eq!(lag.len(), 1);
        assert!(lag[0] >= 35.0 && lag[0] <= 60.0, "{:?}", lag[0]);
        assert_eq!(
            samples.slot_updates[StatusKey::Processed.idx()].load(Ordering::Relaxed),
            2
        );
    }

    use std::time::Duration;

    #[test]
    fn duplicate_status_redeliveries_are_counted_not_lagged() {
        let samples = Samples::new(&[true]);
        let t0 = Instant::now();
        // First (slot, confirmed) counts; the transition-era second
        // confirmed publication for the SAME slot must not become a lag
        // sample, and a rooted event for the same slot still counts.
        samples.note_slot(0, 100, StatusKey::Confirmed, t0);
        samples.note_slot(
            0,
            100,
            StatusKey::Confirmed,
            t0 + Duration::from_millis(900),
        );
        samples.note_slot(
            0,
            100,
            StatusKey::Finalized,
            t0 + Duration::from_millis(950),
        );
        // A later slot's confirmed counts again.
        samples.note_slot(0, 101, StatusKey::Confirmed, t0 + Duration::from_secs(1));
        // Interslot ordering: completed (status 2) before processed (status
        // 0) for the same slot must BOTH count — no cross-status ordering
        // assumption.
        samples.note_slot(0, 102, StatusKey::Completed, t0 + Duration::from_secs(2));
        samples.note_slot(0, 102, StatusKey::Processed, t0 + Duration::from_secs(2));
        let snap = samples.snapshot();
        assert_eq!(
            snap.slot_updates[StatusKey::Confirmed.idx()],
            2,
            "unique confirmed only"
        );
        assert_eq!(snap.slot_updates[StatusKey::Finalized.idx()], 1);
        assert_eq!(snap.slot_updates[StatusKey::Completed.idx()], 1);
        assert_eq!(snap.slot_updates[StatusKey::Processed.idx()], 1);
        assert_eq!(snap.slot_duplicates, 1);
        assert!(
            snap.slot_lag_sorted.is_empty(),
            "single client, no lag samples: {:?}",
            snap.slot_lag_sorted
        );
    }

    #[test]
    fn snapshot_gap_distribution_covers_only_live_slot_vus() {
        // Two slot VUs (live at slots 10 and 12), one account VU (live, no
        // slot frontier), one never-connected VU.
        let samples = Samples::new(&[true, true, false, true]);
        let now = Instant::now();
        samples.note_slot(0, 10, StatusKey::Processed, now);
        samples.note_slot(1, 12, StatusKey::Processed, now);
        samples.note_account(2, 100);
        let snap = samples.snapshot();
        assert_eq!(snap.live_subscribers, 3);
        // Only the live slot-based VUs feed the gap distribution.
        assert_eq!(snap.slot_gaps_sorted, vec![0.0, 2.0]);
        assert_eq!(snap.account_updates, 1);
        assert_eq!(snap.account_bytes, 100);
    }
}
