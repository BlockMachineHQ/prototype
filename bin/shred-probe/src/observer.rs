//! Verified-packet tabulator — the probe's deliverable. Consumes the
//! post-sigverify `PacketBatch` stream and measures shred shape, per-slot
//! completion from turbine alone, and lag to the live tip. The per-stage
//! filtering breakdown (prefilter vs sigverify discard reasons) is emitted by
//! those stages' own 5 s logs; the verified stream carries every packet
//! (discarded or kept, since both stages only *mark*), so the observer reports
//! the end-to-end kept-rate and owns the shape/completion/lag view.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash as _, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError};
use solana_clock::Slot;
use solana_ledger::shred::{ShredFlags, ShredType, layout};
use solana_streamer::packet::PacketBatch;
use solana_streamer::streamer::StreamerReceiveStats;

const RECV_TIMEOUT: Duration = Duration::from_millis(250);
/// Drop slots more than this far below the highest verified slot to bound RAM.
const PRUNE_KEEP_SLOTS: u64 = 8192;
/// Data-shred parent offset lives at bytes 83..85 (LE u16) — same as
/// `window.rs::parse_parent_slot`.
const PARENT_OFFSET_START: usize = 83;
const PARENT_OFFSET_END: usize = 85;

/// Cross-thread state shared with the tip tracker: the tracker publishes the
/// live tip, the observer publishes the highest verified slot, and either side
/// reads the other to compute lag.
#[derive(Clone, Default)]
pub struct Shared {
    pub tip: Arc<AtomicU64>,
    pub max_verified_slot: Arc<AtomicU64>,
}

pub fn spawn(
    inbox: Receiver<PacketBatch>,
    recv_stats: Arc<StreamerReceiveStats>,
    shared: Shared,
    report_interval: Duration,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("shredProbeObs".into())
        .spawn(move || run(inbox, recv_stats, shared, report_interval, exit))
        .expect("spawn observer")
}

struct SlotObs {
    parent_slot: Option<Slot>,
    last_index: Option<u32>,
    data_indexes: BTreeSet<u32>,
    coding_indexes: BTreeSet<u32>,
    fec_sets: BTreeSet<u32>,
    seen: HashMap<(u32, bool), u64>,
    first_seen: Instant,
    completed_at: Option<Instant>,
}

impl SlotObs {
    fn new(now: Instant) -> Self {
        Self {
            parent_slot: None,
            last_index: None,
            data_indexes: BTreeSet::new(),
            coding_indexes: BTreeSet::new(),
            fec_sets: BTreeSet::new(),
            seen: HashMap::new(),
            first_seen: now,
            completed_at: None,
        }
    }

    /// Contiguous data range `0..=last_index` — the same completeness rule the
    /// real `ShredWindow` uses, but over turbine-only reception.
    fn is_complete(&self) -> bool {
        let Some(last) = self.last_index else {
            return false;
        };
        let mut expected = 0u32;
        for &index in self.data_indexes.range(..=last) {
            if index != expected {
                return false;
            }
            expected = expected.saturating_add(1);
        }
        expected == last.saturating_add(1)
    }
}

/// Counters reset each report interval.
#[derive(Default)]
struct Interval {
    seen: u64,
    kept: u64,
    discarded: u64,
    parse_errors: u64,
    kept_bytes: u64,
    data: u64,
    coding: u64,
    duplicates: u64,
    conflicts: u64,
    completed_turbine: u64,
    completion_ms: Vec<u64>,
    min_slot: Option<Slot>,
    max_slot: Option<Slot>,
    distinct_slots: BTreeSet<Slot>,
}

fn run(
    inbox: Receiver<PacketBatch>,
    recv_stats: Arc<StreamerReceiveStats>,
    shared: Shared,
    report_interval: Duration,
    exit: Arc<AtomicBool>,
) {
    let mut slots: BTreeMap<Slot, SlotObs> = BTreeMap::new();
    let mut iv = Interval::default();
    let mut total_completed: u64 = 0;
    let mut highest_verified: Slot = 0;

    let mut last_report = Instant::now();
    let mut last_recv_packets = recv_stats.packets_count.load(Ordering::Relaxed) as u64;
    let mut last_recv_batches = recv_stats.packet_batches_count.load(Ordering::Relaxed) as u64;
    let mut last_recv_dropped = recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64;

    while !exit.load(Ordering::Relaxed) {
        match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(batch) => process_batch(&batch, &mut slots, &mut iv, &mut total_completed, &mut highest_verified, &shared),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        if last_report.elapsed() >= report_interval {
            let recv_packets = recv_stats.packets_count.load(Ordering::Relaxed) as u64;
            let recv_batches = recv_stats.packet_batches_count.load(Ordering::Relaxed) as u64;
            let recv_dropped = recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64;
            let secs = last_report.elapsed().as_secs_f64().max(0.001);

            report(
                &iv,
                &slots,
                &shared,
                total_completed,
                highest_verified,
                secs,
                recv_packets.saturating_sub(last_recv_packets),
                recv_batches.saturating_sub(last_recv_batches),
                recv_dropped.saturating_sub(last_recv_dropped),
                recv_stats.max_channel_len.load(Ordering::Relaxed),
            );

            prune(&mut slots, highest_verified);
            iv = Interval::default();
            last_recv_packets = recv_packets;
            last_recv_batches = recv_batches;
            last_recv_dropped = recv_dropped;
            last_report = Instant::now();
        }
    }
}

fn process_batch(
    batch: &PacketBatch,
    slots: &mut BTreeMap<Slot, SlotObs>,
    iv: &mut Interval,
    total_completed: &mut u64,
    highest_verified: &mut Slot,
    shared: &Shared,
) {
    let now = Instant::now();
    for pkt in batch.iter() {
        iv.seen += 1;
        if pkt.meta().discard() {
            iv.discarded += 1;
            continue;
        }
        iv.kept += 1;

        let Some(payload) = layout::get_shred(pkt) else {
            iv.parse_errors += 1;
            continue;
        };
        let Some(id) = layout::get_shred_id(payload) else {
            iv.parse_errors += 1;
            continue;
        };
        let slot = id.slot();
        let index = id.index();
        let is_coding = matches!(id.shred_type(), ShredType::Code);

        iv.kept_bytes += payload.len() as u64;
        iv.min_slot = Some(iv.min_slot.map_or(slot, |m| m.min(slot)));
        iv.max_slot = Some(iv.max_slot.map_or(slot, |m| m.max(slot)));
        iv.distinct_slots.insert(slot);
        if slot > *highest_verified {
            *highest_verified = slot;
            shared.max_verified_slot.store(slot, Ordering::Relaxed);
        }

        let obs = slots.entry(slot).or_insert_with(|| SlotObs::new(now));

        // Duplicate (same bytes) vs conflict (same key, different bytes).
        let hash = hash_payload(payload);
        let key = (index, is_coding);
        if let Some(&prev) = obs.seen.get(&key) {
            if prev == hash {
                iv.duplicates += 1;
            } else {
                iv.conflicts += 1;
            }
            continue;
        }
        obs.seen.insert(key, hash);

        if let Some(fec) = layout::get_fec_set_index(payload) {
            obs.fec_sets.insert(fec);
        }

        if is_coding {
            obs.coding_indexes.insert(index);
            iv.coding += 1;
            continue;
        }

        obs.data_indexes.insert(index);
        iv.data += 1;
        if obs.parent_slot.is_none() {
            obs.parent_slot = parse_parent_slot(payload, slot);
        }
        if let Ok(flags) = layout::get_flags(payload)
            && flags.contains(ShredFlags::LAST_SHRED_IN_SLOT)
        {
            obs.last_index = Some(index);
        }
        if obs.completed_at.is_none() && obs.is_complete() {
            obs.completed_at = Some(now);
            iv.completed_turbine += 1;
            *total_completed += 1;
            iv.completion_ms
                .push(now.duration_since(obs.first_seen).as_millis() as u64);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn report(
    iv: &Interval,
    slots: &BTreeMap<Slot, SlotObs>,
    shared: &Shared,
    total_completed: u64,
    highest_verified: Slot,
    secs: f64,
    recv_packets_delta: u64,
    recv_batches_delta: u64,
    recv_dropped_delta: u64,
    recv_channel_len: usize,
) {
    let tip = shared.tip.load(Ordering::Relaxed);
    let lag = tip.saturating_sub(highest_verified);
    let kept_rate = if iv.seen > 0 {
        iv.kept as f64 / iv.seen as f64
    } else {
        0.0
    };
    let data_coding_ratio = if iv.coding > 0 {
        iv.data as f64 / iv.coding as f64
    } else {
        f64::INFINITY
    };

    // Reception (H1, H4).
    tracing::info!(
        recv_pps = (recv_packets_delta as f64 / secs) as u64,
        recv_bps_batches = (recv_batches_delta as f64 / secs) as u64,
        recv_dropped = recv_dropped_delta,
        recv_channel_len,
        verified_kept_pps = (iv.kept as f64 / secs) as u64,
        verified_kept_kbps = (iv.kept_bytes as f64 / secs / 1024.0) as u64,
        tip,
        max_verified_slot = highest_verified,
        lag,
        slot_min = iv.min_slot.unwrap_or(0),
        slot_max = iv.max_slot.unwrap_or(0),
        distinct_slots = iv.distinct_slots.len(),
        "probe report :: reception",
    );

    // Filtering (H2). End-to-end only — per-stage reasons are in the
    // prefilter/sigverify stage logs.
    tracing::info!(
        seen = iv.seen,
        kept = iv.kept,
        discarded = iv.discarded,
        parse_errors = iv.parse_errors,
        kept_rate = format!("{:.3}", kept_rate),
        "probe report :: filtering (see sigverify log for prefilter/sigverify split)",
    );

    // Shred shape (H3).
    let tracked = slots.len();
    let (slots_with_parent, parent_gaps) = parent_link_stats(slots);
    let total_fec_sets: usize = slots.values().map(|s| s.fec_sets.len()).sum();
    tracing::info!(
        data = iv.data,
        coding = iv.coding,
        data_coding_ratio = format!("{:.2}", data_coding_ratio),
        tracked_slots = tracked,
        total_fec_sets,
        avg_fec_sets_per_slot = format!("{:.2}", avg(total_fec_sets, tracked)),
        slots_with_parent,
        parent_gaps,
        "probe report :: shred shape",
    );

    // Completion (H3).
    let mut completion = iv.completion_ms.clone();
    completion.sort_unstable();
    let (saw_last_incomplete, no_last_index) = completion_pending(slots);
    tracing::info!(
        completed_turbine_interval = iv.completed_turbine,
        completed_turbine_total = total_completed,
        ttc_ms_min = completion.first().copied().unwrap_or(0),
        ttc_ms_median = median(&completion),
        ttc_ms_max = completion.last().copied().unwrap_or(0),
        saw_last_index_incomplete = saw_last_incomplete,
        never_saw_last_index = no_last_index,
        "probe report :: completion (turbine-only)",
    );

    // Integrity (any conflict is noteworthy).
    if iv.duplicates > 0 || iv.conflicts > 0 {
        tracing::info!(
            duplicates = iv.duplicates,
            conflicts = iv.conflicts,
            "probe report :: integrity",
        );
    }
}

/// Among tracked slots, how many have a known parent and how many of those
/// point at a non-adjacent slot (`parent != slot - 1`, i.e. a skip — expected
/// on mainnet, but quantified here).
fn parent_link_stats(slots: &BTreeMap<Slot, SlotObs>) -> (usize, usize) {
    let mut with_parent = 0;
    let mut gaps = 0;
    for (&slot, obs) in slots {
        if let Some(parent) = obs.parent_slot {
            with_parent += 1;
            if parent + 1 != slot {
                gaps += 1;
            }
        }
    }
    (with_parent, gaps)
}

/// Slots that saw `last_index` but never completed (missing data shreds →
/// would need FEC/repair), and slots that never saw `last_index` at all.
fn completion_pending(slots: &BTreeMap<Slot, SlotObs>) -> (usize, usize) {
    let mut saw_last_incomplete = 0;
    let mut no_last_index = 0;
    for obs in slots.values() {
        if obs.completed_at.is_some() {
            continue;
        }
        if obs.last_index.is_some() {
            saw_last_incomplete += 1;
        } else {
            no_last_index += 1;
        }
    }
    (saw_last_incomplete, no_last_index)
}

fn prune(slots: &mut BTreeMap<Slot, SlotObs>, highest_verified: Slot) {
    let floor = highest_verified.saturating_sub(PRUNE_KEEP_SLOTS);
    let stale: Vec<Slot> = slots.range(..floor).map(|(&slot, _)| slot).collect();
    for slot in stale {
        slots.remove(&slot);
    }
}

fn parse_parent_slot(payload: &[u8], slot: Slot) -> Option<Slot> {
    let bytes = payload.get(PARENT_OFFSET_START..PARENT_OFFSET_END)?;
    let offset = u16::from_le_bytes(bytes.try_into().ok()?);
    slot.checked_sub(Slot::from(offset))
}

fn hash_payload(payload: &[u8]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    payload.hash(&mut hasher);
    hasher.finish()
}

fn avg(total: usize, count: usize) -> f64 {
    if count == 0 {
        0.0
    } else {
        total as f64 / count as f64
    }
}

fn median(sorted: &[u64]) -> u64 {
    if sorted.is_empty() {
        0
    } else {
        sorted[sorted.len() / 2]
    }
}
