//! Verified-packet tabulator — the probe's deliverable. Consumes the
//! post-sigverify `PacketBatch` stream and measures shred shape, lag to the
//! live tip, and per-slot completion — both from raw turbine data shreds AND
//! after **FEC recovery** (reconstructing missing data shreds from the coding
//! shreds in each erasure batch). The raw-vs-recovered comparison is the
//! headline H3 number: turbine delivers ~1:1 data:coding but loses enough data
//! shreds that almost no slot completes without recovery.
//!
//! The per-stage filtering breakdown (prefilter vs sigverify discard reasons)
//! is emitted by those stages' own 5 s logs; the verified stream carries every
//! packet (discarded or kept, since both stages only *mark*), so the observer
//! reports the end-to-end kept-rate here.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash as _, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError};
use solana_clock::Slot;
use solana_ledger::shred::{ReedSolomonCache, Shred, layout, recover};
use solana_streamer::packet::PacketBatch;
use solana_streamer::streamer::StreamerReceiveStats;

const RECV_TIMEOUT: Duration = Duration::from_millis(250);
/// Drop slots more than this far below the highest verified slot to bound RAM.
const PRUNE_KEEP_SLOTS: u64 = 4096;
/// A coding shred's `num_data_shreds` (u16, LE) sits right after the 83-byte
/// common header (`CodingShredHeader.num_data_shreds`). Reading it from a coding
/// shred is how we learn a batch's data count even when the `data_complete`
/// data shred was lost in transit.
const CODING_NUM_DATA_START: usize = 83;
const CODING_NUM_DATA_END: usize = 85;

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

/// One erasure batch (all shreds with the same `fec_set_index` in a slot).
struct Batch {
    data_recv: BTreeSet<u32>,
    coding_recv: u32,
    /// Known once the `data_complete` shred of the batch arrives:
    /// `last_data_index - fec_set_index + 1`.
    num_data: Option<u32>,
    /// Held only until the batch is resolved (data-complete or recovered), then
    /// dropped to bound memory.
    shreds: Vec<Shred>,
    resolved: bool,
}

impl Batch {
    fn new() -> Self {
        Self {
            data_recv: BTreeSet::new(),
            coding_recv: 0,
            num_data: None,
            shreds: Vec::new(),
            resolved: false,
        }
    }
}

struct SlotObs {
    parent_slot: Option<Slot>,
    last_index: Option<u32>,
    /// Data shred indexes actually received via turbine.
    data_received: BTreeSet<u32>,
    /// Data shred indexes present after FEC recovery (received ∪ recovered).
    data_present: BTreeSet<u32>,
    batches: BTreeMap<u32, Batch>,
    coding_indexes: BTreeSet<u32>,
    seen: HashMap<(u32, bool), u64>,
    first_seen: Instant,
    completed_recv_only: bool,
    completed_with_fec_at: Option<Instant>,
}

impl SlotObs {
    fn new(now: Instant) -> Self {
        Self {
            parent_slot: None,
            last_index: None,
            data_received: BTreeSet::new(),
            data_present: BTreeSet::new(),
            batches: BTreeMap::new(),
            coding_indexes: BTreeSet::new(),
            seen: HashMap::new(),
            first_seen: now,
            completed_recv_only: false,
            completed_with_fec_at: None,
        }
    }
}

/// Contiguous data range `0..=last_index` — the same completeness rule the real
/// `ShredWindow` uses.
fn is_complete(data: &BTreeSet<u32>, last_index: Option<u32>) -> bool {
    let Some(last) = last_index else {
        return false;
    };
    let mut expected = 0u32;
    for &index in data.range(..=last) {
        if index != expected {
            return false;
        }
        expected = expected.saturating_add(1);
    }
    expected == last.saturating_add(1)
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
    completed_recv_only: u64,
    completed_with_fec: u64,
    recovered_data_shreds: u64,
    batches_recovered: u64,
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
    let cache = ReedSolomonCache::default();
    let mut slots: BTreeMap<Slot, SlotObs> = BTreeMap::new();
    let mut iv = Interval::default();
    let mut total_recv_only: u64 = 0;
    let mut total_with_fec: u64 = 0;
    let mut total_recovered: u64 = 0;
    let mut highest_verified: Slot = 0;

    let mut last_report = Instant::now();
    let mut last_recv_packets = recv_stats.packets_count.load(Ordering::Relaxed) as u64;
    let mut last_recv_batches = recv_stats.packet_batches_count.load(Ordering::Relaxed) as u64;
    let mut last_recv_dropped = recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64;

    while !exit.load(Ordering::Relaxed) {
        match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(batch) => process_batch(
                &batch,
                &cache,
                &mut slots,
                &mut iv,
                &mut highest_verified,
                &shared,
            ),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        if last_report.elapsed() >= report_interval {
            total_recv_only += iv.completed_recv_only;
            total_with_fec += iv.completed_with_fec;
            total_recovered += iv.recovered_data_shreds;

            let recv_packets = recv_stats.packets_count.load(Ordering::Relaxed) as u64;
            let recv_batches = recv_stats.packet_batches_count.load(Ordering::Relaxed) as u64;
            let recv_dropped = recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64;
            let secs = last_report.elapsed().as_secs_f64().max(0.001);

            report(
                &iv,
                &slots,
                &shared,
                Totals {
                    recv_only: total_recv_only,
                    with_fec: total_with_fec,
                    recovered: total_recovered,
                },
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
    cache: &ReedSolomonCache,
    slots: &mut BTreeMap<Slot, SlotObs>,
    iv: &mut Interval,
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
        iv.kept_bytes += payload.len() as u64;
        let hash = hash_payload(payload);
        let shred = match Shred::new_from_serialized_shred(payload.to_vec()) {
            Ok(shred) => shred,
            Err(_) => {
                iv.parse_errors += 1;
                continue;
            }
        };

        let slot = shred.slot();
        let index = shred.index();
        let fec = shred.fec_set_index();
        let is_coding = shred.is_code();

        iv.min_slot = Some(iv.min_slot.map_or(slot, |m| m.min(slot)));
        iv.max_slot = Some(iv.max_slot.map_or(slot, |m| m.max(slot)));
        iv.distinct_slots.insert(slot);
        if slot > *highest_verified {
            *highest_verified = slot;
            shared.max_verified_slot.store(slot, Ordering::Relaxed);
        }

        let obs = slots.entry(slot).or_insert_with(|| SlotObs::new(now));

        // Duplicate (same bytes) vs conflict (same key, different bytes).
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

        if obs.parent_slot.is_none() && !is_coding {
            obs.parent_slot = shred.parent().ok();
        }

        let batch_obs = obs.batches.entry(fec).or_insert_with(Batch::new);
        if is_coding {
            iv.coding += 1;
            obs.coding_indexes.insert(index);
            batch_obs.coding_recv += 1;
            // Learn the batch's data count from the coding header — reliable even
            // when the data_complete data shred was lost.
            if batch_obs.num_data.is_none() {
                batch_obs.num_data = coding_num_data(payload);
            }
            if !batch_obs.resolved {
                batch_obs.shreds.push(shred);
            }
        } else {
            iv.data += 1;
            obs.data_received.insert(index);
            obs.data_present.insert(index);
            batch_obs.data_recv.insert(index);
            if shred.data_complete() {
                batch_obs.num_data = Some(index.saturating_sub(fec).saturating_add(1));
            }
            if shred.last_in_slot() {
                obs.last_index = Some(index);
            }
            if !batch_obs.resolved {
                batch_obs.shreds.push(shred);
            }
        }

        // FEC recovery: reconstruct this batch's missing data shreds once enough
        // shreds (data + coding) have arrived. Disjoint field borrows.
        if let Some(b) = obs.batches.get_mut(&fec) {
            maybe_recover(b, &mut obs.data_present, &mut obs.last_index, cache, iv);
        }

        // Completion — raw turbine vs after recovery.
        if !obs.completed_recv_only && is_complete(&obs.data_received, obs.last_index) {
            obs.completed_recv_only = true;
            iv.completed_recv_only += 1;
        }
        if obs.completed_with_fec_at.is_none() && is_complete(&obs.data_present, obs.last_index) {
            obs.completed_with_fec_at = Some(now);
            iv.completed_with_fec += 1;
            iv.completion_ms
                .push(now.duration_since(obs.first_seen).as_millis() as u64);
        }
    }
}

/// Try to reconstruct a batch's missing data shreds. Cheap-gated: only attempts
/// once the batch has its `num_data` (from a coding shred header) and at least
/// `num_data` total shreds — `recover` then fills the gaps. On success the
/// recovered data indexes are added to `data_present`, a recovered last-in-slot
/// shred sets `last_index`, and the held shreds are dropped.
fn maybe_recover(
    batch: &mut Batch,
    data_present: &mut BTreeSet<u32>,
    last_index: &mut Option<u32>,
    cache: &ReedSolomonCache,
    iv: &mut Interval,
) {
    if batch.resolved {
        return;
    }
    let Some(num_data) = batch.num_data else {
        return;
    };
    // All data shreds already received — nothing to recover; free the buffer.
    if batch.data_recv.len() as u32 >= num_data {
        batch.resolved = true;
        batch.shreds = Vec::new();
        return;
    }
    if batch.data_recv.len() as u32 + batch.coding_recv < num_data {
        return; // not yet recoverable
    }

    // Owned clone so `recover`'s returned iterator (which captures its input
    // type) doesn't borrow `batch.shreds` — lets us drop the buffer below.
    match recover(batch.shreds.clone(), cache) {
        Ok(recovered) => {
            let mut count = 0u64;
            for shred in recovered.flatten() {
                if !shred.is_data() {
                    continue;
                }
                // A recovered last-in-slot shred is how a slot whose final shred
                // was lost in transit learns its last_index.
                if shred.last_in_slot() {
                    *last_index = Some(shred.index());
                }
                if data_present.insert(shred.index()) {
                    count += 1;
                }
            }
            iv.recovered_data_shreds += count;
            iv.batches_recovered += 1;
            batch.resolved = true;
            batch.shreds = Vec::new();
        }
        Err(e) => tracing::debug!(%e, "FEC recover attempt failed"),
    }
}

struct Totals {
    recv_only: u64,
    with_fec: u64,
    recovered: u64,
}

#[allow(clippy::too_many_arguments)]
fn report(
    iv: &Interval,
    slots: &BTreeMap<Slot, SlotObs>,
    shared: &Shared,
    totals: Totals,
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
        recv_batches_ps = (recv_batches_delta as f64 / secs) as u64,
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
    let total_fec_sets: usize = slots.values().map(|s| s.batches.len()).sum();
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

    // FEC recovery + completion (H3) — the headline: raw vs recovered.
    let mut completion = iv.completion_ms.clone();
    completion.sort_unstable();
    let (saw_last_incomplete, no_last_index) = completion_pending(slots);
    tracing::info!(
        completed_recv_only_interval = iv.completed_recv_only,
        completed_recv_only_total = totals.recv_only,
        completed_with_fec_interval = iv.completed_with_fec,
        completed_with_fec_total = totals.with_fec,
        batches_recovered_interval = iv.batches_recovered,
        recovered_data_shreds_interval = iv.recovered_data_shreds,
        recovered_data_shreds_total = totals.recovered,
        ttc_ms_min = completion.first().copied().unwrap_or(0),
        ttc_ms_median = median(&completion),
        ttc_ms_max = completion.last().copied().unwrap_or(0),
        still_incomplete_saw_last = saw_last_incomplete,
        never_saw_last_index = no_last_index,
        "probe report :: completion (recv-only vs FEC-recovered)",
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

/// Among tracked slots, how many have a known parent and how many point at a
/// non-adjacent slot (`parent != slot - 1`, i.e. a skip — expected on mainnet,
/// but quantified here).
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

/// Slots still incomplete (after FEC) that saw `last_index` vs those that never
/// saw it. A slot that saw its last shred but stays incomplete even after
/// recovery genuinely lost more than the coding shreds could cover.
fn completion_pending(slots: &BTreeMap<Slot, SlotObs>) -> (usize, usize) {
    let mut saw_last_incomplete = 0;
    let mut no_last_index = 0;
    for obs in slots.values() {
        if obs.completed_with_fec_at.is_some() {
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

fn coding_num_data(payload: &[u8]) -> Option<u32> {
    let bytes = payload.get(CODING_NUM_DATA_START..CODING_NUM_DATA_END)?;
    Some(u32::from(u16::from_le_bytes(bytes.try_into().ok()?)))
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
