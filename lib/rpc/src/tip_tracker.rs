//! Polls `getSlot` on a fixed cadence, slides the prefilter window to bracket
//! the live tip, and refreshes the leader map when the window leaves its
//! covered range (or on a periodic floor). This is the crucial difference from
//! anchoring the window to a stale snapshot slot: here the window tracks the
//! tip, so live turbine actually passes the prefilter.
//!
//! The tracker publishes the observed tip into a caller-supplied
//! `Arc<AtomicU64>` so consumers (a probe's observer, bm's bootstrap) can read
//! it without this crate knowing anything about them.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use bm_shred::{SharedSlotPubkeys, ShredFilterState};
use solana_clock::Slot;

use crate::Rpc;

/// Fetch the leader map this many slots wider than the prefilter window on each
/// side, so the sliding window stays inside coverage for ~MARGIN/slot-rate
/// seconds instead of leaving it every tick (which would re-fetch getSlotLeaders
/// every second and hammer the RPC). 1536 keeps the total span under the
/// 5000-per-call cap for the default ±512 window.
const LEADER_COVERAGE_MARGIN: u64 = 1536;

pub struct Params {
    pub behind: u64,
    pub ahead: u64,
    pub quorum: usize,
    pub poll_interval: Duration,
    pub refresh_interval: Duration,
    /// `[lo, hi)` already covered by the map the caller built at startup, so the
    /// tracker doesn't immediately re-fetch the same window.
    pub initial_covered: (Slot, Slot),
    /// Hard lower bound for leader-map coverage, regardless of how far the tip
    /// slides ahead. The bootstrap path sets this to the snapshot slot `S` so the
    /// map covers the whole `[S, tip]` range — the spool's shred sigverify checks
    /// leaders against this same map, so a tip-centered map would reject every
    /// shred below the live band. (There is no bootstrap-phase repair anymore —
    /// docs/design/continuous-spool-to-tip.md; steady-state repair starts after
    /// hand-off, when this tracker has been retired.) `None` keeps the legacy
    /// tip-centered behavior (observe-only probes, no backfill below the band).
    pub floor: Option<Slot>,
}

pub fn spawn(
    rpc: Rpc,
    filter: ShredFilterState,
    slot_pubkeys: SharedSlotPubkeys,
    tip_out: Arc<AtomicU64>,
    params: Params,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmTipTracker".into())
        .spawn(move || run(rpc, filter, slot_pubkeys, tip_out, params, exit))
        .expect("spawn tip tracker")
}

fn run(
    rpc: Rpc,
    filter: ShredFilterState,
    slot_pubkeys: SharedSlotPubkeys,
    tip_out: Arc<AtomicU64>,
    params: Params,
    exit: Arc<AtomicBool>,
) {
    let mut covered = params.initial_covered;
    let mut last_refresh = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        sleep_interruptible(params.poll_interval, &exit);
        if exit.load(Ordering::Relaxed) {
            break;
        }

        let tip = match rpc.get_slot() {
            Ok(tip) => tip,
            Err(e) => {
                tracing::warn!(%e, "getSlot failed; keeping previous tip + window");
                continue;
            }
        };
        tip_out.store(tip, Ordering::Relaxed);

        let root = tip.saturating_sub(params.behind);
        let max_slot = tip.saturating_add(params.ahead);
        filter.set_root(root);
        filter.set_max_slot(max_slot);

        let needs_refresh = root < covered.0
            || max_slot >= covered.1
            || last_refresh.elapsed() >= params.refresh_interval;
        if !needs_refresh {
            continue;
        }

        // Fetch a band wider than the prefilter window so coverage outlasts many
        // ticks of window slide — otherwise we'd re-fetch every second. When a
        // `floor` is set (bootstrap backfill), pin the lower bound at it so the
        // map always covers the whole `[floor, tip]` gap that repair is filling,
        // not just the live band; `getSlotLeaders` chunks past its 5000-per-call
        // cap, so a multi-thousand-slot span is a handful of extra calls.
        let band_lo = root.saturating_sub(LEADER_COVERAGE_MARGIN);
        let fetch_lo = match params.floor {
            Some(floor) => floor.min(band_lo),
            None => band_lo,
        };
        let fetch_hi = max_slot.saturating_add(LEADER_COVERAGE_MARGIN);
        let len = fetch_hi.saturating_sub(fetch_lo).saturating_add(1);
        match rpc.build_slot_pubkeys(fetch_lo, len, params.quorum) {
            Ok((map, agreement)) => {
                slot_pubkeys.replace(map);
                covered = (fetch_lo, fetch_hi.saturating_add(1));
                last_refresh = Instant::now();
                tracing::info!(
                    tip,
                    root,
                    max_slot,
                    slots = agreement.slots,
                    endpoints_queried = agreement.endpoints_queried,
                    endpoints_ok = agreement.endpoints_ok,
                    disagreements = agreement.slots_with_disagreement,
                    "leader map refreshed (TentativeRpc)",
                );
            }
            Err(e) => tracing::warn!(%e, "leader map refresh failed; keeping previous map"),
        }
    }
}

/// Sleep up to `total`, waking every 250 ms to check the exit flag so shutdown
/// isn't blocked for a whole poll interval.
fn sleep_interruptible(total: Duration, exit: &AtomicBool) {
    let step = Duration::from_millis(250);
    let mut remaining = total;
    while remaining > Duration::ZERO {
        if exit.load(Ordering::Relaxed) {
            return;
        }
        let nap = remaining.min(step);
        std::thread::sleep(nap);
        remaining = remaining.saturating_sub(nap);
    }
}
