//! Fork tracker: consumes `SlotComplete`, drives the SAME `bm_shred::fork_choice`
//! bm replays through, harvests block-landed votes from the deshredded window, and
//! periodically reports the stake-weighted confirmed tip + any competing forks —
//! all WITHOUT replay, an SVM, or a snapshot store. This is the deliverable: a
//! cheap loop that proves shred ingestion + fork choice tracks the cluster's
//! confirmed chain and never follows a dead/minority branch.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use bm_shred::{ForkChoice, ShredWindow, SlotComplete};
use solana_clock::Slot;

use crate::votes;

/// Slots above the confirmed tip to peek for confirming votes each pass (mirrors
/// `bm_replay::feed::HARVEST_WINDOW`).
const HARVEST_WINDOW: Slot = 128;
/// Bound memory: prune the window + fork-choice tree below the highest confirmed
/// node at least this many slots behind the confirmed tip.
const PRUNE_LAG: Slot = 512;
/// Repair target budgets used only to REPORT what repair would request (the probe
/// sends nothing) — mirrors the steady-state posture so the numbers are realistic.
const REPAIR_TARGET_SLOTS: usize = 128;
const REPAIR_FRONTIER_PROBE: usize = 32;
const REPAIR_MAX_MISSING: usize = 16;

#[allow(clippy::too_many_arguments)]
pub fn spawn(
    complete_rx: crossbeam_channel::Receiver<SlotComplete>,
    window: ShredWindow,
    fork_choice: Arc<Mutex<ForkChoice>>,
    tip: Arc<AtomicU64>,
    report_interval: Duration,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("forkProbeTracker".into())
        .spawn(move || run(complete_rx, window, fork_choice, tip, report_interval, exit))
        .expect("spawn fork tracker")
}

#[derive(Default)]
struct Tracker {
    /// Every completed slot above the current root: slot → parent.
    completed: BTreeMap<Slot, Slot>,
    /// parent → children, for sibling-fork detection.
    children: BTreeMap<Slot, BTreeSet<Slot>>,
    /// Completed slots already vote-harvested (peeked once).
    harvested: HashSet<Slot>,
    /// A slot that reported two different parents across shreds — an ambiguous
    /// chain. Fatal for bm's replay feed; here we count it as a finding.
    two_parent_events: u64,
}

fn run(
    complete_rx: crossbeam_channel::Receiver<SlotComplete>,
    window: ShredWindow,
    fork_choice: Arc<Mutex<ForkChoice>>,
    tip: Arc<AtomicU64>,
    report_interval: Duration,
    exit: Arc<AtomicBool>,
) {
    let mut t = Tracker::default();
    let mut last_report = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        match complete_rx.recv_timeout(Duration::from_millis(250)) {
            Ok(c) => record(&mut t, &fork_choice, c),
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
        if last_report.elapsed() >= report_interval {
            report(&mut t, &window, &fork_choice, &tip);
            prune(&mut t, &window, &fork_choice);
            last_report = Instant::now();
        }
    }
}

/// Fold one completed block's `(slot → parent)` edge into the tracker + fork
/// choice. Detect a slot that reports two different parents (an ambiguous chain).
fn record(t: &mut Tracker, fork_choice: &Mutex<ForkChoice>, c: SlotComplete) {
    let SlotComplete {
        slot,
        parent_slot: parent,
        ..
    } = c;
    if let Some(&prev) = t.completed.get(&slot)
        && prev != parent
    {
        t.two_parent_events += 1;
        tracing::warn!(
            slot,
            prev_parent = prev,
            new_parent = parent,
            "slot reported two parents (ambiguous chain) — bm's replay feed would halt here",
        );
    }
    t.completed.entry(slot).or_insert(parent);
    t.children.entry(parent).or_default().insert(slot);
    t.children.entry(slot).or_default();
    fork_choice.lock().unwrap().insert(slot, parent);
}

/// Re-link the tracked window + harvest confirming votes, then emit the report.
fn report(
    t: &mut Tracker,
    window: &ShredWindow,
    fork_choice: &Mutex<ForkChoice>,
    tip: &AtomicU64,
) {
    bootstrap_anchor(t, fork_choice);

    // Re-link every tracked edge into fork choice (idempotent) so a slot pruned
    // while disconnected, then refilled, re-propagates its descendant votes —
    // exactly bm's feed re-link (set_root prunes; completions deliver once).
    {
        let mut fc = fork_choice.lock().unwrap();
        for (&slot, &parent) in &t.completed {
            fc.insert(slot, parent);
        }
    }

    // Harvest block-landed votes for slots just above the confirmed tip. Window
    // lock (peek_entries) is released before the fork-choice lock is taken, so the
    // two never nest.
    let confirmed_tip = fork_choice.lock().unwrap().confirmed_tip();
    let hi = confirmed_tip.saturating_add(HARVEST_WINDOW);
    let to_harvest: Vec<Slot> = t
        .completed
        .range(confirmed_tip.saturating_add(1)..=hi)
        .map(|(&slot, _)| slot)
        .filter(|slot| !t.harvested.contains(slot))
        .collect();
    let mut harvested_votes = 0u64;
    for slot in to_harvest {
        match window.peek_entries(slot) {
            Ok(Some(entries)) => {
                let mut fc = fork_choice.lock().unwrap();
                for entry in &entries {
                    for tx in &entry.transactions {
                        if let Some((voter, voted_slot, _hash)) = votes::vote_bank_hash(tx) {
                            fc.add_vote(voter, voted_slot);
                            harvested_votes += 1;
                        }
                    }
                }
                drop(fc);
                t.harvested.insert(slot);
            }
            Ok(None) => {}
            Err(error) => tracing::debug!(slot, %error, "vote-harvest peek failed"),
        }
    }

    // Snapshot fork-choice state.
    let (root, confirmed_tip, heaviest_tip, tracked, confirmed_chain, heaviest_chain, threshold) = {
        let fc = fork_choice.lock().unwrap();
        (
            fc.root(),
            fc.confirmed_tip(),
            fc.heaviest_tip(),
            fc.tracked_slots(),
            fc.confirmed_chain_from_root(),
            fc.heaviest_chain_from_root(),
            fc.threshold(),
        )
    };

    // Fork findings, derived from the local tree.
    let forked_parents = t.children.values().filter(|kids| kids.len() > 1).count();
    let max_siblings = t.children.values().map(BTreeSet::len).max().unwrap_or(0);
    // Completed slots whose parent sits on the confirmed chain but which are NOT
    // the confirmed child — abandoned minority branches fork choice correctly did
    // not follow. This is the fork-AVOIDANCE signal.
    let confirmed_set: HashSet<Slot> = confirmed_chain.iter().copied().collect();
    let forks_avoided = t
        .completed
        .iter()
        .filter(|(slot, parent)| {
            confirmed_set.contains(parent) && !confirmed_set.contains(slot) && **slot > root
        })
        .count();
    // The confirmed chain must be linear (strictly increasing). True by
    // construction (confirmed_child is unique); assert to catch any regression.
    debug_assert!(confirmed_chain.windows(2).all(|w| w[0] < w[1]));

    // What repair WOULD request right now (sent nowhere) — shows the heaviest /
    // confirmed-chain steering in action.
    let would_be_targets = window
        .repair_targets(
            REPAIR_TARGET_SLOTS,
            REPAIR_MAX_MISSING,
            REPAIR_FRONTIER_PROBE,
            &heaviest_chain,
            &confirmed_chain,
        )
        .len();

    let live_tip = tip.load(Ordering::Relaxed);

    tracing::info!(
        // ingest
        completed_slots = t.completed.len(),
        two_parent_events = t.two_parent_events,
        harvested_votes,
        // fork choice
        root,
        confirmed_tip,
        heaviest_tip,
        confirmed_chain_len = confirmed_chain.len(),
        tracked_slots = tracked,
        threshold_stake = threshold,
        // forks
        forked_parents,
        max_siblings,
        forks_avoided,
        // lag
        confirmation_lag = heaviest_tip.saturating_sub(confirmed_tip),
        ingest_lag = live_tip.saturating_sub(heaviest_tip),
        live_tip,
        // repair
        would_be_repair_targets = would_be_targets,
        "fork-probe report",
    );
}

/// On a live stream with no replay/repair, the lowest block we receive starts at
/// the live edge — far ABOVE the initial tip-behind fork-choice root, so root has
/// no children and nothing can ever confirm (the harvest window sits just above
/// `confirmed_tip == root` and never reaches the blocks). Anchor the root just
/// below the lowest received block (its parent) so the received chain has a base
/// to confirm upward from. Self-limiting: once `prune` advances root above this
/// base, the `base > root` guard stops firing.
fn bootstrap_anchor(t: &mut Tracker, fork_choice: &Mutex<ForkChoice>) {
    let Some((&lowest, &base)) = t.completed.iter().next() else {
        return;
    };
    let root = fork_choice.lock().unwrap().root();
    if base > root && lowest > base {
        fork_choice.lock().unwrap().set_root(base);
        t.completed.retain(|&s, _| s >= base);
        t.children.retain(|&s, _| s >= base);
        for kids in t.children.values_mut() {
            kids.retain(|&c| c >= base);
        }
        t.harvested.retain(|&s| s >= base);
    }
}

/// Advance the root to the highest confirmed node at least `PRUNE_LAG` slots
/// behind the confirmed tip, pruning the window + fork-choice tree + local maps
/// below it. Bounds memory while keeping the confirmed chain meaningful.
fn prune(t: &mut Tracker, window: &ShredWindow, fork_choice: &Mutex<ForkChoice>) {
    let (confirmed_tip, chain) = {
        let fc = fork_choice.lock().unwrap();
        (fc.confirmed_tip(), fc.confirmed_chain_from_root())
    };
    let Some(&new_root) = chain
        .iter()
        .rev()
        .find(|&&s| s.saturating_add(PRUNE_LAG) <= confirmed_tip)
    else {
        return;
    };
    fork_choice.lock().unwrap().set_root(new_root);
    if let Err(error) = window.prune_below(new_root) {
        tracing::warn!(new_root, %error, "window prune_below failed");
    }
    t.completed.retain(|&slot, _| slot >= new_root);
    t.children.retain(|&slot, _| slot >= new_root);
    for kids in t.children.values_mut() {
        kids.retain(|&child| child >= new_root);
    }
    t.harvested.retain(|&slot| slot >= new_root);
}
