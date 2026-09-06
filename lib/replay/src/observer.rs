//! Speculative observer-bank groundwork (Phase 2).
//!
//! The observer-bank design (`docs/design/agave-observer-bank-parity.md`)
//! executes complete viable forks into RAM-only immutable banks above the
//! committed root. This module lands the load-bearing foundation the
//! execution integration builds on:
//!
//! - [`SpeculativeScratch`]: the copy-on-write account view a speculative
//!   bank executes against — private writes, read-through to the shared
//!   overlay, zero pollution of the W2 read cache and the durable delta;
//! - [`ObserverBank`]: one speculative replay candidate's identity, cheap
//!   exact branch-scalar snapshot, scratch, and lifecycle status;
//! - [`ObserverForks`]: the bounded registry the feed records sibling
//!   completions into, with root supersession and retention eviction.
//!
//! Not yet here (the execution-integration slice): running `replay_slot`
//! over a scratch, the per-bank bank-hash/LT-hash machinery, status-cache
//! insertion ancestry, and per-bank cost admission. The registry is live in
//! the feed today — every completed conflicting version flows in by exact
//! identity — so the retention envelope is exercised by real traffic before
//! any execution depends on it.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use solana_account::ReadableAccount;

use bm_store::Result as StoreResult;

use crate::overlay::{OverlayAccount, OverlayAccountLocation, OverlayStore};

/// Retention cap for speculative observer banks (operator-accepted design
/// default, 2026-09-02: 8,192 banks / 512 branch depth / 8 GiB delta union).
pub const MAX_OBSERVER_BANKS: usize = 8_192;

/// Delta-union budget: the total private scratch bytes across retained
/// banks (pending banks hold none until executed; frozen banks retain
/// their write-sets). Liveness-affecting only — never safety.
pub const MAX_DELTA_UNION_BYTES: u64 = 8 << 30;

/// Branch-depth design cap (512) — evidence gauge only tonight: the
/// registry measures its observed max; enforcement rides the executed-bank
/// topology work.
pub const MAX_BRANCH_DEPTH: usize = 512;

/// Cheap, exactly-copyable per-slot branch scalars — the subset of
/// [`crate::driver::ReplayDriver`]'s branch-local state that an observer
/// bank snapshots today. The heavyweight per-bank machinery (accounts
/// LT-hash accumulator, vote timestamps, reward status, sysvars) becomes
/// copy-on-write with the execution integration; snapshotting it deeply per
/// candidate would cost more than the replay it enables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BankScalars {
    /// Running lamport supply at the parent.
    pub capitalization: u64,
    /// Block height at the parent.
    pub block_height: u64,
    /// The parent slot.
    pub slot: Slot,
    /// Newest-first recent-blockhash validity window at the parent.
    pub recent_blockhashes: VecDeque<Hash>,
}

/// Copy-on-write account view for speculative replay (Phase 2): reads
/// resolve the private scratch first, then the shared overlay exactly as
/// the committed frontier sees it (hot → W2 read cache → durable base);
/// writes land ONLY in the scratch. The shared overlay's W2 read cache is
/// never invalidated by scratch writes (the durable base did not change)
/// and never seeded by scratch reads (scratch values are not durable
/// values) — the scratch neither pollutes nor is poisoned by it, per the
/// design's isolation requirement. Dropping the scratch discards the
/// branch; nothing ever reaches the flush worker.
///
/// Thread-safe: the canonical replay path stages entry-group writes from
/// concurrent handler threads while other threads' load callbacks read
/// through the same scratch (`&self` staging under an internal lock; the
/// critical section is one map op). Shared as `Arc` between the active
/// bank, the SVM load callback, and the ALT address loader.
pub struct SpeculativeScratch {
    shared: Arc<OverlayStore>,
    state: std::sync::Mutex<ScratchState>,
    id: u64,
    speculative: bool,
    birth_slot: Slot,
}

#[derive(Debug, PartialEq, Eq)]
enum ScratchPhase {
    Open,
    Frozen,
    Taken,
}

struct ScratchState {
    writes: HashMap<Pubkey, ScratchDelta>,
    bytes: u64,
    phase: ScratchPhase,
}

/// One entry of the scratch's net delta: a final write, or a delete of an
/// account the shared overlay holds. The promote path must apply BOTH — a
/// delete that vanishes on promote would resurrect a removed account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScratchDelta {
    Write(AccountSharedData),
    Delete,
}

/// One entry's live byte contribution to the delta-union budget (deletes
/// and absent entries carry none).
fn entry_bytes_of(entry: Option<&ScratchDelta>) -> u64 {
    match entry {
        Some(ScratchDelta::Write(account)) => u64::try_from(account.data().len()).unwrap_or(0),
        Some(ScratchDelta::Delete) | None => 0,
    }
}

impl SpeculativeScratch {
    pub fn new(shared: Arc<OverlayStore>) -> Self {
        Self::for_bank(shared, Slot::MAX, true)
    }

    /// The scratch for `slot` (canonical replay) — tagged so staging-site
    /// asserts can catch a foreign-scratch write.
    pub fn for_slot(shared: Arc<OverlayStore>, slot: Slot) -> Self {
        Self::for_bank(shared, slot, false)
    }

    pub(crate) fn for_bank(shared: Arc<OverlayStore>, slot: Slot, speculative: bool) -> Self {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            shared,
            state: std::sync::Mutex::new(ScratchState {
                writes: HashMap::new(),
                bytes: 0,
                phase: ScratchPhase::Open,
            }),
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            speculative,
            birth_slot: slot,
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn is_speculative(&self) -> bool {
        self.speculative
    }

    /// The slot this scratch was born for (`u64::MAX` = unbound observer scratch).
    pub fn birth_slot(&self) -> Slot {
        self.birth_slot
    }

    /// Read through the scratch: a private write shadows the shared overlay
    /// (with the speculative bank's slot as the modification slot); a
    /// private delete shadows it absent; everything else resolves against
    /// the shared overlay's committed view.
    pub fn get(&self, pubkey: &Pubkey, bank_slot: Slot) -> StoreResult<Option<OverlayAccount>> {
        self.get_with_location(pubkey, bank_slot)
            .map(|(account, _)| account)
    }

    pub(crate) fn get_with_location(
        &self,
        pubkey: &Pubkey,
        bank_slot: Slot,
    ) -> StoreResult<(Option<OverlayAccount>, OverlayAccountLocation)> {
        let state = self.state.lock().unwrap();
        assert_ne!(
            state.phase,
            ScratchPhase::Taken,
            "read of taken scratch {}",
            self.id
        );
        match state.writes.get(pubkey) {
            Some(ScratchDelta::Write(account)) => Ok((
                Some(OverlayAccount {
                    account: account.clone(),
                    slot: bank_slot,
                }),
                OverlayAccountLocation::Scratch,
            )),
            Some(ScratchDelta::Delete) => Ok((None, OverlayAccountLocation::Scratch)),
            None => {
                drop(state);
                self.shared.get_with_location(pubkey)
            }
        }
    }

    /// Stage a private write (last-write-wins per pubkey, mirroring the
    /// overlay's per-slot net write-set semantics).
    pub fn stage_write(&self, pubkey: Pubkey, account: AccountSharedData) {
        let mut state = self.state.lock().unwrap();
        assert_eq!(
            state.phase,
            ScratchPhase::Open,
            "write to closed scratch {} (slot {}, speculative={})",
            self.id,
            self.birth_slot,
            self.speculative
        );
        let lamports = account.lamports();
        // Agave AccountsDb::load filters zero lamports; retain the delete
        // in the delta, but never expose its stale owner/data to a loader.
        let entry = if lamports == 0 {
            ScratchDelta::Delete
        } else {
            ScratchDelta::Write(account)
        };
        state.bytes = state
            .bytes
            .saturating_sub(entry_bytes_of(state.writes.get(&pubkey)))
            .saturating_add(entry_bytes_of(Some(&entry)));
        state.writes.insert(pubkey, entry);
        if crate::overlay::account_traced(&pubkey) {
            tracing::warn!(scratch_id = self.id, slot = self.birth_slot, speculative = self.speculative, %pubkey, lamports, "TRACE scratch stage_write");
        }
    }

    /// Stage a private delete.
    pub fn stage_delete(&self, pubkey: Pubkey) {
        self.stage_write(pubkey, AccountSharedData::default());
    }

    /// Validate the independent, UNFILTERED hash input before making this
    /// scratch immutable. No second account history survives the comparison.
    pub(crate) fn freeze(&self, expected: &HashMap<Pubkey, AccountSharedData>) {
        let mut state = self.state.lock().unwrap();
        assert_eq!(
            state.phase,
            ScratchPhase::Open,
            "freeze of closed scratch {}",
            self.id
        );
        assert_eq!(
            state.writes.len(),
            expected.len(),
            "scratch {} raw write count mismatch (slot {}, speculative={})",
            self.id,
            self.birth_slot,
            self.speculative
        );
        for (pubkey, account) in expected {
            let matches = match state.writes.get(pubkey) {
                Some(ScratchDelta::Write(actual)) => actual == account,
                Some(ScratchDelta::Delete) => account.lamports() == 0,
                None => false,
            };
            assert!(
                matches,
                "scratch {} raw write mismatch for {pubkey} (slot {}, speculative={})",
                self.id, self.birth_slot, self.speculative
            );
        }
        state.phase = ScratchPhase::Frozen;
        tracing::debug!(
            scratch_id = self.id,
            slot = self.birth_slot,
            speculative = self.speculative,
            writes = state.writes.len(),
            "scratch frozen: raw writes verified"
        );
    }

    pub(crate) fn discard(&self) {
        let mut state = self.state.lock().unwrap();
        assert_ne!(
            state.phase,
            ScratchPhase::Taken,
            "discard of taken scratch {}",
            self.id
        );
        tracing::info!(scratch_id = self.id, slot = self.birth_slot, speculative = self.speculative, writes = state.writes.len(), phase = ?state.phase, "scratch discarded without promotion");
        state.phase = ScratchPhase::Taken;
        state.writes.clear();
        state.bytes = 0;
    }

    /// Net private delta (for the promote-to-commit path: a confirmed
    /// speculative bank's already-replayed writes applied to the durable
    /// delta). Carries deletes: a promote that dropped them would resurrect
    /// deleted accounts on the committed frontier. Consuming is `&self`:
    /// the canonical promote runs after execution quiesces, but shared
    /// `Arc`s (load callbacks) may still be alive on handler threads.
    pub fn take_writes(&self) -> Vec<(Pubkey, ScratchDelta)> {
        let mut state = self.state.lock().unwrap();
        assert_eq!(
            state.phase,
            ScratchPhase::Frozen,
            "take requires frozen scratch {} (slot {}, speculative={})",
            self.id,
            self.birth_slot,
            self.speculative
        );
        state.phase = ScratchPhase::Taken;
        state.bytes = 0;
        tracing::debug!(
            scratch_id = self.id,
            slot = self.birth_slot,
            speculative = self.speculative,
            writes = state.writes.len(),
            "scratch writes taken"
        );
        state.writes.drain().collect()
    }

    /// Live private byte total (against the delta-union retention budget).
    /// Read under the same lock as writes and lifecycle transitions.
    pub fn bytes(&self) -> u64 {
        self.state.lock().unwrap().bytes
    }

    /// Number of private entries (writes + deletes).
    pub fn len(&self) -> usize {
        self.state.lock().unwrap().writes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Why a speculative bank stopped being a replay candidate. Dead banks stay
/// recorded (slot, root, class) as the design's dead-bank evidence ledger —
/// a later cluster confirmation of a dead bank is the signature of a
/// bm-side false death, so the ledger must outlive the bank.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadClass {
    /// The durable root passed the bank's slot: the cluster rooted a
    /// different version (or the bank's own version committed through the
    /// single-fork path), so the speculative candidate is superseded.
    SupersededByRoot,
    /// Retention eviction under [`MAX_OBSERVER_BANKS`] (liveness-affecting
    /// by design, never safety-affecting).
    Evicted,
    /// Speculative execution failed (replay error or panic; reason logged
    /// at the failure site). The drop-vs-halt taxonomy's dead-bank class:
    /// the canonical path stays fatal, a speculative candidate dies with
    /// evidence.
    ExecutionFailed,
    /// The block's ACTUAL executed costs exceeded the block budget
    /// (`CostTracker::try_add` over committed costs — agave's dead-slot
    /// rule). Canonical slots stay evidence-mode; speculative banks die.
    OverCost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BankStatus {
    /// Retained replay candidate.
    Pending,
    /// Speculatively executed and frozen: the computed bank hash of this
    /// version's block over its private scratch.
    Frozen(Hash),
    /// Dead with evidence class.
    Dead(DeadClass),
}

/// One speculative replay candidate (Phase 2 groundwork): exact identity
/// (slot + version root), the parent's cheap branch scalars at creation,
/// the private CoW scratch, and the lifecycle status. Execution integration
/// populates the bank hash and per-bank machinery; today the identity,
/// snapshot, retention, and supersession semantics are live in the feed.
pub struct ObserverBank {
    pub slot: Slot,
    pub parent: Slot,
    /// Version identity: the completion's merkle root (the primary's set-0
    /// root or a sibling version's divergence tag — the same identity
    /// `ShredWindow::take_slot_version` takes by).
    pub root: Hash,
    pub scalars: BankScalars,
    pub scratch: SpeculativeScratch,
    status: BankStatus,
    born: Instant,
}

impl ObserverBank {
    pub fn new(
        slot: Slot,
        parent: Slot,
        root: Hash,
        scalars: BankScalars,
        shared: Arc<OverlayStore>,
    ) -> Self {
        Self {
            slot,
            parent,
            root,
            scalars,
            scratch: SpeculativeScratch::new(shared),
            status: BankStatus::Pending,
            born: Instant::now(),
        }
    }

    pub fn status(&self) -> BankStatus {
        self.status
    }

    pub fn age(&self) -> std::time::Duration {
        self.born.elapsed()
    }
}

/// The observer-bank registry: every completed conflicting version of every
/// slot above the root, bounded by [`MAX_OBSERVER_BANKS`] with counted,
/// typed eviction, and superseded wholesale as the durable root advances.
/// The next phase's replay scheduler selects execution candidates from
/// here; today the registry proves the retention envelope on live traffic.
pub struct ObserverForks {
    banks: HashMap<Slot, Vec<ObserverBank>>,
    /// Dead-bank evidence ledger (slot, root, class) — retained past the
    /// banks themselves, bounded by the same cap.
    dead: Vec<(Slot, Hash, DeadClass)>,
    evicted: u64,
    superseded: u64,
    last_metrics: Option<Instant>,
    /// Tip slots whose ancestries are evicted last (the design's eviction
    /// order: non-ancestry of the processed/confirmed tips goes first).
    /// Updated by the feed from the shadow processed selection and the
    /// cluster confirmed tip; slot-keyed (conservative under duplicate
    /// slots — protects every version of a protected slot).
    protected_tips: Vec<Slot>,
}

impl Default for ObserverForks {
    fn default() -> Self {
        Self::new()
    }
}

impl ObserverForks {
    pub fn new() -> Self {
        Self {
            banks: HashMap::new(),
            dead: Vec::new(),
            evicted: 0,
            superseded: 0,
            last_metrics: None,
            protected_tips: Vec::new(),
        }
    }

    /// Record a completed conflicting version as a pending replay
    /// candidate. Re-observations of the same (slot, root) identity are
    /// idempotent.
    pub fn note_sibling_completion(
        &mut self,
        slot: Slot,
        parent: Slot,
        root: Hash,
        scalars: BankScalars,
        shared: Arc<OverlayStore>,
    ) {
        let versions = self.banks.entry(slot).or_default();
        if versions.iter().any(|bank| bank.root == root) {
            return;
        }
        versions.push(ObserverBank::new(slot, parent, root, scalars, shared));
        self.enforce_retention();
    }

    /// The durable root advanced: every candidate at/below it is superseded
    /// (the cluster rooted a different version, or the same version
    /// committed through the single-fork path and the candidate is
    /// redundant). Their identities move to the dead-bank ledger.
    pub fn set_root(&mut self, root: Slot) {
        let superseded: Vec<Slot> = self
            .banks
            .keys()
            .copied()
            .filter(|&slot| slot <= root)
            .collect();
        for slot in superseded {
            if let Some(versions) = self.banks.remove(&slot) {
                self.superseded += versions.len() as u64;
                for bank in versions {
                    self.dead
                        .push((bank.slot, bank.root, DeadClass::SupersededByRoot));
                }
            }
        }
        while self.dead.len() > MAX_OBSERVER_BANKS {
            self.dead.remove(0);
        }
    }

    /// Live pending candidates (all versions across all slots).
    pub fn pending(&self) -> usize {
        self.banks
            .values()
            .flatten()
            .filter(|bank| bank.status == BankStatus::Pending)
            .count()
    }

    /// Dead-bank ledger length.
    pub fn dead_len(&self) -> usize {
        self.dead.len()
    }

    /// Cumulative retention evictions.
    pub fn evictions(&self) -> u64 {
        self.evicted
    }

    /// Cumulative root supersessions.
    pub fn supersessions(&self) -> u64 {
        self.superseded
    }

    /// Pending (not yet executed, not dead) candidates whose parent is
    /// `parent`, oldest-born first — the speculative scheduler's selection
    /// surface. Duplicate-slot children of the committed frontier are
    /// exactly the versions whose parent state exists to execute against.
    pub fn pending_children_of(&self, parent: Slot) -> Vec<(Slot, Hash)> {
        let mut candidates: Vec<&ObserverBank> = self
            .banks
            .values()
            .flatten()
            .filter(|bank| bank.parent == parent && bank.status == BankStatus::Pending)
            .collect();
        candidates.sort_by_key(|bank| bank.born);
        candidates
            .into_iter()
            .map(|bank| (bank.slot, bank.root))
            .collect()
    }

    /// Mark a candidate frozen with its computed bank hash (speculative
    /// execution succeeded). Returns false for an unknown/absent identity.
    /// Freezing retains the bank's scratch write-set, so retention
    /// (including the delta-union budget) re-enforces here.
    pub fn mark_frozen(&mut self, slot: Slot, root: Hash, computed: Hash) -> bool {
        let Some(bank) = self
            .banks
            .get_mut(&slot)
            .and_then(|versions| versions.iter_mut().find(|b| b.root == root))
        else {
            return false;
        };
        bank.status = BankStatus::Frozen(computed);
        self.enforce_retention();
        true
    }

    /// Mark a candidate dead with a typed class (execution failure or a
    /// future admission death). Records into the evidence ledger.
    pub fn mark_dead(&mut self, slot: Slot, root: Hash, class: DeadClass) -> bool {
        let Some(versions) = self.banks.get_mut(&slot) else {
            return false;
        };
        let Some(position) = versions.iter().position(|b| b.root == root) else {
            return false;
        };
        versions.remove(position).status = BankStatus::Dead(class);
        self.dead.push((slot, root, class));
        if versions.is_empty() {
            self.banks.remove(&slot);
        }
        true
    }

    /// Frozen speculative hashes at `slot`: `(version root, computed bank
    /// hash)` pairs — the divergence-evidence surface compared against the
    /// canonical computed hash (and, via the oracle, the cluster's).
    pub fn frozen_hashes_at(&self, slot: Slot) -> Vec<(Hash, Hash)> {
        self.banks
            .get(&slot)
            .map(|versions| {
                versions
                    .iter()
                    .filter_map(|bank| match bank.status {
                        BankStatus::Frozen(hash) => Some((bank.root, hash)),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Aggregate private scratch bytes across every pending bank — the
    /// delta-union footprint against the 8 GiB design budget (evidence
    /// until execution integration stages real writes).
    pub fn scratch_bytes(&self) -> u64 {
        self.banks
            .values()
            .flatten()
            .map(|bank| bank.scratch.bytes())
            .sum()
    }

    /// Evict exactly one bank by the retention order (test hook).
    #[cfg(test)]
    fn evict_one_for_test(&mut self) {
        let over = self.banks.values().map(Vec::len).sum::<usize>() >= 1;
        if over {
            // Directly exercise the victim-selection + removal path.
            let protected = self.protected_slots();
            let mut victim: Option<(Slot, Instant)> = None;
            let mut victim_protected: Option<(Slot, Instant)> = None;
            for (&slot, versions) in &self.banks {
                let Some(born) = versions.first().map(|bank| bank.born) else {
                    continue;
                };
                let target = if protected.contains(&slot) {
                    &mut victim_protected
                } else {
                    &mut victim
                };
                if target.is_none_or(|(_, target_born)| born < target_born) {
                    *target = Some((slot, born));
                }
            }
            if let Some((slot, _)) = victim.or(victim_protected)
                && let Some(versions) = self.banks.get_mut(&slot)
                && !versions.is_empty()
            {
                let bank = versions.remove(versions.len() - 1);
                self.dead.push((bank.slot, bank.root, DeadClass::Evicted));
                self.evicted += 1;
                if versions.is_empty() {
                    self.banks.remove(&slot);
                }
            }
        }
    }

    /// Set the tips whose ancestries eviction spares last. Called by the
    /// feed whenever the protected set moves (shadow processed selection,
    /// cluster confirmed advance).
    pub fn set_protected_tips(&mut self, tips: Vec<Slot>) {
        self.protected_tips = tips;
    }

    /// The protected slot set: every retained bank's slot reachable by
    /// walking parents from a protected tip (plus the tips themselves).
    fn protected_slots(&self) -> std::collections::HashSet<Slot> {
        let mut protected = std::collections::HashSet::new();
        for &tip in &self.protected_tips {
            let mut cursor = tip;
            loop {
                if !protected.insert(cursor) {
                    break;
                }
                let parent = self
                    .banks
                    .get(&cursor)
                    .and_then(|versions| versions.first())
                    .map(|bank| bank.parent);
                match parent {
                    Some(parent) if parent < cursor => cursor = parent,
                    _ => break,
                }
            }
        }
        protected
    }

    /// Longest parent-chain depth among retained banks (each hop must land
    /// on another retained bank's slot). The 512 design cap's evidence
    /// gauge — measured, not yet enforced (enforcement rides the
    /// executed-bank topology work).
    pub fn max_branch_depth(&self) -> usize {
        let mut max_depth = 0;
        for bank in self.banks.values().flatten() {
            let mut depth = 0;
            let mut cursor = bank.parent;
            'walk: loop {
                if depth > MAX_BRANCH_DEPTH {
                    break;
                }
                match self.banks.get(&cursor) {
                    Some(versions) if !versions.is_empty() => {
                        depth += 1;
                        cursor = versions[0].parent;
                    }
                    _ => break 'walk,
                }
            }
            max_depth = max_depth.max(depth);
        }
        max_depth.min(MAX_BRANCH_DEPTH)
    }

    /// Emit the observer-retention metrics at the feed's log cadence. The
    /// registry has no per-event emission point (inserts and supersessions
    /// are cheap and frequent), so gauges are sampled here; the counters
    /// are cumulative absolutes, so a skipped interval loses nothing.
    pub fn emit_metrics(&mut self) {
        const CADENCE: std::time::Duration = std::time::Duration::from_secs(10);
        if let Some(last) = self.last_metrics
            && last.elapsed() < CADENCE
        {
            return;
        }
        self.last_metrics = Some(Instant::now());
        ::metrics::gauge!(crate::metrics::OBSERVER_PENDING_BANKS).set(self.pending() as f64);
        ::metrics::gauge!(crate::metrics::OBSERVER_DEAD_LEDGER).set(self.dead_len() as f64);
        ::metrics::counter!(crate::metrics::OBSERVER_EVICTED_TOTAL).absolute(self.evicted);
        ::metrics::counter!(crate::metrics::OBSERVER_SUPERSEDED_TOTAL).absolute(self.superseded);
        ::metrics::gauge!(crate::metrics::OBSERVER_SCRATCH_BYTES).set(self.scratch_bytes() as f64);
        ::metrics::gauge!(crate::metrics::OBSERVER_MAX_BRANCH_DEPTH)
            .set(self.max_branch_depth() as f64);
    }

    /// Oldest-first eviction to the retention cap. The design's eviction
    /// order (non-ancestry of the processed/confirmed tips first) needs the
    /// executed-bank topology; before that topology exists, oldest-first is
    /// the conservative approximation and is liveness-only. The cap counts
    /// EVERY retained bank (pending and frozen — frozen banks hold their
    /// scratch write-sets, so they spend the same delta-union budget).
    fn enforce_retention(&mut self) {
        let protected = self.protected_slots();
        loop {
            let count_over = self.banks.values().map(Vec::len).sum::<usize>() > MAX_OBSERVER_BANKS;
            let bytes_over = self.scratch_bytes() > MAX_DELTA_UNION_BYTES;
            if !count_over && !bytes_over {
                break;
            }
            // The design's eviction order, wired: the oldest-born bank NOT
            // on a protected ancestry evicts first; protected banks evict
            // last (oldest-born among them); nothing else distinguishes
            // victims before the full executed-bank topology exists.
            let mut victim: Option<(Slot, Instant)> = None;
            let mut victim_protected: Option<(Slot, Instant)> = None;
            for (&slot, versions) in &self.banks {
                let Some(born) = versions.first().map(|bank| bank.born) else {
                    continue;
                };
                let target = if protected.contains(&slot) {
                    &mut victim_protected
                } else {
                    &mut victim
                };
                if target.is_none_or(|(_, target_born)| born < target_born) {
                    *target = Some((slot, born));
                }
            }
            let Some((victim_slot, _)) = victim.or(victim_protected) else {
                break;
            };
            let Some(versions) = self.banks.get_mut(&victim_slot) else {
                break;
            };
            if versions.is_empty() {
                self.banks.remove(&victim_slot);
                continue;
            }
            let bank = versions.remove(versions.len() - 1);
            self.dead.push((bank.slot, bank.root, DeadClass::Evicted));
            self.evicted += 1;
            if versions.is_empty() {
                self.banks.remove(&victim_slot);
            }
        }
        while self.dead.len() > MAX_OBSERVER_BANKS {
            self.dead.remove(0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_freeze_checks_raw_values_and_normalizes_zero_writes() {
        let shared = test_overlay();
        let scratch = SpeculativeScratch::for_slot(shared.clone(), 2);
        let key = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let zero = Pubkey::new_unique();
        let live = AccountSharedData::new(42, 8, &Pubkey::new_unique());
        let dead = AccountSharedData::new(0, 20, &Pubkey::new_unique());
        shared
            .stage_commit(1, vec![(deleted, live.clone()), (zero, live.clone())])
            .unwrap();
        // Equal bytes in a separate allocation must match too, not just Arc identity.
        scratch.stage_write(key, AccountSharedData::new(42, 8, live.owner()));
        scratch.stage_delete(deleted);
        scratch.stage_write(zero, dead.clone());
        assert!(scratch.get(&deleted, 2).unwrap().is_none());
        assert!(scratch.get(&zero, 2).unwrap().is_none());
        assert_eq!(scratch.bytes(), 8);
        let expected = HashMap::from([(key, live.clone()), (deleted, dead.clone()), (zero, dead)]);
        scratch.freeze(&expected);
        let taken: HashMap<_, _> = scratch.take_writes().into_iter().collect();
        assert_eq!(taken.len(), expected.len());
        assert_eq!(taken[&key], ScratchDelta::Write(live));
        assert_eq!(taken[&deleted], ScratchDelta::Delete);
        assert_eq!(taken[&zero], ScratchDelta::Delete);
        assert!(scratch.is_empty());
        assert_eq!(scratch.bytes(), 0);
    }

    #[test]
    fn scratch_freeze_rejects_lost_extra_wrong_keys_and_values() {
        use solana_account::WritableAccount;
        let shared = test_overlay();
        let key = Pubkey::new_unique();
        let value = AccountSharedData::new(42, 8, &Pubkey::new_unique());
        let expected = HashMap::from([(key, value.clone())]);
        // Count loss, extra key, same-count wrong key, then every live field.
        for fault in 0..8 {
            let scratch = SpeculativeScratch::for_slot(shared.clone(), 2);
            let mut wrong = value.clone();
            match fault {
                0 => {}
                1 => {
                    scratch.stage_write(key, value.clone());
                    scratch.stage_write(Pubkey::new_unique(), value.clone());
                }
                2 => scratch.stage_write(Pubkey::new_unique(), value.clone()),
                _ => {
                    match fault {
                        3 => wrong.set_lamports(43),
                        4 => wrong.set_owner(Pubkey::new_unique()),
                        5 => wrong.set_executable(true),
                        6 => wrong.set_rent_epoch(9),
                        7 => wrong.set_data_from_slice(b"different"),
                        _ => unreachable!(),
                    }
                    scratch.stage_write(key, wrong);
                }
            }
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    scratch.freeze(&expected);
                }))
                .is_err(),
                "accepted scratch fault {fault}"
            );
        }
    }

    #[test]
    fn scratch_lifecycle_rejects_late_writes_and_duplicate_consumption() {
        let shared = test_overlay();
        // Isolate each panic: the lifecycle mutex is intentionally poisoned.
        for operation in 0..7 {
            let scratch = Arc::new(SpeculativeScratch::for_slot(shared.clone(), 2));
            if operation != 0 {
                scratch.freeze(&HashMap::new());
            }
            if operation >= 4 {
                assert!(scratch.take_writes().is_empty());
            }
            let retained = scratch.clone();
            assert!(
                std::thread::spawn(move || match operation {
                    0 | 4 => {
                        retained.take_writes();
                    }
                    1 | 5 => retained.stage_write(
                        Pubkey::new_unique(),
                        AccountSharedData::new(1, 0, &Pubkey::default())
                    ),
                    2 | 6 => retained.stage_delete(Pubkey::new_unique()),
                    3 => retained.freeze(&HashMap::new()),
                    _ => unreachable!(),
                })
                .join()
                .is_err(),
                "accepted lifecycle operation {operation}"
            );
        }
    }

    #[test]
    fn scratch_write_delete_and_byte_accounting() {
        // Shadowing and accounting on a REAL scratch over a real overlay:
        // last-write-wins telescoping, byte recomputation across
        // overwrites, deletes, and re-writes.
        let shared = test_overlay();
        let scratch = SpeculativeScratch::new(shared);
        let key = Pubkey::new_unique();
        scratch.stage_write(key, AccountSharedData::new(1, 10, &Pubkey::default()));
        assert_eq!(scratch.len(), 1);
        assert_eq!(scratch.bytes(), 10);
        scratch.stage_write(key, AccountSharedData::new(1, 25, &Pubkey::default()));
        assert_eq!(scratch.len(), 1);
        assert_eq!(scratch.bytes(), 25);
        scratch.stage_delete(key);
        assert_eq!(scratch.len(), 1);
        assert_eq!(scratch.bytes(), 0);
        scratch.stage_write(key, AccountSharedData::new(1, 4, &Pubkey::default()));
        assert_eq!(scratch.bytes(), 4);
    }

    #[test]
    fn scratch_concurrent_stage_and_read() {
        // The canonical path stages entry-group writes from concurrent
        // handler threads while other threads' load callbacks read through
        // the same scratch — the &self staging contract.
        let shared = test_overlay();
        let scratch = std::sync::Arc::new(SpeculativeScratch::new(shared));
        let threads = 8;
        let per_thread = 512;
        std::thread::scope(|scope| {
            for t in 0..threads {
                let scratch = &scratch;
                scope.spawn(move || {
                    for i in 0..per_thread {
                        let key = Pubkey::new_unique();
                        let value =
                            AccountSharedData::new(1, t * per_thread + i, &Pubkey::default());
                        scratch.stage_write(key, value);
                        assert!(scratch.get(&key, 9).unwrap().is_some());
                    }
                });
            }
        });
        assert_eq!(scratch.len(), threads * per_thread);
        assert!(scratch.bytes() > 0);
    }

    #[test]
    fn observer_forks_retention_supersession_and_ledger() {
        let mut forks = ObserverForks::new();
        let shared = test_overlay();
        let scalars = BankScalars {
            capitalization: 500,
            block_height: 12,
            slot: 99,
            recent_blockhashes: VecDeque::new(),
        };
        forks.note_sibling_completion(100, 99, Hash::new_unique(), scalars.clone(), shared.clone());
        forks.note_sibling_completion(100, 99, Hash::new_unique(), scalars.clone(), shared.clone());
        forks.note_sibling_completion(
            101,
            100,
            Hash::new_unique(),
            scalars.clone(),
            shared.clone(),
        );
        assert_eq!(forks.pending(), 3);
        // Idempotent re-observation of the same identity.
        let first = {
            let v = forks.banks.get(&100).unwrap();
            v[0].root
        };
        forks.note_sibling_completion(100, 99, first, scalars.clone(), shared.clone());
        assert_eq!(forks.pending(), 3);

        // Delta-union accounting: per-bank scratch bytes aggregate, and
        // supersession retires them with the bank.
        {
            let versions = forks.banks.get_mut(&100).unwrap();
            versions[0].scratch.stage_write(
                Pubkey::new_unique(),
                AccountSharedData::new(1, 100, &Pubkey::default()),
            );
            versions[1].scratch.stage_write(
                Pubkey::new_unique(),
                AccountSharedData::new(1, 23, &Pubkey::default()),
            );
        }
        let versions = forks.banks.get_mut(&101).unwrap();
        versions[0].scratch.stage_write(
            Pubkey::new_unique(),
            AccountSharedData::new(1, 5, &Pubkey::default()),
        );
        assert_eq!(forks.scratch_bytes(), 128);

        // Root advances past 100: both its versions supersede into the
        // ledger; 101 stays pending.
        forks.set_root(100);
        assert_eq!(forks.pending(), 1);
        assert_eq!(forks.supersessions(), 2);
        assert_eq!(forks.dead_len(), 2);
        assert_eq!(forks.dead[0], (100, first, DeadClass::SupersededByRoot));
        assert_eq!(forks.scratch_bytes(), 5);

        // Frozen lifecycle: the surviving 101 candidate is selectable as a
        // frontier child, freezes with its computed hash, and reports for
        // the divergence evidence hook; a dead candidate leaves the
        // registry for the ledger.
        let mut children = forks.pending_children_of(100);
        assert_eq!(children.len(), 1);
        let (c_slot, c_root) = children.pop().unwrap();
        assert_eq!((c_slot, c_root).0, 101);
        assert!(forks.pending_children_of(999).is_empty());
        assert!(forks.mark_frozen(c_slot, c_root, Hash::new_unique()));
        assert_eq!(forks.pending(), 0, "frozen banks are not pending");
        assert_eq!(forks.frozen_hashes_at(c_slot).len(), 1);
        assert!(!forks.mark_frozen(c_slot, Hash::new_unique(), Hash::new_unique()));
        let (d_slot, d_root) = {
            forks.note_sibling_completion(102, 101, Hash::new_unique(), scalars, shared);
            let v = forks.pending_children_of(101);
            (v[0].0, v[0].1)
        };
        assert!(forks.mark_dead(d_slot, d_root, DeadClass::ExecutionFailed));
        assert_eq!(forks.pending(), 0);
        assert!(
            forks
                .dead
                .iter()
                .any(|(_, _, class)| *class == DeadClass::ExecutionFailed)
        );
    }

    #[test]
    fn eviction_spares_protected_ancestries_first() {
        // Topology-aware order: with protected tips set, an older bank on
        // an UNPROTECTED branch evicts before a younger bank on the
        // protected ancestry — even when the protected one was born first
        // is NOT tested here (born ordering dominates within a class);
        // what matters: the unprotected branch drains before any protected
        // slot goes.
        let mut forks = ObserverForks::new();
        let shared = test_overlay();
        let scalars = BankScalars {
            capitalization: 1,
            block_height: 1,
            slot: 0,
            recent_blockhashes: VecDeque::new(),
        };
        // Two branches: 100→101 (protected tip 101) and 200→201 (orphan).
        forks.note_sibling_completion(100, 99, Hash::new_unique(), scalars.clone(), shared.clone());
        forks.note_sibling_completion(
            101,
            100,
            Hash::new_unique(),
            scalars.clone(),
            shared.clone(),
        );
        forks.note_sibling_completion(200, 99, Hash::new_unique(), scalars.clone(), shared.clone());
        forks.note_sibling_completion(
            201,
            200,
            Hash::new_unique(),
            scalars.clone(),
            shared.clone(),
        );
        forks.set_protected_tips(vec![101]);
        let protected = forks.protected_slots();
        assert!(protected.contains(&100) && protected.contains(&101));
        assert!(!protected.contains(&200) && !protected.contains(&201));

        // Evict one bank: the orphan branch's oldest (200) goes first.
        forks.evict_one_for_test();
        assert!(
            forks.dead.iter().any(|(slot, _, _)| *slot == 200),
            "unprotected branch evicted first: {:?}",
            forks.dead
        );
        // The protected ancestry survives both evictions.
        forks.evict_one_for_test();
        assert!(forks.banks.contains_key(&100) || forks.banks.contains_key(&101));
    }

    #[test]
    fn observer_forks_eviction_is_bounded_and_counted() {
        let mut forks = ObserverForks::new();
        let shared = test_overlay();
        let scalars = BankScalars {
            capitalization: 1,
            block_height: 1,
            slot: 0,
            recent_blockhashes: VecDeque::new(),
        };
        for slot in 0..=(MAX_OBSERVER_BANKS as Slot) {
            forks.note_sibling_completion(
                slot + 1,
                slot,
                Hash::new_unique(),
                scalars.clone(),
                shared.clone(),
            );
        }
        assert!(forks.pending() <= MAX_OBSERVER_BANKS);
        assert!(forks.evictions() >= 1);
        assert!(forks.dead_len() <= MAX_OBSERVER_BANKS);
        assert!(
            forks
                .dead
                .iter()
                .any(|(_, _, class)| *class == DeadClass::Evicted)
        );
    }

    fn test_overlay() -> Arc<OverlayStore> {
        use bm_store::AccountsStore;
        static SWEPT: std::sync::Once = std::sync::Once::new();
        SWEPT.call_once(|| crate::sweep_stale_test_dirs("bm-observer-test-"));
        // Unique per call: parallel tests can observe the same nanosecond
        // clock, so a monotonic counter avoids two tests flocking one dir.
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "bm-observer-test-{}-{}-{seq}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base, 0);
        std::mem::forget(worker); // keep the flush worker alive for the test
        Arc::new(overlay)
    }

    #[test]
    fn observer_scratch_over_overlay() {
        // A scratch over a REAL overlay: read-through below the scratch,
        // private shadow above it, and — the isolation contract — the
        // shared overlay never observes the scratch's writes (no hot entry,
        // no durable write).
        let shared = test_overlay();
        let key = Pubkey::new_unique();
        let scratch = SpeculativeScratch::new(shared.clone());
        // Below the scratch: absent in both.
        assert!(scratch.get(&key, 7).unwrap().is_none());
        // Private write shadows.
        scratch.stage_write(key, AccountSharedData::new(42, 8, &Pubkey::default()));
        let got = scratch
            .get(&key, 7)
            .unwrap()
            .expect("scratch write visible");
        assert_eq!(got.account.lamports(), 42);
        assert_eq!(got.slot, 7, "scratch writes carry the bank's slot");
        assert_eq!(scratch.bytes(), 8);
        // The shared overlay is untouched: no hot entry, no durable write.
        assert!(shared.get(&key).unwrap().is_none());
        // Private delete shadows back to absent.
        scratch.stage_delete(key);
        assert!(scratch.get(&key, 7).unwrap().is_none());
        assert!(shared.get(&key).unwrap().is_none());
        // take_writes yields the full net delta — writes AND deletes: a
        // promote that dropped deletes would resurrect removed accounts.
        scratch.stage_write(key, AccountSharedData::new(7, 3, &Pubkey::default()));
        let other = Pubkey::new_unique();
        scratch.stage_delete(other);
        scratch.freeze(&HashMap::from([
            (key, AccountSharedData::new(7, 3, &Pubkey::default())),
            (other, AccountSharedData::default()),
        ]));
        let writes = scratch.take_writes();
        assert_eq!(writes.len(), 2);
        assert!(writes.iter().any(|(k, delta)| *k == key
            && matches!(delta, ScratchDelta::Write(acct) if acct.lamports() == 7)));
        assert!(
            writes
                .iter()
                .any(|(k, delta)| *k == other && matches!(delta, ScratchDelta::Delete))
        );
    }
}
