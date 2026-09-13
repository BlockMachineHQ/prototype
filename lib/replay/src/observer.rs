//! Serial retained-bank execution with immutable, sender-free account ancestry
//! and exact historical cache/context inputs. Canonical advancement need not
//! retire execution state. No speculative delta is promoted by this registry.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use solana_account::ReadableAccount;

use bm_store::Result as StoreResult;

use crate::overlay::{
    OverlayAccount, OverlayAccountLocation, OverlayError, OverlayStore, PinnedOverlayReader,
    RetainedCharge, RetainedOwner, retained_account_bytes,
};

/// Immutable, sender-free account ancestry. Each delta owns its budget leases;
/// holding a descendant (or an external reader) keeps every ancestor charged.
pub struct FrozenAccountView {
    pub(crate) slot: Slot,
    pub(crate) depth: usize,
    pub(crate) anchor: PinnedOverlayReader,
    parent: Option<Arc<FrozenAccountView>>,
    delta: Arc<FrozenAccountDelta>,
    _charge: RetainedCharge,
}

struct FrozenAccountDelta {
    writes: HashMap<Pubkey, ScratchDelta>,
    _charges: Vec<RetainedCharge>,
}

/// Live-instance diagnostics: frozen views vs scratch stages.
pub(crate) mod live {
    use std::sync::atomic::{AtomicI64, Ordering};
    pub static FROZEN_VIEWS: AtomicI64 = AtomicI64::new(0);
    pub static SCRATCHES: AtomicI64 = AtomicI64::new(0);
    pub fn frozen_views() -> i64 {
        FROZEN_VIEWS.load(Ordering::Relaxed)
    }
    pub fn scratches() -> i64 {
        SCRATCHES.load(Ordering::Relaxed)
    }
}

impl Drop for FrozenAccountView {
    fn drop(&mut self) {
        live::FROZEN_VIEWS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl FrozenAccountView {
    fn has_private_account(&self, pubkey: &Pubkey) -> bool {
        let mut view = self;
        loop {
            if view.delta.writes.contains_key(pubkey) {
                return true;
            }
            match &view.parent {
                Some(parent) => view = parent,
                None => return view.anchor.has_preimage(pubkey),
            }
        }
    }
    pub(crate) fn parent_view(&self) -> Option<&Arc<Self>> {
        self.parent.as_ref()
    }

    pub(crate) fn root_delta(&self) -> &HashMap<Pubkey, ScratchDelta> {
        &self.delta.writes
    }

    /// Rebuild only ancestry metadata after the caller authenticates the exact
    /// replacement parent bank. Historical readers retain their original chain;
    /// both chains share the immutable delta and its existing budget leases.
    pub(crate) fn rebase(&self, parent: Arc<Self>) -> Result<Arc<Self>, OverlayError> {
        assert_eq!(
            self.parent.as_ref().map(|old| old.slot),
            Some(parent.slot),
            "rebase must preserve the immediate parent slot"
        );
        assert!(parent.slot < self.slot);
        let charge = parent
            .anchor
            .reserve_retained_as(RetainedOwner::FrozenView, (size_of::<Self>() + 128) as u64)?;
        live::FROZEN_VIEWS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Arc::new(Self {
            slot: self.slot,
            depth: parent.depth + 1,
            anchor: parent.anchor.clone(),
            parent: Some(parent),
            delta: self.delta.clone(),
            _charge: charge,
        }))
    }

    pub(crate) fn anchor(
        slot: Slot,
        anchor: PinnedOverlayReader,
    ) -> Result<Arc<Self>, OverlayError> {
        let charge = anchor
            .reserve_retained_as(RetainedOwner::AnchorMeta, (size_of::<Self>() + 128) as u64)?;
        live::FROZEN_VIEWS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Arc::new(Self {
            slot,
            depth: 0,
            anchor,
            parent: None,
            delta: Arc::new(FrozenAccountDelta {
                writes: HashMap::new(),
                _charges: Vec::new(),
            }),
            _charge: charge,
        }))
    }

    pub fn get(&self, pubkey: &Pubkey) -> StoreResult<Option<OverlayAccount>> {
        self.get_with_location(pubkey).map(|(account, _)| account)
    }

    pub(crate) fn get_with_location(
        &self,
        pubkey: &Pubkey,
    ) -> StoreResult<(Option<OverlayAccount>, OverlayAccountLocation)> {
        let mut view = self;
        loop {
            match view.delta.writes.get(pubkey) {
                Some(ScratchDelta::Write(account)) => {
                    view.anchor.record_scratch_hit();
                    return Ok((
                        Some(OverlayAccount {
                            account: account.clone(),
                            slot: view.slot,
                        }),
                        OverlayAccountLocation::Scratch,
                    ));
                }
                Some(ScratchDelta::Delete) => {
                    view.anchor.record_scratch_hit();
                    return Ok((None, OverlayAccountLocation::Scratch));
                }
                None => match &view.parent {
                    Some(parent) => view = parent,
                    None => return view.anchor.get_with_location(pubkey),
                },
            }
        }
    }
}

/// Retained observer-bank count cap; separate from depth and shared byte limits.
pub const MAX_OBSERVER_BANKS: usize = 8_192;

/// Legacy default alias used by tests, not an independently enforced delta-union
/// cap. Runtime reservations use the shared retained budget and its live limit,
/// including all owner classes (accounts, preimages, branch/status/commitment
/// metadata, program-cache ownership and other charged allocations).
pub const MAX_DELTA_UNION_BYTES: u64 = crate::overlay::MAX_RETAINED_BYTES;

/// Maximum actual retained account-parent links, checked before execution.
/// Operator-accepted 2026-09-02 design default, written when depth bounded
/// only optional speculative branches; post-cutover the retained chain is the
/// chain, so catch-up spans (frontier minus applied root) are bounded by this
/// limit structurally.
pub const MAX_BRANCH_DEPTH: usize = 512;

/// Effective branch-depth limit (diagnosis/ops surface, same pattern as
/// [`crate::overlay::max_retained_bytes`]): defaults to
/// [`MAX_BRANCH_DEPTH`]; `BM_MAX_BRANCH_DEPTH` (parsed once, usize, floored
/// at the default) overrides it. Runtime comparisons must use this live
/// value, not the const.
pub fn max_branch_depth_limit() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BM_MAX_BRANCH_DEPTH")
            .ok()
            .and_then(|raw| raw.parse::<usize>().ok())
            .filter(|depth| *depth >= MAX_BRANCH_DEPTH)
            .unwrap_or(MAX_BRANCH_DEPTH)
    })
}

/// Diagnostic scalar projection, not an executable parent snapshot.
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

/// Private slot writes with read-your-writes and terminal deletes. Canonical
/// scratch falls through to the live overlay; retained execution falls through
/// its exact frozen parent and pinned anchor. Private values never seed W2.
/// Live root application hands frozen writes to `commit_observer_bank`.
/// `ReplayDriver::promote_scratch` is the compatibility/test canonical path.
///
/// Thread-safe: the canonical replay path stages entry-group writes from
/// concurrent handler threads while other threads' load callbacks read
/// through the same scratch (`&self` staging under an internal lock; the
/// critical section is one map op). Shared as `Arc` between the active
/// bank, the SVM load callback, and the ALT address loader.
pub struct SpeculativeScratch {
    shared: Arc<OverlayStore>,
    parent: Option<Arc<FrozenAccountView>>,
    state: std::sync::Mutex<ScratchState>,
    id: u64,
    speculative: bool,
    birth_slot: Slot,
}

impl Drop for SpeculativeScratch {
    fn drop(&mut self) {
        live::SCRATCHES.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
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
    charges: HashMap<Pubkey, RetainedCharge>,
}

/// One entry of the scratch's net delta: a final write, or a delete of an
/// account the shared overlay holds. The promote path must apply BOTH — a
/// delete that vanishes on promote would resurrect a removed account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScratchDelta {
    Write(AccountSharedData),
    Delete,
}

/// Payload-only scratch diagnostic. Retention leases also charge metadata and
/// deletes; this number is not the shared-budget accounting surface.
fn entry_bytes_of(entry: Option<&ScratchDelta>) -> u64 {
    match entry {
        Some(ScratchDelta::Write(account)) => u64::try_from(account.data().len()).unwrap_or(0),
        Some(ScratchDelta::Delete) | None => 0,
    }
}

impl SpeculativeScratch {
    #[cfg(test)]
    pub fn new(shared: Arc<OverlayStore>) -> Self {
        Self::for_bank(shared, Slot::MAX, true)
    }

    /// The scratch for `slot` (canonical replay) — tagged so staging-site
    /// asserts can catch a foreign-scratch write.
    #[cfg(test)]
    pub fn for_slot(shared: Arc<OverlayStore>, slot: Slot) -> Self {
        Self::for_bank(shared, slot, false)
    }

    pub(crate) fn for_bank(shared: Arc<OverlayStore>, slot: Slot, speculative: bool) -> Self {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        live::SCRATCHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            shared,
            parent: None,
            state: std::sync::Mutex::new(ScratchState {
                writes: HashMap::new(),
                bytes: 0,
                phase: ScratchPhase::Open,
                charges: HashMap::new(),
            }),
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            speculative,
            birth_slot: slot,
        }
    }

    pub(crate) fn with_parent(mut self, parent: Arc<FrozenAccountView>) -> Self {
        assert!(
            self.speculative,
            "canonical scratch cannot borrow a speculative parent"
        );
        assert!(
            self.birth_slot > parent.slot,
            "non-increasing account ancestry"
        );
        assert!(
            parent.depth < max_branch_depth_limit(),
            "retained branch depth exceeded"
        );
        self.parent = Some(parent);
        self
    }

    /// Move, never clone, the executed frozen delta into its retained view.
    pub(crate) fn take_frozen_view(&self) -> Result<Arc<FrozenAccountView>, OverlayError> {
        let parent = self
            .parent
            .as_ref()
            .expect("retained scratch has no exact parent");
        let mut state = self.state.lock().unwrap();
        assert_eq!(
            state.phase,
            ScratchPhase::Frozen,
            "retain requires frozen scratch"
        );
        let charge = parent.anchor.reserve_retained_as(
            RetainedOwner::FrozenView,
            (size_of::<FrozenAccountView>() + 128) as u64,
        )?;
        let charges = std::mem::take(&mut state.charges).into_values().collect();
        let writes = std::mem::take(&mut state.writes);
        state.phase = ScratchPhase::Taken;
        state.bytes = 0;
        live::FROZEN_VIEWS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Arc::new(FrozenAccountView {
            slot: self.birth_slot,
            depth: parent.depth + 1,
            anchor: parent.anchor.clone(),
            parent: Some(parent.clone()),
            delta: Arc::new(FrozenAccountDelta {
                writes,
                _charges: charges,
            }),
            _charge: charge,
        }))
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
    /// the exact frozen parent and pinned anchor when retained, otherwise the
    /// shared overlay's committed view.
    pub fn get(&self, pubkey: &Pubkey, bank_slot: Slot) -> StoreResult<Option<OverlayAccount>> {
        self.get_with_location(pubkey, bank_slot)
            .map(|(account, _)| account)
    }

    /// Presence includes deletes: private absence must not trigger base work.
    /// This hint never loads/selects a value or holds a lock during later I/O.
    pub(crate) fn has_private_account(&self, pubkey: &Pubkey) -> bool {
        if self.state.lock().unwrap().writes.contains_key(pubkey) {
            return true;
        }
        self.parent
            .as_ref()
            .is_some_and(|parent| parent.has_private_account(pubkey))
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
            Some(ScratchDelta::Write(account)) => {
                self.shared.record_scratch_hit();
                Ok((
                    Some(OverlayAccount {
                        account: account.clone(),
                        slot: bank_slot,
                    }),
                    OverlayAccountLocation::Scratch,
                ))
            }
            Some(ScratchDelta::Delete) => {
                self.shared.record_scratch_hit();
                Ok((None, OverlayAccountLocation::Scratch))
            }
            None => {
                drop(state);
                match &self.parent {
                    Some(parent) => parent.get_with_location(pubkey),
                    None => self.shared.get_with_location(pubkey),
                }
            }
        }
    }

    /// Stage a private write (last-write-wins per pubkey, mirroring the
    /// overlay's per-slot net write-set semantics).
    pub(crate) fn try_stage_write(
        &self,
        pubkey: Pubkey,
        account: AccountSharedData,
    ) -> Result<(), OverlayError> {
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
        if let Some(parent) = &self.parent {
            // Capacity is a recoverable speculative refusal. Return while the
            // mutex is healthy; the scoped driver discards all partial writes.
            let bytes = retained_account_bytes((lamports != 0).then_some(&account));
            let charge = parent
                .anchor
                .reserve_retained_as(RetainedOwner::ScratchWrite, bytes)?;
            state.charges.insert(pubkey, charge);
        }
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
        Ok(())
    }

    // Existing lifecycle, callback and ALT tests intentionally assert on faults.
    #[cfg(test)]
    pub fn stage_write(&self, pubkey: Pubkey, account: AccountSharedData) {
        self.try_stage_write(pubkey, account).unwrap();
    }

    #[cfg(test)]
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
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_ne!(
            state.phase,
            ScratchPhase::Taken,
            "discard of taken scratch {}",
            self.id
        );
        tracing::info!(scratch_id = self.id, slot = self.birth_slot, speculative = self.speculative, writes = state.writes.len(), phase = ?state.phase, "scratch discarded without promotion");
        state.phase = ScratchPhase::Taken;
        state.writes.clear();
        state.charges.clear();
        state.bytes = 0;
    }

    /// Net private delta for canonical promotion. Retained candidates use
    /// `take_frozen_view` instead and are never promoted. Carries deletes:
    /// a promote that dropped them would resurrect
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

    /// Live private payload-byte diagnostic, not retention-budget usage.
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
    /// A verified duplicate winner replaced this version. This is not pressure
    /// eviction or an SVM failure, and the losing version must not be retried.
    DuplicateRejected,
    /// Candidate protocol validation failed. Infrastructure/invariant faults
    /// and panics are supervised fatal exits, not this dead-bank class.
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

/// A pending candidate has no guessed parent state or placeholder scratch.
/// Frozen status can only be installed with the actual retained execution.
pub struct ObserverBank {
    pub slot: Slot,
    pub parent: Slot,
    /// Version identity: the completion's merkle root (the primary's set-0
    /// root or a sibling version's divergence tag — the same identity
    /// `ShredWindow::take_slot_version` takes by).
    pub root: Hash,
    metadata: Option<bm_shred::CompletedSlotVersion>,
    execution: Option<Arc<crate::driver::RetainedExecution>>,
    status: BankStatus,
    born: Instant,
    _charge: RetainedCharge,
}

impl ObserverBank {
    pub fn new(
        slot: Slot,
        parent: Slot,
        root: Hash,
        shared: &OverlayStore,
    ) -> Result<Self, OverlayError> {
        let charge = shared.reserve_retained_as(
            RetainedOwner::Registry,
            (4 * size_of::<Self>() + 128) as u64,
        )?;
        Ok(Self {
            slot,
            parent,
            root,
            metadata: None,
            execution: None,
            status: BankStatus::Pending,
            born: Instant::now(),
            _charge: charge,
        })
    }

    pub fn status(&self) -> BankStatus {
        self.status
    }

    pub fn age(&self) -> std::time::Duration {
        self.born.elapsed()
    }
}

/// Bounded evidence plus retry eligibility, without retaining account payloads.
#[derive(Debug)]
struct RetiredCandidate {
    class: DeadClass,
    metadata: Option<bm_shred::CompletedSlotVersion>,
    // An evicted frozen bank need not execute again unless a child needs it.
    retry: bool,
}

/// Pending/frozen banks and a separately bounded retirement ledger. Range
/// cursors survive Wait visits; cached metadata is not payload-survival evidence.
pub struct ObserverForks {
    banks: BTreeMap<Slot, Vec<ObserverBank>>,
    pub(crate) canonical: Option<Arc<crate::driver::RetainedExecution>>,
    ledger_charge: Option<RetainedCharge>,
    /// Dead-bank evidence ledger (slot, root, class) — retained past the
    /// banks themselves, bounded by the same cap.
    dead: BTreeMap<(Slot, Hash), RetiredCandidate>,
    discovery_cursor: Option<(Slot, Option<Hash>)>,
    selection_cursor: Option<(Slot, Hash)>,
    #[cfg(test)]
    pub(crate) last_visit_peeks: usize,
    evicted: u64,
    superseded: u64,
    last_metrics: Option<Instant>,
    /// Tip slots whose ancestries are protected. Capacity refusal is preferable
    /// to discarding these; only nonprotected work is an eviction victim.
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
            banks: BTreeMap::new(),
            canonical: None,
            ledger_charge: None,
            dead: BTreeMap::new(),
            discovery_cursor: None,
            selection_cursor: None,
            #[cfg(test)]
            last_visit_peeks: 0,
            evicted: 0,
            superseded: 0,
            last_metrics: None,
            protected_tips: Vec::new(),
        }
    }

    /// Record a completed version as a pending replay
    /// candidate. Re-observations of the same (slot, root) identity are
    /// idempotent.
    pub fn note_completion(
        &mut self,
        slot: Slot,
        parent: Slot,
        root: Hash,
        shared: &OverlayStore,
    ) -> Result<(), OverlayError> {
        self.admit_candidate(slot, parent, root, None, shared)
            .map(|_| ())
    }

    pub(crate) fn admit_validated(
        &mut self,
        metadata: bm_shred::CompletedSlotVersion,
        shared: &OverlayStore,
    ) -> Result<bool, OverlayError> {
        self.admit_candidate(
            metadata.slot,
            metadata.parent_slot,
            metadata.version_tag,
            Some(metadata),
            shared,
        )
    }

    fn admit_candidate(
        &mut self,
        slot: Slot,
        parent: Slot,
        root: Hash,
        metadata: Option<bm_shred::CompletedSlotVersion>,
        shared: &OverlayStore,
    ) -> Result<bool, OverlayError> {
        if self.ledger_charge.is_none() {
            self.ledger_charge = Some(shared.reserve_retained_as(
                RetainedOwner::Registry,
                (4 * MAX_OBSERVER_BANKS * size_of::<((Slot, Hash), RetiredCandidate)>()
                    + size_of::<Self>()) as u64,
            )?);
        }
        if self
            .dead
            .get(&(slot, root))
            .is_some_and(|retired| !retired.retry)
        {
            return Ok(false);
        }
        if let Some(bank) = self
            .banks
            .get_mut(&slot)
            .and_then(|versions| versions.iter_mut().find(|bank| bank.root == root))
        {
            assert_eq!(
                bank.parent, parent,
                "one retained version reported two parents"
            );
            if let Some(metadata) = metadata {
                self.cache_metadata(metadata);
            }
            return Ok(true);
        }
        let mut bank = ObserverBank::new(slot, parent, root, shared)?;
        bank.metadata = metadata;
        self.dead.remove(&(slot, root));
        let versions = self.banks.entry(slot).or_default();
        versions.push(bank);
        versions.sort_unstable_by_key(|bank| bank.root);
        self.enforce_retention();
        if self.bank_count() > MAX_OBSERVER_BANKS {
            // Refuse the new admission if every existing bank is protected.
            self.mark_dead(slot, root, DeadClass::Evicted);
        }
        Ok(self
            .banks
            .get(&slot)
            .is_some_and(|versions| versions.iter().any(|bank| bank.root == root)))
    }

    /// Canonical commit advanced: retire execution state, and supersede
    /// candidates at/below the frontier. This is not cluster-root adjudication.
    pub fn set_root(&mut self, root: Slot) {
        // A new canonical anchor invalidates cache deltas even for banks above
        // this slot. Externally-held account views keep their own pins/leases.
        self.retire_execution_states();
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
                    self.record_retired(bank, DeadClass::SupersededByRoot);
                }
            }
        }
        while self.dead.len() > MAX_OBSERVER_BANKS {
            self.dead.pop_first();
        }
    }

    pub(crate) fn retire_execution_states(&mut self) {
        self.canonical = None;
        self.discovery_cursor = None;
        self.selection_cursor = None;
        for bank in self.banks.values_mut().flatten() {
            bank.execution = None;
            bank.status = BankStatus::Pending;
        }
    }

    /// Test-support fixture: register the live canonical anchor into the
    /// registry. Production registers frozen banks through the retained
    /// execution path (`mark_frozen` via the feed) and roots through the
    /// observer writer; nothing advances a canonical anchor anymore.
    #[cfg(test)]
    pub(crate) fn set_canonical(&mut self, bank: Arc<crate::driver::RetainedExecution>) {
        self.canonical = Some(bank);
        self.enforce_retention();
        if self.bank_count() > MAX_OBSERVER_BANKS {
            self.canonical = None;
        }
    }

    /// Test-support fixture: advance the canonical anchor while exercising the
    /// registry's dedupe/conflict fences. Production never advances a
    /// canonical anchor; the writer adopts selected roots instead.
    #[cfg(test)]
    pub(crate) fn advance_canonical(
        &mut self,
        bank: Arc<crate::driver::RetainedExecution>,
        shared: &OverlayStore,
    ) -> Result<(), OverlayError> {
        if let Some(prior) = &self.canonical
            && prior.metadata == bank.metadata
        {
            assert_eq!(prior.hash, bank.hash, "canonical bank hash changed");
        }
        if let Some(prior) = self.canonical.clone()
            && prior.metadata != bank.metadata
        {
            let existing = self.banks.get(&prior.metadata.slot).and_then(|banks| {
                banks
                    .iter()
                    .find(|candidate| candidate.root == prior.metadata.version_tag)
            });
            if let Some(existing) = existing {
                if existing.status == BankStatus::Pending {
                    // A late completion may have no surviving payload to peek.
                    // The canonical freeze supplies validated metadata; this
                    // path checks its parent and any existing metadata first.
                    self.mark_frozen(prior);
                } else {
                    assert_eq!(
                        existing.parent, prior.metadata.parent_slot,
                        "retained parent changed"
                    );
                    assert_eq!(
                        existing.metadata,
                        Some(prior.metadata),
                        "canonical identity conflicts with retained metadata"
                    );
                    assert_eq!(
                        existing.status,
                        BankStatus::Frozen(prior.hash),
                        "canonical hash conflicts with retained bank"
                    );
                }
            } else if self.admit_validated(prior.metadata, shared)? {
                self.mark_frozen(prior);
            }
        }
        // A previously speculated version can become canonical. Keep exactly
        // one registry entry, or exact_parent would report a false ambiguity.
        if let Some(versions) = self.banks.get_mut(&bank.metadata.slot)
            && let Some(index) = versions
                .iter()
                .position(|candidate| candidate.root == bank.metadata.version_tag)
        {
            let candidate = &versions[index];
            assert_eq!(
                candidate.parent, bank.metadata.parent_slot,
                "canonical parent conflicts with retained candidate"
            );
            if let Some(metadata) = candidate.metadata {
                assert_eq!(metadata, bank.metadata, "canonical metadata changed");
            }
            assert!(
                candidate.status == BankStatus::Pending
                    || candidate.status == BankStatus::Frozen(bank.hash),
                "canonical bank conflicts with retained execution"
            );
            versions.remove(index);
            if versions.is_empty() {
                self.banks.remove(&bank.metadata.slot);
            }
        }
        self.set_canonical(bank);
        Ok(())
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
    #[cfg(test)]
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
    /// Retains the already-charged frozen execution and re-enforces the bank
    /// count cap. Byte reservations are enforced by the shared retained budget
    /// at allocation, not by an independent delta-union check here.
    pub(crate) fn mark_frozen(&mut self, execution: Arc<crate::driver::RetainedExecution>) -> bool {
        let slot = execution.metadata.slot;
        let root = execution.metadata.version_tag;
        let Some(bank) = self
            .banks
            .get_mut(&slot)
            .and_then(|versions| versions.iter_mut().find(|b| b.root == root))
        else {
            return false;
        };
        assert_eq!(
            bank.status,
            BankStatus::Pending,
            "duplicate retained freeze"
        );
        assert_eq!(
            bank.parent, execution.metadata.parent_slot,
            "retained parent changed"
        );
        if let Some(metadata) = bank.metadata {
            assert_eq!(
                metadata, execution.metadata,
                "validated candidate identity changed"
            );
        }
        bank.metadata = Some(execution.metadata);
        bank.status = BankStatus::Frozen(execution.hash);
        bank.execution = Some(execution);
        self.enforce_retention();
        true
    }

    pub(crate) fn refresh_rebased_execution(
        &mut self,
        key: crate::frozen_banks::BankKey,
        execution: Option<&Arc<crate::driver::RetainedExecution>>,
    ) {
        if let Some(banks) = self.banks.get_mut(&key.0) {
            for bank in banks {
                if bank.status == BankStatus::Frozen(key.1) {
                    if let Some(execution) = execution {
                        assert_eq!(bank.metadata, Some(execution.metadata));
                        assert_eq!((execution.id.slot, execution.hash), key);
                    }
                    bank.execution = execution.cloned();
                }
            }
        }
        if self
            .canonical
            .as_ref()
            .is_some_and(|old| (old.id.slot, old.hash) == key)
        {
            self.canonical = execution.cloned();
        }
    }

    /// Bounded round-robin over live and retryable evicted metadata. Each record,
    /// including a frozen/dead one, spends one scan step. No account/payload clone.
    pub(crate) fn next_pending(
        &mut self,
        remaining: &mut usize,
    ) -> Option<(Slot, Hash, Option<bm_shred::CompletedSlotVersion>)> {
        while *remaining > 0 {
            let live = self
                .banks
                .range((
                    self.selection_cursor
                        .map_or(Unbounded, |(slot, _)| Included(slot)),
                    Unbounded,
                ))
                .flat_map(|(_, banks)| banks.iter())
                .find(|bank| {
                    self.selection_cursor
                        .is_none_or(|key| (bank.slot, bank.root) > key)
                })
                .map(|bank| {
                    (
                        (bank.slot, bank.root),
                        bank.metadata,
                        bank.status == BankStatus::Pending,
                    )
                });
            let retired = self
                .dead
                .range((self.selection_cursor.map_or(Unbounded, Excluded), Unbounded))
                .next()
                .map(|(&key, entry)| (key, entry.metadata, entry.retry));
            let next = match (live, retired) {
                (Some(a), Some(b)) => Some(if a.0 < b.0 { a } else { b }),
                (a, b) => a.or(b),
            };
            let Some((key, metadata, pending)) = next else {
                self.selection_cursor = None;
                return None;
            };
            *remaining -= 1;
            self.selection_cursor = Some(key);
            if pending {
                return Some((key.0, key.1, metadata));
            }
        }
        None
    }

    pub(crate) fn known_candidate(&self, slot: Slot, tag: Hash) -> bool {
        self.banks
            .get(&slot)
            .is_some_and(|banks| banks.iter().any(|bank| bank.root == tag))
            || self.dead.contains_key(&(slot, tag))
    }

    /// Range cursor over the feed's potentially very large slot map. Slot-only
    /// parents are deliberately ignored; each version supplies its own identity.
    pub(crate) fn next_discovery(
        &mut self,
        slots: &BTreeMap<Slot, Slot>,
        frontier: Slot,
        remaining: &mut usize,
        mut versions: impl FnMut(Slot) -> Vec<Hash>,
    ) -> Option<(Slot, Hash)> {
        while *remaining > 0 {
            let lower = match self.discovery_cursor {
                Some((slot, Some(_))) if slot > frontier => Included(slot),
                Some((slot, None)) if slot > frontier => Excluded(slot),
                _ => Excluded(frontier),
            };
            let Some((&slot, _)) = slots.range((lower, Unbounded)).next() else {
                self.discovery_cursor = None;
                return None;
            };
            *remaining -= 1;
            let mut tags = versions(slot);
            tags.sort_unstable();
            let after = self
                .discovery_cursor
                .filter(|(prior, _)| *prior == slot)
                .and_then(|(_, tag)| tag);
            if let Some(tag) = tags
                .into_iter()
                .find(|tag| after.is_none_or(|after| *tag > after))
            {
                self.discovery_cursor = Some((slot, Some(tag)));
                return Some((slot, tag));
            }
            self.discovery_cursor = Some((slot, None));
        }
        None
    }

    pub(crate) fn cache_metadata(&mut self, metadata: bm_shred::CompletedSlotVersion) {
        let target = if let Some(bank) = self.banks.get_mut(&metadata.slot).and_then(|banks| {
            banks
                .iter_mut()
                .find(|bank| bank.root == metadata.version_tag)
        }) {
            assert_eq!(
                bank.parent, metadata.parent_slot,
                "one version reported two parents"
            );
            &mut bank.metadata
        } else {
            &mut self
                .dead
                .get_mut(&(metadata.slot, metadata.version_tag))
                .expect("candidate metadata without admission")
                .metadata
        };
        if let Some(prior) = target {
            assert_eq!(*prior, metadata, "validated candidate identity changed");
        }
        *target = Some(metadata);
    }

    pub(crate) fn retry_evicted_parent(&mut self, child: &bm_shred::CompletedSlotVersion) {
        for entry in self.dead.values_mut() {
            if entry.class == DeadClass::Evicted
                && entry.metadata.is_some_and(|metadata| {
                    metadata.slot == child.parent_slot && metadata.block_id == child.parent_block_id
                })
            {
                entry.retry = true;
            }
        }
    }

    /// Test-support fixture: resolve a retained parent by protocol block
    /// identity. Production resolves parents through the frozen-banks
    /// registry handles feeding `with_retained_parent`.
    #[cfg(test)]
    pub(crate) fn exact_parent(
        &self,
        metadata: &bm_shred::CompletedSlotVersion,
    ) -> Result<Option<Arc<crate::driver::RetainedExecution>>, &'static str> {
        let mut matches = self
            .canonical
            .iter()
            .chain(
                self.banks
                    .get(&metadata.parent_slot)
                    .into_iter()
                    .flatten()
                    .filter_map(|bank| bank.execution.as_ref()),
            )
            .filter(|bank| {
                bank.metadata.slot == metadata.parent_slot
                    && bank.metadata.block_id == metadata.parent_block_id
            });
        let parent = matches.next().cloned();
        if matches.next().is_some() {
            return Err("ambiguous retained parent block identity");
        }
        Ok(parent)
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
        let bank = versions.remove(position);
        if versions.is_empty() {
            self.banks.remove(&slot);
        }
        self.record_retired(bank, class);
        true
    }

    fn record_retired(&mut self, bank: ObserverBank, class: DeadClass) {
        self.dead.insert(
            (bank.slot, bank.root),
            RetiredCandidate {
                class,
                metadata: bank.metadata,
                retry: class == DeadClass::Evicted && bank.status == BankStatus::Pending,
            },
        );
        if class == DeadClass::Evicted {
            self.evicted += 1;
        }
        if self.dead.len() > MAX_OBSERVER_BANKS {
            self.dead.pop_first();
        }
    }

    /// Frozen speculative hashes at `slot`: `(version root, computed bank
    /// hash)` pairs — the divergence-evidence surface compared against the
    /// canonical computed hash (and, via the oracle, the cluster's).
    #[cfg(test)]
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

    /// Evict exactly one bank by the retention order (test hook).
    #[cfg(test)]
    fn evict_one_for_test(&mut self) {
        self.evict_one(false);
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
        let mut pending = self.protected_tips.clone();
        // Keep parents of deferred work until that work gets a scheduling turn.
        pending.extend(
            self.banks
                .values()
                .flatten()
                .filter(|bank| bank.status == BankStatus::Pending)
                .filter_map(|bank| bank.metadata.map(|metadata| metadata.parent_slot)),
        );
        pending.extend(
            self.dead
                .values()
                .filter(|bank| bank.retry)
                .filter_map(|bank| bank.metadata.map(|metadata| metadata.parent_slot)),
        );
        while let Some(slot) = pending.pop() {
            if !protected.insert(slot) {
                continue;
            }
            if let Some(versions) = self.banks.get(&slot) {
                pending.extend(
                    versions
                        .iter()
                        .filter_map(|bank| (bank.parent < slot).then_some(bank.parent)),
                );
            }
        }
        protected
    }

    /// Maximum actual immutable account-parent depth, enforced before execution.
    pub fn max_branch_depth(&self) -> usize {
        self.banks
            .values()
            .flatten()
            .filter_map(|bank| bank.execution.as_ref())
            .map(|bank| bank.accounts.depth)
            .max()
            .unwrap_or(0)
    }

    /// Emit the observer-retention metrics at the feed's log cadence. The
    /// registry has no per-event emission point (inserts and supersessions
    /// are cheap and frequent), so gauges are sampled here; the counters
    /// are cumulative absolutes, so a skipped interval loses nothing.
    pub fn emit_metrics(&mut self, retained_bytes: u64) {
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
        ::metrics::gauge!(crate::metrics::OBSERVER_SCRATCH_BYTES).set(retained_bytes as f64);
        ::metrics::gauge!(crate::metrics::OBSERVER_BANK_COUNT).set(self.bank_count() as f64);
        ::metrics::gauge!(crate::metrics::OBSERVER_LIVE_VIEWS).set(live::frozen_views() as f64);
        ::metrics::gauge!(crate::metrics::OBSERVER_LIVE_SCRATCHES).set(live::scratches() as f64);
        ::metrics::gauge!(crate::metrics::OBSERVER_MAX_BRANCH_DEPTH)
            .set(self.max_branch_depth() as f64);
    }

    pub(crate) fn bank_count(&self) -> usize {
        self.banks.values().map(Vec::len).sum::<usize>() + usize::from(self.canonical.is_some())
    }

    /// One bounded pressure action per Wait. Only nonprotected frozen leaves
    /// with no external execution/account owners can release payload here.
    pub(crate) fn evict_for_capacity(&mut self) -> bool {
        self.evict_one(true)
    }

    fn evict_one(&mut self, pressure: bool) -> bool {
        let protected = self.protected_slots();
        let victim = self
            .banks
            .values()
            .flatten()
            .filter(|bank| {
                !protected.contains(&bank.slot)
                    && (!pressure
                        || bank.execution.as_ref().is_some_and(|execution| {
                            Arc::strong_count(execution) == 1
                                && Arc::strong_count(&execution.accounts) == 1
                        }))
            })
            .min_by_key(|bank| (bank.born, bank.slot, bank.root))
            .map(|bank| (bank.slot, bank.root));
        victim.is_some_and(|(slot, root)| self.mark_dead(slot, root, DeadClass::Evicted))
    }

    /// Evict the oldest unprotected work on count pressure.
    /// Evicted identities remain known, rather than repeatedly restarting replay
    /// at the first key during nondestructive discovery.
    fn enforce_retention(&mut self) {
        while self.bank_count() > MAX_OBSERVER_BANKS {
            if !self.evict_one(false) {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_read_stats_count_active_and_frozen_hits_once() {
        let shared = test_overlay();
        let key = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let hot = Pubkey::new_unique();
        let absent = Pubkey::new_unique();
        let account = AccountSharedData::new(42, 8, &Pubkey::default());
        shared
            .stage_commit(1, vec![(hot, account.clone()), (deleted, account.clone())])
            .unwrap();
        let anchor = FrozenAccountView::anchor(1, shared.pin_current().unwrap()).unwrap();
        let scratch = SpeculativeScratch::for_bank(shared.clone(), 2, true).with_parent(anchor);
        scratch.stage_write(key, account.clone());
        scratch.stage_delete(deleted);
        shared.take_read_stats();

        let (got, location) = scratch.get_with_location(&key, 2).unwrap();
        assert_eq!(got.unwrap().account, account);
        assert_eq!(location, OverlayAccountLocation::Scratch);
        let (got, location) = scratch.get_with_location(&deleted, 2).unwrap();
        assert!(got.is_none());
        assert_eq!(location, OverlayAccountLocation::Scratch);
        let stats = shared.take_read_stats();
        assert_eq!(
            (stats.get_scratch, stats.get_hot, stats.get_base),
            (2, 0, 0)
        );
        assert_eq!(shared.take_read_stats().get_scratch, 0);

        scratch.freeze(&HashMap::from([
            (key, account.clone()),
            (deleted, AccountSharedData::default()),
        ]));
        let parent = scratch.take_frozen_view().unwrap();
        let intermediate =
            SpeculativeScratch::for_bank(shared.clone(), 3, true).with_parent(parent);
        intermediate.freeze(&HashMap::new());
        let frozen = intermediate.take_frozen_view().unwrap();
        // Direct frozen reads traverse an empty descendant before resolving.
        assert_eq!(frozen.get(&key).unwrap().unwrap().slot, 2);
        assert!(frozen.get(&deleted).unwrap().is_none());
        let child = SpeculativeScratch::for_bank(shared.clone(), 4, true).with_parent(frozen);
        assert_eq!(child.get(&key, 4).unwrap().unwrap().slot, 2);
        assert!(child.get(&deleted, 4).unwrap().is_none());
        let stats = shared.take_read_stats();
        assert_eq!(
            (stats.get_scratch, stats.get_hot, stats.get_base),
            (4, 0, 0)
        );

        // A miss through all private deltas reaches hot/base exactly once.
        assert_eq!(
            child.get_with_location(&hot, 4).unwrap().1,
            OverlayAccountLocation::Hot
        );
        assert_eq!(
            child.get_with_location(&absent, 4).unwrap().1,
            OverlayAccountLocation::Absent
        );
        let stats = shared.take_read_stats();
        assert_eq!(
            (stats.get_scratch, stats.get_hot, stats.get_base),
            (0, 1, 1)
        );
        assert_eq!(stats.base_cache_bytes, 0);

        // Staging captures both a historical value and a historical absence.
        shared
            .stage_commit(
                5,
                vec![
                    (hot, AccountSharedData::default()),
                    (absent, account.clone()),
                ],
            )
            .unwrap();
        shared.take_read_stats(); // exclude staging's preimage-resolution reads
        let (got, location) = child.get_with_location(&hot, 4).unwrap();
        assert_eq!(got.unwrap().account, account);
        assert_eq!(location, OverlayAccountLocation::PinnedPreimage);
        let (got, location) = child.get_with_location(&absent, 4).unwrap();
        assert!(got.is_none());
        assert_eq!(location, OverlayAccountLocation::PinnedPreimage);
        let stats = shared.take_read_stats();
        assert_eq!(
            (stats.get_scratch, stats.get_hot, stats.get_base),
            (0, 0, 0)
        );

        // Compatibility scratch without a frozen parent shares the same atomics.
        let active = SpeculativeScratch::for_slot(shared.clone(), 6);
        active.stage_write(key, account);
        active.stage_delete(deleted);
        assert!(active.get(&key, 6).unwrap().is_some());
        assert!(active.get(&deleted, 6).unwrap().is_none());
        assert_eq!(shared.take_read_stats().get_scratch, 2);
        assert_eq!(shared.take_read_stats().get_scratch, 0);
    }

    #[test]
    fn discovery_cursor_bounds_large_slot_map_visits() {
        let slots: BTreeMap<_, _> = (3..500_003).map(|slot| (slot, slot - 1)).collect();
        let mut forks = ObserverForks::new();
        let mut inspected = Vec::new();
        for _ in 0..3 {
            let mut remaining = 16;
            assert!(
                forks
                    .next_discovery(&slots, 2, &mut remaining, |slot| {
                        inspected.push(slot);
                        vec![]
                    })
                    .is_none()
            );
            assert_eq!(remaining, 0);
        }
        assert_eq!(inspected, (3..51).collect::<Vec<_>>());
        assert!(forks.canonical.is_none());
    }

    #[test]
    fn capacity_refusal_leaves_scratch_mutex_healthy_and_write_retryable() {
        let shared = test_overlay();
        let anchor = FrozenAccountView::anchor(1, shared.pin_current().unwrap()).unwrap();
        let scratch = SpeculativeScratch::for_bank(shared.clone(), 2, true).with_parent(anchor);
        let key = Pubkey::new_unique();
        let account = AccountSharedData::new(42, 8, &Pubkey::default());
        let exhausted = shared
            .reserve_retained_bytes(MAX_DELTA_UNION_BYTES - shared.retained_bytes())
            .unwrap();
        assert!(matches!(
            scratch.try_stage_write(key, account.clone()),
            Err(OverlayError::RetentionExceeded { .. })
        ));
        assert!(scratch.get(&key, 2).unwrap().is_none());
        assert!(scratch.is_empty());
        drop(exhausted);
        scratch.try_stage_write(key, account.clone()).unwrap();
        scratch.freeze(&HashMap::from([(key, account.clone())]));
        assert_eq!(
            scratch
                .take_frozen_view()
                .unwrap()
                .get(&key)
                .unwrap()
                .unwrap()
                .account,
            account
        );
    }

    #[test]
    fn frozen_account_views_keep_deletes_modification_slots_and_pending_anchor() {
        let shared = test_overlay();
        let key = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let account = AccountSharedData::new(42, 8, &Pubkey::default());
        shared
            .stage_commit(1, vec![(key, account.clone()), (deleted, account.clone())])
            .unwrap();
        let anchor = FrozenAccountView::anchor(1, shared.pin_current().unwrap()).unwrap();
        let first = SpeculativeScratch::for_bank(shared.clone(), 2, true).with_parent(anchor);
        first.stage_delete(deleted);
        first.freeze(&HashMap::from([(deleted, AccountSharedData::default())]));
        let first_view = first.take_frozen_view().unwrap();
        drop(first);
        let child = SpeculativeScratch::for_bank(shared.clone(), 3, true).with_parent(first_view);
        child.freeze(&HashMap::new());
        let child_view = child.take_frozen_view().unwrap();
        drop(child);
        let child = child_view;
        assert_eq!(child.depth, 2);
        assert_eq!(child.get(&key).unwrap().unwrap().slot, 1);
        assert!(child.get(&deleted).unwrap().is_none());
        shared
            .stage_commit(
                4,
                vec![
                    (key, AccountSharedData::default()),
                    (deleted, account.clone()),
                ],
            )
            .unwrap();
        assert!(!child.anchor.is_current());
        assert_eq!(child.get(&key).unwrap().unwrap().account, account);
        assert!(child.get(&deleted).unwrap().is_none());
        assert!(child.anchor.retained_bytes() > 0);
        drop(child);
        // Overlay registrations are weak and lazily reaped by staging.
        shared.stage_commit(5, vec![]).unwrap();
        assert!(
            shared.retained_bytes() > 0,
            "unsealed canonical writes stay charged after account pins drop"
        );
        for slot in [1, 4, 5] {
            shared.seal_slot(slot).unwrap();
        }
        shared.drain_for_fatal_evidence().unwrap();
        assert_eq!(shared.retained_bytes(), 0);
    }

    #[test]
    fn rebased_account_views_share_deltas_and_preserve_external_siblings() {
        let shared = test_overlay();
        let key = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let account = AccountSharedData::new(42, 4096, &Pubkey::default());
        shared
            .stage_commit(1, vec![(key, account.clone()), (deleted, account.clone())])
            .unwrap();
        let base = FrozenAccountView::anchor(1, shared.pin_current().unwrap()).unwrap();
        let scratch = SpeculativeScratch::for_bank(shared.clone(), 3, true).with_parent(base);
        let root_account = AccountSharedData::new(43, 4096, &Pubkey::default());
        scratch.stage_write(key, root_account.clone());
        scratch.freeze(&HashMap::from([(key, root_account.clone())]));
        let old_root = scratch.take_frozen_view().unwrap();
        drop(scratch);
        let scratch =
            SpeculativeScratch::for_bank(shared.clone(), 7, true).with_parent(old_root.clone());
        scratch.stage_delete(deleted);
        scratch.freeze(&HashMap::from([(deleted, AccountSharedData::default())]));
        let child = scratch.take_frozen_view().unwrap();
        drop(scratch);
        let scratch =
            SpeculativeScratch::for_bank(shared.clone(), 7, true).with_parent(old_root.clone());
        let sibling_account = AccountSharedData::new(99, 4096, &Pubkey::default());
        scratch.stage_write(key, sibling_account.clone());
        scratch.freeze(&HashMap::from([(key, sibling_account.clone())]));
        let sibling = scratch.take_frozen_view().unwrap();
        drop(scratch);
        let old_root_weak = Arc::downgrade(&old_root);
        shared
            .stage_commit(3, vec![(key, root_account.clone())])
            .unwrap();
        let root = FrozenAccountView::anchor(3, shared.pin_current().unwrap()).unwrap();
        let exhausted = shared
            .reserve_retained_bytes(shared.retained_limit() - shared.retained_bytes())
            .unwrap();
        assert!(matches!(
            child.rebase(root.clone()),
            Err(OverlayError::RetentionExceeded { .. })
        ));
        drop(exhausted);
        let charged = shared.retained_owner_bytes(RetainedOwner::ScratchWrite);
        let rebased = child.rebase(root.clone()).unwrap();
        let rebased_sibling = sibling.rebase(root).unwrap();
        assert_eq!(
            shared.retained_owner_bytes(RetainedOwner::ScratchWrite),
            charged
        );
        assert!(Arc::ptr_eq(&child.delta, &rebased.delta));
        assert!(Arc::ptr_eq(&sibling.delta, &rebased_sibling.delta));
        assert_eq!((child.depth, rebased.depth), (2, 1));
        assert_eq!(rebased.get(&key).unwrap().unwrap().slot, 3);
        assert!(rebased.get(&deleted).unwrap().is_none());
        for slot in [1, 3] {
            shared.seal_slot(slot).unwrap();
        }
        shared.drain_for_fatal_evidence().unwrap();
        shared
            .stage_commit(
                9,
                vec![(key, AccountSharedData::default()), (deleted, account)],
            )
            .unwrap();
        shared.seal_slot(9).unwrap();
        shared.drain_for_fatal_evidence().unwrap();
        for view in [&child, &rebased] {
            assert_eq!(view.get(&key).unwrap().unwrap().account, root_account);
            assert!(view.get(&deleted).unwrap().is_none());
        }
        for view in [&sibling, &rebased_sibling] {
            assert_eq!(view.get(&key).unwrap().unwrap().account, sibling_account);
            assert!(view.get(&deleted).unwrap().is_some());
        }
        drop(old_root);
        assert!(old_root_weak.upgrade().is_some());
        drop((child, sibling));
        assert!(old_root_weak.upgrade().is_none());
        drop((rebased, rebased_sibling));
        shared.stage_commit(10, vec![]).unwrap();
        shared.seal_slot(10).unwrap();
        shared.drain_for_fatal_evidence().unwrap();
        assert_eq!(shared.retained_bytes(), 0);
    }

    #[test]
    fn frozen_account_depth_limit_counts_actual_links() {
        let shared = test_overlay();
        let mut parent = FrozenAccountView::anchor(1, shared.pin_current().unwrap()).unwrap();
        for depth in 1..=MAX_BRANCH_DEPTH {
            let scratch = SpeculativeScratch::for_bank(shared.clone(), depth as Slot + 1, true)
                .with_parent(parent);
            scratch.freeze(&HashMap::new());
            parent = scratch.take_frozen_view().unwrap();
            assert_eq!(parent.depth, depth);
        }
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                SpeculativeScratch::for_bank(shared.clone(), MAX_BRANCH_DEPTH as Slot + 2, true)
                    .with_parent(parent.clone());
            }))
            .is_err()
        );
        assert_eq!(parent.depth, MAX_BRANCH_DEPTH);
        assert!(parent.get(&Pubkey::new_unique()).unwrap().is_none());
    }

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
        let scratch = SpeculativeScratch::new(shared.clone());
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
        let scratch = std::sync::Arc::new(SpeculativeScratch::new(shared.clone()));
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
        forks
            .note_completion(100, 99, Hash::new_unique(), &shared)
            .unwrap();
        forks
            .note_completion(100, 99, Hash::new_unique(), &shared)
            .unwrap();
        forks
            .note_completion(101, 100, Hash::new_unique(), &shared)
            .unwrap();
        assert_eq!(forks.pending(), 3);
        // Idempotent re-observation of the same identity.
        let first = {
            let v = forks.banks.get(&100).unwrap();
            v[0].root
        };
        forks.note_completion(100, 99, first, &shared).unwrap();
        assert_eq!(forks.pending(), 3);

        assert!(
            forks
                .banks
                .values()
                .flatten()
                .all(|bank| bank.execution.is_none())
        );
        let charged = shared.retained_bytes();
        assert!(charged > 0, "pending metadata is charged too");

        // Root advances past 100: both its versions supersede into the
        // ledger; 101 stays pending.
        forks.set_root(100);
        assert_eq!(forks.pending(), 1);
        assert_eq!(forks.supersessions(), 2);
        assert_eq!(forks.dead_len(), 2);
        assert_eq!(forks.dead[&(100, first)].class, DeadClass::SupersededByRoot);
        assert!(shared.retained_bytes() < charged);

        // Frozen lifecycle: the surviving 101 candidate is selectable as a
        // frontier child, freezes with its computed hash, and reports for
        // the divergence evidence hook; a dead candidate leaves the
        // registry for the ledger.
        let mut children = forks.pending_children_of(100);
        assert_eq!(children.len(), 1);
        let (c_slot, c_root) = children.pop().unwrap();
        assert_eq!((c_slot, c_root).0, 101);
        assert!(forks.pending_children_of(999).is_empty());
        assert!(
            forks.frozen_hashes_at(c_slot).is_empty(),
            "no placeholder frozen banks"
        );
        assert!(forks.mark_dead(c_slot, c_root, DeadClass::ExecutionFailed));
        let (d_slot, d_root) = {
            forks
                .note_completion(102, 101, Hash::new_unique(), &shared)
                .unwrap();
            let v = forks.pending_children_of(101);
            (v[0].0, v[0].1)
        };
        assert!(forks.mark_dead(d_slot, d_root, DeadClass::ExecutionFailed));
        assert_eq!(forks.pending(), 0);
        assert!(
            forks
                .dead
                .iter()
                .any(|(_, entry)| entry.class == DeadClass::ExecutionFailed)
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
        // Two branches: 100→101 (protected tip 101) and 200→201 (orphan).
        forks
            .note_completion(100, 99, Hash::new_unique(), &shared)
            .unwrap();
        forks
            .note_completion(101, 100, Hash::new_unique(), &shared)
            .unwrap();
        forks
            .note_completion(200, 99, Hash::new_unique(), &shared)
            .unwrap();
        forks
            .note_completion(201, 200, Hash::new_unique(), &shared)
            .unwrap();
        forks.set_protected_tips(vec![101]);
        let protected = forks.protected_slots();
        assert!(protected.contains(&100) && protected.contains(&101));
        assert!(!protected.contains(&200) && !protected.contains(&201));

        // Evict one bank: the orphan branch's oldest (200) goes first.
        forks.evict_one_for_test();
        assert!(
            forks.dead.keys().any(|(slot, _)| *slot == 200),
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
        for slot in 0..=(MAX_OBSERVER_BANKS as Slot) {
            forks
                .note_completion(slot + 1, slot, Hash::new_unique(), &shared)
                .unwrap();
        }
        assert!(forks.pending() <= MAX_OBSERVER_BANKS);
        assert!(forks.evictions() >= 1);
        assert!(forks.dead_len() <= MAX_OBSERVER_BANKS);
        assert!(
            forks
                .dead
                .iter()
                .any(|(_, entry)| entry.class == DeadClass::Evicted)
        );
    }

    struct TestOverlay {
        shared: Option<Arc<OverlayStore>>,
        worker: Option<crate::overlay::OverlayFlushWorker>,
        dir: tempfile::TempDir,
    }

    impl std::ops::Deref for TestOverlay {
        type Target = Arc<OverlayStore>;

        fn deref(&self) -> &Self::Target {
            self.shared.as_ref().unwrap()
        }
    }

    impl Drop for TestOverlay {
        fn drop(&mut self) {
            // Test-local scratches/readers are dropped before this owner. Close
            // the sender and join the real writer before removing its directory.
            drop(self.shared.take());
            let result = self.worker.take().unwrap().join();
            if !std::thread::panicking() {
                result.unwrap();
            }
            // TempDir drops after the writer and its store mappings are gone.
        }
    }

    fn test_overlay() -> TestOverlay {
        use bm_store::AccountsStore;
        static SWEPT: std::sync::Once = std::sync::Once::new();
        SWEPT.call_once(|| crate::sweep_stale_test_dirs("bm-observer-test-"));
        let dir = tempfile::Builder::new()
            .prefix("bm-observer-test-")
            .tempdir()
            .unwrap();
        let base = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base, 0);
        TestOverlay {
            shared: Some(Arc::new(overlay)),
            worker: Some(worker),
            dir,
        }
    }

    #[test]
    fn observer_fixture_releases_store_directory() {
        let shared = test_overlay();
        let path = shared.dir.path().to_path_buf();
        assert!(path.exists());
        drop(shared);
        assert!(!path.exists());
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
        assert!(!scratch.has_private_account(&key));
        // Private write shadows.
        scratch.stage_write(key, AccountSharedData::new(42, 8, &Pubkey::default()));
        assert!(scratch.has_private_account(&key));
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
        assert!(scratch.has_private_account(&key));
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
