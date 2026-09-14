//! Executed-vote adapter for the native coordinator.
//!
//! `observe_executed` accepts only the driver's verification-fenced output and
//! its exact parent. Landed vote accounts and gossip are not oracle inputs.
//! `authorize` stages accounting; after `NativeDriver::apply_root` returns
//! `Applied`, call `note_applied_root` with the same proposal and driver root.
//! On any driver error discard this adapter (or call `abort`). No checkpoint is
//! available between authorization and that handoff.
//!
//! Contract correction to NativeRootOracle: missing *captures or epoch context*
//! defer. Missing threshold attestations remain pending, and retention age-outs
//! remain explicit Oracle accounting, just as observer_root/root_projection do.
//! Neither condition independently vetoes a policy-selected root. A concrete
//! mismatch is terminal. This adapter supplies no consensus policy or fixture
//! bypass; the driver must revalidate the policy proposal before applying it.

use std::{collections::BTreeMap, num::NonZeroUsize};

use bm_shred::{
    EpochStakeCatalog,
    vote_tally::{SlotConfirm, supermajority_stake, threshold_stake},
};
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::{
    native::FrozenBankIdentity,
    native_driver::{NativeExecutedSlot, NativeOracleDecision, NativeRootOracle},
    oracle::{Oracle, Reconcile},
    shadow::native_policy::NativeRootAuthorization,
};

pub use crate::oracle::{CHECKPOINT_SECTION, OracleStats};

/// Bincode `(slot, bank_hash, block_id)` paired with CHECKPOINT_SECTION in the
/// native Bank/account checkpoint generation. Runtime BankId is never stored.
pub const IDENTITY_CHECKPOINT_SECTION: &str = "native_oracle_identity_v1";

/// Explicit resource admission limits, not protocol thresholds. Exhaustion is
/// terminal, never silent evidence eviction. Checkpoint bytes bound the stored
/// Oracle; staging scratch is bounded by that state plus banks/votes below.
pub struct NativeOracleLimits {
    pub banks: NonZeroUsize,
    pub votes: NonZeroUsize,
    pub checkpoint_bytes: NonZeroUsize,
}

/// Persist these protocol identities alongside the existing CHECKPOINT_SECTION
/// in the same native checkpoint generation. BankId is deliberately absent.
pub struct NativeOracleCheckpoint {
    pub slot: u64,
    pub bank_hash: Hash,
    pub block_id: Hash,
    pub oracle_blob: Vec<u8>,
}

struct Capture {
    bank: FrozenBankIdentity,
    parent: Option<FrozenBankIdentity>,
    block_id: Hash,
    votes: Vec<(Pubkey, u64, Hash)>,
}

pub struct NativeExecutedVoteOracle {
    root: FrozenBankIdentity,
    captures: BTreeMap<u64, Capture>,
    votes: usize,
    catalog: EpochStakeCatalog,
    oracle: Oracle,
    staged: Option<(NativeRootAuthorization, Oracle)>,
    limits: NativeOracleLimits,
    terminal: bool,
}

impl NativeExecutedVoteOracle {
    /// Inputs must be authenticated bootstrap Bank/block identity and epoch
    /// contexts. Bootstrap counts the seed hash exactly as observer_root does.
    pub fn bootstrap(
        root: FrozenBankIdentity,
        block_id: Hash,
        catalog: EpochStakeCatalog,
        limits: NativeOracleLimits,
    ) -> Result<Self, String> {
        if catalog.for_slot(root.slot).is_none() {
            return Err("native oracle bootstrap lacks epoch context".into());
        }
        let mut oracle = Oracle::new_with_catalog(root.slot, catalog.clone());
        oracle.observe_computed(root.slot, root.hash);
        Self::from_oracle(root, block_id, catalog, limits, oracle)
    }

    /// Restore only from an already classified compatible clean generation.
    /// The metadata and Oracle section must come from that same generation;
    /// this checks the restored Bank identity, not storage provenance or reuse.
    pub fn restore(
        root: FrozenBankIdentity,
        block_id: Hash,
        saved: &NativeOracleCheckpoint,
        catalog: EpochStakeCatalog,
        limits: NativeOracleLimits,
    ) -> Result<Self, String> {
        if (saved.slot, saved.bank_hash, saved.block_id) != (root.slot, root.hash, block_id)
            || saved.oracle_blob.len() > limits.checkpoint_bytes.get()
        {
            return Err("native oracle checkpoint identity or capacity differs".into());
        }
        let oracle =
            Oracle::restore_with_catalog(&saved.oracle_blob, root.slot, catalog.clone(), None)?;
        Self::from_oracle(root, block_id, catalog, limits, oracle)
    }

    fn from_oracle(
        root: FrozenBankIdentity,
        block_id: Hash,
        catalog: EpochStakeCatalog,
        limits: NativeOracleLimits,
        oracle: Oracle,
    ) -> Result<Self, String> {
        if oracle.stats().mismatched != 0
            || oracle.checkpoint_blob().len() > limits.checkpoint_bytes.get()
        {
            return Err("native oracle checkpoint failed or exceeds capacity".into());
        }
        Ok(Self {
            root,
            captures: BTreeMap::from([(
                root.slot,
                Capture {
                    bank: root,
                    parent: None,
                    block_id,
                    votes: vec![],
                },
            )]),
            votes: 0,
            catalog,
            oracle,
            staged: None,
            limits,
            terminal: false,
        })
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal
    }

    pub fn abort(&mut self) {
        self.terminal = true;
    }

    fn ready(&self) -> Result<(), String> {
        if self.terminal {
            Err("native oracle is terminal".into())
        } else {
            Ok(())
        }
    }

    /// Capture once, in execution order, before asking the driver to root.
    /// Compact triples preserve native notification order without retaining
    /// transaction towers/signatures. Parent BankId/hash and chained block ID
    /// must both agree. Duplicate capture is an integration error.
    pub fn observe_executed(
        &mut self,
        parent: FrozenBankIdentity,
        executed: &NativeExecutedSlot,
    ) -> Result<(), String> {
        self.ready()?;
        self.terminal = true;
        let originals = executed.originals;
        if self.staged.is_some()
            || executed.bank.slot != originals.slot
            || originals.parent_slot != parent.slot
            || executed.bank.slot <= parent.slot
            || self.captures.contains_key(&executed.bank.slot)
            || !self
                .captures
                .get(&parent.slot)
                .is_some_and(|p| p.bank == parent && p.block_id == originals.parent_block_id)
        {
            return Err("native oracle capture identity/parent or handoff differs".into());
        }
        if self.captures.len() >= self.limits.banks.get()
            || executed.votes.len() > self.limits.votes.get().saturating_sub(self.votes)
        {
            return Err("native oracle capture capacity exhausted".into());
        }
        let votes: Vec<_> = executed
            .votes
            .iter()
            .filter_map(|(voter, vote, _, _)| {
                vote.last_voted_slot_hash()
                    .map(|(slot, hash)| (*voter, slot, hash))
            })
            .collect();
        self.votes += votes.len();
        self.captures.insert(
            executed.bank.slot,
            Capture {
                bank: executed.bank,
                parent: Some(parent),
                block_id: originals.block_id,
                votes,
            },
        );
        self.terminal = false;
        Ok(())
    }

    pub fn stats(&self) -> &OracleStats {
        self.oracle.stats()
    }

    /// Read-only preflight for an exact, deepest-first executable-capture dump.
    /// Policy authorization belongs to the coordinator. A staged root owns these
    /// captures until its handoff completes and must never be cancelled by a dump.
    pub(crate) fn validate_retirement(&self, retired: &[FrozenBankIdentity]) -> Result<(), String> {
        self.ready()?;
        if self.staged.is_some() {
            return Err("native oracle root authorization is staged".into());
        }
        let mut removed = BTreeMap::new();
        for id in retired {
            if id.slot <= self.root.slot
                || self.captures.get(&id.slot).map(|capture| capture.bank) != Some(*id)
                || removed.insert(id.slot, *id).is_some()
                || self.captures.values().any(|capture| {
                    capture.parent == Some(*id)
                        && removed.get(&capture.bank.slot) != Some(&capture.bank)
                })
            {
                return Err(
                    "native oracle retirement identity, root or descendant order differs".into(),
                );
            }
        }
        Ok(())
    }

    /// Retire only exact executable captures. Persistent computed/attested oracle
    /// evidence, pending reconciliation and accounting are untouched. In
    /// particular, a new BankId with the same hash must supply fresh execution.
    pub(crate) fn retire_captures(&mut self, retired: &[FrozenBankIdentity]) -> Result<(), String> {
        self.validate_retirement(retired)?;
        for id in retired {
            let capture = self.captures.remove(&id.slot).unwrap();
            self.votes -= capture.votes.len();
        }
        Ok(())
    }
    pub fn floor(&self) -> u64 {
        self.oracle.floor()
    }
    pub fn computed_pending(&self) -> usize {
        self.oracle.computed_pending()
    }
    pub fn reconciled_frontier(&self) -> u64 {
        self.oracle.reconciled_frontier()
    }

    pub fn checkpoint(&self) -> Result<NativeOracleCheckpoint, String> {
        self.ready()?;
        if self.staged.is_some() {
            return Err("native oracle root handoff is incomplete".into());
        }
        Ok(NativeOracleCheckpoint {
            slot: self.root.slot,
            bank_hash: self.root.hash,
            block_id: self.captures[&self.root.slot].block_id,
            oracle_blob: self.oracle.checkpoint_blob(),
        })
    }

    /// Call only after successful native storage/policy application, with the
    /// exact root returned by the driver. All surviving descendants stay captured;
    /// orphan subtrees are removed. Persistent pending state is never root-pruned.
    pub fn note_applied_root(
        &mut self,
        proposal: &NativeRootAuthorization,
        applied: FrozenBankIdentity,
    ) -> Result<(), String> {
        self.ready()?;
        self.terminal = true;
        let (staged, oracle) = self
            .staged
            .take()
            .ok_or("native oracle has no staged root")?;
        if &staged != proposal || applied != proposal.root {
            return Err("native oracle applied root differs from authorization".into());
        }
        // Slot ordering guarantees parents are classified before children.
        let mut retained = BTreeMap::new();
        for (slot, mut capture) in std::mem::take(&mut self.captures) {
            if capture.bank == applied {
                capture.parent = None;
                capture.votes.clear();
                retained.insert(slot, capture);
            } else if capture
                .parent
                .is_some_and(|parent| retained.get(&parent.slot).is_some_and(|p| p.bank == parent))
            {
                retained.insert(slot, capture);
            }
        }
        self.captures = retained;
        self.votes = self.captures.values().map(|c| c.votes.len()).sum();
        self.root = applied;
        self.oracle = oracle;
        self.terminal = false;
        Ok(())
    }

    fn prepare(
        &mut self,
        proposal: &NativeRootAuthorization,
    ) -> Result<NativeOracleDecision, String> {
        if let Some((staged, _)) = &self.staged {
            return if staged == proposal {
                Ok(NativeOracleDecision::Authorize)
            } else {
                Err("native oracle has an unfinished root handoff".into())
            };
        }
        let path = &proposal.source_lineage;
        if proposal.prior != self.root
            || path.first() != Some(&self.root)
            || path.last() != Some(&proposal.source)
            || proposal.root.slot <= self.root.slot
            || !path.contains(&proposal.root)
            || path.len() > self.limits.banks.get()
        {
            return Err("native oracle proposal identity/lineage differs".into());
        }
        for (i, identity) in path.iter().enumerate() {
            let Some(capture) = self.captures.get(&identity.slot) else {
                return Ok(NativeOracleDecision::Defer);
            };
            if capture.bank != *identity || (i != 0 && capture.parent != Some(path[i - 1])) {
                return Err("native oracle exact source lineage differs".into());
            }
            if identity.slot <= proposal.root.slot && self.catalog.for_slot(identity.slot).is_none()
            {
                return Ok(NativeOracleDecision::Defer);
            }
            for &(_, slot, _) in &capture.votes {
                if slot >= self.oracle.floor()
                    && slot <= proposal.root.slot
                    && self.catalog.for_slot(slot).is_none()
                {
                    return Ok(NativeOracleDecision::Defer);
                }
            }
        }
        // Existing root_projection semantics: fresh selected-lineage tallies
        // check prior..=root, even if the persistent oracle already reconciled
        // one of those slots. No requirement that every bank be attested.
        let mut tallies = BTreeMap::<u64, SlotConfirm>::new();
        for identity in path.iter().skip(1) {
            for &(voter, slot, hash) in &self.captures[&identity.slot].votes {
                if slot < self.root.slot || slot > proposal.root.slot {
                    continue;
                }
                let context = self
                    .catalog
                    .for_slot(slot)
                    .ok_or("native oracle missing epoch")?;
                tallies.entry(slot).or_default().add(
                    voter,
                    hash,
                    context.stakes().get(&voter).copied().unwrap_or(0),
                    threshold_stake(context.total_stake().get()),
                    supermajority_stake(context.total_stake().get()),
                );
            }
        }
        for identity in path.iter().take_while(|id| id.slot <= proposal.root.slot) {
            if let Some(hash) = tallies.get(&identity.slot).and_then(SlotConfirm::confirmed)
                && hash != identity.hash
            {
                return Err(format!(
                    "native oracle selected-lineage mismatch at {}: computed {}, cluster {}",
                    identity.slot, identity.hash, hash
                ));
            }
        }
        let mut next = Oracle::restore_with_catalog(
            &self.oracle.checkpoint_blob(),
            self.root.slot,
            self.catalog.clone(),
            None,
        )?;
        for identity in path
            .iter()
            .skip(1)
            .take_while(|id| id.slot <= proposal.root.slot)
        {
            if let Err(error) = check_reconcile(next.observe_computed(identity.slot, identity.hash))
            {
                self.oracle = next;
                return Err(error);
            }
        }
        for identity in path.iter().skip(1) {
            for &(voter, slot, hash) in &self.captures[&identity.slot].votes {
                if slot >= next.floor()
                    && slot <= proposal.root.slot
                    && let Err(error) =
                        check_reconcile(next.observe_cluster_vote(voter, slot, hash))
                {
                    self.oracle = next;
                    return Err(error);
                }
            }
        }
        if next.checkpoint_blob().len() > self.limits.checkpoint_bytes.get() {
            return Err("native oracle persistent evidence capacity exhausted".into());
        }
        self.staged = Some((proposal.clone(), next));
        Ok(NativeOracleDecision::Authorize)
    }
}

fn check_reconcile(result: Option<Reconcile>) -> Result<(), String> {
    if let Some(Reconcile::Mismatch {
        slot,
        computed,
        cluster,
    }) = result
    {
        Err(format!(
            "native oracle persistent mismatch at {slot}: computed {computed}, cluster {cluster}"
        ))
    } else {
        Ok(())
    }
}

impl NativeRootOracle for NativeExecutedVoteOracle {
    fn authorize(
        &mut self,
        proposal: &NativeRootAuthorization,
    ) -> Result<NativeOracleDecision, String> {
        self.ready()?;
        self.terminal = true; // Includes unwind, not just Result errors.
        let decision = self.prepare(proposal)?;
        self.terminal = false;
        Ok(decision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_shred::{EpochStakeContext, EpochStakeRecord, window::CompletedSlotVersion};
    use solana_epoch_schedule::EpochSchedule;
    use solana_vote_program::vote_state::TowerSync;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }
    fn limits() -> NativeOracleLimits {
        NativeOracleLimits {
            banks: nz(32),
            votes: nz(128),
            checkpoint_bytes: nz(100_000),
        }
    }
    fn voter(n: u8) -> Pubkey {
        Pubkey::new_from_array([n; 32])
    }
    fn bank(slot: u64) -> FrozenBankIdentity {
        FrozenBankIdentity {
            slot,
            bank_id: slot + 100,
            hash: Hash::new_unique(),
        }
    }
    fn catalog() -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    (0..10)
                        .map(|n| EpochStakeRecord {
                            vote_pubkey: voter(n),
                            authorized_voter: voter(n),
                            stake: 10,
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        catalog
    }
    fn adapter() -> NativeExecutedVoteOracle {
        NativeExecutedVoteOracle::bootstrap(bank(0), Hash::new_unique(), catalog(), limits())
            .unwrap()
    }
    // Explicit notification-boundary unit fixtures. NativeDriver's own tests
    // prove transaction verification/BankId correlation; these exercise the
    // production adapter without a fixture-authorizing implementation.
    fn capture(
        oracle: &mut NativeExecutedVoteOracle,
        parent: FrozenBankIdentity,
        slot: u64,
        votes: &[(u8, u64, Hash)],
    ) -> FrozenBankIdentity {
        let identity = bank(slot);
        let executed = NativeExecutedSlot {
            bank: identity,
            originals: CompletedSlotVersion {
                slot,
                parent_slot: parent.slot,
                version_tag: Hash::new_unique(),
                block_id: Hash::new_unique(),
                parent_block_id: oracle.captures[&parent.slot].block_id,
            },
            votes: votes
                .iter()
                .map(|&(n, slot, hash)| {
                    (
                        voter(n),
                        TowerSync::new_from_slots(vec![slot], hash, None).into(),
                        Some(Hash::new_unique()),
                        Default::default(),
                    )
                })
                .collect(),
        };
        oracle.observe_executed(parent, &executed).unwrap();
        identity
    }
    fn proposal(path: &[FrozenBankIdentity], root: FrozenBankIdentity) -> NativeRootAuthorization {
        NativeRootAuthorization {
            prior: path[0],
            root,
            source: *path.last().unwrap(),
            supermajority_root: root.slot,
            source_lineage: path.to_vec(),
        }
    }
    fn apply(oracle: &mut NativeExecutedVoteOracle, p: &NativeRootAuthorization) {
        assert_eq!(
            oracle.authorize(p).unwrap(),
            NativeOracleDecision::Authorize
        );
        assert!(oracle.checkpoint().is_err());
        // Models successful external native root application, never a policy bypass.
        oracle.note_applied_root(p, p.root).unwrap();
    }

    #[test]
    fn selected_lineage_late_evidence_pending_roots_and_checkpoint_restore() {
        let mut o = adapter();
        let zero = o.root;
        let one = capture(&mut o, zero, 1, &[]);
        let partial: Vec<_> = (0..5).map(|n| (n, 1, one.hash)).collect();
        let two = capture(&mut o, one, 2, &partial);
        apply(&mut o, &proposal(&[zero, one, two], two));
        assert_eq!(o.stats().computed, 3);
        assert_eq!(o.stats().matched, 0); // 50% is pending, not root Defer.
        assert_eq!(o.computed_pending(), 3);
        let saved = o.checkpoint().unwrap();
        let mut restored = NativeExecutedVoteOracle::restore(
            FrozenBankIdentity {
                bank_id: 999,
                ..two
            },
            saved.block_id,
            &saved,
            o.catalog.clone(),
            limits(),
        )
        .unwrap();
        for oracle in [&mut o, &mut restored] {
            let prior = oracle.root;
            let late = capture(oracle, prior, 4, &[(5, 1, one.hash)]);
            apply(oracle, &proposal(&[prior, late], late));
            assert_eq!(oracle.stats().matched, 1);
            assert_eq!(oracle.stats().computed, 4);
            assert_eq!(oracle.computed_pending(), 3);
            assert_eq!(oracle.floor(), 0);
            assert_eq!(oracle.reconciled_frontier(), 1);
        }
        assert_eq!(o.stats(), restored.stats());
    }

    #[test]
    fn exact_retirement_preserves_persistent_evidence_and_requires_fresh_same_hash_capture() {
        let mut o = adapter();
        let zero = o.root;
        let one = capture(&mut o, zero, 1, &[]);
        apply(&mut o, &proposal(&[zero, one], one));
        let two = capture(&mut o, one, 2, &[(0, 1, one.hash)]);
        let three = capture(&mut o, two, 3, &[(1, 1, one.hash)]);
        let old = o.checkpoint().unwrap();
        let stats = o.stats().clone();
        assert!(o.retire_captures(&[two, three]).is_err());
        assert!(o.retire_captures(&[three, two, one]).is_err());
        assert!(
            o.retire_captures(&[FrozenBankIdentity {
                bank_id: 9999,
                ..three
            }])
            .is_err()
        );
        assert_eq!(o.votes, 2);
        assert_eq!(o.captures.len(), 3);
        assert!(!o.is_terminal());
        o.retire_captures(&[three, two]).unwrap();
        assert_eq!(o.votes, 0);
        assert_eq!(o.captures.len(), 1);
        assert_eq!(o.checkpoint().unwrap().oracle_blob, old.oracle_blob);
        assert_eq!(*o.stats(), stats);
        assert_eq!(
            o.authorize(&proposal(&[one, two], two)).unwrap(),
            NativeOracleDecision::Defer
        );
        let replacement = FrozenBankIdentity {
            bank_id: 9999,
            ..two
        };
        o.observe_executed(
            one,
            &NativeExecutedSlot {
                bank: replacement,
                originals: CompletedSlotVersion {
                    slot: two.slot,
                    parent_slot: one.slot,
                    parent_block_id: old.block_id,
                    version_tag: Hash::new_unique(),
                    block_id: Hash::new_unique(),
                },
                votes: vec![],
            },
        )
        .unwrap();
        assert_eq!(o.captures[&2].bank, replacement);
        assert!(o.captures[&2].votes.is_empty());
        assert!(o.retire_captures(&[two]).is_err());
        let p = proposal(&[one, replacement], replacement);
        assert_eq!(o.authorize(&p).unwrap(), NativeOracleDecision::Authorize);
        assert!(
            o.retire_captures(&[replacement])
                .unwrap_err()
                .contains("staged")
        );
        assert_eq!(o.staged.as_ref().unwrap().0, p);
        assert!(!o.is_terminal());
    }

    #[test]
    fn orphan_sources_neither_complete_nor_poison_selected_tallies() {
        for wrong in [false, true] {
            let mut o = adapter();
            let zero = o.root;
            let one = capture(&mut o, zero, 1, &[]);
            let hash = if wrong { Hash::new_unique() } else { one.hash };
            let orphan_votes: Vec<_> = (0..6).map(|n| (n, 1, hash)).collect();
            let orphan = capture(&mut o, zero, 2, &orphan_votes);
            let source = capture(&mut o, one, 3, &[(0, 1, one.hash)]);
            apply(&mut o, &proposal(&[zero, one, source], one));
            assert_eq!(o.stats().matched, 0);
            assert_eq!(o.stats().mismatched, 0);
            assert!(!o.captures.contains_key(&orphan.slot));
            assert!(o.captures.contains_key(&source.slot));
            let remaining: Vec<_> = (1..6).map(|n| (n, 1, one.hash)).collect();
            let late = capture(&mut o, source, 4, &remaining);
            apply(&mut o, &proposal(&[one, source, late], source));
            assert_eq!(o.stats().matched, 1);
        }
    }

    #[test]
    fn selected_and_persistent_late_mismatches_latch_terminal() {
        for late in [false, true] {
            let mut o = adapter();
            let zero = o.root;
            let one = capture(&mut o, zero, 1, &[]);
            let two = capture(&mut o, one, 2, &[]);
            if late {
                apply(&mut o, &proposal(&[zero, one, two], two));
            }
            let wrong = Hash::new_unique();
            let votes: Vec<_> = (0..6).map(|n| (n, 1, wrong)).collect();
            let source = capture(&mut o, two, 3, &votes);
            let p = if late {
                proposal(&[two, source], source)
            } else {
                proposal(&[zero, one, two, source], two)
            };
            let error = o.authorize(&p).unwrap_err();
            assert!(
                error.contains(if late {
                    "persistent mismatch"
                } else {
                    "selected-lineage mismatch"
                }),
                "{error}"
            );
            assert!(o.is_terminal());
            assert!(o.checkpoint().is_err());
            assert!(o.authorize(&p).is_err());
            assert_eq!(o.stats().mismatched, u64::from(late));
        }
    }

    #[test]
    fn exact_source_parent_and_bank_lifetime_are_required() {
        for mode in 0..3 {
            let mut o = adapter();
            let zero = o.root;
            let one = capture(&mut o, zero, 1, &[]);
            let sibling = capture(&mut o, zero, 2, &[]);
            let source = capture(&mut o, one, 3, &[]);
            let mut p = proposal(&[zero, one, source], one);
            match mode {
                0 => p.source_lineage[1].bank_id += 1,
                1 => p.source_lineage[1].hash = Hash::new_unique(),
                _ => {
                    p.source_lineage[1] = sibling;
                    p.root = sibling;
                }
            }
            assert!(o.authorize(&p).is_err());
            assert!(o.is_terminal());
        }
    }

    #[test]
    fn missing_capture_or_epoch_defers_but_bad_handoff_and_capacity_latch() {
        let mut o = adapter();
        let zero = o.root;
        let missing = bank(1);
        assert_eq!(
            o.authorize(&proposal(&[zero, missing], missing)).unwrap(),
            NativeOracleDecision::Defer
        );
        let one = capture(&mut o, zero, 1, &[]);
        let future = capture(&mut o, one, 32, &[]);
        assert_eq!(
            o.authorize(&proposal(&[zero, one, future], future))
                .unwrap(),
            NativeOracleDecision::Defer
        );
        assert!(!o.is_terminal());
        let p = proposal(&[zero, one], one);
        assert_eq!(o.authorize(&p).unwrap(), NativeOracleDecision::Authorize);
        assert!(o.note_applied_root(&p, future).is_err());
        assert!(o.is_terminal());

        let mut o = adapter();
        let zero = o.root;
        let one = capture(&mut o, zero, 1, &[]);
        o.limits.checkpoint_bytes = nz(1);
        assert!(
            o.authorize(&proposal(&[zero, one], one))
                .unwrap_err()
                .contains("capacity")
        );
        assert!(o.is_terminal());
    }

    #[test]
    fn retention_is_existing_accounting_not_a_new_root_latch() {
        let mut o = adapter();
        let zero = o.root;
        let one = capture(&mut o, zero, 1, &[]);
        let two = capture(&mut o, one, 2, &[]);
        apply(&mut o, &proposal(&[zero, one, two], two));
        let epoch = o.catalog.epoch_schedule().get_epoch(8193);
        o.catalog
            .publish(
                EpochStakeContext::new(
                    epoch,
                    vec![EpochStakeRecord {
                        vote_pubkey: voter(0),
                        authorized_voter: voter(0),
                        stake: 100,
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        let wrong = Hash::new_unique();
        let votes: Vec<_> = (0..6).map(|n| (n, 1, wrong)).collect();
        let far = capture(&mut o, two, 8193, &votes);
        apply(&mut o, &proposal(&[two, far], far));
        assert_eq!(o.floor(), 2);
        assert_eq!(o.stats().computed_unreconciled, 2);
        assert_eq!(o.stats().mismatched, 0);
        assert_eq!(o.computed_pending(), 2);
    }

    #[test]
    fn real_native_execution_policy_root_and_oracle_handoff() {
        use crate::native_driver::{NativeDriver, NativeDriverLimits, NativeRootApplication};
        use crate::shadow::native_policy::epoch_stake_context;
        use bm_shred::window::{ShredWindow, WindowConfig};
        use solana_entry::entry::Entry;
        use solana_keypair::Keypair;
        use solana_leader_schedule::SlotLeader;
        use solana_ledger::{
            blockstore::Blockstore,
            shred::{ProcessShredsStats, ReedSolomonCache, Shredder},
        };
        use solana_runtime::bank::Bank;
        use solana_signer::Signer;

        let leader = Keypair::new();
        let mut genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
            1_000_000_000,
            &leader.pubkey(),
            1_000_000_000,
        );
        genesis
            .genesis_config
            .accounts
            .remove(&agave_feature_set::alpenglow::id());
        genesis.genesis_config.ticks_per_slot = 4;
        genesis.genesis_config.poh_config.hashes_per_tick = Some(64);
        let bank = Bank::new_from_genesis(
            &genesis.genesis_config,
            Default::default(),
            vec![],
            None,
            solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
            None,
            None,
            Default::default(),
            None,
            None,
        );
        bank.freeze();
        // Explicit genesis fixture identity (no root shreds exist).
        let mut block_id = Hash::new_unique();
        bank.set_block_id(Some(block_id));
        let mut last_hash = bank.last_blockhash();
        let mut tick_height = bank.tick_height();
        let catalog = EpochStakeCatalog::new(bank.epoch_schedule().clone());
        for &epoch in bank.epoch_stakes_map().keys() {
            catalog
                .publish(epoch_stake_context(&bank, epoch).unwrap())
                .unwrap();
        }
        let root = FrozenBankIdentity::of(&bank).unwrap();
        let mut oracle = NativeExecutedVoteOracle::bootstrap(
            root,
            block_id,
            catalog,
            NativeOracleLimits {
                banks: nz(64),
                ..limits()
            },
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut driver = NativeDriver::new(
            bank,
            Blockstore::open(&dir.path().join("ledger")).unwrap(),
            NativeDriverLimits {
                banks: nz(64),
                slot_bytes: nz(1_000_000),
                ledger_payload_bytes: nz(100_000_000),
                vote_channel: nz(1),
                vote_transactions: nz(64),
                epoch_contexts: nz(16),
            },
        )
        .unwrap();
        let window = ShredWindow::open(
            dir.path().join("window"),
            WindowConfig {
                ram_slots: 0,
                ram_bytes: 1,
            },
            0,
        )
        .unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let mut parent = root;
        for slot in 1..=34 {
            let mut entries = vec![];
            let mut hash = last_hash;
            if slot > 1 {
                let first = parent.slot.saturating_sub(30).max(1);
                let tx = solana_vote::vote_transaction::new_tower_sync_transaction(
                    TowerSync::new_from_slots(
                        (first..=parent.slot).collect(),
                        parent.hash,
                        (first > 1).then_some(first - 1),
                    ),
                    last_hash,
                    &leader,
                    &genesis.voting_keypair,
                    &genesis.voting_keypair,
                    None,
                );
                let entry = Entry::new(&hash, 1, vec![tx]);
                hash = entry.hash;
                entries.push(entry);
            }
            for tick in 0..((slot + 1) * 4 - tick_height) {
                let entry = Entry::new(
                    &hash,
                    if tick == 0 {
                        64 - entries.len() as u64
                    } else {
                        64
                    },
                    vec![],
                );
                hash = entry.hash;
                entries.push(entry);
            }
            tick_height = (slot + 1) * 4;
            last_hash = hash;
            let (data, coding) = Shredder::new(slot, parent.slot, 0, 17)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &leader,
                    &entries,
                    true,
                    block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            for shred in data.iter().skip(1).chain(&coding) {
                window.insert_payload(shred.payload()).unwrap();
            }
            let export = window
                .export_slot_version(slot, data[0].merkle_root().unwrap(), 1_000_000)
                .unwrap()
                .unwrap();
            let executed = driver
                .replay_window(
                    &window,
                    export.identity,
                    parent,
                    SlotLeader {
                        id: leader.pubkey(),
                        vote_address: genesis.voting_keypair.pubkey(),
                    },
                    17,
                    &pool,
                )
                .unwrap()
                .unwrap();
            assert_eq!(executed.votes.len(), usize::from(slot > 1));
            oracle.observe_executed(parent, &executed).unwrap();
            block_id = executed.originals.block_id;
            parent = executed.bank;
            assert_eq!(driver.select().unwrap(), Some(parent));
        }
        let p = driver.propose_root().unwrap().unwrap();
        assert_eq!(p.root.slot, 3);
        assert_eq!(
            driver.apply_root(&p, &mut oracle).unwrap(),
            NativeRootApplication::Applied
        );
        oracle
            .note_applied_root(&p, driver.root().unwrap())
            .unwrap();
        assert_eq!(oracle.stats().computed, 4);
        assert_eq!(oracle.stats().matched, 3);
        assert_eq!(
            oracle.computed_pending(),
            1,
            "unattested genesis does not block rooting"
        );
        assert_eq!(oracle.checkpoint().unwrap().slot, 3);
    }
}
