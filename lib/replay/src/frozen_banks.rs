//! Feed-owned executed ancestry. Slot-number distance is never ancestry.
//!
//! Bank-local roots are captured before rollback in shadow::BankVoteLockouts;
//! only a selected frozen bank may submit them to CommitmentTracker. Root
//! adjudication binds that source to protocol ancestry before retiring either
//! serving or execution ownership. Reexecution uses the driver's reversible
//! status attempt, never subtree deletion. Bootstrap parents need no invented
//! shred metadata, and retained readers keep their own charged immutable pins.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bm_bridge::BankSnapshot;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::driver::RetainedExecution;
use crate::overlay::{OverlayError, OverlayStore, RetainedCharge};

#[path = "bank_evidence.rs"]
pub(crate) mod evidence;

pub(crate) type BankKey = (Slot, Hash);

pub(crate) struct RejectedCandidate {
    pub metadata: bm_shred::CompletedSlotVersion,
    pub reason: crate::observer::DeadClass,
    pub computed_hash: Option<Hash>,
    _charge: RetainedCharge,
}

#[cfg(test)]
#[path = "gossip_retirement_tests.rs"]
mod gossip_retirement_tests;

/// Retire only the expired prefix, keeping every exact-hash/voter sibling at
/// the root. Use the same inclusive slot boundary as pinned Agave's unfrozen
/// gossip split; these deduplication leases remain BM-owned. Hash/Pubkey derive
/// bytewise Ord and Default over [u8; 32], so zero is the inclusive slot boundary.
fn retire_gossip(gossip: &mut BTreeMap<(Slot, Hash, Pubkey), RetainedCharge>, root: Slot) {
    // Keep an ordered removal cursor: no allocation, repeated root searches,
    // or split_off's result-length recount over potentially retained entries.
    if gossip
        .first_key_value()
        .is_some_and(|(key, _)| key.0 < root)
    {
        gossip
            .extract_if(..(root, Hash::default(), Pubkey::default()), |_, _| true)
            .for_each(drop);
    }
}

const MAX_REJECTED_CANDIDATES: usize = crate::observer::MAX_OBSERVER_BANKS;
const REJECTED_CANDIDATE_BYTES: u64 = 1024;

pub(crate) struct FrozenBank {
    pub parent: BankKey,
    pub parent_id: Option<crate::status_cache::StatusBankId>,
    pub execution: Option<Arc<RetainedExecution>>,
    /// Version tag preserved when a root application replaces this record
    /// with the writer anchor: the NEXT retirement still needs it to mark
    /// the ObserverForks registry entry dead (a None tag would leak the
    /// bank's view and its retained charges — the +35 MB/application
    /// ratchet measured live on 2026-09-08).
    pub retired_tag: Option<Hash>,
    pub state: Option<Arc<crate::driver::FrozenBank>>,
    pub snapshot: Option<Arc<BankSnapshot>>,
    pub selection_charge: Option<RetainedCharge>,
    _charge: RetainedCharge,
}

pub(crate) struct FrozenBanks {
    pub banks: BTreeMap<BankKey, FrozenBank>,
    pub canonical: BTreeMap<Slot, BankKey>,
    pub root: Option<BankKey>,
    pub root_id: Option<crate::status_cache::StatusBankId>,
    pub retired_versions: Vec<(crate::status_cache::StatusBankId, Option<Hash>)>,
    gossip: BTreeMap<(Slot, Hash, Pubkey), RetainedCharge>,
    pub gossip_capacity_dropped: u64,
    pub evidence: evidence::BankEvidenceLedger,
    /// Window tags retired by actual duplicate dumps; never re-admit them while
    /// the root stalls, even if the window still owns shared-head payload bytes.
    pub rejected_versions: BTreeMap<(Slot, Hash), BankKey>,
    /// Mandatory protocol tombstones, independent of the evictable observer ledger.
    pub rejected_candidates: BTreeMap<(Slot, Hash), RejectedCandidate>,
    pub rejected_blocks: BTreeSet<crate::status_cache::StatusBankId>,
    /// Exact bank-hash repair intents; never substitute these for protocol block IDs.
    pub duplicate_repairs: BTreeMap<Slot, Hash>,
    pub bank_limit: usize,
    pub depth_limit: usize,
}

impl Default for FrozenBanks {
    fn default() -> Self {
        Self {
            banks: BTreeMap::new(),
            canonical: BTreeMap::new(),
            root: None,
            root_id: None,
            retired_versions: Vec::new(),
            gossip: BTreeMap::new(),
            gossip_capacity_dropped: 0,
            evidence: Default::default(),
            rejected_versions: BTreeMap::new(),
            rejected_candidates: BTreeMap::new(),
            rejected_blocks: BTreeSet::new(),
            duplicate_repairs: BTreeMap::new(),
            bank_limit: crate::observer::MAX_OBSERVER_BANKS,
            depth_limit: crate::observer::max_branch_depth_limit(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error(
    "frozen retention cannot admit root-progress work ({reason}): banks {banks}/{limit}, retained bytes {bytes}, root {root:?}"
)]
pub(crate) struct FrozenCapacity {
    pub reason: &'static str,
    pub banks: usize,
    pub limit: usize,
    pub bytes: u64,
    pub root: Option<BankKey>,
}

impl FrozenBanks {
    pub fn reject_candidate(
        &mut self,
        metadata: bm_shred::CompletedSlotVersion,
        reason: crate::observer::DeadClass,
        computed_hash: Option<Hash>,
        store: &OverlayStore,
    ) -> Result<(), evidence::EvidenceError> {
        assert!(matches!(
            reason,
            crate::observer::DeadClass::ExecutionFailed | crate::observer::DeadClass::OverCost
        ));
        let key = (metadata.slot, metadata.version_tag);
        if let Some(prior) = self.rejected_candidates.get(&key) {
            if prior.metadata != metadata
                || prior.reason != reason
                || prior.computed_hash != computed_hash
            {
                return Err(evidence::EvidenceError::Invalid(
                    "protocol rejection identity changed",
                ));
            }
            return Ok(());
        }
        if self.root.is_some_and(|root| metadata.slot <= root.0) {
            return Ok(());
        }
        if self.rejected_candidates.len() >= MAX_REJECTED_CANDIDATES {
            return Err(evidence::EvidenceError::Invalid(
                "mandatory protocol rejection capacity exhausted",
            ));
        }
        // Failure here is terminal, never optional admission/eviction. The lease
        // covers metadata, tree overhead and this slot's repair-intent ownership.
        let charge = store.reserve_retained_as(
            crate::overlay::RetainedOwner::Registry,
            REJECTED_CANDIDATE_BYTES,
        )?;
        self.rejected_candidates.insert(
            key,
            RejectedCandidate {
                metadata,
                reason,
                computed_hash,
                _charge: charge,
            },
        );
        Ok(())
    }

    pub fn capacity_error(&self, store: &OverlayStore, reason: &'static str) -> FrozenCapacity {
        FrozenCapacity {
            reason,
            banks: self.banks.len(),
            limit: self.bank_limit.saturating_sub(1),
            bytes: store.retained_bytes(),
            root: self.root,
        }
    }

    pub fn admission_full(&self) -> bool {
        self.banks.len() >= self.bank_limit.saturating_sub(1)
            || self.evidence.len() >= crate::observer::MAX_OBSERVER_BANKS - 1
    }

    pub fn identity(&self, key: BankKey) -> Option<evidence::BankIdentity> {
        self.banks
            .get(&key)?
            .state
            .as_ref()
            .map(|bank| evidence::BankIdentity::of(bank))
    }

    /// Pure plan before any mutation. The rooted workspace may never be
    /// dumped; an attempted dump of its current lineage must fail closed,
    /// not fake rollback.
    pub fn duplicate_subtree(
        &self,
        loser: BankKey,
    ) -> Result<Vec<BankKey>, evidence::EvidenceError> {
        if self.root == Some(loser)
            || self
                .canonical
                .values()
                .any(|key| self.contains_ancestor(*key, loser))
        {
            return Err(evidence::EvidenceError::Invalid(
                "duplicate dump crosses the canonical/root workspace",
            ));
        }
        Ok(self
            .banks
            .keys()
            .copied()
            .filter(|key| self.contains_ancestor(*key, loser))
            .collect())
    }

    pub fn remove_duplicate(
        &mut self,
        key: BankKey,
        winner: BankKey,
    ) -> Result<(), evidence::EvidenceError> {
        let bank = self
            .banks
            .get(&key)
            .ok_or(evidence::EvidenceError::Invalid(
                "duplicate bank vanished before dump",
            ))?;
        let state = bank.state.as_ref().ok_or(evidence::EvidenceError::Invalid(
            "duplicate dump lacks frozen identity",
        ))?;
        let metadata = bank
            .execution
            .as_ref()
            .ok_or(evidence::EvidenceError::Invalid(
                "duplicate dump lacks block version",
            ))?
            .metadata;
        self.evidence
            .duplicate_dumped(evidence::BankIdentity::of(state), winner)?;
        self.rejected_blocks.insert(state.id);
        self.rejected_versions
            .insert((key.0, metadata.version_tag), key);
        self.banks.remove(&key);
        Ok(())
    }
    pub fn note_execution(
        &mut self,
        key: BankKey,
        canonical: bool,
        votes: &[(Pubkey, Slot, Hash)],
        catalog: &bm_shred::EpochStakeCatalog,
        store: &OverlayStore,
    ) -> Result<bool, evidence::EvidenceError> {
        if !self.evidence.initialized()
            && let (Some(root), Some(id)) = (self.root, self.root_id)
        {
            self.evidence.seed(
                evidence::BankIdentity {
                    slot: root.0,
                    bank_hash: root.1,
                    block_id: id.block_id,
                },
                store,
            )?;
        }
        let bank = self
            .banks
            .get(&key)
            .ok_or(evidence::EvidenceError::Invalid(
                "missing frozen registry bank",
            ))?;
        let state = bank
            .state
            .as_ref()
            .ok_or(evidence::EvidenceError::Invalid("missing frozen state"))?;
        let parent_id = bank
            .parent_id
            .ok_or(evidence::EvidenceError::Invalid("missing protocol parent"))?;
        self.evidence.record(
            evidence::BankIdentity::of(state),
            evidence::BankIdentity {
                slot: bank.parent.0,
                bank_hash: bank.parent.1,
                block_id: parent_id.block_id,
            },
            canonical,
            votes,
            |slot| {
                state
                    .epoch_stakes(catalog.epoch_schedule().get_epoch(slot))
                    .or_else(|| catalog.for_slot(slot))
            },
            store,
        )
    }
    pub fn gossip_len(&self) -> usize {
        self.gossip.len()
    }

    /// The vendored parking vector does not deduplicate repeat observations.
    /// Bound and charge unique input before handing it to the pinned selector.
    pub fn admit_gossip(
        &mut self,
        voter: Pubkey,
        slot: Slot,
        hash: Hash,
        store: &OverlayStore,
    ) -> bool {
        let key = (slot, hash, voter);
        if self.gossip.contains_key(&key) {
            return false;
        }
        if self.gossip.len() >= 1 << 19 {
            self.gossip_capacity_dropped += 1;
            ::metrics::counter!(crate::metrics::GOSSIP_ADMISSION_REJECTED, "reason" => "entry_cap")
                .increment(1);
            return false;
        }
        let budget = store.retention_budget();
        let ceiling = budget.limit() * 3 / 4;
        match budget.reserve_below_as(crate::overlay::RetainedOwner::Gossip, 512, ceiling) {
            Ok(charge) => {
                self.gossip.insert(key, charge);
                true
            }
            Err(error) => {
                self.gossip_capacity_dropped += 1;
                ::metrics::counter!(crate::metrics::GOSSIP_ADMISSION_REJECTED, "reason" => "soft_budget").increment(1);
                if self.gossip_capacity_dropped == 1 {
                    tracing::warn!(
                        reason = "soft_budget",
                        ?error,
                        optional_ceiling = ceiling,
                        global_used_now = budget.used(),
                        global_limit = budget.limit(),
                        gossip_entries = self.gossip.len(),
                        "optional gossip parking admission refused"
                    );
                }
                false
            }
        }
    }

    pub fn record(
        &mut self,
        key: BankKey,
        parent: BankKey,
        canonical: bool,
        store: &OverlayStore,
    ) -> Result<(), OverlayError> {
        assert!(key.0 > parent.0, "executed parent must precede bank");
        if let Some(bank) = self.banks.get(&key) {
            assert_eq!(bank.parent, parent, "executed bank parent changed");
        } else {
            assert!(self.banks.len() < crate::observer::MAX_OBSERVER_BANKS);
            self.banks.insert(
                key,
                FrozenBank {
                    parent,
                    parent_id: None,
                    execution: None,
                    retired_tag: None,
                    state: None,
                    snapshot: None,
                    selection_charge: None,
                    _charge: store
                        .reserve_retained_as(crate::overlay::RetainedOwner::Registry, 4096)?,
                },
            );
        }
        if canonical {
            if let Some(prior) = self.canonical.insert(key.0, key) {
                assert_eq!(prior, key, "canonical bank identity changed");
            }
            self.root.get_or_insert(parent);
        }
        Ok(())
    }

    pub fn contains_ancestor(&self, mut bank: BankKey, ancestor: BankKey) -> bool {
        while bank != ancestor {
            let Some(record) = self.banks.get(&bank) else {
                return false;
            };
            let parent_id = self
                .banks
                .get(&record.parent)
                .and_then(|parent| parent.state.as_ref())
                .map(|parent| parent.id)
                .or_else(|| {
                    self.root
                        .filter(|root| *root == record.parent)
                        .and(self.root_id)
                });
            if record.parent_id.is_none() || record.parent_id != parent_id {
                return false;
            }
            bank = record.parent;
        }
        true
    }

    /// Complete actual path, oldest first. Missing evidence refuses application.
    pub fn path(&self, mut bank: BankKey, root: BankKey) -> Option<Vec<BankKey>> {
        let mut path = Vec::new();
        if !self.contains_ancestor(bank, root) {
            return None;
        }
        while bank != root {
            let record = self.banks.get(&bank)?;
            path.push(bank);
            bank = record.parent;
        }
        path.reverse();
        Some(path)
    }

    /// Pinned optimistic-bank resolution is slot-keyed. Prefer the actual
    /// canonical bank; unresolved concurrent versions do not pick a hash winner.
    pub fn at_slot(&self, slot: Slot) -> Option<BankKey> {
        self.canonical.get(&slot).copied().or_else(|| {
            let mut versions = self
                .banks
                .range((slot, Hash::default())..)
                .take_while(|(key, _)| key.0 == slot)
                .map(|(key, _)| *key);
            let first = versions.next()?;
            versions.next().is_none().then_some(first)
        })
    }

    pub(crate) fn rebase_descendants(
        &mut self,
        driver: &crate::driver::ReplayDriver,
        root: &Arc<crate::driver::FrozenBank>,
        forks: &mut crate::observer::ObserverForks,
        exec_pool: Option<&rayon::ThreadPool>,
    ) -> Result<(), crate::observer_root::RootWriteError> {
        use crate::observer_root::RootWriteError;
        let keys: Vec<_> = self
            .banks
            .keys()
            .copied()
            .filter(|key| *key != (root.id.slot, root.hash))
            .collect();
        // Slots strictly increase along authenticated parents, including skips
        // and same-slot siblings. Each parent has already acquired its new view.
        let width = exec_pool.map_or(1, rayon::ThreadPool::current_num_threads);
        for chunk in keys.chunks(width) {
            let mut prepared = exec_pool.and_then(|pool| {
                driver.prepare_rebase_stakes(
                    chunk.iter().map(|key| self.banks[key].state.as_deref()),
                    root,
                    pool,
                )
            });
            for &key in chunk {
                let record = &self.banks[&key];
                let parent = self
                    .banks
                    .get(&record.parent)
                    .and_then(|bank| bank.state.clone())
                    .ok_or_else(|| RootWriteError::Invalid("rebase parent missing".into()))?;
                let state = record
                    .state
                    .as_ref()
                    .ok_or_else(|| RootWriteError::Invalid("rebase bank state missing".into()))?;
                let next = prepared.as_mut().and_then(|batch| batch.deltas.next());
                let result = (|| -> Result<_, RootWriteError> {
                    let execution =
                        driver.rebase_observer_execution_prepared(state, &parent, root, next)?;
                    let snapshot = execution.bank_snapshot()?;
                    Ok((execution, snapshot))
                })();
                let (execution, snapshot) = match result {
                    Err(RootWriteError::Storage(OverlayError::RetentionExceeded { .. }))
                        if prepared.is_some() =>
                    {
                        // Optional scratch must never change which REQUIRED bank
                        // first fails. Release every pending output and its charge,
                        // then retry this bank in the original serial order. Prior
                        // publications remain intact, including partial failure.
                        drop(prepared.take());
                        let execution = driver.rebase_observer_execution(state, &parent, root)?;
                        let snapshot = execution.bank_snapshot()?;
                        (execution, snapshot)
                    }
                    other => other?,
                };
                let record = self.banks.get_mut(&key).unwrap();
                record.state = Some(execution.frozen_bank());
                record.snapshot = Some(snapshot);
                record.execution = Some(execution);
                // Release this old internal bank before reserving the next one.
                // External snapshots/handles keep their own immutable ownership.
                forks.refresh_rebased_execution(key, record.execution.as_ref());
            }
        }
        Ok(())
    }

    pub fn retire(&mut self, root: BankKey) -> Result<(), evidence::EvidenceError> {
        if self.evidence.initialized() {
            self.evidence.advance_root(
                self.identity(root)
                    .ok_or(evidence::EvidenceError::Invalid("root identity missing"))?,
            )?;
        }
        let retained: Vec<_> = self
            .banks
            .keys()
            .copied()
            .filter(|key| *key != root && !self.contains_ancestor(*key, root))
            .collect();
        for key in retained {
            if let Some(bank) = self.banks.remove(&key)
                && let Some(state) = bank.state
            {
                let tag = bank
                    .execution
                    .as_ref()
                    .map(|execution| execution.metadata.version_tag)
                    .or(bank.retired_tag);
                self.retired_versions.push((state.id, tag));
            }
        }
        self.canonical.retain(|_, key| self.banks.contains_key(key));
        retire_gossip(&mut self.gossip, root.0);
        self.rejected_versions.retain(|(slot, _), _| *slot > root.0);
        self.rejected_candidates
            .retain(|(slot, _), _| *slot > root.0);
        self.rejected_blocks.retain(|id| id.slot > root.0);
        self.duplicate_repairs.retain(|slot, _| *slot > root.0);
        self.root = Some(root);
        self.root_id = self
            .banks
            .get(&root)
            .and_then(|bank| bank.state.as_ref())
            .map(|bank| bank.id);
        Ok(())
    }
}
