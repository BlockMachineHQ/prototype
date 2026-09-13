//! Observer-selected root application through the existing single flush worker.
//! Feed acquires this capability before retained replay and supplies exact frozen
//! ancestry and current confirmation evidence on every root application.
//! The live account-write handoff is `OverlayStore::commit_observer_bank`:
//! stage rooted writes, then seal to the flush queue. `promote_scratch` remains
//! a compatibility/test API and is disabled after this authority transfer.

use std::collections::HashMap;
use std::sync::Arc;

use bm_parity::vendored::heaviest_subtree_fork_choice::SlotHashKey;
use solana_clock::Slot;
use solana_hash::Hash;
use thiserror::Error;

use crate::commitment::CommitmentTracker;
use crate::driver::{FrozenBank, ReplayDriver};
use crate::frozen_banks::evidence::{BankEvidenceLedger, BankIdentity, EvidenceError};
use crate::observer::MAX_OBSERVER_BANKS;
use crate::oracle::{Oracle, Reconcile};
use crate::overlay::{ObserverStoreAuthority, OverlayError};
use crate::status_cache::StatusBankId;

/// Which cadence authorizes one root application.
///
/// Agave parity: a node's durable root (`BankForks::set_root` via
/// `Tower::record_bank_vote` -> `check_and_handle_new_root`) follows the
/// LOCAL tower at its own 31-lockout pace — identically for voting and
/// non-voting nodes — while the cluster `highest_super_majority_root` is a
/// read-side floor for keeping ancestor banks, never a rooting input. The
/// writer therefore accepts two authorizations. Durability and retirement
/// advance at either cadence; the SERVED finalized pointer stays
/// supermajority-gated in the feed (it publishes only the on-path
/// supermajority prefix).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootAuthorization {
    /// Cluster supermajority root from replayed vote-account states: bound
    /// to [`CommitmentTracker`] evidence and independently re-derived from
    /// the source's live vote accounts.
    Supermajority,
    /// Agave local-root parity: the vendored tower rooted `root` by
    /// 31-lockout eviction while voting `voted` on the HSF-heaviest chain;
    /// `voted` must be the application source. The writer cannot
    /// re-simulate the tower (upstream trusts `record_bank_vote` the same
    /// way); the exact-ancestry, confirmed-crossing, duplicate and oracle
    /// checks below remain the durable-write gate. One accepted widening:
    /// late-arriving confirmation evidence for an already-towered slot is
    /// checked by the confirmed-chain lineage, not this interval.
    Tower { voted: SlotHashKey },
}

#[derive(Debug, Error)]
pub enum RootWriteError {
    #[error("observer root validation: {0}")]
    Invalid(String),
    #[error("authenticated root/confirmed contradiction: {0}")]
    Contradiction(String),
    #[error("rooted bank hash mismatch at {slot}: computed {computed}, cluster {cluster}")]
    BankHashMismatch {
        slot: Slot,
        computed: Hash,
        cluster: Hash,
    },
    #[error(transparent)]
    Storage(#[from] OverlayError),
    #[error("observer root publication/adoption: {0}")]
    State(String),
    #[error("observer root writer is terminal after a failed application")]
    Failed,
}

/// One-way authority transfer acquired inside the production feed thread.
/// Only retained execution is allowed through driver() after enable. Dropping
/// this capability never re-enables canonical staging or repairs a failed store.
pub struct ObserverRootWriter<'a> {
    driver: &'a ReplayDriver,
    authority: ObserverStoreAuthority,
    root: Arc<FrozenBank>,
    oracle: Oracle,
    failed: bool,
}

impl<'a> ObserverRootWriter<'a> {
    pub fn enable(driver: &'a mut ReplayDriver) -> Result<Self, RootWriteError> {
        let root = driver
            .observer_root_ready()
            .map_err(RootWriteError::Invalid)?;
        let catalog = driver.epoch_stake_catalog();
        let oracle = if let Some(blob) = driver
            .store
            .base()
            .checkpoint_section(crate::oracle::CHECKPOINT_SECTION)
        {
            Oracle::restore_with_catalog(&blob, root.id.slot, catalog, None)
                .map_err(RootWriteError::Invalid)?
        } else {
            if driver.store.base().checkpoint_slot().is_some() {
                return Err(RootWriteError::Invalid(
                    "resume lacks the required rooted oracle checkpoint".into(),
                ));
            }
            let mut oracle = Oracle::new_with_catalog(root.id.slot, catalog);
            oracle.observe_computed(root.id.slot, root.hash);
            oracle
        };
        let authority = driver.store.enable_observer_authority(root.id.slot)?;
        Ok(Self {
            driver,
            authority,
            root,
            oracle,
            failed: false,
        })
    }

    pub fn driver(&self) -> &'a ReplayDriver {
        self.driver
    }
    pub fn root(&self) -> &Arc<FrozenBank> {
        &self.root
    }

    pub fn oracle(&self) -> &Oracle {
        &self.oracle
    }

    /// `source` is the coordinator-selected frozen bank. `banks` must contain
    /// every intermediate ancestor needed by root and source. Known future
    /// confirmations are checked when their frozen ancestry is available;
    /// pending future evidence is retained by the caller, not a root prerequisite.
    /// Irrelevant siblings may be present; they are never staged.
    /// Evidence is independently checked against the source's unsimulated live
    /// vote accounts with the existing pinned root aggregation implementation.
    pub fn apply_root(
        &mut self,
        root: &Arc<FrozenBank>,
        source: &Arc<FrozenBank>,
        banks: &[Arc<FrozenBank>],
        evidence: &CommitmentTracker,
    ) -> Result<bool, RootWriteError> {
        self.apply_authorized_root(
            root,
            source,
            banks,
            evidence,
            RootAuthorization::Supermajority,
        )
    }

    /// [`Self::apply_root`] with an explicit authorization cadence: the
    /// cluster supermajority root (evidence-bound) or the simulated tower's
    /// local root (agave `check_and_handle_new_root` parity — see
    /// [`RootAuthorization`]). Every lineage/confirmation/oracle check
    /// applies identically at either cadence; only the decision-evidence
    /// binding differs.
    pub fn apply_authorized_root(
        &mut self,
        root: &Arc<FrozenBank>,
        source: &Arc<FrozenBank>,
        banks: &[Arc<FrozenBank>],
        evidence: &CommitmentTracker,
        authorization: RootAuthorization,
    ) -> Result<bool, RootWriteError> {
        let mut wall =
            crate::wall_metrics::Wall::new("root_write", crate::wall_metrics::ROOT_WRITE);
        if self.failed {
            return Err(RootWriteError::Failed);
        }
        if let Err(error) = self.driver.store.check_flush_worker() {
            self.poison();
            return Err(error.into());
        }
        if self.driver.current_bank_id() != self.root.id
            || self.driver.chain_head() != (self.root.id.slot, self.root.hash)
            || self.driver.current_slot() != self.root.id.slot
            || self.driver.applied_root() != self.root.id.slot
            || self.driver.active_scratch().is_some()
            || self.driver.is_speculative()
        {
            return Err(RootWriteError::Invalid(
                "rooted execution workspace changed outside its authority".into(),
            ));
        }
        if banks.len() > MAX_OBSERVER_BANKS {
            return Err(RootWriteError::Invalid(
                "root inventory exceeds retention bound".into(),
            ));
        }
        if evidence.evidence_failed() {
            return Err(RootWriteError::Invalid(
                "confirmation evidence was lost".into(),
            ));
        }
        let prior = self.root.clone();
        let mut inventory = HashMap::new();
        for bank in std::iter::once(&prior).chain(banks).chain([root, source]) {
            self.driver
                .validate_observer_bank(bank, false)
                .map_err(RootWriteError::Invalid)?;
            if let Some(prior) = inventory.insert(bank.id, bank.as_ref())
                && prior.hash != bank.hash
            {
                return Err(RootWriteError::Invalid(
                    "one protocol bank has conflicting frozen hashes".into(),
                ));
            }
        }
        let root_path = path_to(root, &self.root, &inventory)?;
        path_to(source, root, &inventory)?;
        let source_path = path_to(source, &self.root, &inventory)?;
        for bank in root_path.iter().chain(&source_path) {
            self.driver
                .validate_observer_bank(bank, true)
                .map_err(RootWriteError::Invalid)?;
        }
        let repeated = root.id == self.root.id && root.hash == self.root.hash;
        // A repeated root already has durable authority. A new proposal must
        // prove its authorization before evidence can be contradictory.
        if !repeated {
            match authorization {
                RootAuthorization::Supermajority => {
                    if evidence.supermajority_root() != root.id.slot
                        || evidence.root_source_bank() != Some((source.id.slot, source.hash))
                    {
                        return Err(RootWriteError::Invalid(
                            "root decision does not bind the selected source and target".into(),
                        ));
                    }
                    let (roots, total) = self
                        .driver
                        .observer_root_votes(source)
                        .map_err(RootWriteError::Invalid)?;
                    let mut actual = CommitmentTracker::new(
                        self.root.id.slot,
                        self.driver.epoch_stake_catalog(),
                    );
                    actual.observe_bank_roots((source.id.slot, source.hash), roots, total);
                    if actual.supermajority_root() != root.id.slot
                        || actual.root_source_bank() != Some((source.id.slot, source.hash))
                    {
                        return Err(RootWriteError::Invalid(
                            "selected bank's live vote state does not prove this root".into(),
                        ));
                    }
                }
                RootAuthorization::Tower { voted } => {
                    // The tower's eviction evidence must bind exactly this
                    // application: the voted bank is the source and the root
                    // is the evicted slot below it (structurally proven on
                    // the resolved path by `path_to` above).
                    if (source.id.slot, source.hash) != voted || root.id.slot >= source.id.slot {
                        return Err(RootWriteError::Invalid(
                            "tower authorization does not bind the voted source and evicted root"
                                .into(),
                        ));
                    }
                }
            }
        }
        // The complete root path proves both hashes and skipped slots in the
        // unadjudicated interval. No losing-bank object is needed. Do this first
        // so unresolved future evidence cannot mask a definitive contradiction.
        for (slot, hash) in evidence.confirmed_entries() {
            if slot < prior.id.slot || slot > root.id.slot {
                continue;
            }
            if !std::iter::once(prior.as_ref())
                .chain(root_path.iter().copied())
                .any(|bank| bank.id.slot == slot && bank.hash == hash)
            {
                self.poison();
                return Err(RootWriteError::Contradiction(format!(
                    "root {}/{}, confirmed {slot}/{hash}",
                    root.id.slot, root.hash
                )));
            }
        }
        // Future crossings can precede local freeze or ancestry availability.
        // Defer only unresolved cases; never consume or invent their evidence.
        'future_confirmation: for (slot, hash) in evidence.confirmed_entries() {
            if slot <= root.id.slot {
                continue;
            }
            let mut matching = inventory
                .values()
                .filter(|bank| bank.id.slot == slot && bank.hash == hash);
            let Some(confirmed) = matching.next() else {
                continue;
            };
            if matching.next().is_some() {
                continue;
            }
            let mut cursor = *confirmed;
            while cursor.id.slot > root.id.slot {
                let Some(metadata) = cursor.completion() else {
                    continue 'future_confirmation;
                };
                let parent_id = StatusBankId {
                    slot: metadata.parent_slot,
                    block_id: metadata.parent_block_id,
                };
                let Some(parent) = inventory.get(&parent_id) else {
                    continue 'future_confirmation;
                };
                if parent_id.slot >= cursor.id.slot || cursor.parent_hash() != Some(parent.hash) {
                    continue 'future_confirmation;
                }
                cursor = parent;
            }
            if (cursor.id, cursor.hash) != (root.id, root.hash) {
                self.poison();
                return Err(RootWriteError::Contradiction(format!(
                    "root {}/{}, confirmed {slot}/{hash}",
                    root.id.slot, root.hash
                )));
            }
        }
        // Agave's duplicate verifier adjudicates versions at the SAME slot.
        // An unrelated duplicate-only fork can expire/orphan, even below the new
        // root; its bank need not be retained just to validate this proposal.
        for bank in std::iter::once(prior.as_ref()).chain(source_path.iter().copied()) {
            if evidence
                .duplicate_hash(bank.id.slot)
                .is_some_and(|hash| hash != bank.hash)
            {
                return Err(RootWriteError::Invalid(
                    "selected lineage contains a rejected same-slot version".into(),
                ));
            }
        }
        for bank in &root_path {
            if bank.accounts.parent_view().is_none() {
                return Err(RootWriteError::Invalid(
                    "unrooted bank has no frozen account delta".into(),
                ));
            }
        }
        // Reuse the identity-qualified oracle verifier on this exact source
        // lineage. No global slot-only computed map or losing votes authorize
        // the writes below, and every mismatch is rejected before submission.
        wall.enter(1);
        let mut ledger = BankEvidenceLedger::default();
        let mut parent = BankIdentity::of(&self.root);
        ledger
            .seed(parent, &self.driver.store)
            .map_err(|e| RootWriteError::Invalid(e.to_string()))?;
        let schedule = self.driver.epoch_schedule();
        for bank in &source_path {
            let identity = BankIdentity::of(bank);
            ledger
                .record(
                    identity,
                    parent,
                    false,
                    bank.oracle_votes(),
                    |slot| bank.epoch_stakes(schedule.get_epoch(slot)),
                    &self.driver.store,
                )
                .map_err(|e| RootWriteError::Invalid(e.to_string()))?;
            parent = identity;
        }
        let proof = match ledger.root_projection(
            BankIdentity::of(root),
            BankIdentity::of(source),
            &self.driver.store,
        ) {
            Ok(proof) => proof,
            Err(EvidenceError::Mismatch { bank, attested }) => {
                self.poison();
                // This proof has its own bank population; do not add its
                // failures to the persistent oracle's computed accounting.
                return Err(RootWriteError::BankHashMismatch {
                    slot: bank.slot,
                    computed: bank.bank_hash,
                    cluster: attested,
                });
            }
            Err(error) => return Err(RootWriteError::Invalid(error.to_string())),
        };
        proof
            .verify_root(root)
            .map_err(|e| RootWriteError::Invalid(e.to_string()))?;
        if proof.root() != BankIdentity::of(root)
            || proof.evidence_tip() != BankIdentity::of(source)
            || !proof
                .banks()
                .iter()
                .map(|bank| bank.identity)
                .eq(std::iter::once(BankIdentity::of(&prior))
                    .chain(root_path.iter().map(|bank| BankIdentity::of(bank))))
        {
            return Err(RootWriteError::Invalid(
                "oracle proof differs from the account root path".into(),
            ));
        }
        if repeated {
            wall.outcome("repeated");
            return Ok(false);
        }
        // No mutation above. From the first submission onward, any failure is
        // terminal: a durable prefix must never acquire a reusable checkpoint.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<(), RootWriteError> {
                wall.enter(2);
                for bank in &root_path {
                    let mut writes: Vec<_> = bank
                        .accounts
                        .root_delta()
                        .iter()
                        .map(|(key, delta)| {
                            (
                                *key,
                                match delta {
                                    crate::observer::ScratchDelta::Write(account) => {
                                        account.clone()
                                    }
                                    crate::observer::ScratchDelta::Delete => {
                                        solana_account::AccountSharedData::default()
                                    }
                                },
                            )
                        })
                        .collect();
                    writes.sort_unstable_by_key(|(key, _)| *key);
                    self.driver.store.commit_observer_bank(
                        &self.authority,
                        bank.id.slot,
                        writes,
                    )?;
                }
                wall.enter(3);
                self.driver.store.drain_for_fatal_evidence()?;
                wall.enter(4);
                self.driver
                    .adopt_observer_root(root)
                    .map_err(RootWriteError::State)?;
                // Computed hashes stop at the root. Successfully executed source
                // votes also reconcile older computed hashes still retained by
                // the persistent oracle. Only this selected source lineage enters
                // the checkpoint; the prior root is not a vote-age cutoff.
                wall.enter(5);
                for bank in &root_path {
                    if let Some(Reconcile::Mismatch {
                        slot,
                        computed,
                        cluster,
                    }) = self.oracle.observe_computed(bank.id.slot, bank.hash)
                    {
                        metrics::counter!(crate::metrics::BANKHASH_MISMATCHED)
                            .absolute(self.oracle.stats().mismatched);
                        return Err(RootWriteError::BankHashMismatch {
                            slot,
                            computed,
                            cluster,
                        });
                    }
                }
                for bank in &source_path {
                    for &(voter, slot, hash) in bank.oracle_votes() {
                        // Retention may have advanced while recording the root
                        // path above. Rescanned source banks are safe: Oracle's
                        // voter/hash cap and reconciled latch deduplicate intake.
                        if slot >= self.oracle.floor()
                            && slot <= root.id.slot
                            && let Some(Reconcile::Mismatch {
                                slot,
                                computed,
                                cluster,
                            }) = self.oracle.observe_cluster_vote(voter, slot, hash)
                        {
                            metrics::counter!(crate::metrics::BANKHASH_MISMATCHED)
                                .absolute(self.oracle.stats().mismatched);
                            return Err(RootWriteError::BankHashMismatch {
                                slot,
                                computed,
                                cluster,
                            });
                        }
                    }
                }
                // Re-anchor the accepted root, bounding future account/cache depth.
                wall.enter(6);
                self.root = self.driver.pin_current_bank()?;
                Ok(())
            },
        ));
        wall.enter(7);
        match result {
            Ok(Ok(())) => {
                wall.outcome("applied");
                Ok(true)
            }
            Ok(Err(error)) => {
                self.poison();
                Err(error)
            }
            Err(panic) => {
                self.poison();
                std::panic::resume_unwind(panic)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn rebase_descendants(
        &mut self,
        banks: &mut crate::frozen_banks::FrozenBanks,
        forks: &mut crate::observer::ObserverForks,
    ) -> Result<(), RootWriteError> {
        self.rebase_descendants_with_pool(banks, forks, None)
    }

    pub(crate) fn rebase_descendants_with_pool(
        &mut self,
        banks: &mut crate::frozen_banks::FrozenBanks,
        forks: &mut crate::observer::ObserverForks,
        exec_pool: Option<&rayon::ThreadPool>,
    ) -> Result<(), RootWriteError> {
        if self.failed {
            return Err(RootWriteError::Failed);
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            banks.rebase_descendants(self.driver, &self.root, forks, exec_pool)
        }));
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                self.poison();
                Err(error)
            }
            Err(panic) => {
                self.poison();
                std::panic::resume_unwind(panic)
            }
        }
    }

    /// Queue and drain the FIFO checkpoint barrier. Main owns final metadata
    /// publication after joining mandatory workers and checking their failures.
    pub fn finish(mut self) -> Result<(), RootWriteError> {
        if self.failed {
            return Err(RootWriteError::Failed);
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<(), RootWriteError> {
                self.driver.store.drain_for_fatal_evidence()?;
                if self.driver.current_bank_id() != self.root.id
                    || self.driver.chain_head() != (self.root.id.slot, self.root.hash)
                    || self.driver.current_slot() != self.root.id.slot
                    || self.driver.applied_root() != self.root.id.slot
                    || self.driver.active_scratch().is_some()
                    || self.driver.is_speculative()
                {
                    return Err(RootWriteError::State(
                        "checkpoint workspace no longer matches selected root".into(),
                    ));
                }
                let mut checkpoint = self.driver.shutdown_checkpoint(self.root.id.slot);
                checkpoint.sections.push((
                    crate::oracle::CHECKPOINT_SECTION.into(),
                    self.oracle.checkpoint_blob(),
                ));
                self.driver.store.checkpoint_observer(
                    &self.authority,
                    self.root.id.slot,
                    checkpoint,
                )?;
                self.driver.store.drain_for_fatal_evidence()?;
                Ok(())
            },
        ));
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                self.poison();
                Err(error)
            }
            Err(panic) => {
                self.poison();
                std::panic::resume_unwind(panic)
            }
        }
    }

    fn poison(&mut self) {
        self.failed = true;
        if let Err(error) = self.driver.store.base().record_fatal_exit() {
            tracing::error!(%error, "failed to mark observer root writer terminal");
        }
    }
}

fn path_to<'a>(
    leaf: &'a FrozenBank,
    root: &FrozenBank,
    banks: &HashMap<StatusBankId, &'a FrozenBank>,
) -> Result<Vec<&'a FrozenBank>, RootWriteError> {
    let mut cursor = leaf;
    let mut path = Vec::new();
    while (cursor.id, cursor.hash) != (root.id, root.hash) {
        if cursor.id.slot <= root.id.slot {
            return Err(RootWriteError::Invalid(
                "bank is outside the exact root ancestry".into(),
            ));
        }
        let metadata = cursor
            .completion()
            .ok_or_else(|| RootWriteError::Invalid("missing executed parent metadata".into()))?;
        let parent_id = StatusBankId {
            slot: metadata.parent_slot,
            block_id: metadata.parent_block_id,
        };
        let parent = banks
            .get(&parent_id)
            .ok_or_else(|| RootWriteError::Invalid("incomplete executed ancestry".into()))?;
        if parent_id.slot >= cursor.id.slot || cursor.parent_hash() != Some(parent.hash) {
            return Err(RootWriteError::Invalid(
                "executed parent hash or slot mismatch".into(),
            ));
        }
        if let Some(view) = cursor.accounts.parent_view()
            && view.slot != parent_id.slot
        {
            return Err(RootWriteError::Invalid(
                "frozen account parent mismatch".into(),
            ));
        }
        path.push(cursor);
        cursor = parent;
    }
    path.reverse();
    Ok(path)
}

#[cfg(test)]
mod tests {
    include!("reward_restart_integration_tests.rs");
    use super::*;
    use crate::driver::{
        BankHashSeed, DriverSeed, EpochSource, EpochStakes, ResumeSeed, SlotHistory,
    };
    use crate::stakes::{ReplayStakesCache, ReplayStakesSeed};
    use crate::status_cache::BranchStatusCache;
    use bm_store::{AccountsStore, IndexEntry};
    use solana_account::{Account, AccountSharedData, ReadableAccount, WritableAccount};
    use solana_clock::{Clock, Epoch, Slot};
    use solana_epoch_schedule::EpochSchedule;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_pubkey::Pubkey;
    use solana_sdk_ids::sysvar;
    use solana_signer::Signer;
    use solana_stake_interface::{
        stake_flags::StakeFlags,
        stake_history::StakeHistory,
        state::{Delegation, Meta, Stake, StakeStateV2},
    };
    use solana_vote_program::vote_state::{
        Lockout, TowerSync, VoteInit, VoteStateV3, VoteStateVersions,
    };
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };

    type VoteRows = HashMap<Pubkey, (u64, AccountSharedData)>;

    struct Source {
        rows: Mutex<BTreeMap<Epoch, VoteRows>>,
        schedule: EpochSchedule,
        catalog: bm_shred::EpochStakeCatalog,
        fail: AtomicBool,
    }

    impl EpochSource for Source {
        fn epoch_stakes(&self, epoch: Epoch) -> Option<EpochStakes> {
            self.prepare_epoch(epoch, self.rows.lock().unwrap().get(&epoch)?)
                .ok()
                .map(|(stakes, _)| stakes)
        }
        fn epoch_vote_accounts(&self, epoch: Epoch) -> Option<HashMap<Pubkey, AccountSharedData>> {
            Some(
                self.rows
                    .lock()
                    .unwrap()
                    .get(&epoch)?
                    .iter()
                    .map(|(key, (_, account))| (*key, account.clone()))
                    .collect(),
            )
        }
        fn prepare_epoch(
            &self,
            epoch: Epoch,
            rows: &VoteRows,
        ) -> Result<(EpochStakes, Arc<bm_shred::EpochStakeContext>), String> {
            let records = rows
                .iter()
                .filter(|(_, (stake, _))| *stake != 0)
                .map(|(key, (stake, account))| {
                    let vote =
                        solana_vote::vote_account::VoteAccount::try_from(account.clone()).unwrap();
                    bm_shred::EpochStakeRecord {
                        vote_pubkey: *key,
                        stake: *stake,
                        authorized_voter: *vote
                            .vote_state_view()
                            .get_authorized_voter(epoch)
                            .unwrap(),
                    }
                })
                .collect();
            let context =
                bm_shred::EpochStakeContext::new(epoch, records).map_err(|e| e.to_string())?;
            let (key, (_, account)) = rows.iter().find(|(_, (stake, _))| *stake > 0).unwrap();
            let vote = solana_vote::vote_account::VoteAccount::try_from(account.clone()).unwrap();
            let node = *vote.vote_state_view().node_pubkey();
            let start = self.schedule.get_first_slot_in_epoch(epoch);
            Ok((
                EpochStakes {
                    vote_stakes: rows
                        .iter()
                        .map(|(key, (stake, _))| (*key, (*stake, ())))
                        .collect(),
                    total_stake: context.total_stake().get(),
                    leaders: (start..start + self.schedule.get_slots_in_epoch(epoch))
                        .map(|slot| {
                            (
                                slot,
                                solana_leader_schedule::SlotLeader {
                                    id: node,
                                    vote_address: *key,
                                },
                            )
                        })
                        .collect(),
                },
                Arc::new(context),
            ))
        }
        fn publish_epoch(&self, epoch: Epoch, rows: VoteRows) -> Result<(), String> {
            if self.fail.load(Ordering::Acquire) {
                return Err("injected rooted artifact publication failure".into());
            }
            let (_, context) = self.prepare_epoch(epoch, &rows)?;
            self.catalog
                .publish((*context).clone())
                .map_err(|e| e.to_string())?;
            self.rows.lock().unwrap().insert(epoch, rows);
            Ok(())
        }
        fn checkpoint_blob(&self) -> Vec<u8> {
            bincode::serialize(&*self.rows.lock().unwrap()).unwrap()
        }
        fn extend_sigverify(&self, _epoch: Epoch) {}
    }

    struct Fixture {
        dir: PathBuf,
        accounts: HashMap<Pubkey, AccountSharedData>,
        stakes: ReplayStakesSeed,
        schedule: EpochSchedule,
        node: Keypair,
        voter: Keypair,
        vote: Keypair,
        other_vote: Option<Keypair>,
        payer: Keypair,
        drain: Keypair,
        winner: Pubkey,
        winner_signer: Keypair,
        sink: Pubkey,
        loser: Pubkey,
        root_id: StatusBankId,
        root_hash: Hash,
        parent_hash: Hash,
        genesis_hash: Hash,
        last_hash: Hash,
        lt_hash: [u16; 1024],
    }

    impl Fixture {
        fn new(slots_per_epoch: u64) -> Self {
            Self::with_split_stake(slots_per_epoch, false)
        }

        fn with_split_stake(slots_per_epoch: u64, split: bool) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "bm-observer-root-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let (node, voter, vote, payer, drain) = (
                Keypair::new(),
                Keypair::new(),
                Keypair::new(),
                Keypair::new(),
                Keypair::new(),
            );
            let schedule = EpochSchedule::custom(slots_per_epoch, slots_per_epoch, false);
            let rent = solana_rent::Rent::default();
            let sysvar_account = |data: Vec<u8>| {
                AccountSharedData::from(Account {
                    lamports: rent.minimum_balance(data.len()),
                    data,
                    owner: sysvar::id(),
                    executable: false,
                    rent_epoch: 0,
                })
            };
            let genesis_hash = Hash::new_unique();
            let last_hash = solana_entry::entry::create_ticks(1, 1, genesis_hash)[0].hash;
            let parent_hash = Hash::new_unique();
            let clock = Clock {
                slot: 1,
                epoch: 0,
                leader_schedule_epoch: 1,
                unix_timestamp: 1_600_000_000,
                epoch_start_timestamp: 1_600_000_000,
            };
            let mut history = SlotHistory::default();
            history.add(1);
            let mut slot_hashes =
                bincode::serialize(&solana_slot_hashes::SlotHashes::new(&[(0, parent_hash)]))
                    .unwrap();
            slot_hashes.resize(solana_slot_hashes::SIZE, 0);
            let mut stake_history = bincode::serialize(&StakeHistory::default()).unwrap();
            stake_history.resize(solana_stake_interface::stake_history::SIZE, 0);
            let mut recent = vec![0; 6008];
            recent[..8].copy_from_slice(&2u64.to_le_bytes());
            for (index, hash) in [last_hash, genesis_hash].iter().enumerate() {
                recent[8 + index * 40..40 + index * 40].copy_from_slice(hash.as_ref());
                recent[40 + index * 40..48 + index * 40].copy_from_slice(&5000u64.to_le_bytes());
            }
            let mut accounts = HashMap::from([
                (
                    sysvar::clock::id(),
                    sysvar_account(bincode::serialize(&clock).unwrap()),
                ),
                (
                    sysvar::rent::id(),
                    sysvar_account(bincode::serialize(&rent).unwrap()),
                ),
                (
                    sysvar::epoch_schedule::id(),
                    sysvar_account(bincode::serialize(&schedule).unwrap()),
                ),
                (
                    sysvar::slot_history::id(),
                    sysvar_account(bincode::serialize(&history).unwrap()),
                ),
                (sysvar::slot_hashes::id(), sysvar_account(slot_hashes)),
                (sysvar::stake_history::id(), sysvar_account(stake_history)),
                (sysvar::recent_blockhashes::id(), sysvar_account(recent)),
            ]);
            for key in [node.pubkey(), payer.pubkey(), drain.pubkey()] {
                accounts.insert(
                    key,
                    AccountSharedData::new(50_000_000, 0, &solana_sdk_ids::system_program::id()),
                );
            }
            accounts.insert(
                Pubkey::new_unique(),
                AccountSharedData::new(
                    1_000_000_000_000_000,
                    0,
                    &solana_sdk_ids::system_program::id(),
                ),
            );
            for program in [
                solana_sdk_ids::system_program::id(),
                solana_sdk_ids::vote::id(),
            ] {
                let mut account =
                    AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
                account.set_executable(true);
                accounts.insert(program, account);
            }
            let mut vote_state = VoteStateV3::new(
                &VoteInit {
                    node_pubkey: node.pubkey(),
                    authorized_voter: voter.pubkey(),
                    authorized_withdrawer: voter.pubkey(),
                    commission: 0,
                },
                &clock,
            );
            vote_state.epoch_credits = vec![(0, 10, 0)];
            let mut vote_account = AccountSharedData::new(
                50_000_000,
                VoteStateV3::size_of(),
                &solana_sdk_ids::vote::id(),
            );
            VoteStateV3::serialize(
                &VoteStateVersions::new_v3(vote_state),
                vote_account.data_as_mut_slice(),
            )
            .unwrap();
            let other_vote = split.then(Keypair::new);
            let mut stakes = ReplayStakesSeed {
                vote_accounts: HashMap::new(),
                stake_delegations: Vec::new(),
                unused: 0,
                epoch: 0,
                stake_history: StakeHistory::default(),
            };
            for (index, vote) in std::iter::once(&vote).chain(other_vote.iter()).enumerate() {
                let amount = if split {
                    [60_000_000, 40_000_000][index]
                } else {
                    100_000_000
                };
                accounts.insert(vote.pubkey(), vote_account.clone());
                stakes
                    .vote_accounts
                    .insert(vote.pubkey(), (amount, vote_account.clone()));
                let stake_key = Pubkey::new_unique();
                let delegation = Delegation::new(&vote.pubkey(), amount, Epoch::MAX);
                let mut stake = AccountSharedData::new(
                    amount + 3_000_000,
                    StakeStateV2::size_of(),
                    &solana_sdk_ids::stake::id(),
                );
                bincode::serialize_into(
                    stake.data_as_mut_slice(),
                    &StakeStateV2::Stake(
                        Meta::default(),
                        Stake {
                            delegation,
                            credits_observed: 0,
                        },
                        StakeFlags::empty(),
                    ),
                )
                .unwrap();
                accounts.insert(stake_key, stake);
                stakes.stake_delegations.push((stake_key, delegation));
            }
            let mut lt = crate::bankhash::AccountsLtHash::from_seed([0; 1024]);
            for (key, account) in &accounts {
                lt.apply(key, None, Some(account));
            }
            let mut lt_hash = [0; 1024];
            for (word, bytes) in lt_hash.iter_mut().zip(lt.to_bytes().as_chunks::<2>().0) {
                *word = u16::from_le_bytes(*bytes);
            }
            let root_hash = crate::bankhash::bank_hash(
                &parent_hash,
                0,
                &last_hash,
                &lt,
                &solana_hard_forks::HardForks::default(),
                1,
                0,
            );
            let winner_signer = Keypair::new();
            let result = Self {
                dir,
                accounts,
                stakes,
                schedule,
                node,
                voter,
                vote,
                other_vote,
                payer,
                drain,
                winner: winner_signer.pubkey(),
                winner_signer,
                sink: Pubkey::new_unique(),
                loser: Pubkey::new_unique(),
                root_id: StatusBankId {
                    slot: 1,
                    block_id: Hash::new_unique(),
                },
                root_hash,
                parent_hash,
                genesis_hash,
                last_hash,
                lt_hash,
            };
            result.write_base();
            result
        }

        /// `writer.finish()` only queues and drains the checkpoint barrier;
        /// the final metadata publication (production: main after joining all
        /// mandatory workers) must run before the store may be reopened.
        fn persist_clean_shutdown(
            driver: ReplayDriver,
            worker: crate::overlay::OverlayFlushWorker,
        ) {
            let base = driver.store.base().clone();
            drop(driver);
            worker.join().unwrap();
            base.persist_on_shutdown().unwrap();
        }

        fn write_base(&self) {
            let db = self.dir.join("db");
            let directory = bm_store::accounts_dir(&db).unwrap();
            let mut bytes = Vec::new();
            let mut shards: BTreeMap<u8, Vec<IndexEntry>> = BTreeMap::new();
            for (key, account) in &self.accounts {
                let offset = bytes.len() as u64;
                bytes.extend(0u64.to_le_bytes());
                bytes.extend((account.data().len() as u64).to_le_bytes());
                bytes.extend(key.as_ref());
                bytes.extend(account.lamports().to_le_bytes());
                bytes.extend(account.rent_epoch().to_le_bytes());
                bytes.extend(account.owner().as_ref());
                bytes.push(account.executable() as u8);
                bytes.extend([0; 7]);
                bytes.extend([0; 32]);
                bytes.extend(account.data());
                bytes.resize(bytes.len().next_multiple_of(8), 0);
                shards.entry(key.as_ref()[0]).or_default().push(IndexEntry {
                    pubkey: key.to_bytes(),
                    av_index: 0,
                    _pad: 0,
                    offset,
                });
            }
            std::fs::write(directory.join("1.0"), bytes).unwrap();
            for (shard, mut entries) in shards {
                entries.sort_unstable_by_key(|entry| entry.pubkey);
                bm_store::write_base_shard_index(&db, shard, &entries).unwrap();
            }
            bm_store::write_base_registry(&db, &["1.0".into()]).unwrap();
            bm_store::write_bootstrap_meta(&db, 1).unwrap();
        }

        fn open(
            &self,
        ) -> (
            ReplayDriver,
            crate::overlay::OverlayFlushWorker,
            Arc<Source>,
        ) {
            let store = Arc::new(AccountsStore::open(&self.dir.join("db")).unwrap());
            let slot = store.bank_slot();
            let clock: Clock =
                bincode::deserialize(&store.get(&sysvar::clock::id()).unwrap().unwrap().data)
                    .unwrap();
            let initial = self.stakes.vote_accounts.clone();
            let rows = store
                .checkpoint_section(crate::driver::EPOCH_SOURCE_CHECKPOINT_SECTION)
                .map(|blob| bincode::deserialize(&blob).unwrap())
                .unwrap_or_else(|| BTreeMap::from([(0, initial.clone()), (1, initial)]));
            let catalog = bm_shred::EpochStakeCatalog::new(self.schedule.clone());
            let source = Arc::new(Source {
                rows: Mutex::new(rows),
                schedule: self.schedule.clone(),
                catalog: catalog.clone(),
                fail: AtomicBool::new(false),
            });
            let mut leaders = HashMap::new();
            for (&epoch, rows) in source.rows.lock().unwrap().iter() {
                let (stakes, context) = source.prepare_epoch(epoch, rows).unwrap();
                catalog.publish((*context).clone()).unwrap();
                leaders.extend(stakes.leaders);
            }
            let cache = Arc::new(
                ReplayStakesCache::from_seed(self.stakes.clone(), false, |key| {
                    self.accounts.get(key).cloned()
                })
                .unwrap(),
            );
            let epoch_stakes = source.epoch_stakes(clock.epoch).unwrap().vote_stakes;
            let seed = if store.checkpoint_slot().is_some() {
                DriverSeed::Resume(Box::new(ResumeSeed {
                    tick_height: slot + 1,
                    max_tick_height: slot + 1,
                    fee_governor: bincode::deserialize(
                        &store
                            .checkpoint_section(crate::fee_governor::CHECKPOINT_SECTION)
                            .unwrap(),
                    )
                    .unwrap(),
                    resume_slot: slot,
                    accounts_lt_hash_bytes: store.lt_hash_blob().unwrap(),
                    bank_hashes_bytes: store.bank_hashes_blob().unwrap(),
                    recent_blockhashes_bytes: store.recent_blockhashes_blob().unwrap(),
                    ns_per_slot: 400_000_000,
                    ticks_per_slot: 1,
                    hashes_per_tick: None,
                    epoch_stakes,
                    leaders: Arc::new(leaders),
                    running_state: bincode::deserialize(&store.running_state_blob().unwrap())
                        .unwrap(),
                    inflation: bincode::deserialize(
                        &store
                            .checkpoint_section(crate::driver::INFLATION_CHECKPOINT_SECTION)
                            .unwrap(),
                    )
                    .unwrap(),
                    slots_per_year: 78_892_314.984,
                    hard_forks: vec![],
                }))
            } else {
                DriverSeed::Manifest(Box::new(BankHashSeed {
                    tick_height: 2,
                    max_tick_height: 2,
                    fee_governor: Default::default(),
                    snapshot_slot: 1,
                    accounts_lt_hash: self.lt_hash,
                    bank_hash: self.root_hash,
                    parent_hash: self.parent_hash,
                    parent_slot: 0,
                    signature_count: 0,
                    last_blockhash: self.last_hash,
                    ns_per_slot: 400_000_000,
                    ticks_per_slot: 1,
                    hashes_per_tick: None,
                    epoch_stakes,
                    leaders: Arc::new(leaders),
                    capitalization: self.accounts.values().map(|a| a.lamports()).sum(),
                    block_height: 1,
                    inflation: solana_inflation::Inflation::default(),
                    slots_per_year: 78_892_314.984,
                    recent_blockhashes: vec![self.last_hash, self.genesis_hash],
                    hard_forks: vec![],
                }))
            };
            let (overlay, worker) = crate::overlay::OverlayStore::spawn(store.clone(), 1 << 20);
            let mut driver = ReplayDriver::new(
                Arc::new(overlay),
                clock,
                self.schedule.clone(),
                catalog,
                Some(cache),
                seed,
            );
            let delta = store.delta_accounts().unwrap();
            driver
                .initialize_stakes_cache_from_durable_delta(
                    delta.live.into_iter().map(|(key, a)| {
                        (
                            key,
                            AccountSharedData::from(Account {
                                lamports: a.lamports,
                                data: a.data.to_vec(),
                                owner: a.owner,
                                executable: a.executable,
                                rent_epoch: a.rent_epoch,
                            }),
                        )
                    }),
                    delta.tombstones,
                    store
                        .checkpoint_section(crate::stakes::CHECKPOINT_SECTION)
                        .as_deref(),
                )
                .unwrap();
            let history: SlotHistory = bincode::deserialize(
                &store
                    .get(&sysvar::slot_history::id())
                    .unwrap()
                    .unwrap()
                    .data,
            )
            .unwrap();
            let (status, parent_slot, ages) = if let Some(blob) =
                store.checkpoint_section(crate::status_cache::STATUS_CACHE_CHECKPOINT_SECTION)
            {
                let root: crate::driver::ExecutedRoot = bincode::deserialize(
                    &store
                        .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION)
                        .unwrap(),
                )
                .unwrap();
                (
                    BranchStatusCache::from_checkpoint(&blob, root.id, root.bank_hash, &history)
                        .unwrap(),
                    root.parent_slot,
                    bincode::deserialize(
                        &store
                            .checkpoint_section(crate::driver::BLOCKHASH_AGES_CHECKPOINT_SECTION)
                            .unwrap(),
                    )
                    .unwrap(),
                )
            } else {
                let empty = BTreeMap::<Hash, (usize, Vec<([u8; 20], Result<(), ()>)>)>::new();
                let wire =
                    bincode::serialize(&vec![(0u64, true, empty.clone()), (1u64, true, empty)])
                        .unwrap();
                (
                    BranchStatusCache::from_snapshot(self.root_id, self.root_hash, &wire, &history)
                        .unwrap(),
                    Some(0),
                    vec![0, 1],
                )
            };
            driver
                .initialize_status_cache(status, parent_slot, ages)
                .unwrap();
            driver.set_epoch_source(source.clone());
            driver.restore_partitioned_rewards_if_active().unwrap();
            (driver, worker, source)
        }

        fn execute(
            &self,
            driver: &ReplayDriver,
            parent: &FrozenBank,
            slot: Slot,
            transactions: Vec<solana_transaction::Transaction>,
        ) -> Arc<FrozenBank> {
            self.try_execute(driver, parent, slot, transactions)
                .unwrap()
        }

        fn try_execute(
            &self,
            driver: &ReplayDriver,
            parent: &FrozenBank,
            slot: Slot,
            transactions: Vec<solana_transaction::Transaction>,
        ) -> Result<Arc<FrozenBank>, Box<dyn std::error::Error + Send + Sync>> {
            let mut harness = crate::feed::ReplayHarness::new(driver, 2).unwrap();
            self.try_execute_with_harness(driver, parent, slot, transactions, &mut harness)
        }

        fn try_execute_with_harness(
            &self,
            driver: &ReplayDriver,
            parent: &FrozenBank,
            slot: Slot,
            transactions: Vec<solana_transaction::Transaction>,
            harness: &mut crate::feed::ReplayHarness,
        ) -> Result<Arc<FrozenBank>, Box<dyn std::error::Error + Send + Sync>> {
            use solana_entry::entry::Entry;
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            let start = parent.bank_snapshot().unwrap().latest_blockhash().hash;
            let mut entries = Vec::new();
            let mut hash = Hash::new_from_array(start);
            if !transactions.is_empty() {
                let entry = Entry::new(&hash, 1, transactions);
                hash = entry.hash;
                entries.push(entry);
            }
            entries.extend(solana_entry::entry::create_ticks(
                slot - parent.id.slot,
                1,
                hash,
            ));
            let (data, _) = Shredder::new(slot, parent.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &self.node,
                    &entries,
                    true,
                    parent.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let metadata = bm_shred::CompletedSlotVersion {
                slot,
                parent_slot: parent.id.slot,
                parent_block_id: parent.id.block_id,
                version_tag: data[0].merkle_root().unwrap(),
                block_id: data.last().unwrap().merkle_root().unwrap(),
            };
            Ok(driver
                .with_frozen_parent(
                    parent,
                    metadata,
                    || -> Result<_, Box<dyn std::error::Error + Send + Sync>> {
                        Ok(harness
                            .replay(slot, parent.id.slot, entries, driver)?
                            .computed_hash)
                    },
                )?
                .unwrap()
                .bank
                .unwrap()
                .frozen_bank())
        }

        fn transfer(
            &self,
            from: &Keypair,
            to: Pubkey,
            amount: u64,
            parent: &FrozenBank,
        ) -> solana_transaction::Transaction {
            solana_system_transaction::transfer(
                from,
                &to,
                amount,
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
            )
        }

        fn vote_root(&self, parent: &FrozenBank, root: Slot) -> solana_transaction::Transaction {
            self.vote_root_for(&self.vote, parent, root)
        }

        fn vote_root_for(
            &self,
            vote: &Keypair,
            parent: &FrozenBank,
            root: Slot,
        ) -> solana_transaction::Transaction {
            let mut tower = TowerSync::new_from_slot(parent.id.slot, parent.hash);
            tower.root = Some(root);
            tower.lockouts = std::collections::VecDeque::from([Lockout::new(parent.id.slot)]);
            solana_vote::vote_transaction::new_tower_sync_transaction(
                tower,
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
                &self.node,
                vote,
                &self.voter,
                None,
            )
        }

        fn evidence(
            &self,
            driver: &ReplayDriver,
            source: &FrozenBank,
            root: Slot,
        ) -> CommitmentTracker {
            let (roots, total) = driver.observer_root_votes(source).unwrap();
            assert!(
                roots.iter().any(|(slot, _)| *slot == root),
                "real vote transaction must install the root"
            );
            let mut evidence = CommitmentTracker::new(1, driver.epoch_stake_catalog());
            evidence.observe_bank_roots((source.id.slot, source.hash), roots, total);
            evidence
        }

        fn assert_root_accounts_hash(&self, driver: &ReplayDriver) {
            let mut accounts = self.accounts.clone();
            let delta = driver.store.base().delta_accounts().unwrap();
            for key in delta.tombstones {
                accounts.remove(&key);
            }
            for (key, account) in delta.live {
                accounts.insert(
                    key,
                    AccountSharedData::from(Account {
                        lamports: account.lamports,
                        data: account.data.to_vec(),
                        owner: account.owner,
                        executable: account.executable,
                        rent_epoch: account.rent_epoch,
                    }),
                );
            }
            let mut hash = crate::bankhash::AccountsLtHash::from_seed([0; 1024]);
            for (key, account) in &accounts {
                hash.apply(key, None, Some(account));
            }
            assert_eq!(
                hash.to_bytes().as_slice(),
                driver.shutdown_checkpoint(driver.current_slot()).lt_hash
            );
            assert_eq!(
                accounts
                    .values()
                    .map(|account| account.lamports())
                    .sum::<u64>(),
                driver.capitalization()
            );
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }

    #[test]
    fn production_coordinator_executes_no_vote_siblings_roots_winner_and_drains_served_bank() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let bridge = bm_bridge::Bridge::new();
        for level in [
            bm_bridge::Commitment::Processed,
            bm_bridge::Commitment::Confirmed,
            bm_bridge::Commitment::Finalized,
        ] {
            bridge
                .publish_bank(level, writer.root().bank_snapshot().unwrap(), None)
                .unwrap();
        }
        let account_events = bridge.accounts_hub.subscribe_default();
        let events = bridge.hub.subscribe_default();
        let window = bm_shred::ShredWindow::open(
            fixture.dir.join("feed-window"),
            bm_shred::WindowConfig {
                ram_slots: 64,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some((writer.root().id.slot, writer.root().hash));
        chain.frozen.root_id = Some(writer.root().id);
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, writer.root().hash, fixture.schedule.clone());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(
            1,
            writer.driver().epoch_stake_catalog(),
        ));
        let mut slots = BTreeMap::new();
        let mut execute = |writer: &ObserverRootWriter<'_>,
                           forks: &mut crate::observer::ObserverForks,
                           parent: &FrozenBank,
                           slot: Slot,
                           transactions: Vec<solana_transaction::Transaction>,
                           chain: &mut crate::confirmed::ConfirmedChain,
                           shadow: &mut crate::shadow::ShadowSelector,
                           tower: &mut crate::shadow::ShadowTower| {
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            let mut hash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            let mut entries = Vec::new();
            if !transactions.is_empty() {
                let entry = solana_entry::entry::Entry::new(&hash, 1, transactions);
                hash = entry.hash;
                entries.push(entry);
            }
            entries.extend(solana_entry::entry::create_ticks(
                slot - parent.id.slot,
                1,
                hash,
            ));
            let (data, _) = Shredder::new(slot, parent.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &fixture.node,
                    &entries,
                    true,
                    parent.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let id = data.last().unwrap().merkle_root().unwrap();
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            slots.insert(slot, parent.id.slot);
            for _ in 0..64 {
                crate::feed::run_speculative_step(
                    &slots,
                    &window,
                    writer.driver(),
                    &pool,
                    &pool,
                    1,
                    forks,
                    shadow,
                    tower,
                    &commitment,
                    &bridge,
                    chain,
                    &mut crate::feed::RetentionGuard::default(),
                )
                .unwrap();
                if let Some(bank) = chain
                    .frozen
                    .banks
                    .values()
                    .filter_map(|bank| bank.state.as_ref())
                    .find(|bank| bank.id.slot == slot && bank.id.block_id == id)
                {
                    return bank.clone();
                }
            }
            panic!("retained child did not execute");
        };
        let root = writer.root().clone();
        let loser = execute(
            &writer,
            &mut forks,
            &root,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.loser, 2_000_000, &root)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        let winner = execute(
            &writer,
            &mut forks,
            &root,
            2,
            vec![fixture.transfer(&fixture.drain, fixture.winner, 50_000_000 - 5000, &root)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        assert_ne!(winner.hash, loser.hash);
        assert_eq!(writer.driver().current_slot(), 1);
        assert_eq!(
            writer.oracle().stats().computed,
            1,
            "losing banks never enter slot-only oracle"
        );
        assert!(
            account_events
                .recv_timeout(std::time::Duration::from_millis(1))
                .is_err()
        );
        let parent = execute(
            &writer,
            &mut forks,
            &winner,
            4,
            vec![],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        // Keep an authoritative replacement intent alive across root adoption;
        // the source bank's normal feed publication installs its old-root ticket.
        chain.frozen.duplicate_repairs.insert(8, Hash::new_unique());
        let source = execute(
            &writer,
            &mut forks,
            &parent,
            5,
            vec![fixture.vote_root(&parent, 2)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        assert_eq!(
            commitment.lock().unwrap().root_source_bank(),
            Some((5, source.hash))
        );
        let old_ticket = window.duplicate_repair(8).unwrap();
        let repair_data = |slot| {
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            let entries = solana_entry::entry::create_ticks(
                slot - source.id.slot,
                1,
                Hash::new_from_array(source.bank_snapshot().unwrap().latest_blockhash().hash),
            );
            Shredder::new(slot, source.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &fixture.node,
                    &entries,
                    true,
                    source.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                )
                .0
        };
        let pending_data = repair_data(7);
        let replacement_data = repair_data(8);
        for (index, shred) in pending_data.iter().enumerate() {
            if index != 1 {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        let pending_version = window
            .repair_version(7, pending_data[0].merkle_root().unwrap())
            .unwrap();
        assert!(window.completed_versions(7).is_empty());
        crate::feed::apply_cluster_roots(
            &mut writer,
            &bridge,
            &commitment,
            &mut chain,
            &mut forks,
            &mut shadow,
            &mut tower,
            None,
        )
        .unwrap();
        let filter = bm_shred::prefilter::ShredFilterState::new(0);
        crate::feed::maintain_window_root(
            &window,
            &filter,
            writer.driver(),
            &mut chain.frozen,
            &mut shadow,
            &commitment,
            &mut forks,
        )
        .unwrap();
        // Hold the feed at the next-candidate boundary until the repair worker
        // finishes. No candidate freeze/outer-loop publication may heal selection.
        let applied_root = writer.root().id.slot;
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    assert!(
                        window
                            .repair_targets(128, 128, 32, &[])
                            .iter()
                            .any(|target| {
                                target.slot == 7
                                    && target.version == Some(pending_version)
                                    && target.missing.contains(&pending_data[1].index())
                            }),
                        "post-root repair must prepare the next chain before another bank freezes"
                    );
                    assert!(matches!(
                        window
                            .insert_repair_payload(pending_data[1].payload())
                            .unwrap(),
                        bm_shred::window::InsertResult::Completed(_)
                    ));
                    let new_ticket = window.duplicate_repair(8).unwrap();
                    assert_ne!(new_ticket, old_ticket);
                    assert_ne!(new_ticket.generation, old_ticket.generation);
                    assert_eq!(new_ticket.root, applied_root);
                    assert!(matches!(
                        window
                            .insert_duplicate_repair_payload(
                                replacement_data[0].payload(),
                                old_ticket
                            )
                            .unwrap(),
                        bm_shred::window::InsertResult::Ignored
                    ));
                    assert!(matches!(
                        window
                            .insert_duplicate_repair_payload(
                                replacement_data[0].payload(),
                                new_ticket
                            )
                            .unwrap(),
                        bm_shred::window::InsertResult::Inserted
                    ));
                })
                .join()
                .unwrap();
        });
        assert_eq!(
            window.completed_versions(7),
            vec![pending_version.version_tag]
        );
        let refreshed_ticket = window.duplicate_repair(8).unwrap();
        crate::feed::maintain_window_root(
            &window,
            &filter,
            writer.driver(),
            &mut chain.frozen,
            &mut shadow,
            &commitment,
            &mut forks,
        )
        .unwrap();
        assert_eq!(window.duplicate_repair(8), Some(refreshed_ticket));
        assert_eq!(writer.root().id, winner.id);
        assert!(Arc::ptr_eq(
            chain.frozen.banks[&(2, winner.hash)]
                .state
                .as_ref()
                .unwrap(),
            writer.root()
        ));
        assert_eq!(writer.root().accounts.depth, 0);
        assert!(!chain.frozen.banks.contains_key(&(2, loser.hash)));
        let batch = account_events
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();
        assert_eq!(batch.slot, 2);
        assert!(
            writer.driver().take_slot_write_delta(2).is_none(),
            "live root account events are published from retained root_delta, without the unit-test canonical stash"
        );
        assert!(
            batch
                .updates
                .iter()
                .any(|u| u.pubkey == fixture.drain.pubkey().to_bytes() && u.lamports == 0)
        );
        assert!(
            !batch
                .updates
                .iter()
                .any(|u| u.pubkey == fixture.loser.to_bytes())
        );
        let mut obligation = crate::feed::shutdown_obligation(&bridge, writer.root()).unwrap();
        assert_eq!(obligation.key, (4, parent.hash));
        assert!(
            !obligation.rooted,
            "idle rooted driver does not satisfy served confirmed obligation"
        );
        bridge.stop_serving_banks();
        execute(
            &writer,
            &mut forks,
            &source,
            6,
            vec![fixture.vote_root(&source, 4)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        crate::feed::apply_cluster_roots(
            &mut writer,
            &bridge,
            &commitment,
            &mut chain,
            &mut forks,
            &mut shadow,
            &mut tower,
            Some(&mut obligation),
        )
        .unwrap();
        assert!(obligation.rooted);
        assert_eq!(writer.root().id, parent.id);
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank
                .slot(),
            4
        );
        assert!(bridge.pin_bank(bm_bridge::Commitment::Confirmed).is_err());
        let roots: Vec<_> = std::iter::from_fn(|| {
            events
                .recv_timeout(std::time::Duration::from_millis(1))
                .ok()
        })
        .filter_map(|event| match event {
            bm_bridge::BridgeEvent::Slot(event) if event.phase == bm_bridge::SlotPhase::Rooted => {
                Some(event.slot)
            }
            _ => None,
        })
        .collect();
        assert_eq!(roots, [2, 4]);
        let parent_id = parent.id;
        let parent_hash = parent.hash;
        let next_parent_hash = parent.hash;
        writer.finish().unwrap();
        let base = driver.store.base().clone();
        // Frozen banks pin their account anchors (and through them the store):
        // every session-1 handle must drop before the reopen takes the lock.
        drop((root, loser, winner, parent, source));
        drop((driver, chain, forks, bridge));
        worker.join().unwrap();
        base.persist_on_shutdown().unwrap();
        drop(base);
        let (mut resumed, worker, _) = fixture.open();
        assert_eq!(resumed.chain_head(), (4, parent_hash));
        assert!(resumed.store.get(&fixture.loser).unwrap().is_none());
        let writer = ObserverRootWriter::enable(&mut resumed).unwrap();
        assert_eq!(writer.root().id, parent_id);
        let next = fixture.execute(writer.driver(), writer.root(), 7, vec![]);
        assert_eq!(next.parent_hash(), Some(next_parent_hash));
        writer.finish().unwrap();
        drop(resumed);
        worker.join().unwrap();
    }

    #[test]
    fn production_coordinator_defers_at_high_water_and_root_drain_releases_charges() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let bridge = bm_bridge::Bridge::new();
        for level in [
            bm_bridge::Commitment::Processed,
            bm_bridge::Commitment::Confirmed,
            bm_bridge::Commitment::Finalized,
        ] {
            bridge
                .publish_bank(level, writer.root().bank_snapshot().unwrap(), None)
                .unwrap();
        }
        let window = bm_shred::ShredWindow::open(
            fixture.dir.join("high-water-window"),
            bm_shred::WindowConfig {
                ram_slots: 64,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some((writer.root().id.slot, writer.root().hash));
        chain.frozen.root_id = Some(writer.root().id);
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, writer.root().hash, fixture.schedule.clone());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(
            1,
            writer.driver().epoch_stake_catalog(),
        ));
        let mut slots = BTreeMap::new();
        let mut execute = |writer: &ObserverRootWriter<'_>,
                           parent: &Arc<FrozenBank>,
                           slot: Slot,
                           transactions: Vec<solana_transaction::Transaction>,
                           chain: &mut crate::confirmed::ConfirmedChain,
                           shadow: &mut crate::shadow::ShadowSelector,
                           tower: &mut crate::shadow::ShadowTower|
         -> Arc<FrozenBank> {
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            let mut hash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            let mut entries = Vec::new();
            if !transactions.is_empty() {
                let entry = solana_entry::entry::Entry::new(&hash, 1, transactions);
                hash = entry.hash;
                entries.push(entry);
            }
            entries.extend(solana_entry::entry::create_ticks(
                slot - parent.id.slot,
                1,
                hash,
            ));
            let (data, _) = Shredder::new(slot, parent.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &fixture.node,
                    &entries,
                    true,
                    parent.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let id = data.last().unwrap().merkle_root().unwrap();
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            slots.insert(slot, parent.id.slot);
            for _ in 0..64 {
                crate::feed::run_speculative_step(
                    &slots,
                    &window,
                    writer.driver(),
                    &pool,
                    &pool,
                    1,
                    &mut forks,
                    shadow,
                    tower,
                    &commitment,
                    &bridge,
                    chain,
                    &mut crate::feed::RetentionGuard::default(),
                )
                .unwrap();
                if let Some(bank) = chain
                    .frozen
                    .banks
                    .values()
                    .filter_map(|bank| bank.state.as_ref())
                    .find(|bank| bank.id.slot == slot && bank.id.block_id == id)
                {
                    return bank.clone();
                }
            }
            panic!("retained child did not execute");
        };
        let root = writer.root().clone();
        let loser = execute(
            &writer,
            &root,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.loser, 2_000_000, &root)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        let winner = execute(
            &writer,
            &root,
            2,
            vec![fixture.transfer(&fixture.drain, fixture.winner, 50_000_000 - 5000, &root)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        let parent = execute(
            &writer,
            &winner,
            4,
            vec![],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        let source = execute(
            &writer,
            &parent,
            5,
            vec![fixture.vote_root(&parent, 2)],
            &mut chain,
            &mut shadow,
            &mut tower,
        );
        assert_eq!(
            commitment.lock().unwrap().root_source_bank(),
            Some((5, source.hash))
        );
        // Completed slot-6 work ready for selection with the exact source parent.
        {
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            let hash =
                Hash::new_from_array(source.bank_snapshot().unwrap().latest_blockhash().hash);
            let entries = solana_entry::entry::create_ticks(1, 1, hash);
            let (data, _) = Shredder::new(6, 5, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &fixture.node,
                    &entries,
                    true,
                    source.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            slots.insert(6, 5);
        }
        // Root application through the writer plus retirement must RELEASE
        // retained charges (the ratchet regression from the 2026-09-08 canary).
        // External frozen handles intentionally retain their old state; they
        // are not part of the production coordinator's release obligation.
        let winner_id = winner.id;
        let loser_hash = loser.hash;
        drop((root, loser, winner, parent, source));
        let before_root = writer.driver().store.retained_bytes();
        assert!(
            before_root > 1024,
            "unrooted frozen banks and evidence hold retained charges"
        );
        crate::feed::apply_cluster_roots(
            &mut writer,
            &bridge,
            &commitment,
            &mut chain,
            &mut forks,
            &mut shadow,
            &mut tower,
            None,
        )
        .unwrap();
        assert_eq!(writer.root().id, winner_id);
        let after_root = writer.driver().store.retained_bytes();
        assert!(
            after_root < before_root,
            "apply_root + retire must release retained charges, not ratchet: {before_root} -> {after_root}"
        );
        assert!(!chain.frozen.banks.contains_key(&(2, loser_hash)));
        // Shrink the live budget to exactly the charged bytes: selection sits
        // at high water where only root-progress (best-head child) work may be
        // admitted, and even that refuses with zero headroom — completed
        // slot-6 work must DEFER (no fatal, no execution), then resume after
        // the pressure falls (limit restored simulates drain below high water).
        let used = writer.driver().store.retained_bytes();
        assert!(used > 1024, "rooted-state anchors keep the budget charged");
        writer.driver().store.set_retained_limit(used);
        assert!(
            crate::feed::run_speculative_step(
                &slots,
                &window,
                writer.driver(),
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut chain,
                &mut crate::feed::RetentionGuard::default(),
            )
            .unwrap()
            .is_none(),
            "completed retained work defers at high water instead of executing or failing"
        );
        assert!(
            chain
                .frozen
                .banks
                .values()
                .filter_map(|bank| bank.state.as_ref())
                .all(|bank| bank.id.slot != 6),
            "no slot-6 bank froze under high-water deferral"
        );
        writer
            .driver()
            .store
            .set_retained_limit(crate::overlay::MAX_RETAINED_BYTES);
        let mut resumed = false;
        for _ in 0..64 {
            crate::feed::run_speculative_step(
                &slots,
                &window,
                writer.driver(),
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut chain,
                &mut crate::feed::RetentionGuard::default(),
            )
            .unwrap();
            if chain
                .frozen
                .banks
                .values()
                .filter_map(|bank| bank.state.as_ref())
                .any(|bank| bank.id.slot == 6)
            {
                resumed = true;
                break;
            }
        }
        assert!(
            resumed,
            "execution resumes once pressure falls below high water"
        );
        writer.finish().unwrap();
        let base = driver.store.base().clone();
        drop((driver, chain, forks, bridge));
        worker.join().unwrap();
        base.persist_on_shutdown().unwrap();
        drop(base);
    }

    #[test]
    fn native_cache_preserves_hot_code_across_real_root_advancement() {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        let mut fixture = Fixture::new(1024);
        let loader = solana_sdk_ids::bpf_loader::id();
        let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        native.set_executable(true);
        fixture.accounts.insert(loader, native);
        fixture.accounts.insert(
            fixture.sink,
            AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()),
        );
        let elf = include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so").to_vec();
        let executable = AccountSharedData::from(Account {
            lamports: solana_rent::Rent::default().minimum_balance(elf.len()),
            data: elf,
            owner: loader,
            executable: true,
            rent_epoch: 0,
        });
        let programs: Vec<_> = (0..41).map(|_| Pubkey::new_unique()).collect();
        for key in &programs {
            fixture.accounts.insert(*key, executable.clone());
        }
        let mut lt = crate::bankhash::AccountsLtHash::from_seed([0; 1024]);
        for (key, account) in &fixture.accounts {
            lt.apply(key, None, Some(account));
        }
        for (word, bytes) in fixture
            .lt_hash
            .iter_mut()
            .zip(lt.to_bytes().as_chunks::<2>().0)
        {
            *word = u16::from_le_bytes(*bytes);
        }
        fixture.root_hash = crate::bankhash::bank_hash(
            &fixture.parent_hash,
            0,
            &fixture.last_hash,
            &lt,
            &solana_hard_forks::HardForks::default(),
            1,
            0,
        );
        fixture.write_base();
        let (mut driver, worker, _) = fixture.open();
        // The retained-bank budget remains separate from native program residency.
        let limit = 160 << 20;
        driver.store.set_retained_limit(limit);
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let bridge = bm_bridge::Bridge::new();
        for level in [
            bm_bridge::Commitment::Processed,
            bm_bridge::Commitment::Confirmed,
            bm_bridge::Commitment::Finalized,
        ] {
            bridge
                .publish_bank(level, writer.root().bank_snapshot().unwrap(), None)
                .unwrap();
        }
        let window = bm_shred::ShredWindow::open(
            fixture.dir.join("cache-warmup-window"),
            bm_shred::WindowConfig {
                ram_slots: 256,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some((writer.root().id.slot, writer.root().hash));
        chain.frozen.root_id = Some(writer.root().id);
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, writer.root().hash, fixture.schedule.clone());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(
            1,
            writer.driver().epoch_stake_catalog(),
        ));
        let mut mirror = bm_parity::vendored::tower_vote_state::TowerVoteState {
            votes: Default::default(),
            root_slot: Some(1),
        };
        let mut slots = BTreeMap::new();
        let mut parent = writer.root().clone();
        let mut hot = None;
        let metrics = bm_metrics::Collector::default();
        for slot in 2..=41 {
            let hash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            let call = solana_transaction::Transaction::new_signed_with_payer(
                &[
                    solana_instruction::Instruction::new_with_bytes(programs[0], &[], vec![]),
                    solana_instruction::Instruction::new_with_bytes(
                        programs[(slot - 1) as usize],
                        &[],
                        vec![],
                    ),
                    solana_system_interface::instruction::transfer(
                        &fixture.payer.pubkey(),
                        &fixture.sink,
                        1,
                    ),
                ],
                Some(&fixture.payer.pubkey()),
                &[&fixture.payer],
                hash,
            );
            let mut transactions = vec![call];
            if slot > 2 {
                mirror.process_next_vote_slot(parent.id.slot);
                let mut sync = TowerSync::new_from_slot(parent.id.slot, parent.hash);
                sync.root = mirror.root_slot;
                sync.lockouts = mirror.votes.clone();
                transactions.push(solana_vote::vote_transaction::new_tower_sync_transaction(
                    sync,
                    hash,
                    &fixture.node,
                    &fixture.vote,
                    &fixture.voter,
                    None,
                ));
            }
            let entry = solana_entry::entry::Entry::new(&hash, 1, transactions);
            let tick = solana_entry::entry::Entry::new(&entry.hash, 1, vec![]);
            let (data, _) = Shredder::new(slot, parent.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &fixture.node,
                    &[entry, tick],
                    true,
                    parent.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let id = data.last().unwrap().merkle_root().unwrap();
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            slots.insert(slot, parent.id.slot);
            let mut next = None;
            for _ in 0..64 {
                ::metrics::with_local_recorder(&metrics, || {
                    crate::feed::run_speculative_step(
                        &slots,
                        &window,
                        writer.driver(),
                        &pool,
                        &pool,
                        2,
                        &mut forks,
                        &mut shadow,
                        &mut tower,
                        &commitment,
                        &bridge,
                        &mut chain,
                        &mut crate::feed::RetentionGuard::default(),
                    )
                })
                .unwrap();
                next = chain
                    .frozen
                    .banks
                    .values()
                    .filter_map(|bank| bank.state.as_ref())
                    .find(|bank| bank.id.slot == slot && bank.id.block_id == id)
                    .cloned();
                if next.is_some() {
                    break;
                }
            }
            parent = next.expect("optional cache must not strand first-root execution");
            assert_eq!(
                parent
                    .accounts
                    .get(&fixture.sink)
                    .unwrap()
                    .unwrap()
                    .account
                    .lamports(),
                1_000_000 + slot - 1,
                "both real programs must execute before the transfer"
            );
            let retained_hot = writer
                .driver()
                .compiled_program_for_test(&programs[0])
                .expect("hot code remains in native cache");
            if let Some(entry) = &hot {
                assert!(
                    Arc::ptr_eq(entry, &retained_hot),
                    "rooted native code remains shared across banks and root adoption"
                );
            } else {
                hot = Some(retained_hot);
            }
            assert!(
                writer.driver().store.retained_bytes() < limit - (limit >> 4),
                "mandatory warmup runway exhausted at {slot}"
            );
            if slot <= 32 {
                assert_eq!(writer.root().id.slot, 1);
            }
            crate::feed::apply_cluster_roots(
                &mut writer,
                &bridge,
                &commitment,
                &mut chain,
                &mut forks,
                &mut shadow,
                &mut tower,
                None,
            )
            .unwrap();
            parent = chain.frozen.banks[&(slot, parent.hash)]
                .state
                .clone()
                .unwrap();
        }
        assert_eq!(tower.selected_total, 40);
        assert_eq!(
            writer.root().id.slot,
            10,
            "real tower evictions applied beyond first root"
        );
        assert_eq!(
            writer.driver().store.base().bank_slot(),
            10,
            "durability progressed, not just simulated votes"
        );
        fixture.assert_root_accounts_hash(writer.driver());
        drop(hot);
        drop(parent);
        writer.finish().unwrap();
        drop((chain, forks, bridge, window));
        Fixture::persist_clean_shutdown(driver, worker);
    }

    #[test]
    fn tower_root_application_leads_cluster_finality_and_releases_the_span() {
        rolling_root_application(false);
    }

    #[test]
    fn applied_roots_keep_unfrozen_vote_admission_moving_past_bootstrap_horizon() {
        rolling_root_application(true);
    }

    fn rolling_root_application(frontier_regression: bool) {
        // Split-root contract: after 31-lockout evictions the simulated
        // tower roots ahead of the (lagging) cluster supermajority root;
        // durability follows the tower root, the unrooted span collapses,
        // and the SERVED finalized pin stays at cluster finality until the
        // supermajority root itself advances onto the applied path.
        let fixture = Fixture::new(32768);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let bridge = bm_bridge::Bridge::new();
        for level in [
            bm_bridge::Commitment::Processed,
            bm_bridge::Commitment::Confirmed,
            bm_bridge::Commitment::Finalized,
        ] {
            bridge
                .publish_bank(level, writer.root().bank_snapshot().unwrap(), None)
                .unwrap();
        }
        let events = bridge.hub.subscribe_default();
        let window = bm_shred::ShredWindow::open(
            fixture.dir.join("tower-root-window"),
            bm_shred::WindowConfig {
                ram_slots: 256,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some((writer.root().id.slot, writer.root().hash));
        chain.frozen.root_id = Some(writer.root().id);
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, writer.root().hash, fixture.schedule.clone());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(
            1,
            writer.driver().epoch_stake_catalog(),
        ));
        let mut slots = BTreeMap::new();
        #[allow(clippy::too_many_arguments)]
        fn execute_slot(
            fixture: &Fixture,
            window: &bm_shred::ShredWindow,
            pool: &rayon::ThreadPool,
            slots: &mut BTreeMap<Slot, Slot>,
            forks: &mut crate::observer::ObserverForks,
            writer: &ObserverRootWriter<'_>,
            parent: &Arc<FrozenBank>,
            slot: Slot,
            transactions: Vec<solana_transaction::Transaction>,
            chain: &mut crate::confirmed::ConfirmedChain,
            shadow: &mut crate::shadow::ShadowSelector,
            tower: &mut crate::shadow::ShadowTower,
            commitment: &Mutex<CommitmentTracker>,
            bridge: &bm_bridge::Bridge,
        ) -> Arc<FrozenBank> {
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            let mut hash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            let mut entries = Vec::new();
            if !transactions.is_empty() {
                let entry = solana_entry::entry::Entry::new(&hash, 1, transactions);
                hash = entry.hash;
                entries.push(entry);
            }
            entries.extend(solana_entry::entry::create_ticks(
                slot - parent.id.slot,
                1,
                hash,
            ));
            let (data, _) = Shredder::new(slot, parent.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &fixture.node,
                    &entries,
                    true,
                    parent.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let id = data.last().unwrap().merkle_root().unwrap();
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            slots.insert(slot, parent.id.slot);
            for _ in 0..64 {
                crate::feed::run_speculative_step(
                    slots,
                    window,
                    writer.driver(),
                    pool,
                    pool,
                    1,
                    forks,
                    shadow,
                    tower,
                    commitment,
                    bridge,
                    chain,
                    &mut crate::feed::RetentionGuard::default(),
                )
                .unwrap();
                if let Some(bank) = chain
                    .frozen
                    .banks
                    .values()
                    .filter_map(|bank| bank.state.as_ref())
                    .find(|bank| bank.id.slot == slot && bank.id.block_id == id)
                {
                    return bank.clone();
                }
            }
            panic!("retained child did not execute");
        }
        let root = writer.root().clone();
        // Chain 2..60 with one realistic vote transaction per bank: each
        // sync carries the account's actual 31-lockout tower (mirrored
        // through the vendored process_next_vote_slot — a hand-built
        // count-less tower is rejected by the vote program), rooting the
        // evicted slot exactly like a live validator. The fixture's single
        // 100% account then latches the supermajority root one slot behind
        // the observer tower's own eviction — a miniature of the catch-up
        // lag (cluster finality always trails the local tower).
        let mut mirror = bm_parity::vendored::tower_vote_state::TowerVoteState {
            votes: Default::default(),
            root_slot: Some(1),
        };
        let vote_chain = |mirror: &mut bm_parity::vendored::tower_vote_state::TowerVoteState,
                          parent: &Arc<FrozenBank>|
         -> solana_transaction::Transaction {
            mirror.process_next_vote_slot(parent.id.slot);
            let mut sync = TowerSync::new_from_slot(parent.id.slot, parent.hash);
            sync.root = mirror.root_slot;
            sync.lockouts = mirror.votes.clone();
            solana_vote::vote_transaction::new_tower_sync_transaction(
                sync,
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
                &fixture.node,
                &fixture.vote,
                &fixture.voter,
                None,
            )
        };
        let mut parent = root.clone();
        for slot in 2..=60u64 {
            let transactions = if slot == 2 {
                vec![fixture.transfer(&fixture.payer, fixture.loser, 2_000_000, &root)]
            } else {
                vec![vote_chain(&mut mirror, &parent)]
            };
            parent = execute_slot(
                &fixture,
                &window,
                &pool,
                &mut slots,
                &mut forks,
                &writer,
                &parent,
                slot,
                transactions,
                &mut chain,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
            );
        }
        // run_speculative_step selects once per frozen bank: 59 votes,
        // evictions from the 32nd, tower root at 60 - 31.
        let tower_root = tower.tower_root().expect("eviction evidence pending");
        assert_eq!(tower.selected_total, 59);
        assert_eq!(tower_root.root, 29, "one eviction per vote after the fill");
        assert_eq!(
            commitment.lock().unwrap().supermajority_root(),
            28,
            "cluster finality trails the local tower by one slot"
        );
        // The tower binding must name the voted source exactly (validation
        // refuses before any mutation; the writer stays usable).
        {
            let frozen = &chain.frozen;
            let banks: Vec<_> = frozen
                .banks
                .values()
                .filter_map(|bank| bank.state.clone())
                .collect();
            let target = banks
                .iter()
                .find(|bank| bank.id.slot == tower_root.root)
                .unwrap()
                .clone();
            let source = banks
                .iter()
                .find(|bank| (bank.id.slot, bank.hash) == tower_root.voted)
                .unwrap()
                .clone();
            let tracker = commitment.lock().unwrap();
            let result = writer.apply_authorized_root(
                &target,
                &source,
                &banks,
                &tracker,
                RootAuthorization::Tower {
                    voted: (999, Hash::default()),
                },
            );
            assert!(matches!(result, Err(RootWriteError::Invalid(_))));
        }
        // Tower-cadence application: durability advances to slot 29 and
        // releases the span below it; serving advances only to the
        // supermajority root (28) on the applied path.
        let before_span = writer.driver().store.retained_bytes();
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank
                .slot(),
            1,
            "nothing served beyond the seed before the first application"
        );
        crate::feed::apply_cluster_roots(
            &mut writer,
            &bridge,
            &commitment,
            &mut chain,
            &mut forks,
            &mut shadow,
            &mut tower,
            None,
        )
        .unwrap();
        assert_eq!(writer.root().id.slot, 29);
        assert_eq!(
            tower.tower_root(),
            None,
            "application consumed the evidence"
        );
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank
                .slot(),
            28,
            "served finalized follows the supermajority root, not the applied root"
        );
        assert_eq!(bridge.view.cluster_finalized_slot(), 28);
        assert_eq!(bridge.view.root_slot(), 29);
        assert!(
            chain.frozen.banks.len() < 34,
            "the unrooted span collapses toward lockout depth: {}",
            chain.frozen.banks.len()
        );
        assert!(
            writer.driver().store.retained_bytes() < before_span,
            "tower-cadence application must release retained charges"
        );
        // Two more chain banks: the tower evicts again, cluster finality
        // follows one slot behind, and the next application advances both
        // with serving still exactly at the supermajority root.
        for slot in 61..=62u64 {
            let vote = vote_chain(&mut mirror, &parent);
            parent = execute_slot(
                &fixture,
                &window,
                &pool,
                &mut slots,
                &mut forks,
                &writer,
                &parent,
                slot,
                vec![vote],
                &mut chain,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
            );
        }
        let tower_root = tower.tower_root().expect("fresh eviction evidence");
        assert_eq!(tower_root.root, 31);
        assert_eq!(commitment.lock().unwrap().supermajority_root(), 30);
        crate::feed::apply_cluster_roots(
            &mut writer,
            &bridge,
            &commitment,
            &mut chain,
            &mut forks,
            &mut shadow,
            &mut tower,
            None,
        )
        .unwrap();
        assert_eq!(writer.root().id.slot, 31);
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank
                .slot(),
            30,
            "serving keeps tracking cluster finality across applications"
        );
        assert_eq!(bridge.view.cluster_finalized_slot(), 30);
        let rooted: Vec<_> = std::iter::from_fn(|| {
            events
                .recv_timeout(std::time::Duration::from_millis(1))
                .ok()
        })
        .filter_map(|event| match event {
            bm_bridge::BridgeEvent::Slot(event) if event.phase == bm_bridge::SlotPhase::Rooted => {
                Some(event.slot)
            }
            _ => None,
        })
        .collect();
        assert_eq!(rooted.first(), Some(&2));
        assert_eq!(rooted.last(), Some(&31));
        // Keep a real external reader while rolling the production coordinator.
        // Registry counts alone miss descendants retaining the old root chain.
        let historical = parent.bank_snapshot().unwrap();
        let historical_account = parent.accounts.get(&fixture.loser).unwrap().unwrap();
        let historical_view = Arc::downgrade(&parent.accounts);
        let stale_finalized = Arc::downgrade(
            &bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank,
        );
        let mut distinct_writes = BTreeMap::new();
        let mut retired_views = Vec::new();
        let mut steady_bytes = None;
        for slot in 63..=190 {
            let vote = vote_chain(&mut mirror, &parent);
            let (recipient, amount) = if slot <= 142 {
                let recipient = Pubkey::new_unique();
                distinct_writes.insert(slot, recipient);
                (recipient, 1_000_000)
            } else {
                (fixture.loser, 1)
            };
            let payer = if slot % 2 == 0 {
                &fixture.payer
            } else {
                &fixture.drain
            };
            let transfer = fixture.transfer(payer, recipient, amount, &parent);
            parent = execute_slot(
                &fixture,
                &window,
                &pool,
                &mut slots,
                &mut forks,
                &writer,
                &parent,
                slot,
                vec![vote, transfer],
                &mut chain,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
            );
            let target = tower.tower_root().unwrap().root;
            let accounts = &chain
                .frozen
                .banks
                .values()
                .filter_map(|bank| bank.state.as_ref())
                .find(|bank| bank.id.slot == target)
                .unwrap()
                .accounts;
            retired_views.push((target, Arc::downgrade(accounts)));
            // Allow a writer anchor and a few replacement banks, not a second
            // complete inventory (each bank-state reservation is at least 1 MiB).
            let headroom = 8 << 20;
            assert!((chain.frozen.banks.len() as u64 - 2) * (1 << 20) > headroom);
            let limit = writer.driver().store.retained_bytes() + headroom;
            writer.driver().store.set_retained_limit(limit);
            crate::feed::apply_cluster_roots(
                &mut writer,
                &bridge,
                &commitment,
                &mut chain,
                &mut forks,
                &mut shadow,
                &mut tower,
                None,
            )
            .unwrap();
            // A test-local execution handle must not become an accidental holder.
            parent = chain.frozen.banks[&(parent.id.slot, parent.hash)]
                .state
                .clone()
                .unwrap();
            assert!(writer.driver().store.retained_bytes() <= limit);
            writer
                .driver()
                .store
                .set_retained_limit(crate::overlay::MAX_RETAINED_BYTES);
            if slot == 126 {
                steady_bytes = Some(
                    writer
                        .driver()
                        .store
                        .retained_owner_bytes(crate::overlay::RetainedOwner::ScratchWrite),
                );
            }
            assert_eq!(chain.frozen.banks.len(), 32);
            assert_eq!(forks.bank_count(), 32);
            assert_eq!(parent.anchor, (writer.root().id.slot, writer.root().hash));
            assert_eq!(parent.accounts.depth, 31);
            let finalized = bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank;
            assert_eq!(
                finalized.slot(),
                commitment.lock().unwrap().supermajority_root(),
                "one-slot root application must publish the previous applied root"
            );
            assert_eq!(bridge.view.cluster_finalized_slot(), finalized.slot());
            assert!(stale_finalized.upgrade().is_none());
            if let Some(key) = distinct_writes.get(&finalized.slot()) {
                assert_eq!(
                    finalized
                        .account(&key.to_bytes())
                        .unwrap()
                        .unwrap()
                        .lamports,
                    1_000_000
                );
            }
            if let Some(key) = distinct_writes.get(&(finalized.slot() + 1)) {
                assert!(
                    finalized.account(&key.to_bytes()).unwrap().is_none(),
                    "finalized must not serve the newer applied root's bytes"
                );
            }
        }
        assert_eq!(
            historical
                .account(&fixture.loser.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            historical_account.account.lamports(),
        );
        assert!(historical_view.upgrade().is_some());
        let pinned_preimages = writer
            .driver()
            .store
            .retained_owner_bytes(crate::overlay::RetainedOwner::AnchorPreimage);
        drop(historical);
        drop(root);
        assert!(
            writer
                .driver()
                .store
                .retained_owner_bytes(crate::overlay::RetainedOwner::AnchorPreimage,)
                < pinned_preimages,
            "dropping external historical readers releases old-anchor preimages"
        );
        let remaining: Vec<_> = retired_views
            .iter()
            .filter(|(slot, view)| *slot < writer.root().id.slot - 1 && view.upgrade().is_some())
            .map(|(slot, _)| *slot)
            .collect();
        let scratch_bytes = writer
            .driver()
            .store
            .retained_owner_bytes(crate::overlay::RetainedOwner::ScratchWrite);
        assert!(
            remaining.is_empty(),
            "rooted delta views still held: {remaining:?}; scratch bytes {:?} -> {scratch_bytes}",
            steady_bytes
        );
        assert!(historical_view.upgrade().is_none());
        assert!(
            scratch_bytes <= steady_bytes.unwrap(),
            "scratch retention must plateau across rolling roots: {:?} -> {scratch_bytes}",
            steady_bytes,
        );
        eprintln!(
            "rolling-root scratch bytes: {} -> {scratch_bytes}; all old delta views released",
            steady_bytes.unwrap()
        );
        if frontier_regression {
            // Advance the production feed/root coordinator beyond the bootstrap vote
            // horizon. Skipped slots keep this a bounded fixture while exercising real
            // shreds, SVM vote-account roots, durable application and retirement.
            let initial_ceiling = 1 + 8192;
            for _ in 0..34 {
                let slot = parent.id.slot + 256;
                let vote = fixture.vote_root(&parent, parent.parent_slot.unwrap());
                parent = execute_slot(
                    &fixture,
                    &window,
                    &pool,
                    &mut slots,
                    &mut forks,
                    &writer,
                    &parent,
                    slot,
                    vec![vote],
                    &mut chain,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                );
                crate::feed::apply_cluster_roots(
                    &mut writer,
                    &bridge,
                    &commitment,
                    &mut chain,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    None,
                )
                .unwrap();
                parent = chain.frozen.banks[&(parent.id.slot, parent.hash)]
                    .state
                    .clone()
                    .unwrap();
            }
            assert!(writer.root().id.slot > initial_ceiling);
            {
                let mut tracker = commitment.lock().unwrap();
                assert_eq!(tracker.applied_floor(), writer.root().id.slot);
                let future = parent.id.slot + 1;
                let hash = Hash::new_unique();
                let (visible, outcome) =
                    tracker.observe_vote_with_outcome(fixture.vote.pubkey(), future, hash);
                assert!(
                    outcome.counted,
                    "unfrozen vote beyond bootstrap ceiling must reach tally"
                );
                assert_eq!(visible, None, "admission must not invent a frozen bank");
                assert_eq!(tracker.confirmed_hash(future), Some(hash));
                assert_eq!(tracker.pending_len(), 1);
            }
        } else {
            // Measure the actual replacement pass, excluding replay and disk flush.
            // This one-voter fixture is a baseline, not a mainnet performance claim.
            for bank_count in [32, 128] {
                while chain.frozen.banks.len() < bank_count {
                    let slot = parent.id.slot + 1;
                    let vote = vote_chain(&mut mirror, &parent);
                    parent = execute_slot(
                        &fixture,
                        &window,
                        &pool,
                        &mut slots,
                        &mut forks,
                        &writer,
                        &parent,
                        slot,
                        vec![vote],
                        &mut chain,
                        &mut shadow,
                        &mut tower,
                        &commitment,
                        &bridge,
                    );
                }
                let mut samples = Vec::new();
                for _ in 0..3 {
                    let started = std::time::Instant::now();
                    writer
                        .rebase_descendants(&mut chain.frozen, &mut forks)
                        .unwrap();
                    samples.push(started.elapsed());
                    parent = chain.frozen.banks[&(parent.id.slot, parent.hash)]
                        .state
                        .clone()
                        .unwrap();
                    assert_eq!(parent.accounts.depth, bank_count - 1);
                    assert_eq!(forks.bank_count(), bank_count);
                }
                samples.sort_unstable();
                eprintln!(
                    "rebase {bank_count} banks, one voter: median {:?}, samples {samples:?}",
                    samples[1]
                );
            }
        }
        writer.finish().unwrap();
        let base = driver.store.base().clone();
        drop(parent);
        drop((driver, chain, forks, bridge));
        worker.join().unwrap();
        base.persist_on_shutdown().unwrap();
        drop(base);
    }

    #[test]
    fn finalized_uses_root_anchor_and_catches_up_without_another_root_step() {
        for applied_first in [false, true] {
            let fixture = Fixture::new(1024);
            let (mut driver, worker, _) = fixture.open();
            let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
            let base = writer.root().clone();
            let bridge = bm_bridge::Bridge::new();
            let historical = base.bank_snapshot().unwrap();
            for level in [
                bm_bridge::Commitment::Processed,
                bm_bridge::Commitment::Confirmed,
                bm_bridge::Commitment::Finalized,
            ] {
                bridge
                    .publish_bank(level, historical.clone(), None)
                    .unwrap();
            }
            let middle = fixture.execute(
                writer.driver(),
                &base,
                2,
                vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
            );
            let root = fixture.execute(
                writer.driver(),
                &middle,
                4,
                vec![fixture.transfer(&fixture.winner_signer, fixture.sink, 1_000_000, &middle)],
            );
            let older_source =
                fixture.execute(writer.driver(), &root, 5, vec![fixture.vote_root(&root, 2)]);
            let lagging = Mutex::new(fixture.evidence(writer.driver(), &older_source, 2));
            let source = fixture.execute(
                writer.driver(),
                &older_source,
                7,
                vec![fixture.vote_root(&older_source, 4)],
            );
            let evidence = Mutex::new(fixture.evidence(writer.driver(), &source, 4));
            let old_root_view = Arc::downgrade(&root.accounts);
            if applied_first {
                writer
                    .apply_root(
                        &root,
                        &source,
                        &[middle.clone(), older_source.clone()],
                        &evidence.lock().unwrap(),
                    )
                    .unwrap();
            }
            let mut chain = crate::confirmed::ConfirmedChain::new();
            let key = (writer.root().id.slot, writer.root().hash);
            chain.frozen.root = Some(key);
            chain.frozen.root_id = Some(writer.root().id);
            for (bank, parent) in [
                (&middle, &base),
                (&root, &middle),
                (&older_source, &root),
                (&source, &older_source),
            ] {
                if bank.id.slot < key.0 {
                    continue;
                }
                let bank = if bank.id.slot == key.0 {
                    writer.root()
                } else {
                    bank
                };
                let key = (bank.id.slot, bank.hash);
                chain
                    .frozen
                    .record(
                        key,
                        (parent.id.slot, parent.hash),
                        false,
                        &writer.driver().store,
                    )
                    .unwrap();
                let record = chain.frozen.banks.get_mut(&key).unwrap();
                record.parent_id = Some(parent.id);
                record.state = Some(bank.clone());
                record.snapshot = Some(bank.bank_snapshot().unwrap());
            }
            let mut forks = crate::observer::ObserverForks::new();
            let mut shadow =
                crate::shadow::ShadowSelector::new(key.0, key.1, fixture.schedule.clone());
            let mut tower = crate::shadow::ShadowTower::new(key.0);
            let events = bridge.hub.subscribe_default();
            if applied_first {
                // Real but older evidence names a bank already outside the
                // retained serving floor. Never label current bytes as slot 2.
                crate::feed::apply_cluster_roots(
                    &mut writer,
                    &bridge,
                    &lagging,
                    &mut chain,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    None,
                )
                .unwrap();
                assert_eq!(
                    bridge
                        .pin_bank(bm_bridge::Commitment::Finalized)
                        .unwrap()
                        .bank
                        .slot(),
                    1
                );
                let missing_source = Mutex::new(CommitmentTracker::new(
                    1,
                    writer.driver().epoch_stake_catalog(),
                ));
                missing_source.lock().unwrap().observe_bank_roots(
                    (7, Hash::new_unique()),
                    vec![(4, 1)],
                    1,
                );
                crate::feed::apply_cluster_roots(
                    &mut writer,
                    &bridge,
                    &missing_source,
                    &mut chain,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    None,
                )
                .unwrap();
                assert_eq!(
                    bridge
                        .pin_bank(bm_bridge::Commitment::Finalized)
                        .unwrap()
                        .bank
                        .slot(),
                    1
                );
            }
            crate::feed::apply_cluster_roots(
                &mut writer,
                &bridge,
                &evidence,
                &mut chain,
                &mut forks,
                &mut shadow,
                &mut tower,
                None,
            )
            .unwrap();
            let finalized = bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank;
            assert_eq!(finalized.identity().bank_hash, root.hash.to_bytes());
            assert_eq!(finalized.slot(), 4);
            assert_eq!(bridge.view.cluster_finalized_slot(), 4);
            assert_eq!(
                bridge
                    .pin_bank(bm_bridge::Commitment::Confirmed)
                    .unwrap()
                    .bank
                    .slot(),
                4
            );
            assert_eq!(writer.root().id, root.id);
            assert_eq!(
                finalized
                    .account(&fixture.sink.to_bytes())
                    .unwrap()
                    .unwrap()
                    .lamports,
                1_000_000
            );
            assert!(
                historical
                    .account(&fixture.sink.to_bytes())
                    .unwrap()
                    .is_none()
            );
            if applied_first {
                assert!(
                    events
                        .recv_timeout(std::time::Duration::from_millis(1))
                        .is_err(),
                    "finality-only progress must not emit a fake root or processed transition"
                );
                writer
                    .rebase_descendants(&mut chain.frozen, &mut forks)
                    .unwrap();
            }
            crate::feed::apply_cluster_roots(
                &mut writer,
                &bridge,
                &evidence,
                &mut chain,
                &mut forks,
                &mut shadow,
                &mut tower,
                None,
            )
            .unwrap();
            assert!(Arc::ptr_eq(
                &finalized,
                &bridge
                    .pin_bank(bm_bridge::Commitment::Finalized)
                    .unwrap()
                    .bank
            ));
            drop((root, middle, source, older_source, base));
            // The processed fallback may still own its pre-rebase snapshot;
            // isolate the finalized reader's ownership for this assertion.
            drop(bridge);
            assert!(
                old_root_view.upgrade().is_none(),
                "finalized must own the writer anchor, not the retired root delta"
            );
            writer.finish().unwrap();
            drop((driver, chain, forks, finalized, historical));
            worker.join().unwrap();
        }
    }

    #[test]
    fn parallel_rebase_publication_matches_serial_under_pressure() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let root = fixture.execute(writer.driver(), &base, 2, vec![]);
        let sibling = fixture.execute(writer.driver(), &root, 3, vec![]);
        let child = fixture.execute(writer.driver(), &root, 4, vec![]);
        // Real execution -> parallel root rebase -> real execution on ONE pool.
        // Reusing workers here covers the composition of the two branch changes.
        let mut harness = crate::feed::ReplayHarness::new(writer.driver(), 4).unwrap();
        let source = fixture
            .try_execute_with_harness(
                writer.driver(),
                &child,
                5,
                vec![fixture.vote_root(&child, 2)],
                &mut harness,
            )
            .unwrap();
        let evidence = fixture.evidence(writer.driver(), &source, 2);
        writer
            .apply_root(&root, &source, std::slice::from_ref(&child), &evidence)
            .unwrap();
        let inventory = [
            (writer.root().clone(), base.clone()),
            (sibling.clone(), root.clone()),
            (child.clone(), root.clone()),
            (source.clone(), child.clone()),
        ];
        let make_registry = || {
            let mut frozen = crate::frozen_banks::FrozenBanks::default();
            for (bank, parent) in &inventory {
                let key = (bank.id.slot, bank.hash);
                frozen
                    .record(
                        key,
                        (parent.id.slot, parent.hash),
                        false,
                        &writer.driver().store,
                    )
                    .unwrap();
                frozen.banks.get_mut(&key).unwrap().state = Some(bank.clone());
            }
            frozen
        };
        let mut serial = make_registry();
        let mut parallel = make_registry();
        let used = writer.driver().store.retained_bytes();
        writer
            .rebase_descendants(&mut serial, &mut crate::observer::ObserverForks::new())
            .unwrap();
        let required = writer.driver().store.retained_bytes() - used;
        let used = writer.driver().store.retained_bytes();
        // Exactly the serial replacements fit. Optional outputs must not make
        // the last required publication fail, even with all old handles pinned.
        writer.driver().store.set_retained_limit(used + required);
        let prepared = writer
            .driver()
            .prepare_rebase_stakes(
                [&sibling, &child, &source]
                    .into_iter()
                    .map(|bank| Some(bank.as_ref())),
                writer.root(),
                harness.execution_pool(),
            )
            .expect("pressure fixture must actually admit optional scratch");
        let scratch = writer.driver().store.retained_bytes() - used;
        assert!(scratch > 0);
        drop(prepared);
        writer
            .rebase_descendants_with_pool(
                &mut parallel,
                &mut crate::observer::ObserverForks::new(),
                Some(harness.execution_pool()),
            )
            .unwrap();
        assert_eq!(writer.driver().store.retained_bytes(), used + required);
        for (key, original) in &serial.banks {
            let a = original.state.as_ref().unwrap();
            let b = parallel.banks[key].state.as_ref().unwrap();
            assert_eq!(
                (a.id, a.hash, a.parent_slot, a.anchor, a.accounts.depth),
                (b.id, b.hash, b.parent_slot, b.anchor, b.accounts.depth)
            );
            assert_eq!(a.completion(), b.completion());
            for account in [fixture.winner, fixture.sink, fixture.loser] {
                assert_eq!(
                    a.accounts
                        .get(&account)
                        .unwrap()
                        .map(|entry| (entry.slot, entry.account)),
                    b.accounts
                        .get(&account)
                        .unwrap()
                        .map(|entry| (entry.slot, entry.account))
                );
            }
        }
        writer
            .driver()
            .store
            .set_retained_limit(crate::overlay::MAX_RETAINED_BYTES);
        // Executing children from both published topologies must agree too.
        for bank in [&sibling, &child, &source] {
            let key = (bank.id.slot, bank.hash);
            let parent = serial.banks[&key].state.as_ref().unwrap();
            // Existing non-leader account: isolate the transfer from rent
            // admission and the fee collector's separate credit.
            let recipient = fixture.drain.pubkey();
            let before = parent
                .accounts
                .get(&recipient)
                .unwrap()
                .unwrap()
                .account
                .lamports();
            let transactions = vec![fixture.transfer(&fixture.payer, recipient, 1, parent)];
            let a = fixture
                .try_execute_with_harness(
                    writer.driver(),
                    parent,
                    7,
                    transactions.clone(),
                    &mut harness,
                )
                .unwrap();
            let b = fixture
                .try_execute_with_harness(
                    writer.driver(),
                    parallel.banks[&key].state.as_ref().unwrap(),
                    7,
                    transactions,
                    &mut harness,
                )
                .unwrap();
            assert_eq!(a.hash, b.hash);
            for bank in [&a, &b] {
                assert_eq!(
                    bank.accounts
                        .get(&recipient)
                        .unwrap()
                        .unwrap()
                        .account
                        .lamports(),
                    before + 1,
                );
            }
        }
        drop(harness);
        writer.finish().unwrap();
        drop((
            base, root, sibling, child, source, inventory, serial, parallel, driver,
        ));
        worker.join().unwrap();
    }

    #[test]
    fn descendant_rebase_capacity_failure_poisoned_writer_cannot_checkpoint() {
        for missing_parent in [false, true] {
            let mut serial_failure = None;
            for parallel in [false, true] {
                let fixture = Fixture::new(1024);
                let (mut driver, worker, _) = fixture.open();
                let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
                let base = writer.root().clone();
                let root = fixture.execute(writer.driver(), &base, 2, vec![]);
                let child = fixture.execute(writer.driver(), &root, 4, vec![]);
                let source = fixture.execute(
                    writer.driver(),
                    &child,
                    5,
                    vec![fixture.vote_root(&child, 2)],
                );
                let evidence = fixture.evidence(writer.driver(), &source, 2);
                let timings = bm_metrics::Collector::default();
                metrics::with_local_recorder(&timings, || {
                    writer
                        .apply_root(&root, &source, std::slice::from_ref(&child), &evidence)
                        .unwrap()
                });
                let timings = timings.render();
                crate::wall_metrics::assert_partition(&timings, "root_write");
                assert!(
                    timings.contains("scope=\"root_write\",outcome=\"applied\"} 1\n"),
                    "{timings}"
                );
                let mut frozen = crate::frozen_banks::FrozenBanks::default();
                for (bank, parent) in [(writer.root(), &base), (&child, &root), (&source, &child)] {
                    let key = (bank.id.slot, bank.hash);
                    frozen
                        .record(
                            key,
                            (parent.id.slot, parent.hash),
                            false,
                            &writer.driver().store,
                        )
                        .unwrap();
                    frozen.banks.get_mut(&key).unwrap().state = Some(bank.clone());
                }
                let used = writer.driver().store.retained_bytes();
                let probe = writer
                    .driver()
                    .rebase_observer_execution(&child, writer.root(), writer.root())
                    .unwrap();
                let snapshot = probe.bank_snapshot().unwrap();
                let one_bank = writer.driver().store.retained_bytes() - used;
                drop((probe, snapshot));
                assert_eq!(writer.driver().store.retained_bytes(), used);
                // External bank handles deliberately keep the originals alive. The first
                // replacement fits, the second cannot: partial publication stays terminal.
                if missing_parent {
                    frozen.banks.get_mut(&(5, source.hash)).unwrap().parent = (99, Hash::default());
                } else {
                    writer.driver().store.set_retained_limit(used + one_bank);
                }
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(4)
                    .build()
                    .unwrap();
                let error = writer
                    .rebase_descendants_with_pool(
                        &mut frozen,
                        &mut crate::observer::ObserverForks::new(),
                        parallel.then_some(&pool),
                    )
                    .unwrap_err();
                if missing_parent {
                    assert!(
                        matches!(&error, RootWriteError::Invalid(message) if message == "rebase parent missing")
                    );
                } else {
                    assert!(matches!(
                        error,
                        RootWriteError::Storage(OverlayError::RetentionExceeded { .. })
                    ));
                }
                let failure = format!("{error:?}");
                if parallel {
                    assert_eq!(Some(failure), serial_failure);
                } else {
                    serial_failure = Some(failure);
                }
                assert_eq!(
                    frozen.banks[&(4, child.hash)]
                        .state
                        .as_ref()
                        .unwrap()
                        .accounts
                        .depth,
                    1
                );
                assert_eq!(
                    frozen.banks[&(5, source.hash)]
                        .state
                        .as_ref()
                        .unwrap()
                        .accounts
                        .depth,
                    3
                );
                assert_eq!(writer.driver().store.retained_bytes(), used + one_bank);
                assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
                drop((base, root, child, source, frozen, driver));
                worker.join().unwrap();
            }
        }
    }

    #[test]
    fn selected_sibling_writes_and_tombstones_reach_the_only_writer_without_canonical_replay() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        assert!(base.completion().is_none());
        assert!(
            !fixture.dir.join("db/delta/dirty").exists(),
            "pristine fixture is clean before selected-root application"
        );
        let loser = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.loser, 2_000_000, &base)],
        );
        let winner = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.drain, fixture.winner, 50_000_000 - 5000, &base)],
        );
        assert_ne!(loser.hash, winner.hash);
        let spend = fixture.transfer(&fixture.winner_signer, fixture.sink, 1_000_000, &winner);
        let parent = fixture.execute(writer.driver(), &winner, 4, vec![spend.clone()]);
        let source = fixture.execute(
            writer.driver(),
            &parent,
            5,
            vec![fixture.vote_root(&parent, 2)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 2);
        let banks = vec![
            base.clone(),
            loser.clone(),
            winner.clone(),
            parent.clone(),
            source.clone(),
        ];
        let old = base.bank_snapshot().unwrap();
        assert!(
            writer
                .apply_root(&winner, &source, &banks, &evidence)
                .unwrap()
        );
        assert_eq!(writer.driver().store.base().bank_slot(), 2);
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.drain.pubkey())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.winner)
                .unwrap()
                .unwrap()
                .lamports,
            50_000_000 - 5000
        );
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.loser)
                .unwrap()
                .is_none()
        );
        fixture.assert_root_accounts_hash(writer.driver());
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.sink)
                .unwrap()
                .is_none(),
            "future winning descendant is not rooted yet"
        );
        assert!(old.account(&fixture.winner.to_bytes()).unwrap().is_none());
        assert_eq!(
            old.account(&fixture.drain.pubkey().to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            50_000_000
        );
        assert!(
            !writer
                .apply_root(&winner, &source, &banks, &evidence)
                .unwrap()
        );
        assert_eq!(writer.root().hash, winner.hash);
        assert!(writer.driver().store.stage_commit(9, vec![]).is_err());
        assert!(writer.driver().store.seal_slot(9).is_err());
        assert!(writer.driver().promote_scratch(9).is_err());
        let later_source = fixture.execute(
            writer.driver(),
            &source,
            6,
            vec![fixture.vote_root(&source, 4)],
        );
        let later_evidence = fixture.evidence(writer.driver(), &later_source, 4);
        let later_banks = vec![parent.clone(), source.clone(), later_source.clone()];
        assert!(
            writer
                .apply_root(&parent, &later_source, &later_banks, &later_evidence)
                .unwrap()
        );
        assert_eq!(
            writer.driver().store.base().bank_slot(),
            4,
            "sparse ancestry applies bank 4, never an invented bank 3"
        );
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.sink)
                .unwrap()
                .unwrap()
                .lamports,
            1_000_000
        );
        assert!(
            !writer
                .apply_root(&parent, &later_source, &later_banks, &later_evidence)
                .unwrap()
        );
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.loser)
                .unwrap()
                .is_none()
        );
        fixture.assert_root_accounts_hash(writer.driver());
        assert_eq!(
            fixture
                .try_execute(writer.driver(), &parent, 7, vec![spend.clone()])
                .err()
                .unwrap()
                .to_string(),
            solana_transaction_error::TransactionError::AlreadyProcessed.to_string(),
        );
        let expected = fixture.execute(writer.driver(), &parent, 7, vec![]);
        let winning_hash = parent.hash;
        let continued_hash = expected.hash;
        let winning_balance = parent
            .accounts
            .get(&fixture.winner)
            .unwrap()
            .unwrap()
            .account
            .lamports();
        assert_eq!(winning_balance, 50_000_000 - 5000 - 1_000_000 - 5000);
        assert_eq!(
            expected
                .accounts
                .get(&fixture.winner)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            winning_balance,
            "rejected duplicate leaves the subsequent valid bank unchanged"
        );
        writer.finish().unwrap();
        drop(expected);
        drop(later_banks);
        drop(later_source);
        drop(old);
        drop(banks);
        drop(base);
        drop(loser);
        drop(winner);
        drop(parent);
        drop(source);
        Fixture::persist_clean_shutdown(driver, worker);
        let (mut resumed, resumed_worker, _) = fixture.open();
        assert_eq!(resumed.chain_head(), (4, winning_hash));
        assert_eq!(
            fixture
                .try_execute(
                    &resumed,
                    &resumed.pin_current_bank().unwrap(),
                    7,
                    vec![spend]
                )
                .err()
                .unwrap()
                .to_string(),
            solana_transaction_error::TransactionError::AlreadyProcessed.to_string(),
        );
        let next = fixture.execute(&resumed, &resumed.pin_current_bank().unwrap(), 7, vec![]);
        assert_eq!(
            next.hash, continued_hash,
            "reopened winner continues with the same bank hash and fees"
        );
        assert_eq!(
            next.accounts
                .get(&fixture.winner)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            winning_balance,
            "restored status rejects the duplicate without charging it"
        );
        let resumed_writer = ObserverRootWriter::enable(&mut resumed).unwrap();
        resumed_writer.finish().unwrap();
        drop(next);
        drop(resumed);
        resumed_worker.join().unwrap();
    }

    #[test]
    fn pending_future_confirmation_allows_lower_root_then_delayed_adjudication() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let root = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
        );
        let middle = fixture.execute(writer.driver(), &root, 3, vec![]);
        let source = fixture.execute(
            writer.driver(),
            &middle,
            4,
            vec![fixture.vote_root(&middle, 2)],
        );
        let future_parent = fixture.execute(writer.driver(), &root, 50, vec![]);
        let spend = fixture.transfer(
            &fixture.winner_signer,
            fixture.sink,
            1_000_000,
            &future_parent,
        );
        // Compute the peer's expected attestation, then remove the local preview
        // completely before delivering the pre-freeze gossip crossing.
        let preview = fixture.execute(writer.driver(), &future_parent, 100, vec![spend.clone()]);
        let future_hash = preview.hash;
        writer.driver().discard_status_bank(preview.id).unwrap();
        drop(preview);
        let mut evidence = fixture.evidence(writer.driver(), &source, 2);
        assert_eq!(
            evidence.observe_vote(fixture.vote.pubkey(), 100, future_hash),
            None
        );
        assert_eq!(evidence.confirmed_hash(100), Some(future_hash));
        assert_eq!(evidence.pending_len(), 1);
        assert!(
            writer
                .apply_root(&root, &source, std::slice::from_ref(&middle), &evidence)
                .unwrap()
        );
        assert_eq!(writer.driver().store.base().bank_slot(), 2);
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.sink)
                .unwrap()
                .is_none()
        );
        evidence.note_applied_root(2);
        assert_eq!(evidence.confirmed_hash(100), Some(future_hash));
        assert_eq!(
            evidence.pending_len(),
            1,
            "root application cannot discard pending future evidence"
        );

        let future = fixture.execute(writer.driver(), &future_parent, 100, vec![spend]);
        assert_eq!(future.hash, future_hash);
        assert_eq!(evidence.note_frozen(100), vec![100]);
        let applied = writer.root().clone();
        // Even an actual frozen future bank is not an ancestry proof when its
        // intermediate parent is absent from this application inventory.
        assert!(
            !writer
                .apply_root(
                    &applied,
                    &source,
                    &[middle.clone(), future.clone()],
                    &evidence
                )
                .unwrap()
        );
        assert!(
            !writer
                .apply_root(
                    &applied,
                    &source,
                    &[middle.clone(), future_parent.clone(), future.clone()],
                    &evidence
                )
                .unwrap()
        );
        assert_eq!(evidence.confirmed_hash(100), Some(future_hash));

        let later_parent = fixture.execute(writer.driver(), &future, 101, vec![]);
        let later_source = fixture.execute(
            writer.driver(),
            &later_parent,
            102,
            vec![fixture.vote_root(&later_parent, 100)],
        );
        let (roots, total) = writer.driver().observer_root_votes(&later_source).unwrap();
        assert_eq!(
            evidence.observe_bank_roots((later_source.id.slot, later_source.hash), roots, total),
            Some(100)
        );
        assert!(
            writer
                .apply_root(
                    &future,
                    &later_source,
                    &[future_parent.clone(), later_parent.clone()],
                    &evidence
                )
                .unwrap()
        );
        assert_eq!(writer.driver().chain_head(), (100, future_hash));
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.sink)
                .unwrap()
                .unwrap()
                .lamports,
            1_000_000
        );
        fixture.assert_root_accounts_hash(writer.driver());
        writer.finish().unwrap();
        drop((
            base,
            root,
            middle,
            source,
            applied,
            future_parent,
            future,
            later_parent,
            later_source,
        ));
        Fixture::persist_clean_shutdown(driver, worker);
        let (resumed, resumed_worker, _) = fixture.open();
        assert_eq!(resumed.chain_head(), (100, future_hash));
        drop(resumed);
        resumed_worker.join().unwrap();
    }

    #[test]
    fn confirmed_root_conflict_dominates_unresolved_future_confirmation() {
        for (root_slot, conflict_slot, include_loser, include_future) in [
            (2, 2, false, false),
            (2, 2, true, false),
            (2, 2, true, true),
            (4, 3, false, false),
        ] {
            let fixture = Fixture::new(1024);
            let (mut driver, worker, _) = fixture.open();
            let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
            let base = writer.root().clone();
            let a2 = fixture.execute(writer.driver(), &base, 2, vec![]);
            let a4 = fixture.execute(writer.driver(), &a2, 4, vec![]);
            let a6 = fixture.execute(writer.driver(), &a4, 6, vec![]);
            let source = fixture.execute(
                writer.driver(),
                &a6,
                8,
                vec![fixture.vote_root(&a6, root_slot)],
            );
            let loser = fixture.execute(
                writer.driver(),
                &base,
                conflict_slot,
                vec![fixture.transfer(&fixture.payer, fixture.loser, 1_000_000, &base)],
            );
            let loser_votes = fixture.execute(
                writer.driver(),
                &loser,
                conflict_slot + 1,
                vec![fixture.vote_root(&loser, 1)],
            );
            let mut evidence = fixture.evidence(writer.driver(), &source, root_slot);
            for &(voter, slot, hash) in loser_votes.oracle_votes() {
                evidence.observe_vote(voter, slot, hash);
            }
            let future = include_future.then(|| {
                let parent = fixture.execute(writer.driver(), &a2, 50, vec![]);
                let bank = fixture.execute(writer.driver(), &parent, 100, vec![]);
                (parent, bank)
            });
            let future_hash = future
                .as_ref()
                .map(|(_, bank)| bank.hash)
                .unwrap_or_else(Hash::new_unique);
            evidence.observe_vote(fixture.vote.pubkey(), 100, future_hash);
            assert_eq!(evidence.confirmed_hash(conflict_slot), Some(loser.hash));
            assert_eq!(evidence.pending_len(), 2);
            let root = if root_slot == 2 { &a2 } else { &a4 };
            // A losing object is unnecessary. Unknown future banks and known
            // future banks with an omitted parent cannot override root-path proof.
            let mut banks = vec![a2.clone(), a4.clone(), a6.clone()];
            if include_loser {
                banks.push(loser.clone());
            }
            if let Some((_, bank)) = &future {
                banks.push(bank.clone());
            }
            assert!(matches!(
                writer.apply_root(root, &source, &banks, &evidence),
                Err(RootWriteError::Contradiction(_))
            ));
            assert!(
                fixture.dir.join("db/delta/dirty").exists(),
                "pending future input cannot mask an authenticated violation on the complete root path"
            );
            assert_eq!(writer.driver().store.base().bank_slot(), 1);
            assert_eq!(writer.driver().store.unsealed_slots(), 0);
            assert!(matches!(
                writer.apply_root(root, &source, &banks, &evidence),
                Err(RootWriteError::Failed)
            ));
            assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
            drop((base, a2, a4, a6, source, loser, loser_votes, banks, future));
            drop(driver);
            worker.join().unwrap();
            assert!(matches!(
                AccountsStore::open(&fixture.dir.join("db")),
                Err(bm_store::StoreError::FreshSnapshotRequired { .. })
            ));
        }
    }

    #[test]
    fn late_executed_oracle_evidence_survives_root_advance() {
        let fixture = Fixture::with_split_stake(1024, true);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let s = fixture.execute(writer.driver(), &base, 2, vec![]);
        let vote_s = |vote: &Keypair, parent: &FrozenBank| {
            solana_vote::vote_transaction::new_tower_sync_transaction(
                TowerSync::new_from_slot(s.id.slot, s.hash),
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
                &fixture.node,
                vote,
                &fixture.voter,
                None,
            )
        };
        let partial = fixture.execute(
            writer.driver(),
            &s,
            3,
            vec![vote_s(fixture.other_vote.as_ref().unwrap(), &s)],
        );
        assert_eq!(
            partial.oracle_votes(),
            &[(fixture.other_vote.as_ref().unwrap().pubkey(), 2, s.hash)]
        );
        let evidence = CommitmentTracker::new(1, writer.driver().epoch_stake_catalog());
        let tower = |source: &FrozenBank| RootAuthorization::Tower {
            voted: (source.id.slot, source.hash),
        };
        writer
            .apply_authorized_root(&s, &partial, &[], &evidence, tower(&partial))
            .unwrap();
        assert_eq!(writer.oracle.stats().matched, 0);
        let next = fixture.execute(writer.driver(), &partial, 4, vec![]);
        let sibling = fixture.execute(
            writer.driver(),
            &partial,
            5,
            vec![vote_s(&fixture.vote, &partial)],
        );
        assert_eq!(
            sibling.oracle_votes(),
            &[(fixture.vote.pubkey(), 2, s.hash)]
        );
        writer
            .apply_authorized_root(
                &partial,
                &next,
                std::slice::from_ref(&sibling),
                &evidence,
                tower(&next),
            )
            .unwrap();
        assert_eq!(writer.root().id.slot, 3);
        assert_eq!(
            writer.oracle.stats().matched,
            0,
            "unselected sibling cannot complete S"
        );
        let late = fixture.execute(
            writer.driver(),
            &next,
            5,
            vec![vote_s(&fixture.vote, &next)],
        );
        assert_eq!(late.oracle_votes(), &[(fixture.vote.pubkey(), 2, s.hash)]);
        let mut direct = Oracle::restore_with_catalog(
            &writer.oracle.checkpoint_blob(),
            3,
            writer.driver().epoch_stake_catalog(),
            None,
        )
        .unwrap();
        assert_eq!(
            direct.observe_cluster_vote(fixture.vote.pubkey(), 2, s.hash),
            Some(Reconcile::Match(2))
        );
        let metrics = bm_metrics::Collector::default();
        metrics::with_local_recorder(&metrics, || {
            writer
                .apply_authorized_root(
                    &next,
                    &late,
                    std::slice::from_ref(&sibling),
                    &evidence,
                    tower(&late),
                )
                .unwrap();
            assert_eq!(
                writer.oracle.stats().matched,
                1,
                "production must accept retained late evidence below prior root"
            );
            let child = fixture.execute(writer.driver(), &late, 6, vec![]);
            writer
                .apply_authorized_root(&late, &child, &[], &evidence, tower(&child))
                .unwrap();
            assert_eq!(
                writer.oracle.stats().matched,
                1,
                "rescanned source must not reconcile twice"
            );
            assert!(
                !writer
                    .apply_authorized_root(&late, &child, &[], &evidence, tower(&child))
                    .unwrap()
            );
        });
        assert!(metrics.render().contains(
            "bm_bankhash_oracle_intake_total{outcome=\"duplicate_threshold_crossing\"} 1"
        ));
        writer.finish().unwrap();
        drop((base, s, partial, next, sibling, late));
        Fixture::persist_clean_shutdown(driver, worker);
    }

    #[test]
    fn late_oracle_mismatch_is_terminal_and_below_floor_capture_is_rejected() {
        for below_floor in [false, true] {
            let fixture = Fixture::new(1024);
            let (mut driver, worker, _) = fixture.open();
            let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
            let base = writer.root().clone();
            let s = fixture.execute(writer.driver(), &base, 2, vec![]);
            let prior = fixture.execute(writer.driver(), &s, 3, vec![]);
            let next = fixture.execute(writer.driver(), &prior, 4, vec![]);
            let evidence = CommitmentTracker::new(1, writer.driver().epoch_stake_catalog());
            let tower = |source: &FrozenBank| RootAuthorization::Tower {
                voted: (source.id.slot, source.hash),
            };
            writer
                .apply_authorized_root(
                    &prior,
                    &next,
                    std::slice::from_ref(&s),
                    &evidence,
                    tower(&next),
                )
                .unwrap();
            if below_floor {
                // Isolate the production intake boundary without executing 8192
                // banks. Actual expiry arithmetic is tested in oracle.rs.
                writer.oracle = Oracle::new_with_catalog(3, writer.driver().epoch_stake_catalog());
                writer.oracle.observe_computed(3, prior.hash);
            }
            let mut late = fixture.execute(writer.driver(), &next, 5, vec![]);
            let cluster = Hash::new_unique();
            // Deliberately corrupt the capture, not an executable bad-hash vote:
            // native SVM would reject that transaction. S is below the transient
            // lineage ledger's anchor, so only the persistent oracle detects it.
            Arc::get_mut(&mut late)
                .unwrap()
                .inject_oracle_vote_for_test(fixture.vote.pubkey(), 2, cluster);
            let before = writer.oracle.checkpoint_blob();
            assert!(matches!(
                writer.apply_authorized_root(
                    &next,
                    &late,
                    &[],
                    &evidence,
                    RootAuthorization::Tower {
                        voted: (999, Hash::default())
                    },
                ),
                Err(RootWriteError::Invalid(_))
            ));
            assert_eq!(
                writer.oracle.checkpoint_blob(),
                before,
                "authorization error must precede late intake"
            );
            let result = writer.apply_authorized_root(&next, &late, &[], &evidence, tower(&late));
            assert_eq!(writer.driver().store.base().bank_slot(), 4);
            assert_eq!(writer.driver().chain_head(), (4, next.hash));
            if below_floor {
                assert!(result.unwrap());
                assert_eq!(writer.oracle.floor(), 3);
                assert_eq!(writer.oracle.stats().mismatched, 0);
                assert_eq!(writer.oracle.stats().cluster_disagreements, 0);
                assert_eq!(
                    writer.oracle.confirmed_cluster_pending(),
                    0,
                    "below-floor vote must not create a tally"
                );
                writer.finish().unwrap();
                drop((base, s, prior, next, late));
                Fixture::persist_clean_shutdown(driver, worker);
            } else {
                let error = result.unwrap_err();
                assert!(
                    matches!(error, RootWriteError::BankHashMismatch { slot: 2, computed, cluster: actual }
                    if computed == s.hash && actual == cluster)
                );
                assert_eq!(
                    crate::feed::fatal_reason(&crate::feed::ReplayFeedError::RootWrite(error)),
                    "bank_hash_mismatch"
                );
                assert_eq!(writer.oracle.stats().mismatched, 1);
                assert!(matches!(
                    writer.apply_authorized_root(&next, &late, &[], &evidence, tower(&late)),
                    Err(RootWriteError::Failed)
                ));
                assert!(
                    writer
                        .driver()
                        .store
                        .base()
                        .checkpoint_section(crate::oracle::CHECKPOINT_SECTION)
                        .is_none()
                );
                assert!(writer.driver().store.base().persist_on_shutdown().is_err());
                assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
                drop((base, s, prior, next, late, driver));
                worker.join().unwrap();
                assert!(matches!(
                    AccountsStore::open(&fixture.dir.join("db")),
                    Err(bm_store::StoreError::FreshSnapshotRequired { .. })
                ));
            }
        }
    }

    #[test]
    fn persistent_oracle_mismatch_is_typed_and_terminal_after_adoption() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let root = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
        );
        let middle = fixture.execute(writer.driver(), &root, 3, vec![]);
        let source = fixture.execute(
            writer.driver(),
            &middle,
            4,
            vec![fixture.vote_root(&middle, 2)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 2);
        // Model an inconsistent pending persistent-oracle attestation. All
        // executed banks, the lineage proof and root authorization remain real.
        let cluster = Hash::new_unique();
        assert!(
            writer
                .oracle
                .observe_cluster_vote(fixture.vote.pubkey(), 2, cluster)
                .is_none()
        );
        let before_computed = writer.oracle.stats().computed;
        let before_checkpoint = writer
            .driver()
            .store
            .base()
            .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION);
        // Authorization failures retain precedence and do not consume or
        // reconcile the inconsistent pending oracle state.
        assert!(matches!(
            writer.apply_authorized_root(
                &root,
                &source,
                std::slice::from_ref(&middle),
                &evidence,
                RootAuthorization::Tower {
                    voted: (999, Hash::default())
                }
            ),
            Err(RootWriteError::Invalid(_))
        ));
        let metrics = bm_metrics::Collector::default();
        let error = metrics::with_local_recorder(&metrics, || {
            writer.apply_root(&root, &source, std::slice::from_ref(&middle), &evidence)
        })
        .unwrap_err();
        assert!(
            matches!(error, RootWriteError::BankHashMismatch { slot: 2, computed, cluster: actual }
            if computed == root.hash && actual == cluster)
        );
        assert_eq!(
            crate::feed::fatal_reason(&crate::feed::ReplayFeedError::RootWrite(error)),
            "bank_hash_mismatch"
        );
        assert!(metrics.render().contains("bm_bankhash_mismatched_total 1"));
        assert_eq!(writer.oracle.stats().computed, before_computed + 1);
        assert_eq!(writer.oracle.stats().mismatched, 1);
        // The established sequence adopts the durable accounts before updating
        // the persistent oracle. Failure must refuse a reusable checkpoint,
        // not pretend the already-drained root writes were rolled back.
        assert_eq!(writer.driver().store.base().bank_slot(), root.id.slot);
        assert_eq!(writer.driver().chain_head(), (root.id.slot, root.hash));
        assert_eq!(writer.driver().store.unsealed_slots(), 0);
        fixture.assert_root_accounts_hash(writer.driver());
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION),
            before_checkpoint
        );
        assert!(writer.driver().store.base().persist_on_shutdown().is_err());
        assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
        drop((base, root, middle, source, driver));
        worker.join().unwrap();
        assert!(matches!(
            AccountsStore::open(&fixture.dir.join("db")),
            Err(bm_store::StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn injected_oracle_capture_mismatch_is_terminal_before_writes_or_checkpoint() {
        for resume in [false, true] {
            for repeated in [false, true] {
                let fixture = Fixture::new(1024);
                if resume {
                    let (mut driver, worker, _) = fixture.open();
                    ObserverRootWriter::enable(&mut driver)
                        .unwrap()
                        .finish()
                        .unwrap();

                    Fixture::persist_clean_shutdown(driver, worker);
                }
                let (mut driver, worker, _) = fixture.open();
                let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
                let base = writer.root().clone();
                let root = fixture.execute(
                    writer.driver(),
                    &base,
                    2,
                    vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
                );
                let middle = fixture.execute(writer.driver(), &root, 3, vec![]);
                let mut source = fixture.execute(
                    writer.driver(),
                    &middle,
                    4,
                    vec![fixture.vote_root(&middle, 2)],
                );
                let evidence = fixture.evidence(writer.driver(), &source, 2);
                if repeated {
                    writer
                        .apply_root(&root, &source, std::slice::from_ref(&middle), &evidence)
                        .unwrap();
                }
                let before_slot = writer.driver().store.base().bank_slot();
                let before_checkpoint = writer
                    .driver()
                    .store
                    .base()
                    .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION);
                assert_eq!(before_checkpoint.is_some(), resume);
                let before_votes = writer.driver().observer_root_votes(&source).unwrap();
                // Negative capture fixture, NOT a successfully executed bad-hash
                // vote: SVM rejects such a transaction. Only the capture is corrupted;
                // all bank identities, account images, ancestry and root votes are real.
                let attested = Hash::new_unique();
                Arc::get_mut(&mut source)
                    .unwrap()
                    .inject_oracle_vote_for_test(fixture.vote.pubkey(), root.id.slot, attested);
                assert_eq!(
                    writer.driver().observer_root_votes(&source).unwrap(),
                    before_votes
                );
                let before_oracle_stats = writer.oracle.stats().clone();
                let metrics = bm_metrics::Collector::default();
                let error = metrics::with_local_recorder(&metrics, || {
                    writer.apply_root(&root, &source, std::slice::from_ref(&middle), &evidence)
                })
                .unwrap_err();
                assert!(matches!(error,
                    RootWriteError::BankHashMismatch { slot, computed, cluster }
                    if slot == root.id.slot && computed == root.hash && cluster == attested));
                assert_eq!(
                    crate::feed::fatal_reason(&crate::feed::ReplayFeedError::RootWrite(error)),
                    "bank_hash_mismatch"
                );
                assert_eq!(*writer.oracle.stats(), before_oracle_stats);
                assert!(
                    !metrics.render().contains("bm_bankhash_mismatched_total"),
                    "evidence-proof failures do not belong to persistent-oracle computed accounting"
                );
                assert!(
                    matches!(
                        writer.apply_root(&root, &source, std::slice::from_ref(&middle), &evidence),
                        Err(RootWriteError::Failed)
                    ),
                    "concrete oracle divergence cannot remain retryable"
                );
                assert_eq!(writer.driver().store.base().bank_slot(), before_slot);
                assert_eq!(writer.driver().store.unsealed_slots(), 0);
                fixture.assert_root_accounts_hash(writer.driver());
                assert!(fixture.dir.join("db/delta/dirty").exists());
                assert_eq!(
                    writer
                        .driver()
                        .store
                        .base()
                        .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION),
                    before_checkpoint
                );
                assert!(writer.driver().store.base().persist_on_shutdown().is_err());
                assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
                drop((base, root, middle, source));
                drop(driver);
                worker.join().unwrap();
                assert!(matches!(
                    AccountsStore::open(&fixture.dir.join("db")),
                    Err(bm_store::StoreError::FreshSnapshotRequired { .. })
                ));
            }
        }
    }

    #[test]
    fn missing_oracle_epoch_context_is_recoverable_not_a_concrete_mismatch() {
        let fixture = Fixture::new(32);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let mut banks = vec![writer.root().clone()];
        for epoch in 1..=8 {
            let boundary =
                fixture.execute(writer.driver(), banks.last().unwrap(), epoch * 32, vec![]);
            banks.push(boundary);
            if epoch != 8 {
                let distributed = fixture.execute(
                    writer.driver(),
                    banks.last().unwrap(),
                    epoch * 32 + 1,
                    vec![],
                );
                banks.push(distributed);
            }
        }
        let root = banks.last().unwrap().clone();
        let middle = fixture.execute(writer.driver(), &root, 257, vec![]);
        let mut source = fixture.execute(
            writer.driver(),
            &middle,
            258,
            vec![fixture.vote_root(&middle, 256)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 256);
        assert!(
            source.epoch_stakes(0).is_none(),
            "old epoch context is genuinely outside this frozen source's retention"
        );
        // Negative capture fixture: the old-slot attestation lacks a context;
        // its hash alone cannot be classified as a concrete oracle mismatch.
        Arc::get_mut(&mut source)
            .unwrap()
            .inject_oracle_vote_for_test(fixture.vote.pubkey(), 2, Hash::new_unique());
        banks.push(middle);
        let result = writer.apply_root(&root, &source, &banks, &evidence);
        assert!(
            matches!(result, Err(RootWriteError::Invalid(ref reason)) if reason.contains("lacks epoch stake context")),
            "{result:?}"
        );
        assert_eq!(writer.driver().store.base().bank_slot(), 1);
        assert_eq!(writer.driver().store.unsealed_slots(), 0);
        assert!(!fixture.dir.join("db/delta/dirty").exists());
        fixture.assert_root_accounts_hash(writer.driver());
        writer.finish().unwrap();
        drop((banks, root, source));
        Fixture::persist_clean_shutdown(driver, worker);
        let reopened = AccountsStore::open(&fixture.dir.join("db")).unwrap();
        assert_eq!(reopened.checkpoint_slot(), Some(1));
    }

    #[test]
    fn adversarial_confirmed_conflict_is_terminal_before_writes() {
        for resume in [false, true] {
            for (root_slot, confirmed_slot) in [(2, 2), (4, 3), (2, 6)] {
                let fixture = Fixture::new(1024);
                if resume {
                    let (mut driver, worker, _) = fixture.open();
                    ObserverRootWriter::enable(&mut driver)
                        .unwrap()
                        .finish()
                        .unwrap();

                    Fixture::persist_clean_shutdown(driver, worker);
                }
                let (mut driver, worker, _) = fixture.open();
                let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
                let old_checkpoint = writer
                    .driver()
                    .store
                    .base()
                    .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION);
                assert_eq!(old_checkpoint.is_some(), resume);
                let base = writer.root().clone();
                let a2 = fixture.execute(
                    writer.driver(),
                    &base,
                    2,
                    vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
                );
                let a4 = fixture.execute(writer.driver(), &a2, 4, vec![]);
                let a6 = fixture.execute(writer.driver(), &a4, 6, vec![]);
                let source = fixture.execute(
                    writer.driver(),
                    &a6,
                    8,
                    vec![fixture.vote_root(&a6, root_slot)],
                );
                let losing_parent = if confirmed_slot == 6 {
                    fixture.execute(writer.driver(), &base, 3, vec![])
                } else {
                    base.clone()
                };
                let loser = fixture.execute(
                    writer.driver(),
                    &losing_parent,
                    confirmed_slot,
                    vec![fixture.transfer(
                        &fixture.payer,
                        fixture.loser,
                        3_000_000,
                        &losing_parent,
                    )],
                );
                let loser_votes = fixture.execute(
                    writer.driver(),
                    &loser,
                    confirmed_slot + 1,
                    vec![fixture.vote_root(&loser, 1)],
                );
                assert_eq!(
                    loser_votes.oracle_votes(),
                    &[(fixture.vote.pubkey(), confirmed_slot, loser.hash)]
                );
                let mut evidence = fixture.evidence(writer.driver(), &source, root_slot);
                for &(voter, slot, hash) in loser_votes.oracle_votes() {
                    evidence.observe_vote(voter, slot, hash);
                }
                assert_eq!(evidence.confirmed_hash(confirmed_slot), Some(loser.hash));
                let root = if root_slot == 2 { &a2 } else { &a4 };
                let mut banks = vec![a2.clone(), a4.clone(), a6.clone()];
                if confirmed_slot > root_slot {
                    banks.extend([loser.clone(), losing_parent.clone()]);
                }

                // Neither an incomplete proposal nor fabricated caller root weights
                // may turn genuine confirmation evidence into a terminal incident.
                assert!(matches!(
                    writer.apply_root(root, &source, &[], &evidence),
                    Err(RootWriteError::Invalid(_))
                ));
                let unrooted = fixture.execute(writer.driver(), &a6, 9, vec![]);
                let mut fabricated =
                    CommitmentTracker::new(1, writer.driver().epoch_stake_catalog());
                fabricated.observe_bank_roots(
                    (unrooted.id.slot, unrooted.hash),
                    vec![(root_slot, 100_000_000)],
                    100_000_000,
                );
                for &(voter, slot, hash) in loser_votes.oracle_votes() {
                    fabricated.observe_vote(voter, slot, hash);
                }
                assert!(matches!(
                    writer.apply_root(root, &unrooted, &banks, &fabricated),
                    Err(RootWriteError::Invalid(_))
                ));
                assert!(!fixture.dir.join("db/delta/dirty").exists());

                assert!(matches!(
                    writer.apply_root(root, &source, &banks, &evidence),
                    Err(RootWriteError::Contradiction(_))
                ));
                assert_eq!(writer.driver().store.base().bank_slot(), 1);
                assert_eq!(writer.driver().chain_head(), (base.id.slot, base.hash));
                assert_eq!(writer.driver().store.unsealed_slots(), 0);
                fixture.assert_root_accounts_hash(writer.driver());
                assert!(
                    writer
                        .driver()
                        .store
                        .base()
                        .get(&fixture.winner)
                        .unwrap()
                        .is_none()
                );
                assert!(
                    writer
                        .driver()
                        .store
                        .base()
                        .get(&fixture.loser)
                        .unwrap()
                        .is_none()
                );
                assert!(
                    fixture.dir.join("db/delta/dirty").exists(),
                    "authenticated root/confirmed contradiction is terminal even before account writes"
                );
                assert!(matches!(
                    writer.apply_root(root, &source, &banks, &evidence),
                    Err(RootWriteError::Failed)
                ));
                assert_eq!(
                    writer
                        .driver()
                        .store
                        .base()
                        .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION),
                    old_checkpoint
                );
                assert!(writer.driver().store.base().persist_on_shutdown().is_err());
                assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
                drop((
                    banks,
                    base,
                    a2,
                    a4,
                    a6,
                    source,
                    loser,
                    losing_parent,
                    loser_votes,
                    unrooted,
                ));
                drop(driver);
                worker.join().unwrap();
                assert!(matches!(
                    AccountsStore::open(&fixture.dir.join("db")),
                    Err(bm_store::StoreError::FreshSnapshotRequired { .. })
                ));
            }
        }
    }

    #[test]
    fn adversarial_duplicate_only_fork_can_orphan_but_same_slot_version_cannot_root() {
        for (root_slot, losing_slot) in [(2, 3), (4, 3), (2, 2)] {
            for include_loser in [false, true] {
                let fixture = Fixture::with_split_stake(1024, true);
                let (mut driver, worker, _) = fixture.open();
                let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
                let base = writer.root().clone();
                let loser = fixture.execute(
                    writer.driver(),
                    &base,
                    losing_slot,
                    vec![fixture.transfer(&fixture.payer, fixture.loser, 3_000_000, &base)],
                );
                let loser_votes = fixture.execute(
                    writer.driver(),
                    &loser,
                    losing_slot + 1,
                    vec![fixture.vote_root(&loser, 1)],
                );
                assert_eq!(
                    loser_votes.oracle_votes(),
                    &[(fixture.vote.pubkey(), losing_slot, loser.hash)]
                );
                let a2 = fixture.execute(
                    writer.driver(),
                    &base,
                    2,
                    vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
                );
                let a4 = fixture.execute(
                    writer.driver(),
                    &a2,
                    4,
                    vec![fixture.transfer(&fixture.winner_signer, fixture.sink, 1_000_000, &a2)],
                );
                let a8 = fixture.execute(writer.driver(), &a4, 8, vec![]);
                // Both vote accounts now attest A after the earlier B vote's lockout.
                // Stake accounts, epoch contexts and executed source roots all use
                // the same 60/40 split; no caller-supplied replacement weights.
                let first = fixture.execute(
                    writer.driver(),
                    &a8,
                    9,
                    vec![fixture.vote_root(&a8, root_slot)],
                );
                let second_vote = fixture.other_vote.as_ref().unwrap();
                let source = fixture.execute(
                    writer.driver(),
                    &first,
                    10,
                    vec![fixture.vote_root_for(second_vote, &a8, root_slot)],
                );
                let (roots, total) = writer.driver().observer_root_votes(&source).unwrap();
                assert_eq!(total, 100_000_000);
                assert_eq!(
                    roots
                        .iter()
                        .filter(|(slot, _)| *slot == root_slot)
                        .map(|(_, stake)| stake)
                        .sum::<u64>(),
                    total
                );
                let mut evidence = fixture.evidence(writer.driver(), &source, root_slot);
                for &(voter, slot, hash) in loser_votes.oracle_votes() {
                    evidence.observe_vote(voter, slot, hash);
                }
                assert_eq!(evidence.duplicate_hash(losing_slot), Some(loser.hash));
                assert_eq!(evidence.confirmed_hash(losing_slot), None);
                for &(voter, slot, hash) in first.oracle_votes().iter().chain(source.oracle_votes())
                {
                    evidence.observe_vote(voter, slot, hash);
                }
                assert_eq!(evidence.confirmed_hash(8), Some(a8.hash));
                let mut banks = vec![a2.clone(), a4.clone(), a8.clone(), first.clone()];
                if include_loser {
                    banks.push(loser.clone());
                }
                let root = if root_slot == 2 { &a2 } else { &a4 };
                let expected_root = (root.id.slot, root.hash);
                if losing_slot == 2 {
                    assert!(matches!(
                        writer.apply_root(root, &source, &banks, &evidence),
                        Err(RootWriteError::Invalid(_))
                    ));
                    assert_eq!(writer.driver().store.base().bank_slot(), 1);
                    assert!(!fixture.dir.join("db/delta/dirty").exists());
                } else {
                    assert!(
                        writer.apply_root(root, &source, &banks, &evidence).unwrap(),
                        "duplicate-only fork must not block another root above or below it"
                    );
                    assert_eq!(writer.driver().chain_head(), expected_root);
                    fixture.assert_root_accounts_hash(writer.driver());
                }
                assert!(
                    writer
                        .driver()
                        .store
                        .base()
                        .get(&fixture.loser)
                        .unwrap()
                        .is_none()
                );
                writer.finish().unwrap();
                drop((banks, base, a2, a4, a8, first, source, loser, loser_votes));
                Fixture::persist_clean_shutdown(driver, worker);
                let (resumed, resumed_worker, _) = fixture.open();
                if losing_slot != 2 {
                    assert_eq!(resumed.chain_head(), expected_root);
                }
                assert!(resumed.store.base().get(&fixture.loser).unwrap().is_none());
                drop(resumed);
                resumed_worker.join().unwrap();
            }
        }
    }

    #[test]
    fn adversarial_swapped_parent_is_refused_before_execution_and_reanchors_still_work() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let mut a = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
        );
        let b = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 3_000_000, &base)],
        );
        let old = a.bank_snapshot().unwrap();
        let spend = fixture.transfer(&fixture.winner_signer, fixture.sink, 1_000_000, &a);
        let child = fixture.execute(writer.driver(), &a, 4, vec![spend.clone()]);
        let sibling = fixture.execute(
            writer.driver(),
            &a,
            4,
            vec![fixture.transfer(&fixture.winner_signer, fixture.sink, 500_000, &a)],
        );
        assert!(matches!(
            writer.driver().rebase_observer_execution(&child, &b, &base),
            Err(RootWriteError::Invalid(_)),
        ));
        let metadata = child.completion().unwrap();
        let before = writer.driver().shutdown_checkpoint(1);
        let bytes = writer.driver().store.retained_bytes();
        let original = std::mem::replace(
            &mut Arc::get_mut(&mut a).unwrap().accounts,
            b.accounts.clone(),
        );
        let mut callback_ran = false;
        let result =
            writer
                .driver()
                .with_frozen_parent(&a, metadata, || -> Result<(), OverlayError> {
                    callback_ran = true;
                    Err(OverlayError::Authority("swapped parent reached execution"))
                });
        Arc::get_mut(&mut a).unwrap().accounts = original;
        assert!(
            !callback_ran,
            "the immutable account seal must be checked before parent consumption"
        );
        assert!(matches!(result, Ok(None)));
        assert_eq!(writer.driver().store.retained_bytes(), bytes);
        assert_eq!(
            writer.driver().shutdown_checkpoint(1).lt_hash,
            before.lt_hash
        );
        assert_eq!(
            writer.driver().shutdown_checkpoint(1).sections,
            before.sections
        );
        assert!(!fixture.dir.join("db/delta/dirty").exists());
        assert!(writer.driver().frozen_parent_eligible(&a, &metadata));
        let source = fixture.execute(
            writer.driver(),
            &child,
            5,
            vec![fixture.vote_root(&child, 2)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 2);
        writer
            .apply_root(&a, &source, std::slice::from_ref(&child), &evidence)
            .unwrap();
        fixture.assert_root_accounts_hash(writer.driver());
        let rebased = writer
            .driver()
            .rebase_observer_execution(&child, writer.root(), writer.root())
            .unwrap();
        let rebased_sibling = writer
            .driver()
            .rebase_observer_execution(&sibling, writer.root(), writer.root())
            .unwrap();
        let rebased_source = writer
            .driver()
            .rebase_observer_execution(&source, &rebased, writer.root())
            .unwrap();
        assert_eq!(rebased.accounts.depth, 1);
        assert_eq!(rebased_source.accounts.depth, 2);
        assert_eq!(rebased_source.anchor, (2, a.hash));
        for (old, new) in [
            (&child, &rebased),
            (&sibling, &rebased_sibling),
            (&source, &rebased_source),
        ] {
            assert_eq!(old.id, new.id);
            assert_eq!(old.hash, new.hash);
            for key in [fixture.winner, fixture.sink] {
                assert_eq!(
                    old.accounts
                        .get(&key)
                        .unwrap()
                        .map(|entry| (entry.slot, entry.account)),
                    new.accounts
                        .get(&key)
                        .unwrap()
                        .map(|entry| (entry.slot, entry.account)),
                );
            }
            let from_old = fixture.execute(writer.driver(), old, 7, vec![]);
            let from_rebased = fixture.execute(writer.driver(), new, 7, vec![]);
            assert_eq!(from_old.hash, from_rebased.hash);
        }
        let from_old = fixture.execute(writer.driver(), &a, 4, vec![spend.clone()]);
        let reanchored = fixture.execute(writer.driver(), writer.root(), 4, vec![spend]);
        assert_eq!(from_old.hash, child.hash);
        assert_eq!(reanchored.hash, child.hash);
        assert_eq!(
            old.account(&fixture.winner.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            2_000_000
        );
        assert_eq!(
            b.accounts
                .get(&fixture.winner)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            3_000_000
        );
        writer.finish().unwrap();
        drop((
            base,
            a,
            b,
            child,
            old,
            source,
            from_old,
            reanchored,
            sibling,
            rebased,
            rebased_sibling,
            rebased_source,
        ));
        drop(driver);
        worker.join().unwrap();
    }

    #[test]
    fn malformed_root_proposals_refuse_without_poisoning_the_store() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let winner = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
        );
        let loser = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.loser, 3_000_000, &base)],
        );
        let middle = fixture.execute(writer.driver(), &winner, 4, vec![]);
        let source = fixture.execute(
            writer.driver(),
            &middle,
            5,
            vec![fixture.vote_root(&middle, 2)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 2);
        assert!(
            writer.apply_root(&winner, &source, &[], &evidence).is_err(),
            "missing intermediate bank must refuse"
        );
        let inventory = vec![
            winner.clone(),
            loser.clone(),
            middle.clone(),
            source.clone(),
        ];
        assert!(
            writer
                .apply_root(&loser, &source, &inventory, &evidence)
                .is_err(),
            "source from the other branch cannot authorize loser"
        );
        let unrooted_source = fixture.execute(writer.driver(), &middle, 6, vec![]);
        let mut fabricated = CommitmentTracker::new(1, writer.driver().epoch_stake_catalog());
        fabricated.observe_bank_roots(
            (unrooted_source.id.slot, unrooted_source.hash),
            vec![(2, 100_000_000)],
            100_000_000,
        );
        assert!(
            writer
                .apply_root(&winner, &unrooted_source, &inventory, &fabricated)
                .is_err(),
            "caller weights cannot replace actual vote state"
        );
        let foreign_fixture = Fixture::new(1024);
        let (foreign, foreign_worker, _) = foreign_fixture.open();
        let foreign_bank = foreign.pin_current_bank().unwrap();
        assert!(
            writer
                .apply_root(&winner, &foreign_bank, &inventory, &evidence)
                .is_err()
        );
        let mut changed = fixture.execute(writer.driver(), &base, 3, vec![]);
        Arc::get_mut(&mut changed).unwrap().hash = Hash::new_unique();
        assert!(
            writer
                .apply_root(&changed, &source, &inventory, &evidence)
                .is_err(),
            "mutable public labels cannot change a frozen hash"
        );
        let mut swapped = fixture.execute(writer.driver(), &base, 2, vec![]);
        Arc::get_mut(&mut swapped).unwrap().accounts = loser.accounts.clone();
        assert!(
            writer
                .apply_root(&swapped, &source, &inventory, &evidence)
                .is_err(),
            "account views cannot be substituted behind a frozen identity"
        );
        assert_eq!(writer.driver().store.base().bank_slot(), 1);
        assert_eq!(writer.driver().chain_head(), (base.id.slot, base.hash));
        assert!(!fixture.dir.join("db/delta/dirty").exists());
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.winner)
                .unwrap()
                .is_none()
        );
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.loser)
                .unwrap()
                .is_none()
        );
        writer.finish().unwrap();
        drop(swapped);
        drop(changed);
        drop(unrooted_source);
        drop(inventory);
        drop(base);
        drop(winner);
        drop(loser);
        drop(middle);
        drop(source);
        drop(driver);
        worker.join().unwrap();
        drop(foreign_bank);
        drop(foreign);
        foreign_worker.join().unwrap();
    }

    #[test]
    fn authority_cannot_mix_with_canonical_pending_or_promotion() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        driver
            .store
            .stage_commit(
                2,
                vec![(
                    fixture.winner,
                    AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()),
                )],
            )
            .unwrap();
        assert!(ObserverRootWriter::enable(&mut driver).is_err());
        assert_eq!(driver.store.unsealed_slots(), 1);
        assert_eq!(driver.store.base().bank_slot(), 1);
        drop(driver);
        worker.join().unwrap();

        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let id = writer.root().id;
        let metadata = bm_shred::CompletedSlotVersion {
            slot: 2,
            parent_slot: id.slot,
            parent_block_id: id.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        assert!(writer.driver().begin_bank(metadata).is_err());
        assert!(writer.driver().prepare_slot(2, 1).is_err());
        assert!(writer.driver().promote_scratch(2).is_err());
        assert!(writer.driver().store.stage_commit(2, vec![]).is_err());
        assert!(writer.driver().seal_slot(1).is_err());
        assert!(matches!(
            writer
                .driver()
                .checkpoint_on_shutdown(1, writer.driver().shutdown_checkpoint(1)),
            Err(OverlayError::Authority(
                "canonical checkpoint disabled after observer authority transfer"
            ))
        ));
        assert_eq!(writer.driver().current_bank_id(), id);
        writer.finish().unwrap();
        drop(driver);
        worker.join().unwrap();
    }

    #[test]
    fn selected_root_storage_and_epoch_publication_failures_are_terminal() {
        for (publish_failure, resume) in [(false, false), (true, false), (false, true)] {
            let fixture = Fixture::new(32);
            if resume {
                let (mut driver, worker, _) = fixture.open();
                ObserverRootWriter::enable(&mut driver)
                    .unwrap()
                    .finish()
                    .unwrap();
                Fixture::persist_clean_shutdown(driver, worker);
            }
            let (mut driver, worker, epoch_source) = fixture.open();
            let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
            let old_checkpoint = writer
                .driver()
                .store
                .base()
                .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION);
            assert_eq!(old_checkpoint.is_some(), resume);
            let base = writer.root().clone();
            let root_slot = if publish_failure { 32 } else { 2 };
            let root = fixture.execute(
                writer.driver(),
                &base,
                root_slot,
                vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
            );
            let middle = fixture.execute(writer.driver(), &root, root_slot + 1, vec![]);
            let source = fixture.execute(
                writer.driver(),
                &middle,
                root_slot + 2,
                vec![fixture.vote_root(&middle, root_slot)],
            );
            let evidence = fixture.evidence(writer.driver(), &source, root_slot);
            if publish_failure {
                epoch_source.fail.store(true, Ordering::Release);
            } else {
                writer.driver().store.fail_next_flush();
            }
            let timings = bm_metrics::Collector::default();
            let result = metrics::with_local_recorder(&timings, || {
                writer.apply_root(&root, &source, std::slice::from_ref(&middle), &evidence)
            });
            assert!(result.is_err());
            let timings = timings.render();
            crate::wall_metrics::assert_partition(&timings, "root_write");
            assert!(
                timings.contains("scope=\"root_write\",outcome=\"failed\"} 1\n"),
                "{timings}"
            );
            assert!(
                timings.contains("scope=\"root_write\",stage=\"flush_barrier\"}"),
                "{timings}"
            );
            assert!(fixture.dir.join("db/delta/dirty").exists());
            assert_eq!(
                writer
                    .driver()
                    .store
                    .base()
                    .checkpoint_section(crate::driver::EXECUTED_ROOT_CHECKPOINT_SECTION),
                old_checkpoint,
                "failure cannot replace the prior checkpoint with a reusable selected-root checkpoint"
            );
            assert!(writer.driver().store.base().persist_on_shutdown().is_err());
            assert!(matches!(writer.finish(), Err(RootWriteError::Failed)));
            drop(base);
            drop(root);
            drop(middle);
            drop(source);
            drop(driver);
            let joined = worker.join();
            assert_eq!(joined.is_err(), !publish_failure);
            assert!(
                matches!(
                    AccountsStore::open(&fixture.dir.join("db")),
                    Err(bm_store::StoreError::FreshSnapshotRequired { .. })
                ),
                "failed store must refuse reopen"
            );
        }
    }

    #[test]
    fn selected_epoch_root_reopens_with_active_rewards_and_exact_continuation() {
        use solana_vote_program::vote_state::{
            BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE, BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteInitV2,
            VoteStateV4,
        };
        let mut fixture = Fixture::new(32);
        let collector = Pubkey::new_unique();
        let old_collector = Pubkey::new_unique();
        for key in [collector, old_collector] {
            fixture.accounts.insert(
                key,
                AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()),
            );
        }
        for feature in [
            agave_feature_set::custom_commission_collector::id(),
            agave_feature_set::commission_rate_in_basis_points::id(),
            agave_feature_set::delay_commission_updates::id(),
        ] {
            let data = bincode::serialize(&solana_feature_gate_interface::state::Feature {
                activated_at: Some(0),
            })
            .unwrap();
            fixture.accounts.insert(
                feature,
                AccountSharedData::from(Account {
                    lamports: 1,
                    data,
                    owner: solana_sdk_ids::feature::id(),
                    executable: false,
                    rent_epoch: 0,
                }),
            );
        }
        let mut vote_state = VoteStateV4::new(
            &VoteInitV2 {
                node_pubkey: fixture.node.pubkey(),
                authorized_voter: fixture.voter.pubkey(),
                authorized_withdrawer: fixture.voter.pubkey(),
                authorized_voter_bls_pubkey: [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
                authorized_voter_bls_proof_of_possession: [0;
                    BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE],
                inflation_rewards_commission_bps: 7500,
                block_revenue_commission_bps: 10_000,
            },
            &fixture.vote.pubkey(),
            &fixture.node.pubkey(),
            &Clock::default(),
        );
        vote_state.epoch_credits = vec![(0, 10, 0)];
        vote_state.inflation_rewards_collector = collector;
        let encode_vote = |state| {
            let mut account = AccountSharedData::new(
                50_000_000,
                VoteStateV4::size_of(),
                &solana_sdk_ids::vote::id(),
            );
            VoteStateV4::serialize(
                &VoteStateVersions::new_v4(state),
                account.data_as_mut_slice(),
            )
            .unwrap();
            account
        };
        let vote_account = encode_vote(vote_state.clone());
        fixture
            .accounts
            .insert(fixture.vote.pubkey(), vote_account.clone());
        fixture
            .stakes
            .vote_accounts
            .get_mut(&fixture.vote.pubkey())
            .unwrap()
            .1 = vote_account;
        // Rebuild the exact initial accounts hash after customizing this fixture.
        let mut lt = crate::bankhash::AccountsLtHash::from_seed([0; 1024]);
        for (key, account) in &fixture.accounts {
            lt.apply(key, None, Some(account));
        }
        for (word, bytes) in fixture
            .lt_hash
            .iter_mut()
            .zip(lt.to_bytes().as_chunks::<2>().0)
        {
            *word = u16::from_le_bytes(*bytes);
        }
        fixture.root_hash = crate::bankhash::bank_hash(
            &fixture.parent_hash,
            0,
            &fixture.last_hash,
            &lt,
            &solana_hard_forks::HardForks::default(),
            1,
            0,
        );
        fixture.write_base();
        let (mut driver, worker, epoch_source) = fixture.open();
        // Pinned calculation.rs:627-672: delayed rate uses the epoch-0 snapshot,
        // but destination comes from CURRENT distribution vote state, not that
        // snapshot (nor the epoch-1 rate, which is still 75%).
        vote_state.inflation_rewards_commission_bps = 2500;
        vote_state.inflation_rewards_collector = old_collector;
        epoch_source
            .rows
            .lock()
            .unwrap()
            .get_mut(&0)
            .unwrap()
            .get_mut(&fixture.vote.pubkey())
            .unwrap()
            .1 = encode_vote(vote_state);
        driver.set_epoch_source(epoch_source.clone());
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let loser = fixture.execute(
            writer.driver(),
            &base,
            31,
            vec![fixture.transfer(&fixture.payer, fixture.loser, 3_000_000, &base)],
        );
        let parent = fixture.execute(
            writer.driver(),
            &base,
            31,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
        );
        let root = fixture.execute(
            writer.driver(),
            &parent,
            32,
            vec![fixture.transfer(&fixture.winner_signer, fixture.sink, 1_000_000, &parent)],
        );
        let middle = fixture.execute(writer.driver(), &root, 33, vec![]);
        let source = fixture.execute(
            writer.driver(),
            &middle,
            34,
            vec![fixture.vote_root(&middle, 32)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 32);
        let rewards_key = sysvar::epoch_rewards::id();
        let rewards_account = root.accounts.get(&rewards_key).unwrap().unwrap().account;
        let rewards: solana_epoch_rewards::EpochRewards =
            bincode::deserialize(rewards_account.data()).unwrap();
        assert!(rewards.active);
        assert!(rewards.total_rewards > 0);
        assert!(rewards.total_points > 0);
        let commission = (u128::from(rewards.total_rewards) * 2500 / 10_000) as u64;
        let stake_payout = (u128::from(rewards.total_rewards) * 7500 / 10_000) as u64;
        assert!(commission > 0 && stake_payout > 0);
        assert_eq!(rewards.distributed_rewards, commission);
        assert!(rewards.distributed_rewards < rewards.total_rewards);
        let expected_collector = root.accounts.get(&collector).unwrap().unwrap().account;
        assert_eq!(expected_collector.lamports(), 1_000_000 + commission);
        assert_eq!(
            root.accounts.get(&old_collector).unwrap().unwrap().account,
            fixture.accounts[&old_collector]
        );
        let stake_key = fixture.stakes.stake_delegations[0].0;
        let expected_stake = middle.accounts.get(&stake_key).unwrap().unwrap().account;
        assert_eq!(
            expected_stake.lamports(),
            fixture.accounts[&stake_key].lamports() + stake_payout
        );
        let expected_capitalization = middle.bank_snapshot().unwrap().capitalization();
        assert_eq!(
            expected_capitalization,
            root.bank_snapshot().unwrap().capitalization() + stake_payout
        );
        assert_eq!(
            middle.accounts.get(&collector).unwrap().unwrap().account,
            expected_collector
        );
        let expected_rewards = middle.accounts.get(&rewards_key).unwrap().unwrap().account;
        let completed_rewards =
            bincode::deserialize::<solana_epoch_rewards::EpochRewards>(expected_rewards.data())
                .unwrap();
        assert!(!completed_rewards.active);
        assert_eq!(
            completed_rewards.distributed_rewards,
            commission + stake_payout
        );
        assert!(
            epoch_source.catalog.get(2).is_none(),
            "unrooted epoch artifacts are private"
        );
        assert!(
            writer
                .apply_root(
                    &root,
                    &source,
                    &[loser.clone(), parent.clone(), middle.clone()],
                    &evidence
                )
                .unwrap()
        );
        fixture.assert_root_accounts_hash(writer.driver());
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.payer.pubkey())
                .unwrap()
                .unwrap()
                .modification_slot,
            31
        );
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.winner)
                .unwrap()
                .unwrap()
                .lamports,
            995_000,
            "ancestor funding must be written before descendant spending"
        );
        let context = epoch_source
            .catalog
            .get(2)
            .unwrap()
            .fingerprint()
            .to_bytes();
        assert_eq!(
            context,
            root.epoch_stakes(2).unwrap().fingerprint().to_bytes()
        );
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&rewards_key)
                .unwrap()
                .unwrap()
                .data,
            rewards_account.data()
        );
        assert_eq!(
            writer
                .driver()
                .store
                .base()
                .get(&stake_key)
                .unwrap()
                .unwrap()
                .lamports,
            fixture.accounts[&stake_key].lamports(),
            "future reward distribution must not leak into root"
        );
        assert!(
            writer
                .driver()
                .store
                .base()
                .get(&fixture.loser)
                .unwrap()
                .is_none()
        );
        assert!(base.accounts.get(&rewards_key).unwrap().is_none());
        let rebased_middle = writer
            .driver()
            .rebase_observer_execution(&middle, writer.root(), writer.root())
            .unwrap();
        let rebased_source = writer
            .driver()
            .rebase_observer_execution(&source, &rebased_middle, writer.root())
            .unwrap();
        assert_eq!(
            rebased_middle
                .accounts
                .get(&stake_key)
                .unwrap()
                .unwrap()
                .account,
            expected_stake
        );
        assert_eq!(
            rebased_middle
                .accounts
                .get(&rewards_key)
                .unwrap()
                .unwrap()
                .account,
            expected_rewards
        );
        let from_old = fixture.execute(writer.driver(), &source, 35, vec![]);
        let from_rebased = fixture.execute(writer.driver(), &rebased_source, 35, vec![]);
        assert_eq!(from_old.hash, from_rebased.hash);
        drop((rebased_middle, rebased_source, from_old, from_rebased));
        let expected_hash = middle.hash;
        let root_hash = root.hash;
        let capitalization = writer.driver().capitalization();
        writer.finish().unwrap();
        drop(base);
        drop(loser);
        drop(parent);
        drop(root);
        drop(middle);
        drop(source);
        Fixture::persist_clean_shutdown(driver, worker);
        assert!(!fixture.dir.join("db/delta/dirty").exists());

        let (mut resumed, resumed_worker, resumed_source) = fixture.open();
        assert_eq!(resumed.store.base().checkpoint_slot(), Some(32));
        assert_eq!(resumed.chain_head(), (32, root_hash));
        assert_eq!(resumed.capitalization(), capitalization);
        assert_eq!(
            resumed.store.get(&rewards_key).unwrap().unwrap().account,
            rewards_account,
            "clean reopen must retain the active plan with a nonzero unpaid stake portion"
        );
        assert_eq!(
            resumed.store.get(&collector).unwrap().unwrap().account,
            expected_collector,
            "restoring active rewards must not repay commission"
        );
        assert_eq!(
            resumed_source
                .catalog
                .get(2)
                .unwrap()
                .fingerprint()
                .to_bytes(),
            context
        );
        fixture.assert_root_accounts_hash(&resumed);
        let continued = fixture.execute(&resumed, &resumed.pin_current_bank().unwrap(), 33, vec![]);
        assert_eq!(
            continued.hash, expected_hash,
            "restored active reward plan must produce the exact next bank"
        );
        assert_eq!(
            continued.bank_snapshot().unwrap().capitalization(),
            expected_capitalization
        );
        assert_eq!(
            continued.accounts.get(&collector).unwrap().unwrap().account,
            expected_collector,
            "continuing stake distribution must not repay commission"
        );
        assert_eq!(
            continued
                .accounts
                .get(&old_collector)
                .unwrap()
                .unwrap()
                .account,
            fixture.accounts[&old_collector]
        );
        assert_eq!(
            continued.accounts.get(&stake_key).unwrap().unwrap().account,
            expected_stake
        );
        assert_eq!(
            continued
                .accounts
                .get(&rewards_key)
                .unwrap()
                .unwrap()
                .account,
            expected_rewards
        );
        ObserverRootWriter::enable(&mut resumed)
            .unwrap()
            .finish()
            .unwrap();
        drop(continued);
        drop(resumed);
        resumed_worker.join().unwrap();
    }

    #[test]
    fn checkpoint_failure_after_selected_writes_never_cleans_the_store() {
        let fixture = Fixture::new(1024);
        let (mut driver, worker, _) = fixture.open();
        let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
        let base = writer.root().clone();
        let root = fixture.execute(
            writer.driver(),
            &base,
            2,
            vec![fixture.transfer(&fixture.payer, fixture.winner, 2_000_000, &base)],
        );
        let middle = fixture.execute(writer.driver(), &root, 3, vec![]);
        let source = fixture.execute(
            writer.driver(),
            &middle,
            4,
            vec![fixture.vote_root(&middle, 2)],
        );
        let evidence = fixture.evidence(writer.driver(), &source, 2);
        writer
            .apply_root(&root, &source, std::slice::from_ref(&middle), &evidence)
            .unwrap();
        assert_eq!(writer.driver().store.base().bank_slot(), 2);
        writer.driver().store.fail_next_flush();
        assert!(writer.finish().is_err());
        assert!(driver.store.base().checkpoint_slot().is_none());
        assert!(driver.store.base().persist_on_shutdown().is_err());
        assert!(fixture.dir.join("db/delta/dirty").exists());
        drop(base);
        drop(root);
        drop(middle);
        drop(source);
        drop(driver);
        assert!(worker.join().is_err());
        assert!(matches!(
            AccountsStore::open(&fixture.dir.join("db")),
            Err(bm_store::StoreError::FreshSnapshotRequired { .. })
        ));
    }
}
