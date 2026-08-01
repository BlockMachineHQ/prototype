//! Phase-7A production adapter around the bm-epoch domain and artifact repository.
//! `EpochSource`, store checkpoint lookup, catalog publication, and sigverify
//! installation remain here until the Phase-7B two-step preflight cutover.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};

pub(crate) use bm_epoch::artifacts::{EpochArtifact, EpochVoteStakeRows, EpochVoteStakes};
use bm_epoch::artifacts::{
    EpochArtifactRefs, EpochArtifactRepository, artifact_identity, decode_artifact_refs,
    encode_artifact_refs, generated_epoch_retention_bound,
};
use bm_store::AccountsStore;
use solana_account::AccountSharedData;
use solana_clock::Epoch;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::Pubkey;

use crate::leaders;

pub(crate) use bm_epoch::leaders::authorized_voters_for_epoch;

pub(crate) struct ManifestEpochSource {
    epoch_vote_stakes: EpochVoteStakes,
    generated_epoch_vote_stakes: Mutex<EpochVoteStakes>,
    artifact_refs: Mutex<BTreeMap<Epoch, [u8; 32]>>,
    artifact_repository: EpochArtifactRepository,
    epoch_schedule: EpochSchedule,
    epoch_stake_catalog: bm_epoch::EpochStakeCatalog,
    /// The live shred-sigverify leader schedule handle (hot-swappable).
    slot_pubkeys: bm_shred::SharedSlotPubkeys,
}

/// Wire the production epoch-advance source into the driver and restore any
/// in-flight partitioned rewards — the one sequence shared by `main` and the
/// integrated boundary test, so a restart in either exercises identical code.
/// Order matters: the rewards restore reads `epoch_vote_accounts` through the
/// just-attached source.
pub(crate) fn attach_epoch_source(
    driver: &mut bm_replay::ReplayDriver<AccountsStore, bm_svm::SvmExecutor>,
    epoch_vote_stakes: EpochVoteStakes,
    restored_epoch_artifacts: &BTreeMap<Epoch, EpochArtifact>,
    extract_dir: &Path,
    epoch_schedule: EpochSchedule,
    epoch_stake_catalog: bm_epoch::EpochStakeCatalog,
    slot_pubkeys: bm_shred::SharedSlotPubkeys,
) -> Result<(), String> {
    driver.set_epoch_source(Arc::new(ManifestEpochSource {
        epoch_vote_stakes,
        generated_epoch_vote_stakes: Mutex::new(HashMap::new()),
        artifact_refs: Mutex::new(
            restored_epoch_artifacts
                .iter()
                .map(|(epoch, artifact)| {
                    (
                        *epoch,
                        artifact_identity(artifact).expect("validated restored artifact"),
                    )
                })
                .collect(),
        ),
        artifact_repository: EpochArtifactRepository::new(
            extract_dir.join("db/meta/epoch-artifacts"),
        ),
        epoch_schedule,
        epoch_stake_catalog,
        slot_pubkeys,
    }));
    driver.restore_partitioned_rewards_if_active()
}

impl ManifestEpochSource {
    fn vote_stakes(&self, epoch: Epoch) -> Option<EpochVoteStakeRows> {
        self.epoch_vote_stakes.get(&epoch).cloned().or_else(|| {
            self.generated_epoch_vote_stakes
                .lock()
                .unwrap()
                .get(&epoch)
                .cloned()
        })
    }

    /// Build the epoch's `SlotPubkeys` (slot → leader identity) from the frozen
    /// stakes, or `None` if the manifest doesn't carry that epoch / it has no
    /// stake. Shared by `epoch_stakes` and `extend_sigverify`.
    fn build_slot_pubkeys(&self, epoch: u64) -> Option<(bm_shred::SlotPubkeys, u64)> {
        let vote_stakes = self.vote_stakes(epoch)?;
        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, stats) = leaders::build_from_epoch_stakes(
            epoch,
            slots_per_epoch,
            &vote_stakes,
        )
        .unwrap_or_else(|error| {
            panic!("failed to build required manifest leader schedule for epoch {epoch}: {error}")
        });
        let start = self.epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        let sp =
            leaders::slot_pubkeys_for_range(&schedule, &self.epoch_schedule, epoch, start, end);
        Some((sp, stats.total_effective_stake))
    }
}

impl bm_replay::EpochSource for ManifestEpochSource {
    fn epoch_stakes(&self, epoch: u64) -> Option<bm_replay::EpochStakes> {
        let vote_stakes = self.vote_stakes(epoch)?;
        let (_sp, total_effective_stake) = self.build_slot_pubkeys(epoch)?;
        // Rebuild the schedule for the FULL (identity + vote address) leader
        // map — the replay fee path needs the vote address for SIMD-0232's
        // collector lookup.
        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, _) = leaders::build_from_epoch_stakes(epoch, slots_per_epoch, &vote_stakes)
            .unwrap_or_else(|error| {
                panic!("failed to build manifest leader schedule for epoch {epoch}: {error}")
            });
        let start = self.epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        let leaders_map =
            leaders::slot_leaders_for_range(&schedule, &self.epoch_schedule, epoch, start, end);
        let vote_stakes_map = vote_stakes
            .iter()
            .map(|(pk, stake, _)| (*pk, (*stake, ())))
            .collect();
        Some(bm_replay::EpochStakes {
            vote_stakes: vote_stakes_map,
            total_stake: total_effective_stake,
            leaders: leaders_map,
        })
    }

    fn epoch_vote_accounts(
        &self,
        epoch: u64,
    ) -> Option<HashMap<Pubkey, solana_account::AccountSharedData>> {
        // The frozen `(vote_pubkey, stake, account)` tuples for `epoch` from the
        // manifest's `versioned_epoch_stakes`. The `account` carries the vote state
        // (incl. commission) as of that epoch-stake's computation — the lagged
        // commission `delay_commission_updates` splits rewards with.
        let vote_stakes = self.vote_stakes(epoch)?;
        Some(
            vote_stakes
                .iter()
                .map(|(pk, _stake, account)| (*pk, account.clone()))
                .collect(),
        )
    }

    fn publish_epoch(
        &self,
        epoch: Epoch,
        vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    ) -> Result<(), String> {
        let mut vote_stakes: Vec<_> = vote_accounts
            .into_iter()
            .map(|(pubkey, (stake, account))| (pubkey, stake, account))
            .collect();
        vote_stakes.sort_unstable_by_key(|(pubkey, _, _)| *pubkey);
        let artifact = EpochArtifact::new(epoch, vote_stakes.clone());
        let artifact_hash = self.artifact_repository.publish(&artifact)?;

        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, stats) =
            leaders::build_from_epoch_stakes(epoch, slots_per_epoch, &vote_stakes)
                .map_err(|error| format!("build generated epoch {epoch} leaders: {error}"))?;
        let start = self.epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        let slot_pubkeys =
            leaders::slot_pubkeys_for_range(&schedule, &self.epoch_schedule, epoch, start, end);

        let records = leaders::stake_records_for_epoch(epoch, &vote_stakes)
            .map_err(|error| format!("build generated epoch {epoch} stake records: {error}"))?;
        let context = bm_epoch::EpochStakeContext::new(epoch, records)
            .map_err(|error| format!("build generated epoch {epoch} stake context: {error}"))?;
        if context.total_stake().get() != stats.total_effective_stake {
            return Err(format!(
                "generated epoch {epoch} context total {} != leader total {}",
                context.total_stake(),
                stats.total_effective_stake,
            ));
        }
        self.epoch_stake_catalog
            .publish(context)
            .map_err(|error| format!("publish generated epoch {epoch} context: {error}"))?;
        self.generated_epoch_vote_stakes
            .lock()
            .unwrap()
            .insert(epoch, vote_stakes);
        self.artifact_refs
            .lock()
            .unwrap()
            .insert(epoch, artifact_hash);

        // Retention, verbatim agave `update_epoch_stakes` (bank.rs:2399-2407):
        // inserting leader-schedule epoch `epoch` prunes everything below
        // `epoch - (MAX_LEADER_SCHEDULE_STAKES - 1)` from every generated-state
        // holder — catalog contexts, vote-stake maps, checkpoint artifact refs,
        // and the content-addressed files those refs point at. Without this the
        // maps, the catalog, the checkpoint section, and the artifact directory
        // all grow one epoch per boundary, unbounded. File deletion is
        // best-effort: a leftover file is dead weight the resume loader skips
        // below the bound anyway, never a correctness input.
        let retention_bound = generated_epoch_retention_bound(epoch);
        let pruned_contexts = self.epoch_stake_catalog.prune_below(retention_bound);
        self.generated_epoch_vote_stakes
            .lock()
            .unwrap()
            .retain(|&generated_epoch, _| generated_epoch >= retention_bound);
        let stale_refs: Vec<(Epoch, [u8; 32])> = {
            let mut refs = self.artifact_refs.lock().unwrap();
            let stale = refs
                .range(..retention_bound)
                .map(|(&stale_epoch, &hash)| (stale_epoch, hash))
                .collect();
            refs.retain(|&ref_epoch, _| ref_epoch >= retention_bound);
            stale
        };
        for (stale_epoch, hash) in &stale_refs {
            if let Err(error) = self.artifact_repository.remove(*stale_epoch, hash) {
                tracing::warn!(
                    stale_epoch,
                    %error,
                    "failed to delete pruned epoch artifact",
                );
            }
        }
        if pruned_contexts > 0 || !stale_refs.is_empty() {
            tracing::info!(
                leader_schedule_epoch = epoch,
                retention_bound,
                pruned_contexts,
                pruned_artifacts = stale_refs.len(),
                "pruned generated epoch state below the agave retention bound",
            );
        }

        let prune_before = self
            .epoch_schedule
            .get_first_slot_in_epoch(epoch.saturating_sub(2));
        self.slot_pubkeys
            .install(slot_pubkeys, Some(prune_before))
            .map_err(|error| format!("install generated epoch {epoch} leaders: {error}"))?;
        tracing::info!(
            epoch,
            total_stake = stats.total_effective_stake,
            "generated and published future epoch stakes",
        );
        Ok(())
    }

    fn checkpoint_blob(&self) -> Vec<u8> {
        let artifacts: Vec<_> = self
            .artifact_refs
            .lock()
            .unwrap()
            .iter()
            .map(|(&epoch, &fingerprint)| (epoch, fingerprint))
            .collect();
        encode_artifact_refs(&EpochArtifactRefs::new(artifacts))
            .expect("serialize epoch artifact references")
    }

    fn extend_sigverify(&self, epoch: u64) {
        let Some((sp, _)) = self.build_slot_pubkeys(epoch) else {
            tracing::warn!(epoch, "extend_sigverify: no manifest stakes for epoch");
            return;
        };
        // Merge the new epoch's leaders into the live schedule so slots from BOTH
        // the prior and new epoch verify (straddling FEC sets), then prune epochs
        // older than the previous one to bound growth.
        let prune_before = self
            .epoch_schedule
            .get_first_slot_in_epoch(epoch.saturating_sub(1));
        let size = self
            .slot_pubkeys
            .install(sp, Some(prune_before))
            .unwrap_or_else(|error| {
                panic!("conflicting shred leader schedule while extending epoch {epoch}: {error}")
            });
        tracing::info!(
            epoch,
            slot_pubkeys = size,
            "extended shred sigverify to epoch"
        );
    }
}

pub(crate) fn load_epoch_artifacts(
    store: &AccountsStore,
    extract_dir: &Path,
    resume_epoch: Epoch,
) -> Result<BTreeMap<Epoch, EpochArtifact>, String> {
    let Some(blob) = store.checkpoint_section(bm_replay::EPOCH_SOURCE_CHECKPOINT_SECTION) else {
        return Ok(BTreeMap::new());
    };
    let refs = decode_artifact_refs(&blob)?;
    EpochArtifactRepository::new(extract_dir.join("db/meta/epoch-artifacts"))
        .restore(&refs, resume_epoch)
}
