//! Main-owned epoch publication and checkpoint-reference orchestration.

use std::collections::BTreeMap;
use std::path::Path;

use bm_epoch::artifacts::{
    ArtifactIdentity, EpochArtifactRefs, EpochArtifactRepository, artifact_identity,
    decode_artifact_refs, encode_artifact_refs, generated_epoch_retention_bound,
};
pub(crate) use bm_epoch::artifacts::{EpochArtifact, EpochVoteStakes};
use bm_epoch::{EpochExecutionData, GeneratedEpochData, PublishedEpochData};
use bm_store::AccountsStore;
use solana_clock::Epoch;
use solana_epoch_schedule::EpochSchedule;

pub(crate) use bm_epoch::leaders::authorized_voters_for_epoch;

pub(crate) struct EpochOrchestrator {
    repository: EpochArtifactRepository,
    refs: BTreeMap<Epoch, ArtifactIdentity>,
    catalog: bm_epoch::EpochStakeCatalog,
    slot_pubkeys: bm_shred::SharedSlotPubkeys,
    epoch_schedule: EpochSchedule,
}

impl EpochOrchestrator {
    pub(crate) fn new(
        extract_dir: &Path,
        restored: &BTreeMap<Epoch, EpochArtifact>,
        catalog: bm_epoch::EpochStakeCatalog,
        slot_pubkeys: bm_shred::SharedSlotPubkeys,
        epoch_schedule: EpochSchedule,
    ) -> Result<Self, String> {
        let refs = restored
            .iter()
            .map(|(&epoch, artifact)| Ok((epoch, artifact_identity(artifact)?)))
            .collect::<Result<_, String>>()?;
        Ok(Self {
            repository: EpochArtifactRepository::new(extract_dir.join("db/meta/epoch-artifacts")),
            refs,
            catalog,
            slot_pubkeys,
            epoch_schedule,
        })
    }

    /// Artifact -> catalog -> shred leaders -> checkpoint reference. Replay is
    /// resumed only after this complete synchronous sequence succeeds.
    pub(crate) fn publish_generated(
        &mut self,
        generated: GeneratedEpochData,
    ) -> Result<PublishedEpochData, String> {
        let execution = bm_epoch::leaders::validate_execution_data(
            &generated.artifact,
            &self.epoch_schedule,
            &generated.execution,
        )?;
        let epoch = execution.epoch;
        self.catalog
            .validate_publication(execution.stakes.as_ref())
            .map_err(|error| format!("validate generated epoch {epoch} context: {error}"))?;
        self.slot_pubkeys
            .validate_install(execution.shred_leaders.as_ref())
            .map_err(|error| format!("validate generated epoch {epoch} shred leaders: {error}"))?;
        let identity = self.repository.publish(&generated.artifact)?;
        if identity != execution.artifact_identity {
            return Err(format!(
                "published epoch {epoch} artifact identity disagrees with execution data"
            ));
        }
        self.catalog
            .publish_and_prune(
                (*execution.stakes).clone(),
                &[epoch.saturating_sub(1), epoch],
            )
            .map_err(|error| format!("publish generated epoch {epoch} context: {error}"))?;
        let prune_before = self
            .epoch_schedule
            .get_first_slot_in_epoch(epoch.saturating_sub(2));
        self.slot_pubkeys
            .install((*execution.shred_leaders).clone(), Some(prune_before))
            .map_err(|error| format!("install generated epoch {epoch} shred leaders: {error}"))?;
        self.refs.insert(epoch, identity);
        self.prune(epoch);
        Ok(PublishedEpochData {
            execution,
            reference: (epoch, identity),
        })
    }

    pub(crate) fn checkpoint_blob(&self) -> Result<Vec<u8>, String> {
        encode_artifact_refs(&EpochArtifactRefs::new(
            self.refs
                .iter()
                .map(|(&epoch, &identity)| (epoch, identity)),
        ))
    }

    fn prune(&mut self, epoch: Epoch) {
        let bound = generated_epoch_retention_bound(epoch);
        let stale = self
            .refs
            .range(..bound)
            .map(|(&epoch, &identity)| (epoch, identity))
            .collect::<Vec<_>>();
        self.refs.retain(|&epoch, _| epoch >= bound);
        for (epoch, identity) in stale {
            if let Err(error) = self.repository.remove(epoch, &identity) {
                tracing::warn!(epoch, %error, "failed to remove pruned epoch artifact");
            }
        }
    }
}

pub(crate) fn execution_data(
    vote_stakes: &EpochVoteStakes,
    epoch_schedule: &EpochSchedule,
) -> Result<BTreeMap<Epoch, EpochExecutionData>, String> {
    vote_stakes
        .iter()
        .map(|(&epoch, rows)| {
            bm_epoch::leaders::execution_data(epoch, epoch_schedule, rows).map(|data| (epoch, data))
        })
        .collect()
}

pub(crate) fn install_execution_data(
    driver: &bm_replay::ReplayDriver<AccountsStore, bm_svm::SvmExecutor>,
    data: &BTreeMap<Epoch, EpochExecutionData>,
) -> Result<(), String> {
    for execution in data.values() {
        driver.install_epoch_execution_data(execution.clone(), false)?;
    }
    driver.restore_partitioned_rewards_if_active()
}

pub(crate) fn load_epoch_artifacts(
    store: &AccountsStore,
    extract_dir: &Path,
    resume_epoch: Epoch,
) -> Result<BTreeMap<Epoch, EpochArtifact>, String> {
    let Some(blob) = store.checkpoint_section(bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION) else {
        return if store.checkpoint_slot().is_some() {
            Err(format!(
                "forward checkpoint lacks required {} section",
                bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION
            ))
        } else {
            Ok(BTreeMap::new())
        };
    };
    let refs = decode_artifact_refs(&blob)?;
    EpochArtifactRepository::new(extract_dir.join("db/meta/epoch-artifacts"))
        .restore(&refs, resume_epoch)
}
