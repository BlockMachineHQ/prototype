//! The production `EpochSource`: manifest-frozen epoch stakes plus the
//! generated epochs published at each boundary, persisted as content-addressed
//! disk artifacts referenced from the store checkpoint. Extracted verbatim
//! from `main.rs` so the integrated boundary test (PROGRESS.md item 28) drives
//! the identical publish/restore code `main` runs.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bm_store::AccountsStore;
use solana_account::AccountSharedData;
use solana_clock::Epoch;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::Pubkey;
use solana_vote::vote_account::VoteAccount;

use crate::leaders;

pub(crate) const EPOCH_ARTIFACT_VERSION: u32 = 1;
/// Agave `MAX_LEADER_SCHEDULE_STAKES` (bank.rs:243): its `epoch_stakes` map
/// retains at most this many epochs, pruned when a new leader-schedule epoch is
/// inserted (`update_epoch_stakes`, bank.rs:2399-2407). bm bounds generated
/// epoch state (catalog contexts, vote-stake maps, disk artifacts, checkpoint
/// refs) with the same constant so retention never grows across epochs.
pub(crate) const MAX_LEADER_SCHEDULE_STAKES: Epoch = 5;
pub(crate) type EpochVoteStakeRows = Vec<(Pubkey, u64, AccountSharedData)>;
pub(crate) type EpochVoteStakes = HashMap<Epoch, EpochVoteStakeRows>;

/// The oldest epoch retained when `leader_schedule_epoch` is inserted —
/// verbatim agave `update_epoch_stakes` (bank.rs:2402-2407): retain
/// `epoch >= leader_schedule_epoch - (MAX_LEADER_SCHEDULE_STAKES - 1)`.
pub(crate) fn generated_epoch_retention_bound(leader_schedule_epoch: Epoch) -> Epoch {
    leader_schedule_epoch.saturating_sub(MAX_LEADER_SCHEDULE_STAKES - 1)
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct EpochArtifact {
    pub(crate) version: u32,
    pub(crate) epoch: Epoch,
    pub(crate) vote_stakes: EpochVoteStakeRows,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct EpochArtifactRefs {
    version: u32,
    artifacts: Vec<(Epoch, [u8; 32])>,
}

pub(crate) struct ManifestEpochSource {
    epoch_vote_stakes: EpochVoteStakes,
    generated_epoch_vote_stakes: Mutex<EpochVoteStakes>,
    artifact_refs: Mutex<BTreeMap<Epoch, [u8; 32]>>,
    artifact_dir: PathBuf,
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
                .map(|(epoch, artifact)| (*epoch, epoch_artifact_hash(artifact)))
                .collect(),
        ),
        artifact_dir: extract_dir.join("db/meta/epoch-artifacts"),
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
        let artifact = EpochArtifact {
            version: EPOCH_ARTIFACT_VERSION,
            epoch,
            vote_stakes: vote_stakes.clone(),
        };
        let artifact_hash = persist_epoch_artifact(&self.artifact_dir, &artifact)?;

        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, stats) =
            leaders::build_from_epoch_stakes(epoch, slots_per_epoch, &vote_stakes)
                .map_err(|error| format!("build generated epoch {epoch} leaders: {error}"))?;
        let start = self.epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        let slot_pubkeys =
            leaders::slot_pubkeys_for_range(&schedule, &self.epoch_schedule, epoch, start, end);

        let records = vote_stakes
            .iter()
            .filter(|(_, stake, _)| *stake != 0)
            .map(|(vote_pubkey, stake, account)| {
                let vote_account = VoteAccount::try_from(account.clone()).map_err(|error| {
                    format!(
                        "generated epoch {epoch} vote account {vote_pubkey} is invalid: \
                         {error:?}"
                    )
                })?;
                let authorized_voter = vote_account
                    .vote_state_view()
                    .get_authorized_voter(epoch)
                    .copied()
                    .ok_or_else(|| {
                        format!(
                            "generated epoch {epoch} positive-stake vote account {vote_pubkey} \
                             has no authorized voter"
                        )
                    })?;
                Ok(bm_epoch::EpochStakeRecord {
                    vote_pubkey: *vote_pubkey,
                    stake: *stake,
                    authorized_voter,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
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
            let path = epoch_artifact_path(&self.artifact_dir, *stale_epoch, hash);
            if let Err(error) = std::fs::remove_file(&path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(
                    stale_epoch,
                    path = %path.display(),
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
        let artifacts = self
            .artifact_refs
            .lock()
            .unwrap()
            .iter()
            .map(|(&epoch, &fingerprint)| (epoch, fingerprint))
            .collect();
        bincode::serialize(&EpochArtifactRefs {
            version: EPOCH_ARTIFACT_VERSION,
            artifacts,
        })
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

fn epoch_artifact_hash(artifact: &EpochArtifact) -> [u8; 32] {
    let bytes = bincode::serialize(artifact).expect("serialize epoch artifact");
    *blake3::hash(&bytes).as_bytes()
}

fn epoch_artifact_path(artifact_dir: &Path, epoch: Epoch, hash: &[u8; 32]) -> PathBuf {
    artifact_dir.join(format!(
        "{epoch}-{}.bin",
        blake3::Hash::from_bytes(*hash).to_hex()
    ))
}

fn fsync_dir(dir: &Path) -> Result<(), String> {
    std::fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| format!("sync directory {}: {error}", dir.display()))
}

fn persist_epoch_artifact(
    artifact_dir: &Path,
    artifact: &EpochArtifact,
) -> Result<[u8; 32], String> {
    std::fs::create_dir_all(artifact_dir).map_err(|error| {
        format!(
            "create epoch artifact directory {}: {error}",
            artifact_dir.display()
        )
    })?;
    // A checkpoint referencing this artifact survives a crash only if the
    // `epoch-artifacts` directory ENTRY survives in its parent — fsyncing the
    // new directory itself does not persist that entry.
    if let Some(parent) = artifact_dir.parent() {
        fsync_dir(parent)?;
    }
    let bytes = bincode::serialize(artifact)
        .map_err(|error| format!("serialize epoch {} artifact: {error}", artifact.epoch))?;
    let hash = *blake3::hash(&bytes).as_bytes();
    let path = epoch_artifact_path(artifact_dir, artifact.epoch, &hash);
    if path.exists() {
        let existing = std::fs::read(&path)
            .map_err(|error| format!("read existing epoch artifact {}: {error}", path.display()))?;
        if existing != bytes {
            return Err(format!(
                "existing epoch artifact {} does not match its content-addressed payload",
                path.display()
            ));
        }
        // A file left visible by an earlier attempt may never have become
        // durable (crash between rename and directory sync). Re-establish
        // durability before this hash can be checkpoint-referenced.
        std::fs::File::open(&path)
            .and_then(|file| file.sync_all())
            .map_err(|error| format!("sync existing epoch artifact {}: {error}", path.display()))?;
        fsync_dir(artifact_dir)?;
        return Ok(hash);
    }

    // Unique per attempt: PID reuse after a crash (or a fixed PID 1 in a
    // container) must never collide with a stale temporary, and every failure
    // path removes its temporary so retries are not wedged by `create_new`.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    let tmp = artifact_dir.join(format!(
        ".{}-{}-{nanos}.tmp",
        artifact.epoch,
        std::process::id(),
    ));
    let write = (|| -> Result<(), String> {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)
            .map_err(|error| format!("create epoch artifact {}: {error}", tmp.display()))?;
        file.write_all(&bytes)
            .map_err(|error| format!("write epoch artifact {}: {error}", tmp.display()))?;
        file.sync_all()
            .map_err(|error| format!("sync epoch artifact {}: {error}", tmp.display()))?;
        Ok(())
    })();
    if let Err(error) = write {
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    if let Err(error) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!(
            "publish epoch artifact {} to {}: {error}",
            tmp.display(),
            path.display()
        ));
    }
    fsync_dir(artifact_dir)?;
    Ok(hash)
}

pub(crate) fn load_epoch_artifacts(
    store: &AccountsStore,
    extract_dir: &Path,
    resume_epoch: Epoch,
) -> Result<BTreeMap<Epoch, EpochArtifact>, String> {
    let Some(blob) = store.checkpoint_section(bm_replay::EPOCH_SOURCE_CHECKPOINT_SECTION) else {
        return Ok(BTreeMap::new());
    };
    let refs: EpochArtifactRefs = bincode::deserialize(&blob)
        .map_err(|error| format!("decode epoch artifact checkpoint references: {error}"))?;
    if refs.version != EPOCH_ARTIFACT_VERSION {
        return Err(format!(
            "epoch artifact reference version {} != {EPOCH_ARTIFACT_VERSION}",
            refs.version
        ));
    }
    // A restorable checkpoint can lag a boundary that already pruned artifacts
    // (an unclean restart restores the last durable COW generation, at most one
    // boundary behind the pruning publish). That publish deleted files below
    // `(resume_epoch + 2) - (MAX_LEADER_SCHEDULE_STAKES - 1)` in the worst case,
    // so refs below that are stale-by-construction: skip them (nothing reads
    // epochs that old — the oracle's pending window spans at most 2 epochs and
    // leaders need N-1..N+1) instead of hard-failing on their pruned files. A
    // missing file for a ref AT or ABOVE the bound remains fatal.
    let skip_below = generated_epoch_retention_bound(resume_epoch.saturating_add(2));
    let artifact_dir = extract_dir.join("db/meta/epoch-artifacts");
    let mut artifacts = BTreeMap::new();
    let mut prior = None;
    for (epoch, expected_hash) in refs.artifacts {
        if prior.is_some_and(|prior| prior >= epoch) {
            return Err("epoch artifact references are not sorted and unique".into());
        }
        prior = Some(epoch);
        if epoch < skip_below {
            tracing::info!(
                epoch,
                skip_below,
                resume_epoch,
                "skipping checkpoint-referenced epoch artifact below the retention bound",
            );
            let stale = epoch_artifact_path(&artifact_dir, epoch, &expected_hash);
            if let Err(error) = std::fs::remove_file(&stale)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(
                    epoch,
                    path = %stale.display(),
                    %error,
                    "failed to delete stale epoch artifact",
                );
            }
            continue;
        }
        let path = epoch_artifact_path(&artifact_dir, epoch, &expected_hash);
        let bytes = std::fs::read(&path)
            .map_err(|error| format!("read required epoch artifact {}: {error}", path.display()))?;
        let actual_hash = *blake3::hash(&bytes).as_bytes();
        if actual_hash != expected_hash {
            return Err(format!(
                "epoch artifact {} checksum mismatch",
                path.display()
            ));
        }
        let artifact: EpochArtifact = bincode::deserialize(&bytes)
            .map_err(|error| format!("decode epoch artifact {}: {error}", path.display()))?;
        if artifact.version != EPOCH_ARTIFACT_VERSION || artifact.epoch != epoch {
            return Err(format!(
                "epoch artifact {} identity/version mismatch",
                path.display()
            ));
        }
        artifacts.insert(epoch, artifact);
    }
    Ok(artifacts)
}

pub(crate) fn authorized_voters_for_epoch(
    epoch: Epoch,
    vote_stakes: &[(Pubkey, u64, AccountSharedData)],
) -> Result<HashMap<Pubkey, Pubkey>, String> {
    vote_stakes
        .iter()
        .filter(|(_, stake, _)| *stake != 0)
        .map(|(vote_pubkey, _, account)| {
            let vote_account = VoteAccount::try_from(account.clone()).map_err(|error| {
                format!("epoch {epoch} vote account {vote_pubkey} is invalid: {error:?}")
            })?;
            let authorized = vote_account
                .vote_state_view()
                .get_authorized_voter(epoch)
                .copied()
                .ok_or_else(|| {
                    format!(
                        "epoch {epoch} positive-stake vote account {vote_pubkey} has no \
                         authorized voter"
                    )
                })?;
            Ok((*vote_pubkey, authorized))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::{
        EPOCH_ARTIFACT_VERSION, EpochArtifact, epoch_artifact_hash, epoch_artifact_path,
        generated_epoch_retention_bound, persist_epoch_artifact,
    };

    fn temp_dir() -> std::path::PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "bm-epoch-artifact-test-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ))
    }

    /// Agave `update_epoch_stakes` retention arithmetic (bank.rs:2399-2407,
    /// MAX_LEADER_SCHEDULE_STAKES = 5, bank.rs:243): inserting leader-schedule
    /// epoch L retains exactly the 5 epochs [L-4, L]; the bound saturates so
    /// epoch 0 is retained (the greater-than-or-equal + `- 1` agave notes).
    #[test]
    fn generated_epoch_retention_matches_agave() {
        assert_eq!(generated_epoch_retention_bound(1001), 997);
        assert_eq!(generated_epoch_retention_bound(4), 0);
        assert_eq!(generated_epoch_retention_bound(3), 0);
        assert_eq!(generated_epoch_retention_bound(0), 0);
    }

    #[test]
    fn generated_epoch_artifact_is_content_addressed_and_idempotent() {
        let dir = temp_dir();
        let artifact = EpochArtifact {
            version: EPOCH_ARTIFACT_VERSION,
            epoch: 42,
            vote_stakes: Vec::new(),
        };
        let expected = epoch_artifact_hash(&artifact);

        assert_eq!(persist_epoch_artifact(&dir, &artifact).unwrap(), expected);
        assert_eq!(persist_epoch_artifact(&dir, &artifact).unwrap(), expected);
        let path = epoch_artifact_path(&dir, artifact.epoch, &expected);
        let decoded: EpochArtifact = bincode::deserialize(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(decoded.version, EPOCH_ARTIFACT_VERSION);
        assert_eq!(decoded.epoch, artifact.epoch);
        assert!(decoded.vote_stakes.is_empty());

        std::fs::write(&path, b"corrupt").unwrap();
        assert!(persist_epoch_artifact(&dir, &artifact).is_err());
        std::fs::remove_dir_all(dir).ok();
    }
}
