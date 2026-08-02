//! Canonical generated-epoch artifacts and their synchronous durable repository.
//!
//! The retention bound mirrors pinned Agave 4.1.2 `Bank::update_epoch_stakes`
//! (`runtime/src/bank.rs:2398-2407`). Repository publication follows the bm
//! durability contract: write and sync a private file, rename it into place,
//! then sync the containing directory before returning its content identity.

use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
};

use bincode::Options;
use serde::{Deserialize, Serialize};
use solana_account::AccountSharedData;
use solana_clock::Epoch;
use solana_pubkey::Pubkey;

pub const EPOCH_ARTIFACT_VERSION: u32 = 1;
/// Agave `MAX_LEADER_SCHEDULE_STAKES` (`runtime/src/bank.rs:243`).
pub const MAX_LEADER_SCHEDULE_STAKES: Epoch = 5;
pub type EpochVoteStakeRows = Vec<(Pubkey, u64, AccountSharedData)>;
pub type EpochVoteStakes = std::collections::HashMap<Epoch, EpochVoteStakeRows>;
pub type ArtifactIdentity = [u8; 32];

/// The oldest epoch retained when `leader_schedule_epoch` is inserted.
pub fn generated_epoch_retention_bound(leader_schedule_epoch: Epoch) -> Epoch {
    leader_schedule_epoch.saturating_sub(MAX_LEADER_SCHEDULE_STAKES - 1)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EpochArtifact {
    pub version: u32,
    pub epoch: Epoch,
    pub vote_stakes: EpochVoteStakeRows,
}

impl EpochArtifact {
    pub fn new(epoch: Epoch, mut vote_stakes: EpochVoteStakeRows) -> Self {
        vote_stakes.sort_unstable_by_key(|(pubkey, _, _)| *pubkey);
        Self {
            version: EPOCH_ARTIFACT_VERSION,
            epoch,
            vote_stakes,
        }
    }
}

/// Canonical checkpoint payload. The wire shape intentionally remains the
/// Phase-7A predecessor's `{ version, Vec<(epoch, hash)> }` bincode encoding.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EpochArtifactRefs {
    version: u32,
    artifacts: Vec<(Epoch, ArtifactIdentity)>,
}

impl EpochArtifactRefs {
    pub fn new(artifacts: impl IntoIterator<Item = (Epoch, ArtifactIdentity)>) -> Self {
        let artifacts = artifacts.into_iter().collect::<BTreeMap<_, _>>();
        Self {
            version: EPOCH_ARTIFACT_VERSION,
            artifacts: artifacts.into_iter().collect(),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &(Epoch, ArtifactIdentity)> {
        self.artifacts.iter()
    }
}

pub fn encode_artifact(artifact: &EpochArtifact) -> Result<Vec<u8>, String> {
    validate_artifact(artifact, artifact.epoch)?;
    bincode::serialize(artifact)
        .map_err(|error| format!("serialize epoch {} artifact: {error}", artifact.epoch))
}

pub fn decode_artifact(bytes: &[u8], expected_epoch: Epoch) -> Result<EpochArtifact, String> {
    let artifact: EpochArtifact = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .deserialize(bytes)
        .map_err(|error| format!("decode epoch {expected_epoch} artifact: {error}"))?;
    validate_artifact(&artifact, expected_epoch)?;
    Ok(artifact)
}

pub fn artifact_identity(artifact: &EpochArtifact) -> Result<ArtifactIdentity, String> {
    Ok(*blake3::hash(&encode_artifact(artifact)?).as_bytes())
}

pub fn encode_artifact_refs(refs: &EpochArtifactRefs) -> Result<Vec<u8>, String> {
    validate_refs(refs)?;
    bincode::serialize(refs)
        .map_err(|error| format!("serialize epoch artifact references: {error}"))
}

pub fn decode_artifact_refs(bytes: &[u8]) -> Result<EpochArtifactRefs, String> {
    let refs: EpochArtifactRefs = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .deserialize(bytes)
        .map_err(|error| format!("decode epoch artifact checkpoint references: {error}"))?;
    validate_refs(&refs)?;
    Ok(refs)
}

fn validate_artifact(artifact: &EpochArtifact, expected_epoch: Epoch) -> Result<(), String> {
    if artifact.version != EPOCH_ARTIFACT_VERSION || artifact.epoch != expected_epoch {
        return Err(format!(
            "epoch artifact identity/version mismatch: epoch {} version {}",
            artifact.epoch, artifact.version
        ));
    }
    if artifact
        .vote_stakes
        .windows(2)
        .any(|rows| rows[0].0 >= rows[1].0)
    {
        return Err(format!(
            "epoch {} artifact vote stakes are not sorted and unique",
            artifact.epoch
        ));
    }
    Ok(())
}

fn validate_refs(refs: &EpochArtifactRefs) -> Result<(), String> {
    if refs.version != EPOCH_ARTIFACT_VERSION {
        return Err(format!(
            "epoch artifact reference version {} != {EPOCH_ARTIFACT_VERSION}",
            refs.version
        ));
    }
    if refs
        .artifacts
        .windows(2)
        .any(|entries| entries[0].0 >= entries[1].0)
    {
        return Err("epoch artifact references are not sorted and unique".into());
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct EpochArtifactRepository {
    dir: PathBuf,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PublishBoundary {
    ParentDirSync,
    Write,
    FileSync,
    Rename,
    DirSync,
    ExistingFileSync,
    ExistingDirSync,
}

impl EpochArtifactRepository {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn publish(&self, artifact: &EpochArtifact) -> Result<ArtifactIdentity, String> {
        self.publish_with(artifact, |_| Ok(()))
    }

    fn publish_with(
        &self,
        artifact: &EpochArtifact,
        mut boundary: impl FnMut(PublishBoundary) -> Result<(), String>,
    ) -> Result<ArtifactIdentity, String> {
        std::fs::create_dir_all(&self.dir).map_err(|error| {
            format!(
                "create epoch artifact directory {}: {error}",
                self.dir.display()
            )
        })?;
        if let Some(parent) = self.dir.parent() {
            boundary(PublishBoundary::ParentDirSync)?;
            fsync_dir(parent)?;
        }
        let bytes = encode_artifact(artifact)?;
        let hash = *blake3::hash(&bytes).as_bytes();
        let path = self.path(artifact.epoch, &hash);
        if path.exists() {
            let existing = std::fs::read(&path).map_err(|error| {
                format!("read existing epoch artifact {}: {error}", path.display())
            })?;
            if existing != bytes {
                return Err(format!(
                    "existing epoch artifact {} does not match its content-addressed payload",
                    path.display()
                ));
            }
            boundary(PublishBoundary::ExistingFileSync)?;
            std::fs::File::open(&path)
                .and_then(|file| file.sync_all())
                .map_err(|error| {
                    format!("sync existing epoch artifact {}: {error}", path.display())
                })?;
            boundary(PublishBoundary::ExistingDirSync)?;
            fsync_dir(&self.dir)?;
            return Ok(hash);
        }

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let tmp = self.dir.join(format!(
            ".{}-{}-{nanos}.tmp",
            artifact.epoch,
            std::process::id()
        ));
        let write = (|| -> Result<(), String> {
            let mut file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&tmp)
                .map_err(|error| format!("create epoch artifact {}: {error}", tmp.display()))?;
            boundary(PublishBoundary::Write)?;
            file.write_all(&bytes)
                .map_err(|error| format!("write epoch artifact {}: {error}", tmp.display()))?;
            boundary(PublishBoundary::FileSync)?;
            file.sync_all()
                .map_err(|error| format!("sync epoch artifact {}: {error}", tmp.display()))
        })();
        if let Err(error) = write {
            let _ = std::fs::remove_file(&tmp);
            return Err(error);
        }
        if let Err(error) = boundary(PublishBoundary::Rename) {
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
        boundary(PublishBoundary::DirSync)?;
        fsync_dir(&self.dir)?;
        Ok(hash)
    }

    pub fn restore(
        &self,
        refs: &EpochArtifactRefs,
        resume_epoch: Epoch,
    ) -> Result<BTreeMap<Epoch, EpochArtifact>, String> {
        validate_refs(refs)?;
        let skip_below = generated_epoch_retention_bound(resume_epoch.saturating_add(2));
        let mut artifacts = BTreeMap::new();
        for &(epoch, expected_hash) in refs.iter() {
            if epoch < skip_below {
                tracing::info!(
                    epoch,
                    skip_below,
                    resume_epoch,
                    "skipping checkpoint-referenced epoch artifact below the retention bound",
                );
                if let Err(error) = self.remove(epoch, &expected_hash) {
                    tracing::warn!(
                        epoch,
                        %error,
                        "failed to delete stale epoch artifact",
                    );
                }
                continue;
            }
            let path = self.path(epoch, &expected_hash);
            let bytes = std::fs::read(&path).map_err(|error| {
                format!("read required epoch artifact {}: {error}", path.display())
            })?;
            let actual_hash = *blake3::hash(&bytes).as_bytes();
            if actual_hash != expected_hash {
                return Err(format!(
                    "epoch artifact {} checksum mismatch",
                    path.display()
                ));
            }
            let artifact = decode_artifact(&bytes, epoch)
                .map_err(|error| format!("decode epoch artifact {}: {error}", path.display()))?;
            artifacts.insert(epoch, artifact);
        }
        Ok(artifacts)
    }

    pub fn restore_from_epoch(
        &self,
        refs: &EpochArtifactRefs,
        retained_from_epoch: Epoch,
    ) -> Result<BTreeMap<Epoch, EpochArtifact>, String> {
        validate_refs(refs)?;
        let mut artifacts = BTreeMap::new();
        for &(epoch, expected_hash) in refs.iter() {
            if epoch < retained_from_epoch {
                continue;
            }
            let path = self.path(epoch, &expected_hash);
            let bytes = std::fs::read(&path).map_err(|error| {
                format!("read required epoch artifact {}: {error}", path.display())
            })?;
            let actual_hash = *blake3::hash(&bytes).as_bytes();
            if actual_hash != expected_hash {
                return Err(format!(
                    "epoch artifact {} checksum mismatch",
                    path.display()
                ));
            }
            let artifact = decode_artifact(&bytes, epoch)?;
            if artifact.epoch != epoch || artifact_identity(&artifact)? != expected_hash {
                return Err(format!(
                    "epoch artifact {} identity mismatch",
                    path.display()
                ));
            }
            artifacts.insert(epoch, artifact);
        }
        Ok(artifacts)
    }

    pub fn remove(&self, epoch: Epoch, hash: &ArtifactIdentity) -> Result<(), String> {
        let path = self.path(epoch, hash);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("remove epoch artifact {}: {error}", path.display())),
        }
    }

    pub fn path(&self, epoch: Epoch, hash: &ArtifactIdentity) -> PathBuf {
        self.dir.join(format!(
            "{epoch}-{}.bin",
            blake3::Hash::from_bytes(*hash).to_hex()
        ))
    }
}

fn fsync_dir(dir: &Path) -> Result<(), String> {
    std::fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| format!("sync directory {}: {error}", dir.display()))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    fn temp_dir() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "bm-epoch-artifact-test-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn directory_entries(dir: &Path) -> Vec<String> {
        let mut entries = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        entries.sort_unstable();
        entries
    }

    #[test]
    fn canonical_codec_and_identity_ignore_input_row_order() {
        let a = (Pubkey::from([1; 32]), 10, AccountSharedData::default());
        let b = (Pubkey::from([2; 32]), 20, AccountSharedData::default());
        let left = EpochArtifact::new(42, vec![b.clone(), a.clone()]);
        let right = EpochArtifact::new(42, vec![a, b]);
        let bytes = encode_artifact(&left).unwrap();
        assert_eq!(bytes, encode_artifact(&right).unwrap());
        assert_eq!(
            artifact_identity(&left).unwrap(),
            artifact_identity(&right).unwrap()
        );
        assert_eq!(decode_artifact(&bytes, 42).unwrap(), left);
    }

    #[test]
    fn checkpoint_codec_is_canonical_and_rejects_noncanonical_rows() {
        let refs = EpochArtifactRefs::new([(9, [9; 32]), (7, [7; 32])]);
        let bytes = encode_artifact_refs(&refs).unwrap();
        assert_eq!(decode_artifact_refs(&bytes).unwrap(), refs);

        let malformed = EpochArtifactRefs {
            version: EPOCH_ARTIFACT_VERSION,
            artifacts: vec![(9, [9; 32]), (7, [7; 32])],
        };
        let bytes = bincode::serialize(&malformed).unwrap();
        assert!(decode_artifact_refs(&bytes).is_err());

        let canonical = encode_artifact_refs(&refs).unwrap();
        assert!(decode_artifact_refs(&canonical[..canonical.len() - 1]).is_err());
        let mut extra = canonical;
        extra.push(0);
        assert!(decode_artifact_refs(&extra).is_err());
    }

    #[test]
    fn epoch_artifacts_v1_predecessor_bytes_round_trip_identically() {
        const PREDECESSOR_BYTES: &[u8] = &[
            1, 0, 0, 0, // version
            2, 0, 0, 0, 0, 0, 0, 0, // reference count
            7, 0, 0, 0, 0, 0, 0, 0, // epoch 7
            7, 7, 7, 7, 7, 7, 7, 7, // hash
            7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 9, 0, 0, 0, 0,
            0, 0, 0, // epoch 9
            9, 9, 9, 9, 9, 9, 9, 9, // hash
            9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9,
        ];
        let decoded = decode_artifact_refs(PREDECESSOR_BYTES).unwrap();
        assert_eq!(
            decoded.iter().copied().collect::<Vec<_>>(),
            vec![(7, [7; 32]), (9, [9; 32])]
        );
        assert_eq!(encode_artifact_refs(&decoded).unwrap(), PREDECESSOR_BYTES);
    }

    #[test]
    fn repository_publication_restore_and_retention_are_synchronous() {
        let dir = temp_dir();
        let repository = EpochArtifactRepository::new(&dir);
        let old = EpochArtifact::new(3, Vec::new());
        let current = EpochArtifact::new(7, Vec::new());
        let old_hash = repository.publish(&old).unwrap();
        let current_hash = repository.publish(&current).unwrap();
        assert_eq!(repository.publish(&current).unwrap(), current_hash);

        let refs = EpochArtifactRefs::new([(3, old_hash), (7, current_hash)]);
        let restored = repository.restore(&refs, 7).unwrap();
        assert_eq!(restored.keys().copied().collect::<Vec<_>>(), vec![7]);
        assert!(!repository.path(3, &old_hash).exists());
        assert!(repository.path(7, &current_hash).exists());
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn repository_faults_before_rename_leave_no_artifact_or_temporary() {
        for failed_boundary in [
            PublishBoundary::ParentDirSync,
            PublishBoundary::Write,
            PublishBoundary::FileSync,
            PublishBoundary::Rename,
        ] {
            let dir = temp_dir();
            let repository = EpochArtifactRepository::new(&dir);
            let artifact = EpochArtifact::new(42, Vec::new());
            let expected_hash = artifact_identity(&artifact).unwrap();
            let error = repository
                .publish_with(&artifact, |boundary| {
                    if boundary == failed_boundary {
                        Err(format!("injected {boundary:?} failure"))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();

            assert!(error.contains("injected"));
            assert!(!repository.path(artifact.epoch, &expected_hash).exists());
            assert_eq!(directory_entries(&dir), Vec::<String>::new());
            let hash = repository.publish(&artifact).unwrap();
            assert_eq!(hash, expected_hash);
            assert_eq!(directory_entries(&dir).len(), 1);
            std::fs::remove_dir_all(dir).ok();
        }
    }

    #[test]
    fn repository_dir_sync_failure_reopens_visible_artifact_and_retry_repairs_publication() {
        let dir = temp_dir();
        let repository = EpochArtifactRepository::new(&dir);
        let artifact = EpochArtifact::new(42, Vec::new());
        let hash = artifact_identity(&artifact).unwrap();
        let error = repository
            .publish_with(&artifact, |boundary| {
                if boundary == PublishBoundary::DirSync {
                    Err("injected directory sync failure".into())
                } else {
                    Ok(())
                }
            })
            .unwrap_err();

        assert!(error.contains("directory sync"));
        assert!(repository.path(artifact.epoch, &hash).exists());
        assert_eq!(directory_entries(&dir).len(), 1);
        let reopened = EpochArtifactRepository::new(&dir);
        let refs = EpochArtifactRefs::new([(artifact.epoch, hash)]);
        assert_eq!(
            reopened.restore(&refs, artifact.epoch).unwrap()[&42],
            artifact
        );
        assert_eq!(reopened.publish(&artifact).unwrap(), hash);
        assert_eq!(directory_entries(&dir).len(), 1);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn repository_existing_artifact_sync_failures_remain_retryable() {
        for failed_boundary in [
            PublishBoundary::ExistingFileSync,
            PublishBoundary::ExistingDirSync,
        ] {
            let dir = temp_dir();
            let repository = EpochArtifactRepository::new(&dir);
            let artifact = EpochArtifact::new(42, Vec::new());
            let hash = repository.publish(&artifact).unwrap();
            let error = repository
                .publish_with(&artifact, |boundary| {
                    if boundary == failed_boundary {
                        Err(format!("injected {boundary:?} failure"))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();

            assert!(error.contains("injected"));
            assert!(repository.path(artifact.epoch, &hash).exists());
            assert_eq!(directory_entries(&dir).len(), 1);
            assert_eq!(repository.publish(&artifact).unwrap(), hash);
            std::fs::remove_dir_all(dir).ok();
        }
    }

    #[test]
    fn repository_decode_error_names_the_artifact_path() {
        let dir = temp_dir();
        let repository = EpochArtifactRepository::new(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let bytes = b"not an epoch artifact";
        let hash = *blake3::hash(bytes).as_bytes();
        let path = repository.path(42, &hash);
        std::fs::write(&path, bytes).unwrap();
        let refs = EpochArtifactRefs::new([(42, hash)]);

        let error = repository.restore(&refs, 42).unwrap_err();
        assert!(error.contains(&path.display().to_string()), "{error}");
        assert!(error.contains("decode epoch 42 artifact"), "{error}");
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn generated_epoch_retention_matches_agave() {
        assert_eq!(generated_epoch_retention_bound(1001), 997);
        assert_eq!(generated_epoch_retention_bound(4), 0);
        assert_eq!(generated_epoch_retention_bound(3), 0);
        assert_eq!(generated_epoch_retention_bound(0), 0);
    }
}
