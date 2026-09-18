//! Native Bank/status bytes and rooted BM accounts share one clean-store commit.
//! SnapshotPackage and serialize_snapshot are also used by Agave production;
//! no Bank protocol fields or status-cache wire layouts are reconstructed here.
use super::*;
use agave_fs::io_setup::IoSetupState;
use agave_snapshots::{
    SnapshotArchiveKind, SnapshotKind, SnapshotVersion, snapshot_hash::SnapshotHash,
};
use solana_accounts_db::external_backend::VerifiedSnapshotImage;
use solana_genesis_config::GenesisConfig;
use solana_runtime::{
    bank::Bank,
    runtime_config::RuntimeConfig,
    serde_snapshot::{SnapshotManifest, SnapshotStreams, decode_snapshot_file},
    snapshot_package::SnapshotPackage,
    snapshot_utils::serialize_snapshot,
};
use std::{
    fs::File,
    io::{BufReader, Cursor, Read},
};

const FORMAT: &[u8] = b"bm-native-checkpoint-v1";
const BANK: &str = "native_bank_v1";
const STATUS: &str = "native_status_v1";
const GENESIS: &str = "native_genesis_v1";
const IDENTITY: &str = "native_identity_v1";

/// Read-only application compatibility inspection while the clean-store lock is
/// held, before native restore starts a dirty runtime session.
pub struct CheckpointInfo<'a> {
    disk: &'a AccountsStore,
    pub slot: u64,
    pub bank_hash: solana_hash::Hash,
    /// Block ID decoded from the native snapshot and checked before mutation.
    pub block_id: Option<solana_hash::Hash>,
}

impl CheckpointInfo<'_> {
    pub fn section(&self, name: &str) -> Option<Vec<u8>> {
        self.disk.checkpoint_section(name)
    }
}

fn read_bounded(path: &Path, remaining: &mut usize) -> BackendResult<Vec<u8>> {
    let mut file = File::open(path)?;
    let size = usize::try_from(file.metadata()?.len())?;
    if size > *remaining {
        return Err("native checkpoint byte budget exhausted".into());
    }
    let mut bytes = vec![0; size];
    file.read_exact(&mut bytes)?;
    if file.read(&mut [0])? != 0 {
        return Err("native checkpoint file changed while reading".into());
    }
    *remaining -= size;
    Ok(bytes)
}

impl View {
    /// Finalize a drained, native-selected root. The caller must first stop
    /// ingress, join execution and select this exact Bank.
    /// Unrooted live Banks are refused. Success closes the complete shared session;
    /// any failure after serialization begins poisons it and leaves it dirty.
    /// `scratch_dir` is caller-owned runtime storage, not an account snapshot.
    /// `byte_limit` bounds captured Bank/status bytes (native packaging owns its
    /// own transient allocations). This is not an RSS bound.
    pub fn checkpoint_root(
        &self,
        bank: &Bank,
        genesis: &GenesisConfig,
        scratch_dir: &Path,
        byte_limit: usize,
        mut sections: Vec<(String, Vec<u8>)>,
    ) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        let id = BankIdentity {
            slot: bank.slot(),
            bank_id: bank.bank_id(),
        };
        if !bank.is_frozen()
            || bank.block_id().is_none()
            || bank.parent().is_some()
            || bank.slot() == 0
            || !bank
                .frozen_external_account_pin()
                .is_some_and(|pin| pin.identity() == id)
            || i.root != Some(id)
            || i.disk.bank_slot() != id.slot
            || i.capture_reserved != 0
            || !i
                .views
                .get(&id)
                .is_some_and(|s| s.receipt && s.marked && s.sealed)
            || i.views
                .values()
                .any(|s| !s.receipt && !s.removed && !s.released)
        {
            return Err("native checkpoint requires the exact drained durable root".into());
        }
        if sections
            .iter()
            .any(|(name, _)| [BANK, STATUS, GENESIS, IDENTITY].contains(&name.as_str()))
        {
            return Err("caller checkpoint section collides with native state".into());
        }
        // An unwind must never make the session eligible for a second attempt.
        i.poisoned = true;
        let result = (|| -> BackendResult<()> {
            let temporary = tempfile::tempdir_in(scratch_dir)?;
            let package = SnapshotPackage::new(
                SnapshotKind::Archive(SnapshotArchiveKind::Full),
                bank,
                Vec::new(),
                bank.status_cache.read().unwrap().root_slot_deltas(),
            );
            // An external image has no AccountsDb storage inventory. This writes
            // native protocol state only; BM's state commit owns the accounts.
            serialize_snapshot(
                temporary.path(),
                SnapshotVersion::V1_2_0,
                package.bank_snapshot_package,
                &[],
                false,
                &IoSetupState::default(),
            )?;
            let directory = temporary.path().join(id.slot.to_string());
            let identity_bytes = bincode::serialize(&(
                bank.slot(),
                bank.hash(),
                bank.block_id().ok_or("missing native block identity")?,
            ))?;
            let mut remaining = byte_limit
                .checked_sub(identity_bytes.len() + 32)
                .ok_or("native checkpoint identity byte budget exhausted")?;
            let bank_bytes = read_bounded(&directory.join(id.slot.to_string()), &mut remaining)?;
            let status_bytes = read_bounded(&directory.join("status_cache"), &mut remaining)?;
            sections.extend([
                (BANK.into(), bank_bytes),
                (STATUS.into(), status_bytes),
                (GENESIS.into(), genesis.hash().as_ref().to_vec()),
                (IDENTITY.into(), identity_bytes),
            ]);
            let checkpoint = bm_store::Checkpoint {
                lt_hash: Vec::new(),
                bank_hashes: Vec::new(),
                recent_blockhashes: Vec::new(),
                running_state: FORMAT.to_vec(),
                sections,
            };
            i.disk.commit_slot(id.slot, &[], &[], Some(&checkpoint))?;
            i.disk.persist_on_shutdown()?;
            Ok(())
        })();
        if result.is_ok() {
            i.poisoned = false;
            i.closed = true;
        } else {
            i.poisoned = true;
            i.disk.record_fatal_exit()?;
        }
        result
    }

    /// Restore only a clean checkpoint written by checkpoint_root. The store
    /// lock is held from classification through native verification and use.
    /// BankId is newly assigned by native restore; it is never persisted.
    pub fn resume_checkpoint(
        path: &Path,
        limit: usize,
        genesis: &GenesisConfig,
        runtime: &RuntimeConfig,
        rewards: solana_accounts_db::partitioned_rewards::PartitionedEpochRewardsConfig,
    ) -> BackendResult<(Arc<Self>, Bank)> {
        Self::resume_checkpoint_checked(path, limit, genesis, runtime, rewards, |_| Ok(()))
    }

    /// As `resume_checkpoint`, with mandatory application validation under the same
    /// retained lock. A refusal does not start a runtime session or repair state.
    pub fn resume_checkpoint_checked(
        path: &Path,
        limit: usize,
        genesis: &GenesisConfig,
        runtime: &RuntimeConfig,
        rewards: solana_accounts_db::partitioned_rewards::PartitionedEpochRewardsConfig,
        validate: impl FnOnce(&CheckpointInfo<'_>) -> BackendResult<()>,
    ) -> BackendResult<(Arc<Self>, Bank)> {
        if limit < VIEW_BYTES + VERIFICATION_SCRATCH_BYTES {
            return Err("native restore scratch budget exhausted".into());
        }
        let disk = AccountsStore::open_clean_checkpoint(path)?;
        let slot = disk
            .checkpoint_slot()
            .ok_or("native resume requires a clean checkpoint")?;
        if disk.running_state_blob().as_deref() != Some(FORMAT)
            || disk.checkpoint_section(GENESIS).as_deref() != Some(genesis.hash().as_ref())
        {
            return Err("native checkpoint format or genesis mismatch".into());
        }
        let bytes = disk
            .checkpoint_section(BANK)
            .ok_or("missing native Bank state")?;
        let status = disk
            .checkpoint_section(STATUS)
            .ok_or("missing native status state")?;
        let decoded = decode_snapshot_file(&mut BufReader::new(Cursor::new(&bytes)))?;
        if decoded.accounts_slot() != slot || decoded.storage_entries().next().is_some() {
            return Err("native checkpoint contains an account archive inventory".into());
        }
        if decoded.slot() != slot {
            return Err("native checkpoint/account root mismatch".into());
        }
        let identity_bytes = disk
            .checkpoint_section(IDENTITY)
            .ok_or("missing native checkpoint identity")?;
        if identity_bytes.len() != 8 + 32 + 32 {
            return Err("invalid native checkpoint identity encoding".into());
        }
        let identity: (u64, solana_hash::Hash, solana_hash::Hash) =
            bincode::deserialize(&identity_bytes)?;
        if identity.0 != slot
            || identity.1 != decoded.bank_hash()
            || Some(identity.2) != decoded.bank_fields().block_id
        {
            return Err("native checkpoint slot/hash/block identity mismatch".into());
        }
        validate(&CheckpointInfo {
            disk: &disk,
            slot,
            bank_hash: decoded.bank_hash(),
            block_id: decoded.bank_fields().block_id,
        })?;
        let image = VerifiedSnapshotImage {
            slot,
            bank_hash: decoded.bank_hash(),
            accounts_lt_hash: decoded.accounts_lt_hash().clone(),
            capitalization: decoded.capitalization(),
            accounts_data_len: decoded.accounts_data_len(),
        };
        let manifest = SnapshotManifest {
            full: (slot, SnapshotHash::new(image.accounts_lt_hash.0.checksum())),
            incremental: None,
        };
        drop(decoded);
        // Mark dirty before native construction, even if restore later rejects.
        disk.begin_runtime_session()?;
        let id = BankIdentity { slot, bank_id: 0 };
        let mut views = Registry::default();
        let mut genesis_state = State::default();
        genesis_state.sync_bytes();
        views.insert(id, genesis_state);
        let views_bytes = views_bytes(&views);
        let view = Arc::new(Self {
            id,
            inner: Arc::new(RwLock::new(Inner {
                disk,
                disk_cache: crate::disk_cache::DiskCache::new(limit / 2),
                views,
                views_bytes,
                root: None,
                limit,
                poisoned: false,
                closed: false,
                peak_reserved: VIEW_BYTES,
                capture_reserved: 0,
                disk_reads: 0,
                fail_slot: None,
                failure_observer: None,
                snapshot: Some(image),
                restore_attempted: false,
                attached: false,
            })),
        });
        let mut reader = BufReader::new(Cursor::new(bytes));
        let bank = view.restore_snapshot(
            &mut SnapshotStreams {
                full_snapshot_stream: &mut reader,
                incremental_snapshot_stream: None,
            },
            &status,
            manifest,
            None,
            genesis,
            runtime,
            rewards,
        )?;
        if bank.block_id() != Some(identity.2) {
            return Err("native checkpoint block identity differs from restored Bank".into());
        }
        Ok((view, bank))
    }
}
