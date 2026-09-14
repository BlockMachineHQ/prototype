//! Pristine acquisition output only; never import a previous runtime's delta.
use super::*;
use bm_store::BaseRecord;
use solana_accounts_db::{
    external_backend::VerifiedSnapshotImage, partitioned_rewards::PartitionedEpochRewardsConfig,
};
use solana_genesis_config::GenesisConfig;
use solana_runtime::{
    bank::Bank,
    runtime_config::RuntimeConfig,
    serde_snapshot::{self, DecodedSnapshotFile, SnapshotManifest, SnapshotStreams},
};
use std::io::{Read, Seek};
use {solana_accounts_db::accounts_db::AccountsDb, solana_lattice_hash::lt_hash::LtHash};

// One accumulator, native per-account hashing scratch and traversal locals.
// No per-winner location vector or per-AV accumulator. Mapped store metadata and
// the independently budgeted acquisition proof are separate from scan scratch.
pub const VERIFICATION_SCRATCH_BYTES: usize = 64 * 1024;

struct Borrowed<'a>(BaseRecord<'a>);
impl ReadableAccount for Borrowed<'_> {
    fn lamports(&self) -> u64 {
        self.0.lamports
    }
    fn data(&self) -> &[u8] {
        self.0.data
    }
    fn owner(&self) -> &Pubkey {
        &self.0.owner
    }
    fn executable(&self) -> bool {
        self.0.executable
    }
    fn rent_epoch(&self) -> u64 {
        self.0.rent_epoch
    }
}

#[cfg(feature = "dev-context-only-utils")]
fn verify(
    disk: &AccountsStore,
    image: &VerifiedSnapshotImage,
    source: &SnapshotTransferProof,
) -> BackendResult<()> {
    let expected = &source.image;
    if expected.slot != image.slot
        || expected.bank_hash != image.bank_hash
        || expected.accounts_lt_hash != image.accounts_lt_hash
        || expected.capitalization != image.capitalization
        || expected.accounts_data_len != image.accounts_data_len
    {
        return Err("image differs from independent native source metadata".into());
    }
    let mut files = 0;
    disk.visit_base_file_identities(|index, slot, id| {
        if source.files.get(index) != Some(&TransferFileIdentity { slot, id }) {
            return Err(bm_store::StoreError::Corrupt(
                "registry differs from independently planned source transfer inventory".into(),
            ));
        }
        files += 1;
        Ok(())
    })?;
    if files != source.files.len() {
        return Err("source transfer file inventory incomplete".into());
    }
    let mut hash = LtHash::identity();
    let mut cap = 0u64;
    let mut len = 0u64;
    let mut winners = 0u64;
    disk.visit_verified_base_winners(|record, slot| {
        if record.data.len() > MAX_ACCOUNT_DATA || record.lamports == 0 {
            return Err(bm_store::StoreError::Corrupt(
                "invalid snapshot winner account size/lamports".into(),
            ));
        }
        source.check(&record, slot)?;
        cap = cap
            .checked_add(record.lamports)
            .ok_or_else(|| bm_store::StoreError::Corrupt("snapshot cap overflow".into()))?;
        len = len
            .checked_add(record.data.len() as u64)
            .ok_or_else(|| bm_store::StoreError::Corrupt("snapshot data size overflow".into()))?;
        winners += 1;
        let key = record.pubkey;
        hash.mix_in(&AccountsDb::lt_hash_account(&Borrowed(record), &key).0);
        Ok(())
    })?;
    if image.slot == 0
        || disk.bank_slot() != image.slot
        || hash != image.accounts_lt_hash.0
        || cap != image.capitalization
        || len != image.accounts_data_len
        || winners != source.len()
    {
        return Err("actual disk winner image differs from verified snapshot".into());
    }
    Ok(())
}

impl View {
    /// Attach actual archive extraction using production-decoded native inventory.
    /// Acquisition supplies independently selected archive identities and the
    /// incremental filename's base slot. No live AccountsDb/conversion proof is
    /// required. One storage per slot and nonoverlapping full/incremental slots
    /// are deliberate supported-input restrictions shared with BM extraction.
    /// `limit` includes inventory verification scratch; native decoded Bank fields
    /// and mapped base metadata remain caller-owned resource costs.
    pub fn pristine_archive(
        path: &Path,
        limit: usize,
        full: &DecodedSnapshotFile,
        incremental: Option<&DecodedSnapshotFile>,
        manifest: SnapshotManifest,
        incremental_archive_base: Option<Slot>,
    ) -> BackendResult<Arc<Self>> {
        if incremental_archive_base != manifest.incremental.map(|_| manifest.full.0)
            || incremental.is_some() != manifest.incremental.is_some()
        {
            return Err("incremental archive base/stream pairing mismatch".into());
        }
        let check = |decoded: &DecodedSnapshotFile,
                     expected: (Slot, agave_snapshots::snapshot_hash::SnapshotHash)|
         -> BackendResult<()> {
            if decoded.slot() != expected.0
                || decoded.accounts_slot() != expected.0
                || agave_snapshots::snapshot_hash::SnapshotHash::new(
                    decoded.accounts_lt_hash().0.checksum(),
                ) != expected.1
            {
                return Err("native archive manifest identity mismatch".into());
            }
            Ok(())
        };
        check(full, manifest.full)?;
        if let Some(inc) = incremental {
            check(
                inc,
                manifest.incremental.ok_or("missing incremental identity")?,
            )?;
            if inc.slot() <= full.slot() {
                return Err("incremental slot must follow full snapshot".into());
            }
        }
        let count = full
            .storage_entries()
            .count()
            .checked_add(incremental.map_or(0, |inc| inc.storage_entries().count()))
            .ok_or("snapshot inventory count overflow")?;
        // Vec entries plus store-side BTreeSet nodes and sorting scratch. Reject
        // before allocating the inventory; no per-winner provenance map is built.
        let scratch = count
            .checked_mul(128)
            .and_then(|bytes| bytes.checked_add(VERIFICATION_SCRATCH_BYTES))
            .ok_or("snapshot inventory budget overflow")?;
        if limit < VIEW_BYTES.saturating_add(scratch) {
            return Err("snapshot inventory verification budget exhausted".into());
        }
        let mut inventory = Vec::with_capacity(count);
        for (decoded, floor) in
            std::iter::once((full, None)).chain(incremental.map(|inc| (inc, Some(full.slot()))))
        {
            for (slot, id, len) in decoded.storage_entries() {
                if slot > decoded.slot() || floor.is_some_and(|base| slot <= base) {
                    return Err(
                        "native archive storage slot outside supported snapshot interval".into(),
                    );
                }
                inventory.push(bm_store::BaseFile {
                    slot,
                    id: u64::try_from(id)?,
                    len,
                });
            }
        }
        inventory.sort_unstable_by_key(|file| file.slot);
        let latest = incremental.unwrap_or(full);
        let image = VerifiedSnapshotImage {
            slot: latest.slot(),
            bank_hash: latest.bank_hash(),
            accounts_lt_hash: latest.accounts_lt_hash().clone(),
            capitalization: latest.capitalization(),
            accounts_data_len: latest.accounts_data_len(),
        };
        if image.slot == 0 {
            return Err("native archive requires nonzero slot".into());
        }
        let disk = AccountsStore::open_pristine_snapshot(path)?;
        disk.begin_runtime_session()?;
        let mut hash = LtHash::identity();
        let mut capitalization = 0u64;
        let mut data_len = 0u64;
        disk.visit_verified_base_winners(|record, _| {
            if record.lamports == 0 || record.data.len() > MAX_ACCOUNT_DATA {
                return Err(bm_store::StoreError::Corrupt(
                    "invalid archive winner".into(),
                ));
            }
            capitalization = capitalization.checked_add(record.lamports).ok_or_else(|| {
                bm_store::StoreError::Corrupt("archive capitalization overflow".into())
            })?;
            data_len = data_len
                .checked_add(record.data.len() as u64)
                .ok_or_else(|| {
                    bm_store::StoreError::Corrupt("archive data length overflow".into())
                })?;
            let key = record.pubkey;
            hash.mix_in(&AccountsDb::lt_hash_account(&Borrowed(record), &key).0);
            Ok(())
        })?;
        disk.verify_base_inventory(&inventory, MAX_ACCOUNT_DATA)?;
        if disk.bank_slot() != image.slot
            || hash != image.accounts_lt_hash.0
            || capitalization != image.capitalization
            || data_len != image.accounts_data_len
        {
            return Err("archive account image differs from native snapshot".into());
        }
        Ok(Self::from_verified_disk(
            disk,
            limit,
            &image,
            VIEW_BYTES + scratch,
        ))
    }

    /// Attach exclusively owned acquisition output (base + bootstrap metadata).
    /// Even an empty prior runtime is refused. The AccountsStore lock is retained
    /// continuously from its first open through verification, restore and use.
    #[cfg(feature = "dev-context-only-utils")]
    pub fn pristine_snapshot(
        path: &Path,
        limit: usize,
        image: &VerifiedSnapshotImage,
        source: &SnapshotTransferProof,
    ) -> BackendResult<Arc<Self>> {
        // Pre-admit before opening/mapping input or scanning any winner.
        if limit < VIEW_BYTES + VERIFICATION_SCRATCH_BYTES {
            return Err("snapshot verification scratch budget exhausted".into());
        }
        let disk = AccountsStore::open_pristine_snapshot(path)?;
        // Invalidate before verification as well as before native reconstruction.
        disk.begin_runtime_session()?;
        verify(&disk, image, source)?;
        Ok(Self::from_verified_disk(
            disk,
            limit,
            image,
            VIEW_BYTES + VERIFICATION_SCRATCH_BYTES,
        ))
    }

    fn from_verified_disk(
        disk: AccountsStore,
        limit: usize,
        image: &VerifiedSnapshotImage,
        peak_reserved: usize,
    ) -> Arc<Self> {
        let id = BankIdentity {
            slot: image.slot,
            bank_id: 0,
        };
        let mut views = Registry::default();
        views.insert(id, State::default());
        Arc::new(Self {
            id,
            inner: Arc::new(Mutex::new(Inner {
                disk,
                views,
                root: None,
                limit,
                poisoned: false,
                closed: false,
                peak_reserved,
                capture_reserved: 0,
                disk_reads: 0,
                fail_slot: None,
                failure_observer: None,
                snapshot: Some(image.clone()),
                restore_attempted: false,
                attached: false,
            })),
        })
    }

    /// One-shot native restore. Acquisition must provide the incremental archive's
    /// actual base slot separately: native bank streams do not contain that field.
    /// Every returned error consumes the shared adapter, including native input
    /// errors before its first backend callback. No Bank/root is published here.
    #[allow(clippy::too_many_arguments)]
    pub fn restore_snapshot<R: Read + Seek>(
        self: &Arc<Self>,
        streams: &mut SnapshotStreams<R>,
        status: &[u8],
        manifest: SnapshotManifest,
        incremental_archive_base: Option<Slot>,
        genesis: &GenesisConfig,
        runtime: &RuntimeConfig,
        rewards: PartitionedEpochRewardsConfig,
    ) -> BackendResult<Bank> {
        let image = {
            let mut i = self.inner.lock().unwrap();
            i.writable()?;
            if i.restore_attempted || i.snapshot.is_none() {
                i.poisoned = true;
                return Err("snapshot restore is one-shot and snapshot-only".into());
            }
            i.restore_attempted = true;
            i.snapshot.clone().unwrap()
        };
        let result = (|| {
            if incremental_archive_base != manifest.incremental.map(|_| manifest.full.0) {
                return Err("incremental archive base pairing mismatch".into());
            }
            Ok(
                serde_snapshot::bank_from_snapshot_streams_with_external_backend(
                    streams,
                    status,
                    manifest,
                    &image,
                    genesis,
                    runtime,
                    self.clone(),
                    rewards,
                )?,
            )
        })();
        let mut i = self.inner.lock().unwrap();
        if result.is_err() {
            i.poisoned = true;
        } else {
            i.attached = true;
        }
        result
    }
}

pub(super) fn initialize(
    id: BankIdentity,
    i: &mut Inner,
    image: &VerifiedSnapshotImage,
) -> BackendResult<()> {
    i.writable()?;
    let expected = i.snapshot.as_ref().ok_or("not a snapshot view")?;
    if !i.restore_attempted
        || i.attached
        || id.slot != image.slot
        || id.bank_id != 0
        || expected.slot != image.slot
        || expected.bank_hash != image.bank_hash
        || expected.accounts_lt_hash != image.accounts_lt_hash
        || expected.capitalization != image.capitalization
        || expected.accounts_data_len != image.accounts_data_len
    {
        return Err("snapshot initialization identity mismatch".into());
    }
    let s = i.views.get_mut(&id).unwrap();
    if s.initialized || s.parent.is_some() || !s.anchors.is_empty() || s.sealed {
        return Err("snapshot view is not pristine".into());
    }
    s.initialized = true;
    Ok(())
}
