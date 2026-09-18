//! Pristine acquisition output only; never import a previous runtime's delta.
use super::*;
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

// Inventory Vec entries plus store-side BTreeSet nodes and sorting scratch.
// No per-winner provenance map or account-image walk is built.
pub const VERIFICATION_SCRATCH_BYTES: usize = 64 * 1024;

impl View {
    /// Attach actual archive extraction using production-decoded native inventory.
    /// Acquisition supplies independently selected archive identities and the
    /// incremental filename's base slot. No live AccountsDb/conversion proof is
    /// required. One storage per slot and nonoverlapping full/incremental archive
    /// files are supported-input restrictions shared with BM extraction. Native
    /// incremental metadata can also reference storages at/below the full slot;
    /// Agave excludes those files from the archive after serializing metadata.
    /// Admission is O(files): archive/manifest identity, inventory pairing and
    /// landed-file identity/slot. The account image itself is not re-walked; a
    /// base that differs from the archive is detected by native bank-hash checks
    /// during replay. `limit` includes inventory verification scratch; native
    /// decoded Bank fields and mapped base metadata remain caller-owned
    /// resource costs.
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
                if slot > decoded.slot() {
                    let kind = if floor.is_some() {
                        "incremental"
                    } else {
                        "full"
                    };
                    return Err(format!(
                        "native archive storage slot outside supported snapshot interval: \
                         archive={kind} snapshot_slot={} full_slot={} storage_slot={slot} storage_id={id}",
                        decoded.slot(), full.slot(),
                    ).into());
                }
                // Match Agave archive_snapshot_package: the serialized inventory
                // precedes pruning the incremental archive to slots above base.
                if floor.is_some_and(|base| slot <= base) {
                    continue;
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
        // O(files) admission only: the landed registry must be exactly the
        // native inventory and the built slot must match the archive. The
        // account image (winner data, LtHash, capitalization) is not
        // re-walked; divergence surfaces through native bank-hash checks at
        // replay rather than at admission.
        disk.verify_base_files(&inventory)?;
        if disk.bank_slot() != image.slot {
            return Err("base bank slot differs from native archive slot".into());
        }
        Ok(Self::from_verified_disk(
            disk,
            limit,
            &image,
            VIEW_BYTES + scratch,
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
        let mut genesis = State::default();
        genesis.sync_bytes();
        views.insert(id, genesis);
        let views_bytes = views_bytes(&views);
        Arc::new(Self {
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
            let mut i = self.inner.write().unwrap();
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
        let mut i = self.inner.write().unwrap();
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
