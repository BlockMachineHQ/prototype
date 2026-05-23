//! `AccountsStore` — rocksdb facade. Three column families: `accounts`
//! (pubkey → AccountRecord), `owner_index` (owner‖pubkey → ε for prefix
//! scans), `meta` (small literal keys like `bank_slot`, `len`, `version`).
//!
//! P0 surface: open + bank_slot + len + is_empty. Writes (commit_slot)
//! and the SST ingest path land in P1/P2.

use std::path::Path;
use std::sync::Arc;

use rocksdb::{
    BlockBasedOptions, ColumnFamilyDescriptor, DB, DBCompressionType, Direction,
    IngestExternalFileOptions, IteratorMode, Options, SliceTransform, WriteBatch, WriteOptions,
};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::encode;
use crate::error::{Result, StoreError};
use crate::sst::SstHandles;

pub(crate) const CF_ACCOUNTS: &str = "accounts";
pub(crate) const CF_OWNER: &str = "owner_index";
pub(crate) const CF_META: &str = "meta";

pub(crate) const META_BANK_SLOT: &[u8] = b"bank_slot";
pub(crate) const META_LEN: &[u8] = b"len";
pub(crate) const META_VERSION: &[u8] = b"version";

/// Bumped on any incompatible change to the on-disk layout (CF set, key
/// encoding, record format). Open() errors out on mismatch — bm-store is
/// a derived artifact; rebuild rather than migrate.
pub(crate) const SCHEMA_VERSION: u32 = 1;

/// Owner-index keys are owner[32] ‖ pubkey[32]; the owner prefix is what
/// `scan_by_owner` iterates over.
const OWNER_PREFIX_LEN: usize = 32;

/// Zero-copy on the wire, owned in-process. Future replay hot-path may
/// switch to a borrowed PinnableSlice variant; defer that until a caller
/// proves the copy is the bottleneck.
pub struct AccountView {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: Vec<u8>,
}

pub struct AccountsStore {
    pub(crate) db: Arc<DB>,
}

impl AccountsStore {
    /// Open (or create) a store rooted at `dir`. Creates the three CFs on
    /// first run and stamps the schema version. Subsequent opens read the
    /// version back and error if it drifts.
    pub fn open(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;

        let mut db_opts = Options::default();
        db_opts.create_if_missing(true);
        db_opts.create_missing_column_families(true);
        // -1 = unlimited; we're on Hetzner where ulimit -n is already
        // raised for the bm-snap process. RocksDB caps per-CF table
        // handles internally.
        db_opts.set_max_open_files(-1);
        // Background compaction + flush threads. Defaults are stingy;
        // bump now so the LSM doesn't fall behind during replay writes.
        // bulk_load doesn't trigger compaction (SST ingest goes straight
        // to the bottom level), so this only matters once commit_slot is
        // wired.
        db_opts.increase_parallelism(num_cpus());
        db_opts.set_max_background_jobs(4);

        let cfs = vec![
            ColumnFamilyDescriptor::new(CF_ACCOUNTS, cf_opts_accounts()),
            ColumnFamilyDescriptor::new(CF_OWNER, cf_opts_owner()),
            ColumnFamilyDescriptor::new(CF_META, cf_opts_meta()),
        ];
        let db = DB::open_cf_descriptors(&db_opts, dir, cfs)?;
        let db = Arc::new(db);

        // First-open: stamp the schema version. Subsequent opens: validate.
        let meta_cf = db
            .cf_handle(CF_META)
            .ok_or(StoreError::MissingCf(CF_META))?;
        match db.get_cf(&meta_cf, META_VERSION)? {
            None => {
                db.put_cf(&meta_cf, META_VERSION, SCHEMA_VERSION.to_le_bytes())?;
            }
            Some(bytes) => {
                let found = parse_u32_le(&bytes, CF_META, "version")?;
                if found != SCHEMA_VERSION {
                    return Err(StoreError::SchemaMismatch {
                        found,
                        expected: SCHEMA_VERSION,
                    });
                }
            }
        }

        Ok(Self { db })
    }

    pub fn bank_slot(&self) -> Slot {
        self.read_meta_u64(META_BANK_SLOT).unwrap_or(0)
    }

    pub fn len(&self) -> u64 {
        self.read_meta_u64(META_LEN).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Point read. Returns `None` when the pubkey isn't in the store.
    /// Returns `Err` on rocksdb I/O or on-disk record corruption.
    pub fn get(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
        let cf = self
            .db
            .cf_handle(CF_ACCOUNTS)
            .ok_or(StoreError::MissingCf(CF_ACCOUNTS))?;
        let Some(bytes) = self.db.get_cf(&cf, pubkey.as_array())? else {
            return Ok(None);
        };
        let view = encode::read_record(&bytes).map_err(|reason| StoreError::Malformed {
            cf: CF_ACCOUNTS,
            reason: reason.into(),
        })?;
        Ok(Some(AccountView {
            pubkey: *pubkey,
            lamports: view.lamports,
            owner: Pubkey::new_from_array(view.owner),
            executable: view.executable,
            data: view.data.to_vec(),
        }))
    }

    /// Owner scan via callback. Yields every account whose stored
    /// `owner` equals the requested owner, in `(owner, pubkey)` order.
    ///
    /// MVCC: pins a rocksdb snapshot for the duration of the scan, so
    /// concurrent `commit_slot` / `apply_incremental` calls don't
    /// perturb the iteration. The callback returns `false` to stop
    /// early. Returns the count actually emitted.
    ///
    /// Owner-orphan filter: a stale `(old_owner, pubkey)` entry in the
    /// owner_index CF can outlive an account that changed owners (see
    /// `commit_slot` docs). This scanner re-reads each candidate from
    /// the accounts CF and drops entries where the actual `owner` no
    /// longer matches the requested one.
    pub fn scan_by_owner<F>(&self, owner: &Pubkey, mut f: F) -> Result<u64>
    where
        F: FnMut(AccountView) -> bool,
    {
        let owner_cf = self
            .db
            .cf_handle(CF_OWNER)
            .ok_or(StoreError::MissingCf(CF_OWNER))?;
        let accounts_cf = self
            .db
            .cf_handle(CF_ACCOUNTS)
            .ok_or(StoreError::MissingCf(CF_ACCOUNTS))?;

        let snap = self.db.snapshot();
        let prefix = owner.as_array();
        let iter = snap.iterator_cf(&owner_cf, IteratorMode::From(prefix, Direction::Forward));

        let mut emitted: u64 = 0;
        for item in iter {
            let (key, _) = item?;
            if key.len() != 64 {
                tracing::warn!(len = key.len(), "owner_index key not 64 bytes");
                continue;
            }
            if &key[..32] != prefix.as_slice() {
                break;
            }
            let account_bytes: [u8; 32] = key[32..64].try_into().expect("len-checked");

            let Some(record) = snap.get_cf(&accounts_cf, account_bytes)? else {
                // Owner_index points at a vanished account. Stale; skip.
                continue;
            };
            let view = encode::read_record(&record).map_err(|reason| StoreError::Malformed {
                cf: CF_ACCOUNTS,
                reason: reason.into(),
            })?;
            if view.owner != *prefix {
                // Owner changed since the index entry was written. Skip.
                continue;
            }
            let pubkey = Pubkey::new_from_array(account_bytes);
            let av = AccountView {
                pubkey,
                lamports: view.lamports,
                owner: Pubkey::new_from_array(view.owner),
                executable: view.executable,
                data: view.data.to_vec(),
            };
            emitted += 1;
            if !f(av) {
                break;
            }
        }
        Ok(emitted)
    }

    /// Atomic per-slot commit. Writes go through the WAL but skip
    /// per-batch fsync (`set_sync(false)`) — durability is anchored at
    /// the slot pointer; replay can rebuild from shreds if a sub-slot
    /// commit is lost on crash.
    ///
    /// Each entry writes:
    /// - `accounts[pubkey]` = encoded record (overwrites any prior).
    /// - `owner_index[owner ‖ pubkey]` = empty (idempotent re-put).
    ///
    /// The old owner-index entry survives if an account's owner changes
    /// — `scan_by_owner` consumers must filter on the actual account's
    /// owner (same shape as agave's secondary-index lag). Compaction is
    /// a v0.2 concern.
    ///
    /// `len` is NOT updated here. Tracking it correctly would require a
    /// read-before-write on the hot path; we keep `len` authoritative
    /// only for bulk_load / apply_incremental output. After replay,
    /// `len` reflects the last bulk-load count, which is fine for the
    /// informational wire field.
    pub fn commit_slot(&self, slot: Slot, writes: &[(Pubkey, AccountSharedData)]) -> Result<()> {
        let accounts_cf = self
            .db
            .cf_handle(CF_ACCOUNTS)
            .ok_or(StoreError::MissingCf(CF_ACCOUNTS))?;
        let owner_cf = self
            .db
            .cf_handle(CF_OWNER)
            .ok_or(StoreError::MissingCf(CF_OWNER))?;
        let meta_cf = self
            .db
            .cf_handle(CF_META)
            .ok_or(StoreError::MissingCf(CF_META))?;

        let mut batch = WriteBatch::default();
        let mut buf: Vec<u8> = Vec::with_capacity(256);
        let mut owner_key = [0u8; 64];

        for (pubkey, account) in writes {
            let owner_bytes = account.owner().as_array();
            let pubkey_bytes = pubkey.as_array();
            encode::write_record(
                &mut buf,
                account.lamports(),
                owner_bytes,
                account.executable(),
                account.data(),
            );
            batch.put_cf(&accounts_cf, pubkey_bytes, &buf);

            owner_key[..32].copy_from_slice(owner_bytes);
            owner_key[32..].copy_from_slice(pubkey_bytes);
            batch.put_cf(&owner_cf, owner_key, &[]);
        }

        batch.put_cf(&meta_cf, META_BANK_SLOT, slot.to_le_bytes());

        let mut opts = WriteOptions::default();
        opts.set_sync(false);
        self.db.write_opt(batch, &opts)?;
        Ok(())
    }

    /// Bulk-load a freshly-built `SstHandles` into the store. Ingests
    /// the accounts SSTs into `accounts` CF and owner SSTs into
    /// `owner_index` CF, then writes meta `bank_slot` + authoritative
    /// `len` (overwrites any prior count).
    ///
    /// `move_files=true` — the source SSTs are unlinked after ingest.
    /// Scratch dir cleanup is the caller's concern (rocksdb leaves it
    /// in place, just with the consumed SSTs gone).
    ///
    /// `allow_global_seqno=true` (default) means re-running bulk_load
    /// on an existing store does last-write-wins shadowing per the same
    /// rules as `apply_incremental`. For a wipe-and-replace flow,
    /// callers should drop the rocksdb dir before opening — bm-snap's
    /// re-use check handles this above.
    pub fn bulk_load(&self, handles: SstHandles, bank_slot: Slot) -> Result<()> {
        let total = handles.total_accounts;
        self.ingest(handles)?;

        let meta_cf = self
            .db
            .cf_handle(CF_META)
            .ok_or(StoreError::MissingCf(CF_META))?;
        let mut batch = WriteBatch::default();
        batch.put_cf(&meta_cf, META_BANK_SLOT, bank_slot.to_le_bytes());
        batch.put_cf(&meta_cf, META_LEN, total.to_le_bytes());
        self.db.write(batch)?;
        Ok(())
    }

    /// Apply an incremental snapshot's SSTs on top of existing data.
    /// Identical to `bulk_load` except `len` is NOT overwritten — an
    /// incremental can both modify existing accounts (no count change)
    /// and add new ones (count grows); without a per-key existence
    /// check we can't compute the new total without a full scan. v1
    /// leaves `len` at its post-bulk_load value; the wire field is
    /// informational anyway. Future: cheap incremental len delta via
    /// a per-shard count in the incremental SST trailer (out of
    /// scope).
    ///
    /// Per-pubkey MVCC: rocksdb assigns the ingested SSTs a higher
    /// global seqno than existing data, so reads see the incremental's
    /// values first. Same shadowing semantics as a series of `Put`s.
    pub fn apply_incremental(&self, handles: SstHandles, inc_slot: Slot) -> Result<()> {
        self.ingest(handles)?;

        let meta_cf = self
            .db
            .cf_handle(CF_META)
            .ok_or(StoreError::MissingCf(CF_META))?;
        self.db
            .put_cf(&meta_cf, META_BANK_SLOT, inc_slot.to_le_bytes())?;
        Ok(())
    }

    /// Shared ingest body for bulk_load + apply_incremental.
    fn ingest(&self, handles: SstHandles) -> Result<()> {
        let accounts_cf = self
            .db
            .cf_handle(CF_ACCOUNTS)
            .ok_or(StoreError::MissingCf(CF_ACCOUNTS))?;
        let owner_cf = self
            .db
            .cf_handle(CF_OWNER)
            .ok_or(StoreError::MissingCf(CF_OWNER))?;

        let mut ingest_opts = IngestExternalFileOptions::default();
        ingest_opts.set_move_files(true);

        if !handles.accounts.is_empty() {
            self.db
                .ingest_external_file_cf_opts(&accounts_cf, &ingest_opts, handles.accounts)?;
        }
        if !handles.owner.is_empty() {
            self.db
                .ingest_external_file_cf_opts(&owner_cf, &ingest_opts, handles.owner)?;
        }
        Ok(())
    }

    /// Internal helper. None for "not present"; missing CF / malformed
    /// value is swallowed to 0 because callers never want this to throw —
    /// open() already validated the schema, so any in-the-wild corruption
    /// here is a bug we want to surface via tracing, not a panic.
    fn read_meta_u64(&self, key: &[u8]) -> Option<u64> {
        let meta_cf = self.db.cf_handle(CF_META)?;
        let bytes = match self.db.get_cf(&meta_cf, key) {
            Ok(Some(b)) => b,
            Ok(None) => return None,
            Err(e) => {
                tracing::warn!(?e, key = %String::from_utf8_lossy(key), "meta read failed");
                return None;
            }
        };
        if bytes.len() != 8 {
            tracing::warn!(
                key = %String::from_utf8_lossy(key),
                len = bytes.len(),
                "meta value not 8 bytes",
            );
            return None;
        }
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&bytes);
        Some(u64::from_le_bytes(buf))
    }
}

pub(crate) fn cf_opts_accounts() -> Options {
    let mut opts = Options::default();
    opts.set_compression_type(DBCompressionType::Lz4);

    let mut block = BlockBasedOptions::default();
    // 10 bits/key bloom filter — accounts CF is point-lookup-dominated
    // (every get is a single-key probe). 10 bits = ~1% false-positive
    // rate, which is what every LSM tuner recommends for point queries.
    block.set_bloom_filter(10.0, false);
    block.set_whole_key_filtering(true);
    opts.set_block_based_table_factory(&block);
    opts
}

pub(crate) fn cf_opts_owner() -> Options {
    let mut opts = Options::default();
    opts.set_compression_type(DBCompressionType::Lz4);

    // Owner-keyed prefix scans drive scan_by_owner. The 32-byte owner is
    // the first half of every (owner, pubkey) key; tell rocksdb so prefix
    // bloom filters + prefix-aware iterators work.
    opts.set_prefix_extractor(SliceTransform::create_fixed_prefix(OWNER_PREFIX_LEN));

    let mut block = BlockBasedOptions::default();
    block.set_bloom_filter(10.0, false);
    // whole_key_filtering=false: we never point-query a (owner, pubkey)
    // pair, only owner prefixes. Saves bloom RAM and per-key CPU.
    block.set_whole_key_filtering(false);
    opts.set_block_based_table_factory(&block);
    opts
}

fn cf_opts_meta() -> Options {
    // Meta CF is a handful of small keys; defaults are fine, no bloom.
    Options::default()
}

fn parse_u32_le(bytes: &[u8], cf: &'static str, what: &'static str) -> Result<u32> {
    if bytes.len() != 4 {
        return Err(StoreError::Malformed {
            cf,
            reason: format!("{what} expected 4 bytes, got {}", bytes.len()),
        });
    }
    let mut buf = [0u8; 4];
    buf.copy_from_slice(bytes);
    Ok(u32::from_le_bytes(buf))
}

fn num_cpus() -> i32 {
    std::thread::available_parallelism()
        .map(|n| n.get() as i32)
        .unwrap_or(4)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::WritableAccount;
    use tempfile::tempdir;

    #[test]
    fn open_creates_empty_store() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[test]
    fn reopen_preserves_version() {
        let dir = tempdir().unwrap();
        {
            let _store = AccountsStore::open(dir.path()).unwrap();
        }
        // Second open hits the SCHEMA_VERSION validate path.
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert!(store.is_empty());
    }

    #[test]
    fn schema_mismatch_errors() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            let meta = store.db.cf_handle(CF_META).unwrap();
            store
                .db
                .put_cf(&meta, META_VERSION, 99u32.to_le_bytes())
                .unwrap();
        }
        match AccountsStore::open(dir.path()) {
            Err(StoreError::SchemaMismatch { found, expected }) => {
                assert_eq!(found, 99);
                assert_eq!(expected, SCHEMA_VERSION);
            }
            Err(other) => panic!("expected SchemaMismatch, got error {other:?}"),
            Ok(_) => panic!("expected SchemaMismatch, got Ok(_)"),
        }
    }

    /// Deterministic-but-varied synthetic account. Spreads across 4
    /// owners and several data lengths so the per-owner index gets
    /// non-trivial coverage.
    fn synth(i: u32) -> (Pubkey, AccountSharedData) {
        let mut pk_bytes = [0u8; 32];
        pk_bytes[..4].copy_from_slice(&i.to_le_bytes());
        pk_bytes[31] = (i % 251) as u8;
        let pubkey = Pubkey::new_from_array(pk_bytes);

        let mut owner_bytes = [0u8; 32];
        owner_bytes[0] = (i % 4) as u8;
        let owner = Pubkey::new_from_array(owner_bytes);

        let data_len = (i as usize % 5) * 17;
        let data: Vec<u8> = (0..data_len).map(|j| ((i as usize + j) % 251) as u8).collect();

        let mut account = AccountSharedData::new(i as u64 + 1, data.len(), &owner);
        account.set_data_from_slice(&data);
        account.set_executable(i % 7 == 0);
        (pubkey, account)
    }

    #[test]
    fn commit_then_get_roundtrips_10k() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();

        let writes: Vec<(Pubkey, AccountSharedData)> = (0..10_000).map(synth).collect();
        store.commit_slot(42, &writes).unwrap();

        assert_eq!(store.bank_slot(), 42);

        for (pk, expected) in &writes {
            let got = store.get(pk).unwrap().expect("must be present");
            assert_eq!(got.lamports, expected.lamports());
            assert_eq!(&got.owner, expected.owner());
            assert_eq!(got.executable, expected.executable());
            assert_eq!(got.data, expected.data());
        }
    }

    #[test]
    fn get_missing_returns_none() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        let pk = Pubkey::new_unique();
        assert!(store.get(&pk).unwrap().is_none());
    }

    #[test]
    fn scan_by_owner_returns_only_matching() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();

        let owner_a = Pubkey::new_unique();
        let owner_b = Pubkey::new_unique();
        let mut writes: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        for i in 0..50 {
            let owner = if i % 2 == 0 { owner_a } else { owner_b };
            let mut acc = AccountSharedData::new(i as u64 + 1, 8, &owner);
            acc.set_data_from_slice(&(i as u64).to_le_bytes());
            writes.push((Pubkey::new_unique(), acc));
        }
        store.commit_slot(7, &writes).unwrap();

        let mut got_a: Vec<u64> = Vec::new();
        let count_a = store
            .scan_by_owner(&owner_a, |v| {
                got_a.push(v.lamports);
                true
            })
            .unwrap();
        assert_eq!(count_a, 25);
        assert_eq!(got_a.len(), 25);
        for l in &got_a {
            // owner_a got even i, lamports = i + 1, so all odd
            assert_eq!(l % 2, 1);
        }

        let count_b = store.scan_by_owner(&owner_b, |_| true).unwrap();
        assert_eq!(count_b, 25);

        let count_unknown = store.scan_by_owner(&Pubkey::new_unique(), |_| true).unwrap();
        assert_eq!(count_unknown, 0);
    }

    #[test]
    fn scan_by_owner_drops_stale_after_owner_change() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();

        let pk = Pubkey::new_unique();
        let old_owner = Pubkey::new_unique();
        let new_owner = Pubkey::new_unique();

        let a1 = AccountSharedData::new(1, 0, &old_owner);
        store.commit_slot(1, &[(pk, a1)]).unwrap();
        let a2 = AccountSharedData::new(2, 0, &new_owner);
        store.commit_slot(2, &[(pk, a2)]).unwrap();

        // old_owner's stale index entry must NOT yield this account.
        let stale = store.scan_by_owner(&old_owner, |_| true).unwrap();
        assert_eq!(stale, 0);
        // new_owner does yield it.
        let fresh = store.scan_by_owner(&new_owner, |_| true).unwrap();
        assert_eq!(fresh, 1);
    }

    #[test]
    fn bulk_load_round_trip_via_ssts() {
        use crate::sst::{AccountEmit, OwnerEmit, SstHandles};
        use std::collections::BTreeMap;

        let scratch = tempdir().unwrap();
        let db_dir = tempdir().unwrap();

        // Synthesize 5000 accounts across a few owners; group by shard.
        struct Synth {
            pubkey: [u8; 32],
            lamports: u64,
            owner: [u8; 32],
            executable: bool,
            data: Vec<u8>,
        }
        let owners: [[u8; 32]; 3] = [[1; 32], [2; 32], [3; 32]];
        let mut all: Vec<Synth> = Vec::with_capacity(5000);
        for i in 0..5000u32 {
            let mut pk = [0u8; 32];
            pk[..4].copy_from_slice(&i.to_le_bytes());
            pk[31] = (i % 7) as u8; // shard spread
            let owner = owners[i as usize % owners.len()];
            let data: Vec<u8> = (0..(i % 11) as usize).map(|j| j as u8).collect();
            all.push(Synth {
                pubkey: pk,
                lamports: i as u64 + 1,
                owner,
                executable: i % 13 == 0,
                data,
            });
        }

        // Bucket by account-shard = pubkey[31] (shard selector — see plan).
        // NB: bm-snap uses pubkey[0]; this test mirrors whatever the real
        // pipeline picks. Using [31] here just to vary keys cheaply; the
        // SST is shard-internal so its shard byte choice is irrelevant
        // for what we're testing (ingest + read).
        let mut account_shards: BTreeMap<u8, Vec<&Synth>> = BTreeMap::new();
        for s in &all {
            account_shards.entry(s.pubkey[0]).or_default().push(s);
        }

        let mut accounts_ssts = Vec::new();
        let mut total_accounts = 0u64;
        for (shard, mut group) in account_shards {
            group.sort_by(|a, b| a.pubkey.cmp(&b.pubkey));
            let emits = group.iter().map(|s| AccountEmit {
                pubkey: s.pubkey,
                lamports: s.lamports,
                owner: s.owner,
                executable: s.executable,
                data: &s.data,
            });
            let (path, n) =
                crate::sst::build_account_shard_sst(scratch.path(), shard, emits).unwrap();
            accounts_ssts.push(path);
            total_accounts += n;
        }

        // Bucket by owner-shard = owner[0].
        let mut owner_shards: BTreeMap<u8, Vec<OwnerEmit>> = BTreeMap::new();
        for s in &all {
            owner_shards.entry(s.owner[0]).or_default().push(OwnerEmit {
                owner: s.owner,
                pubkey: s.pubkey,
            });
        }
        let mut owner_ssts = Vec::new();
        for (shard, mut group) in owner_shards {
            group.sort_by(|a, b| {
                a.owner.cmp(&b.owner).then_with(|| a.pubkey.cmp(&b.pubkey))
            });
            let path =
                crate::sst::build_owner_shard_sst(scratch.path(), shard, group).unwrap();
            owner_ssts.push(path);
        }

        // Ingest.
        let store = AccountsStore::open(db_dir.path()).unwrap();
        let handles = SstHandles {
            accounts: accounts_ssts,
            owner: owner_ssts,
            total_accounts,
        };
        store.bulk_load(handles, 99_999).unwrap();

        assert_eq!(store.bank_slot(), 99_999);
        assert_eq!(store.len(), 5000);

        // Sample every 37th account, verify all fields.
        for s in all.iter().step_by(37) {
            let pk = Pubkey::new_from_array(s.pubkey);
            let view = store.get(&pk).unwrap().expect("ingested");
            assert_eq!(view.lamports, s.lamports);
            assert_eq!(view.owner.as_array(), &s.owner);
            assert_eq!(view.executable, s.executable);
            assert_eq!(view.data, s.data);
        }

        // Per-owner count == sum of indices we put in.
        for owner_bytes in &owners {
            let owner_pk = Pubkey::new_from_array(*owner_bytes);
            let expected = all
                .iter()
                .filter(|s| s.owner == *owner_bytes)
                .count() as u64;
            let count = store.scan_by_owner(&owner_pk, |_| true).unwrap();
            assert_eq!(count, expected, "owner {:?}", owner_bytes);
        }
    }

    #[test]
    fn apply_incremental_shadows_full_for_overlapping_pubkeys() {
        use crate::sst::{AccountEmit, SstHandles};
        use std::collections::BTreeMap;

        let scratch = tempdir().unwrap();
        let db_dir = tempdir().unwrap();
        let owner = [0x55u8; 32];

        // Full snapshot: 100 accts, lamports=i*10.
        let mut full: Vec<([u8; 32], u64)> = (0..100u32)
            .map(|i| {
                let mut pk = [0u8; 32];
                pk[..4].copy_from_slice(&i.to_be_bytes());
                (pk, (i as u64) * 10)
            })
            .collect();
        full.sort_by(|a, b| a.0.cmp(&b.0));

        let emits = full.iter().map(|(pk, lamports)| AccountEmit {
            pubkey: *pk,
            lamports: *lamports,
            owner,
            executable: false,
            data: &[],
        });
        let (full_sst, full_n) =
            crate::sst::build_account_shard_sst(scratch.path(), 0, emits).unwrap();
        assert_eq!(full_n, 100);

        let store = AccountsStore::open(db_dir.path()).unwrap();
        store
            .bulk_load(
                SstHandles {
                    accounts: vec![full_sst],
                    owner: vec![],
                    total_accounts: full_n,
                },
                10,
            )
            .unwrap();
        assert_eq!(store.bank_slot(), 10);
        assert_eq!(store.len(), 100);

        // Incremental: half the pubkeys (every other), new lamports = i*1000.
        let mut inc: Vec<([u8; 32], u64)> = full
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 2 == 0)
            .map(|(i, (pk, _))| (*pk, (i as u64) * 1000))
            .collect();
        inc.sort_by(|a, b| a.0.cmp(&b.0));

        // Use a fresh scratch dir so SST filename doesn't collide.
        let scratch2 = tempdir().unwrap();
        let inc_emits = inc.iter().map(|(pk, lamports)| AccountEmit {
            pubkey: *pk,
            lamports: *lamports,
            owner,
            executable: false,
            data: &[],
        });
        let (inc_sst, inc_n) =
            crate::sst::build_account_shard_sst(scratch2.path(), 0, inc_emits).unwrap();
        assert_eq!(inc_n, 50);

        store
            .apply_incremental(
                SstHandles {
                    accounts: vec![inc_sst],
                    owner: vec![],
                    total_accounts: inc_n,
                },
                20,
            )
            .unwrap();
        assert_eq!(store.bank_slot(), 20);
        // len is NOT updated by apply_incremental — should still be 100.
        assert_eq!(store.len(), 100);

        // Verify per-pubkey shadowing.
        let inc_lookup: BTreeMap<[u8; 32], u64> = inc.into_iter().collect();
        for (i, (pk, full_lamports)) in full.iter().enumerate() {
            let view = store.get(&Pubkey::new_from_array(*pk)).unwrap().unwrap();
            if let Some(&inc_lamports) = inc_lookup.get(pk) {
                assert_eq!(
                    view.lamports, inc_lamports,
                    "incremental should shadow at i={i}"
                );
            } else {
                assert_eq!(
                    view.lamports, *full_lamports,
                    "full value should survive at i={i}"
                );
            }
        }
    }

    #[test]
    fn scan_by_owner_is_mvcc_consistent_during_concurrent_commits() {
        use std::sync::{Arc, Barrier};
        use std::thread;
        use std::time::Duration;

        let dir = tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let owner = Pubkey::new_unique();

        // Seed with 100 accounts owned by `owner`.
        let mut seed: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        for i in 0..100u32 {
            let pk = Pubkey::new_unique();
            let mut a = AccountSharedData::new(i as u64 + 1, 4, &owner);
            a.set_data_from_slice(&i.to_le_bytes());
            seed.push((pk, a));
        }
        store.commit_slot(1, &seed).unwrap();

        let barrier = Arc::new(Barrier::new(2));

        let store_a = store.clone();
        let barrier_a = barrier.clone();
        let scanner = thread::spawn(move || {
            // Wait for the writer to be ready, then start scanning. The
            // scan internally takes an rocksdb snapshot at this point.
            barrier_a.wait();
            let mut got = 0u64;
            let count = store_a
                .scan_by_owner(&owner, |_| {
                    got += 1;
                    // Slow the scan so the writer has time to commit
                    // between entries.
                    thread::sleep(Duration::from_millis(2));
                    true
                })
                .unwrap();
            (count, got)
        });

        barrier.wait();
        // Give scanner a moment to actually start the scan (so its
        // snapshot lands BEFORE our writes).
        thread::sleep(Duration::from_millis(10));

        // Add 50 more accounts with the same owner, mid-scan.
        let extras: Vec<(Pubkey, AccountSharedData)> = (0..50u32)
            .map(|i| {
                let pk = Pubkey::new_unique();
                let mut a = AccountSharedData::new((i + 1000) as u64, 4, &owner);
                a.set_data_from_slice(&i.to_le_bytes());
                (pk, a)
            })
            .collect();
        store.commit_slot(2, &extras).unwrap();

        let (count, got) = scanner.join().unwrap();
        assert_eq!(count, 100, "scan must see exactly the seed set");
        assert_eq!(got, 100);

        // After scan completes, a fresh scan does see the extras.
        let post = store.scan_by_owner(&owner, |_| true).unwrap();
        assert_eq!(post, 150);
    }

    #[test]
    fn second_commit_overwrites_first() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();

        let pk = Pubkey::new_unique();
        let owner = Pubkey::new_unique();

        let mut a1 = AccountSharedData::new(100, 4, &owner);
        a1.set_data_from_slice(b"old!");
        store.commit_slot(1, &[(pk, a1)]).unwrap();

        let mut a2 = AccountSharedData::new(200, 6, &owner);
        a2.set_data_from_slice(b"newer!");
        store.commit_slot(2, &[(pk, a2)]).unwrap();

        let got = store.get(&pk).unwrap().unwrap();
        assert_eq!(got.lamports, 200);
        assert_eq!(got.data, b"newer!");
        assert_eq!(store.bank_slot(), 2);
    }
}
