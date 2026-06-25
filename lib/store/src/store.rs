//! `AccountsStore` — rocksdb facade. Two column families: `accounts`
//! (pubkey → AccountRecord) and `meta` (small literal keys like `bank_slot`,
//! `len`, `version`).
//!
//! Built by `bulk_load` from a snapshot, then advanced by replay commits.

use std::path::Path;
use std::sync::Arc;

use rocksdb::{
    BlockBasedOptions, ColumnFamilyDescriptor, DB, DBCompressionType, IngestExternalFileOptions,
    Options, WriteBatch,
};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::encode;
use crate::error::{Result, StoreError};
use crate::sst::SstHandles;

pub(crate) const CF_ACCOUNTS: &str = "accounts";
pub(crate) const CF_META: &str = "meta";

pub(crate) const META_BANK_SLOT: &[u8] = b"bank_slot";
pub(crate) const META_LEN: &[u8] = b"len";
pub(crate) const META_VERSION: &[u8] = b"version";
/// Resume-checkpoint meta keys (schema v3). `checkpoint_slot` mirrors
/// `bank_slot` whenever a checkpoint is written, so a torn write is detectable
/// at open. The three blobs are opaque to the store; `bm_replay` owns their
/// encoding (lattice accumulator, parent-hash chain, blockhash-validity window).
pub(crate) const META_CHECKPOINT_SLOT: &[u8] = b"checkpoint_slot";
pub(crate) const META_LT_HASH: &[u8] = b"lt_hash";
pub(crate) const META_BANK_HASHES: &[u8] = b"bank_hashes";
pub(crate) const META_RECENT_BLOCKHASHES: &[u8] = b"recent_blockhashes";

/// Bumped on any incompatible change to the on-disk layout (CF set, key
/// encoding, record format). Open() errors out on mismatch — bm-store is
/// a derived artifact; rebuild rather than migrate.
///
/// v2 → v3: added the resume-checkpoint meta keys (`checkpoint_slot`, `lt_hash`,
/// `bank_hashes`, `recent_blockhashes`).
/// v3 → v4: dropped the `owner_index` CF (only the removed live-account leader
/// fallback scanned it). Forces one re-extract from the local archive.
pub(crate) const SCHEMA_VERSION: u32 = 4;

/// Zero-copy on the wire, owned in-process. Future replay hot-path may
/// switch to a borrowed PinnableSlice variant; defer that until a caller
/// proves the copy is the bottleneck.
pub struct AccountView {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: Vec<u8>,
}

pub struct AccountWrite<'a> {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
}

/// Bank-hash resume checkpoint, persisted atomically with a slot's accounts in
/// the same `commit_slot` `WriteBatch`. The blobs are opaque to the store —
/// `bm_replay` encodes the lattice accumulator (`lt_hash`), the serialized
/// parent-hash chain (`bank_hashes`), and the serialized blockhash-validity
/// window (`recent_blockhashes`).
pub struct Checkpoint {
    pub lt_hash: Vec<u8>,
    pub bank_hashes: Vec<u8>,
    pub recent_blockhashes: Vec<u8>,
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

        let store = Self { db };

        // Torn-store guard: a persisted checkpoint must sit exactly at the
        // durable bank_slot, since `commit_slot` writes both in the same atomic
        // WriteBatch. A mismatch means a checkpoint landed without (or ahead of)
        // its accounts — refuse rather than resume onto inconsistent state.
        if let Some(checkpoint_slot) = store.checkpoint_slot() {
            let bank_slot = store.bank_slot();
            if checkpoint_slot != bank_slot {
                return Err(StoreError::TornCheckpoint {
                    bank_slot,
                    checkpoint_slot,
                });
            }
        }

        Ok(store)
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
            rent_epoch: view.rent_epoch,
            owner: Pubkey::new_from_array(view.owner),
            executable: view.executable,
            data: view.data.to_vec(),
        }))
    }

    /// Bulk-load a freshly-built `SstHandles` into the store. Ingests
    /// the accounts SSTs into the `accounts` CF, then writes meta `bank_slot` +
    /// authoritative `len`.
    ///
    /// `move_files=true` — the source SSTs are unlinked after ingest.
    /// Scratch dir cleanup is the caller's concern (rocksdb leaves it
    /// in place, just with the consumed SSTs gone).
    pub fn bulk_load(&self, handles: SstHandles, bank_slot: Slot) -> Result<()> {
        let accounts_cf = self
            .db
            .cf_handle(CF_ACCOUNTS)
            .ok_or(StoreError::MissingCf(CF_ACCOUNTS))?;
        let meta_cf = self
            .db
            .cf_handle(CF_META)
            .ok_or(StoreError::MissingCf(CF_META))?;

        let mut ingest_opts = IngestExternalFileOptions::default();
        ingest_opts.set_move_files(true);

        let total = handles.total_accounts;
        if !handles.accounts.is_empty() {
            self.db
                .ingest_external_file_cf_opts(&accounts_cf, &ingest_opts, handles.accounts)?;
        }

        let mut batch = WriteBatch::default();
        batch.put_cf(&meta_cf, META_BANK_SLOT, bank_slot.to_le_bytes());
        batch.put_cf(&meta_cf, META_LEN, total.to_le_bytes());
        self.db.write(batch)?;
        Ok(())
    }

    /// Atomically apply one rooted replay commit.
    ///
    /// `checkpoint`, when present, is written into the **same** `WriteBatch` as
    /// the accounts + `bank_slot`, so the resume checkpoint and the account
    /// state it describes are always durable together (all-or-nothing). The
    /// `checkpoint_slot` meta key is set to `bank_slot` so a torn write is
    /// detectable at open.
    pub fn commit_slot(
        &self,
        bank_slot: Slot,
        writes: &[AccountWrite<'_>],
        deletes: &[Pubkey],
        checkpoint: Option<&Checkpoint>,
    ) -> Result<()> {
        let accounts_cf = self
            .db
            .cf_handle(CF_ACCOUNTS)
            .ok_or(StoreError::MissingCf(CF_ACCOUNTS))?;
        let meta_cf = self
            .db
            .cf_handle(CF_META)
            .ok_or(StoreError::MissingCf(CF_META))?;

        let mut len = self.len();
        let mut batch = WriteBatch::default();
        // Reused across writes; `encode::write_record` clears it each call.
        let mut encoded = Vec::new();

        for pubkey in deletes {
            if self.db.get_cf(&accounts_cf, pubkey.as_array())?.is_some() {
                batch.delete_cf(&accounts_cf, pubkey.as_array());
                len = len.saturating_sub(1);
            }
        }

        for write in writes {
            let existed = self.db.get_cf(&accounts_cf, write.pubkey.as_array())?.is_some();

            if write.lamports == 0 {
                if existed {
                    batch.delete_cf(&accounts_cf, write.pubkey.as_array());
                    len = len.saturating_sub(1);
                }
                continue;
            }

            if !existed {
                len = len.saturating_add(1);
            }

            encode::write_record(
                &mut encoded,
                write.lamports,
                write.rent_epoch,
                write.owner.as_array(),
                write.executable,
                write.data,
            );
            batch.put_cf(&accounts_cf, write.pubkey.as_array(), &encoded);
        }

        batch.put_cf(&meta_cf, META_BANK_SLOT, bank_slot.to_le_bytes());
        batch.put_cf(&meta_cf, META_LEN, len.to_le_bytes());
        if let Some(checkpoint) = checkpoint {
            batch.put_cf(&meta_cf, META_CHECKPOINT_SLOT, bank_slot.to_le_bytes());
            batch.put_cf(&meta_cf, META_LT_HASH, &checkpoint.lt_hash);
            batch.put_cf(&meta_cf, META_BANK_HASHES, &checkpoint.bank_hashes);
            batch.put_cf(
                &meta_cf,
                META_RECENT_BLOCKHASHES,
                &checkpoint.recent_blockhashes,
            );
        }
        self.db.write(batch)?;
        Ok(())
    }

    /// The durable resume checkpoint's slot, or `None` if no checkpoint was ever
    /// written. Equals `bank_slot` for any store written by a checkpointing
    /// replay (asserted at open).
    pub fn checkpoint_slot(&self) -> Option<Slot> {
        self.read_meta_u64(META_CHECKPOINT_SLOT)
    }

    /// Persisted lattice-accumulator bytes from the last checkpoint.
    pub fn lt_hash_blob(&self) -> Option<Vec<u8>> {
        self.read_meta_blob(META_LT_HASH)
    }

    /// Persisted serialized parent-hash chain from the last checkpoint.
    pub fn bank_hashes_blob(&self) -> Option<Vec<u8>> {
        self.read_meta_blob(META_BANK_HASHES)
    }

    /// Persisted serialized blockhash-validity window from the last checkpoint.
    pub fn recent_blockhashes_blob(&self) -> Option<Vec<u8>> {
        self.read_meta_blob(META_RECENT_BLOCKHASHES)
    }

    /// Read an opaque meta blob. `None` when absent; a rocksdb read error is
    /// logged and swallowed to `None` (open() already validated the schema).
    fn read_meta_blob(&self, key: &[u8]) -> Option<Vec<u8>> {
        let meta_cf = self.db.cf_handle(CF_META)?;
        match self.db.get_cf(&meta_cf, key) {
            Ok(blob) => blob,
            Err(e) => {
                tracing::warn!(?e, key = %String::from_utf8_lossy(key), "meta blob read failed");
                None
            }
        }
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

    #[test]
    fn get_missing_returns_none() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        let pk = Pubkey::new_unique();
        assert!(store.get(&pk).unwrap().is_none());
    }

    #[test]
    fn bulk_load_round_trip_via_ssts() {
        use crate::sst::{AccountEmit, SstHandles};
        use std::collections::BTreeMap;

        let scratch = tempdir().unwrap();
        let db_dir = tempdir().unwrap();

        // Synthesize 5000 accounts across a few owners; group by shard.
        struct Synth {
            pubkey: [u8; 32],
            lamports: u64,
            rent_epoch: u64,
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
                rent_epoch: i as u64 + 77,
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
                rent_epoch: s.rent_epoch,
                owner: s.owner,
                executable: s.executable,
                data: &s.data,
            });
            let (path, n) =
                crate::sst::build_account_shard_sst(scratch.path(), shard, emits).unwrap();
            accounts_ssts.push(path);
            total_accounts += n;
        }

        // Ingest.
        let store = AccountsStore::open(db_dir.path()).unwrap();
        let handles = SstHandles {
            accounts: accounts_ssts,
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
            assert_eq!(view.rent_epoch, s.rent_epoch);
            assert_eq!(view.owner.as_array(), &s.owner);
            assert_eq!(view.executable, s.executable);
            assert_eq!(view.data, s.data);
        }
    }

    #[test]
    fn commit_slot_writes_and_deletes() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        let owner_a = Pubkey::new_unique();
        let owner_b = Pubkey::new_unique();
        let pk_a = Pubkey::new_unique();
        let pk_b = Pubkey::new_unique();

        store
            .commit_slot(
                10,
                &[
                    AccountWrite {
                        pubkey: pk_a,
                        lamports: 100,
                        rent_epoch: 1,
                        owner: owner_a,
                        executable: false,
                        data: b"alpha",
                    },
                    AccountWrite {
                        pubkey: pk_b,
                        lamports: 200,
                        rent_epoch: 2,
                        owner: owner_a,
                        executable: true,
                        data: b"beta",
                    },
                ],
                &[],
                None,
            )
            .unwrap();

        assert_eq!(store.bank_slot(), 10);
        assert_eq!(store.len(), 2);
        let view_b = store.get(&pk_b).unwrap().expect("second write");
        assert_eq!(view_b.lamports, 200);
        assert_eq!(view_b.rent_epoch, 2);
        assert_eq!(view_b.owner, owner_a);
        assert_eq!(view_b.data, b"beta");

        store
            .commit_slot(
                11,
                &[AccountWrite {
                    pubkey: pk_a,
                    lamports: 300,
                    rent_epoch: 3,
                    owner: owner_b,
                    executable: false,
                    data: b"gamma",
                }],
                &[pk_b],
                None,
            )
            .unwrap();

        assert_eq!(store.bank_slot(), 11);
        assert_eq!(store.len(), 1);
        assert!(store.get(&pk_b).unwrap().is_none());
        let view = store.get(&pk_a).unwrap().expect("updated");
        assert_eq!(view.lamports, 300);
        assert_eq!(view.rent_epoch, 3);
        assert_eq!(view.owner, owner_b);
        assert_eq!(view.data, b"gamma");
    }

    #[test]
    fn checkpoint_commits_atomically_and_survives_reopen() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let pk = Pubkey::new_unique();
        let checkpoint = Checkpoint {
            lt_hash: vec![7u8; 2048],
            bank_hashes: b"chain-blob".to_vec(),
            recent_blockhashes: b"window-blob".to_vec(),
        };
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            assert_eq!(store.checkpoint_slot(), None);
            store
                .commit_slot(
                    42,
                    &[AccountWrite {
                        pubkey: pk,
                        lamports: 100,
                        rent_epoch: 1,
                        owner,
                        executable: false,
                        data: b"data",
                    }],
                    &[],
                    Some(&checkpoint),
                )
                .unwrap();
            assert_eq!(store.checkpoint_slot(), Some(42));
        }

        // Reopen: checkpoint_slot == bank_slot (no torn-store error) and the
        // blobs round-trip byte-identically.
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 42);
        assert_eq!(store.checkpoint_slot(), Some(42));
        assert_eq!(store.lt_hash_blob().unwrap(), checkpoint.lt_hash);
        assert_eq!(store.bank_hashes_blob().unwrap(), checkpoint.bank_hashes);
        assert_eq!(
            store.recent_blockhashes_blob().unwrap(),
            checkpoint.recent_blockhashes
        );
    }
}
