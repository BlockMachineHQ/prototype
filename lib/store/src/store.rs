//! `AccountsStore` — single-version account store over an immutable mmap'd
//! snapshot base (`base.rs`) plus a bounded slab/free-list delta (`delta.rs`).
//! No rocksdb, no fork/version machinery: bm's confirmation-gated linear fork
//! choice hands the store only canonical-chain slots, so exactly one version
//! per pubkey suffices.
//!
//! Read path: `delta` (live record or tombstone) then `base`. Write path:
//! apply canonical slot changes directly to the delta.
//! A controlled shutdown writes the only reusable checkpoint. Opening is
//! read-only with respect to resume eligibility; the first canonical mutation
//! durably marks the store dirty before changing delta state. An unclean reopen
//! is rejected so the caller replaces the derived store from a fresh snapshot.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bincode::Options;
use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::base::{self, Base, BaseRecord, IndexEntry};
use crate::delta::{Delta, DeltaSnapshot, DeltaSnapshotRef, DeltaStats, Lookup};
use crate::encode;
use crate::error::{Result, StoreError};
use crate::owner_index::{self, ConvergeReport, OwnerIndex};

/// Bumped on any incompatible change to the on-disk layout (base index format,
/// delta record/state format). `open` errors on mismatch — the store is a
/// derived artifact, so rebuild rather than migrate.
///
/// v5: mmap base + append delta (replaces the rocksdb-of-accounts store).
/// v6: bounded slab/free-list delta (in-place slot reuse; new segment/`Loc`
/// layout — a v5 store's persisted delta is incompatible, so fail fast + rebuild).
/// v7: checkpoint `running_state` (running capitalization + block height) is
/// MANDATORY — a forward checkpoint lacking it silently reseeded snapshot-slot
/// values on resume (audit P0-6). A v6 `state.bin` fails at open → rebuild.
/// v8: `state.bin` gained a typed envelope (schema version +
/// store identity + blake3 payload checksum, audit P0-4 / Backlog #8) and
/// checkpoints carry named extension `sections` (forward-extensible without a
/// schema bump). A v7 `state.bin` fails at open → rebuild.
/// v9: account modification slots are preserved in delta records and the state
/// file uses a streamed fixed header.
/// v10: clean-shutdown-only persistence; periodic COW generations, crash restore,
/// store identity, and durable poisoning are removed. Existing stores rebuild.
/// v11: delta locations carry configured owner ids and state persists the exact
/// owner set those dense ids reference. Existing stores rebuild.
pub(crate) const SCHEMA_VERSION: u32 = 11;

const STATE_FILE: &str = "state.bin";
const STATE_TMP_FILE: &str = "state.bin.tmp";
const STATE_MAGIC: [u8; 8] = *b"BMSTAT11";
const STATE_HEADER_LEN: usize = 60;
/// Created before the first canonical mutation and removed only after the final
/// shutdown checkpoint is durable.
const DIRTY_FILE: &str = "dirty";
/// Distinguishes a pristine extracted snapshot (no state file yet) from a clean
/// checkpoint whose state file was lost. It carries no generation semantics.
const RESUME_MARKER_FILE: &str = "resume_checkpoint";
/// Advisory exclusive lock under `meta/` held for the process lifetime — two
/// `bm` processes must never mutate one store (audit Backlog #8).
const LOCK_FILE: &str = "lock";

/// Owned read result. `data` is copied out of the mmap (no decompress).
#[derive(Clone)]
pub struct AccountView {
    pub pubkey: Pubkey,
    pub modification_slot: Slot,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: Vec<u8>,
}

/// Tier that resolved an account read. Kept separate from `AccountView` so the
/// ordinary replay read path does not carry diagnostic metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccountLocation {
    Delta,
    DeltaTombstone,
    Base,
    Absent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GpaFilter {
    DataSize(u64),
    Memcmp { offset: u64, bytes: Vec<u8> },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GpaDataSlice {
    pub offset: u64,
    pub length: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GpaAccountSource {
    Delta,
    Base,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GpaAccount {
    pub pubkey: Pubkey,
    pub modification_slot: Slot,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub space: u64,
    pub data: Vec<u8>,
    pub source: GpaAccountSource,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GpaVisitResult {
    pub accounts_visited: u64,
    pub completed: bool,
    pub completed_store_slot: Slot,
    pub last_commit_age: Duration,
}

/// Current post-snapshot delta state for rebuilding derived replay caches.
pub struct DeltaAccountScan {
    pub live: Vec<(Pubkey, AccountView)>,
    pub tombstones: Vec<Pubkey>,
}

/// One metadata-only entry in a bounded fatal-path delta index.
pub enum DeltaAccountIndexEntry {
    Live {
        pubkey: Pubkey,
        modification_slot: Slot,
        lamports: u64,
        owner: Pubkey,
        data_len: usize,
    },
    Tombstone(Pubkey),
}

/// Counts for the complete delta plus at most the requested number of entries.
pub struct DeltaAccountIndex {
    pub live_count: usize,
    pub tombstone_count: usize,
    pub entries: Vec<DeltaAccountIndexEntry>,
}

/// Bounded-delta storage stats sampled at the metrics cadence. `allocations` and
/// `reused` are cumulative counters; the rest are point-in-time gauges.
/// `occupied_slot_bytes` versus `alive_bytes` exposes slab fragmentation.
pub struct DeltaTierStats {
    pub segments: usize,
    pub alive_bytes: u64,
    pub capacity_bytes: u64,
    pub occupied_slot_bytes: u64,
    pub allocations: u64,
    pub reused: u64,
    pub disk_available_bytes: u64,
}

pub struct AccountWrite<'a> {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
}

/// Bank-hash resume checkpoint captured once during controlled shutdown. The
/// blobs are opaque to the store —
/// `bm_replay` encodes the lattice accumulator (`lt_hash`), the serialized
/// parent-hash chain (`bank_hashes`), and the blockhash-validity window
/// (`recent_blockhashes`).
pub struct Checkpoint {
    pub lt_hash: Vec<u8>,
    pub bank_hashes: Vec<u8>,
    pub recent_blockhashes: Vec<u8>,
    /// Epoch-boundary running state (`bm_replay` encodes running `capitalization`
    /// + `block_height`).
    ///
    /// Mandatory and nonempty under schema v10; the replay reader rejects an
    /// absent, empty, or corrupt value rather than reseeding from the manifest.
    pub running_state: Vec<u8>,
    /// Named opaque extension sections, persisted verbatim with the checkpoint.
    /// Forward-extensible without a schema bump: a reader ignores names it does
    /// not know. Consumers: the oracle's pending-reconciliation state (Backlog
    /// #6); the status cache lands here later (Backlog #13).
    pub sections: Vec<(String, Vec<u8>)>,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredCheckpoint {
    lt_hash: Vec<u8>,
    bank_hashes: Vec<u8>,
    recent_blockhashes: Vec<u8>,
    // Mandatory under schema v10 (no `#[serde(default)]` leniency): a checkpoint
    // without running state cannot be resumed safely — the old manifest fallback
    // silently reseeded snapshot-slot capitalization/block-height (audit P0-6).
    running_state: Vec<u8>,
    sections: Vec<(String, Vec<u8>)>,
}

impl From<&Checkpoint> for StoredCheckpoint {
    fn from(c: &Checkpoint) -> Self {
        StoredCheckpoint {
            lt_hash: c.lt_hash.clone(),
            bank_hashes: c.bank_hashes.clone(),
            recent_blockhashes: c.recent_blockhashes.clone(),
            running_state: c.running_state.clone(),
            sections: c.sections.clone(),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct StoredState {
    bank_slot: u64,
    #[serde(
        serialize_with = "serialize_pubkeys",
        deserialize_with = "deserialize_pubkeys"
    )]
    owner_set: Vec<Pubkey>,
    checkpoint: Option<StoredCheckpoint>,
    delta: DeltaSnapshot,
}

#[derive(Serialize)]
struct StoredStateRef<'a> {
    bank_slot: u64,
    #[serde(serialize_with = "serialize_pubkeys")]
    owner_set: &'a [Pubkey],
    checkpoint: Option<&'a StoredCheckpoint>,
    delta: DeltaSnapshotRef<'a>,
}

struct HashingWriter<W> {
    inner: W,
    hasher: blake3::Hasher,
    len: u64,
}

struct HashingReader<R> {
    inner: R,
    hasher: blake3::Hasher,
}

impl<R> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
        }
    }

    fn finish(self) -> (R, [u8; 32]) {
        (self.inner, *self.hasher.finalize().as_bytes())
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.hasher.update(&buf[..read]);
        Ok(read)
    }
}

impl<W> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
            len: 0,
        }
    }

    fn finish(self) -> (W, u64, [u8; 32]) {
        (self.inner, self.len, *self.hasher.finalize().as_bytes())
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(&buf[..written]);
        self.len = self.len.saturating_add(written as u64);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn meta_dir(db: &Path) -> PathBuf {
    db.join("meta")
}

fn delta_dir(db: &Path) -> PathBuf {
    db.join("delta")
}

/// Directory the bootstrap pipeline lands snapshot append-vec files into.
/// Created on call.
pub fn accounts_dir(db_dir: &Path) -> Result<PathBuf> {
    let dir = base::accounts_dir(db_dir);
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// Write one shard's sorted base index. Bootstrap-only.
pub fn write_base_shard_index(db_dir: &Path, shard: u8, entries: &[IndexEntry]) -> Result<u64> {
    base::write_shard_index(&base::base_dir(db_dir), shard, entries)
}

/// Write the base `av_index -> filename` registry. Bootstrap-only.
pub fn write_base_registry(db_dir: &Path, filenames: &[String]) -> Result<()> {
    base::write_registry(&base::base_dir(db_dir), filenames)
}

/// Stamp schema version + bank_slot after a bootstrap build, so a later `open`
/// reuses the store without replaying.
pub fn write_bootstrap_meta(db_dir: &Path, bank_slot: Slot) -> Result<()> {
    let meta = meta_dir(db_dir);
    fs::create_dir_all(&meta)?;
    fs::write(meta.join("version"), SCHEMA_VERSION.to_le_bytes())?;
    fs::write(meta.join("bank_slot"), bank_slot.to_le_bytes())?;
    Ok(())
}

/// Start a canonical owner index during snapshot bootstrap. The caller must
/// append strictly pubkey-ascending entries and finish before publishing the
/// bootstrap metadata.
pub fn snapshot_owner_index_writer(
    db_dir: &Path,
    owner: Pubkey,
    bootstrap_slot: Slot,
    base_count: u64,
) -> Result<owner_index::SnapshotOwnerIndexWriter> {
    owner_index::SnapshotOwnerIndexWriter::create(db_dir, owner, bootstrap_slot, base_count)
}

pub struct AccountsStore {
    dir: PathBuf,
    base: Option<Base>,
    base_count: u64,
    bootstrap_slot: Slot,
    store_id: [u8; 32],
    delta: Delta,
    owner_set: Vec<Pubkey>,
    owner_ids: HashMap<Pubkey, u16>,
    owner_indexes: Mutex<Option<HashMap<Pubkey, OwnerIndex>>>,
    bank_slot: AtomicU64,
    last_commit: Mutex<Instant>,
    owner_index_update_ns: AtomicU64,
    /// Set immediately on any reconciled bank-hash mismatch. The process must
    /// not persist divergent in-RAM state at shutdown.
    refuse_persist: AtomicBool,
    /// Fast path for the lazy clean-to-dirty transition. The marker is fsynced
    /// before the first canonical mutation, not merely by opening the store.
    dirty_marked: AtomicBool,
    /// 0 = writable, 1 = final checkpoint captured, 2 = state published.
    lifecycle: AtomicU8,
    /// Serializes state publication against mismatch refusal. Ordinary slot
    /// commits use the atomic lifecycle check and remain single-writer.
    persistence_gate: Mutex<()>,
    checkpoint: Mutex<Option<StoredCheckpoint>>,
    /// Exclusive advisory flock on `meta/lock`, held for the store's lifetime
    /// (released on drop). Never read — existence IS the mechanism.
    _lock: File,
}

impl AccountsStore {
    /// Open (or create) a store rooted at `dir`. Returns an empty store
    /// (`bank_slot() == 0`) for a directory that was never bootstrapped.
    /// Fails with [`StoreError::Locked`] if another process holds the store.
    pub fn open(dir: &Path, owners: &[Pubkey]) -> Result<Self> {
        let owner_set = normalize_owner_set(owners)?;
        let owner_ids = owner_id_map(&owner_set);
        fs::create_dir_all(dir)?;
        fs::create_dir_all(meta_dir(dir))?;
        fs::create_dir_all(delta_dir(dir))?;

        // Exclusive lock FIRST — everything after this may mutate the store.
        let lock = acquire_exclusive_lock(dir)?;
        let prior_dirty = inspect_dirty(dir)?;
        if prior_dirty == DirtyState::Unclean {
            return Err(StoreError::FreshSnapshotRequired {
                dir: dir.to_path_buf(),
                reason: "previous writable session did not complete its shutdown checkpoint",
            });
        }

        // Version: stamp on first open, validate thereafter.
        let version_path = meta_dir(dir).join("version");
        match fs::read(&version_path) {
            Ok(bytes) => {
                let found = parse_u32_le(&bytes).map_err(|error| {
                    tracing::error!(%error, "store schema marker is malformed");
                    StoreError::FreshSnapshotRequired {
                        dir: dir.to_path_buf(),
                        reason: "on-disk schema marker is malformed",
                    }
                })?;
                if found != SCHEMA_VERSION {
                    return Err(StoreError::FreshSnapshotRequired {
                        dir: dir.to_path_buf(),
                        reason: "on-disk schema is not current",
                    });
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fs::write(&version_path, SCHEMA_VERSION.to_le_bytes())?;
            }
            Err(e) => return Err(e.into()),
        }
        let store_id = owner_index::load_or_create_store_id(&meta_dir(dir))?;

        let base = Base::load(dir).map_err(|error| {
            tracing::error!(%error, "snapshot base is not reusable");
            StoreError::FreshSnapshotRequired {
                dir: dir.to_path_buf(),
                reason: "snapshot base is incomplete or corrupt",
            }
        })?;
        let base_count = base.as_ref().map_or(0, Base::count);
        let bootstrap_slot = bootstrap_bank_slot(dir)?;

        let state_path = dir.join(STATE_FILE);
        let state_exists = match fs::metadata(&state_path) {
            Ok(_) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        let resume_marker_exists = match fs::metadata(meta_dir(dir).join(RESUME_MARKER_FILE)) {
            Ok(_) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => return Err(error.into()),
        };
        if !state_exists && resume_marker_exists {
            return Err(StoreError::FreshSnapshotRequired {
                dir: dir.to_path_buf(),
                reason: "clean shutdown checkpoint state is missing",
            });
        }
        let (bank_slot, checkpoint, delta) = if state_exists {
            let state = read_validated_state(&state_path).map_err(|error| {
                tracing::error!(%error, "stored shutdown checkpoint is not reusable");
                StoreError::FreshSnapshotRequired {
                    dir: dir.to_path_buf(),
                    reason: "shutdown checkpoint is incompatible or corrupt",
                }
            })?;
            let stored_owner_set = state.owner_set;
            let delta = Delta::restore(&delta_dir(dir), state.delta).map_err(|error| {
                tracing::error!(%error, "stored delta is not reusable");
                StoreError::FreshSnapshotRequired {
                    dir: dir.to_path_buf(),
                    reason: "shutdown checkpoint delta is incomplete or corrupt",
                }
            })?;
            if stored_owner_set != owner_set {
                let started = Instant::now();
                let report = delta.remap_owner_ids(&owner_ids).map_err(|error| {
                    tracing::error!(%error, "delta owner-id remap failed");
                    StoreError::FreshSnapshotRequired {
                        dir: dir.to_path_buf(),
                        reason: "shutdown checkpoint owner ids could not be remapped",
                    }
                })?;
                tracing::info!(
                    entries_scanned = report.scanned,
                    ids_changed = report.changed,
                    duration_ms = started.elapsed().as_millis() as u64,
                    "remapped delta owner ids"
                );
            }
            (state.bank_slot, state.checkpoint, delta)
        } else {
            let bank_slot = bootstrap_slot;
            let delta = Delta::create(&delta_dir(dir))?;
            (bank_slot, None, delta)
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            base,
            base_count,
            bootstrap_slot,
            store_id,
            delta,
            owner_set,
            owner_ids,
            owner_indexes: Mutex::new(None),
            bank_slot: AtomicU64::new(bank_slot),
            last_commit: Mutex::new(Instant::now()),
            owner_index_update_ns: AtomicU64::new(0),
            refuse_persist: AtomicBool::new(false),
            dirty_marked: AtomicBool::new(false),
            lifecycle: AtomicU8::new(0),
            persistence_gate: Mutex::new(()),
            checkpoint: Mutex::new(checkpoint),
            _lock: lock,
        })
    }

    pub fn bank_slot(&self) -> Slot {
        self.bank_slot.load(Ordering::Relaxed)
    }

    pub fn completed_store_slot(&self) -> Slot {
        self.bank_slot.load(Ordering::Acquire)
    }

    pub fn last_commit_age(&self) -> Duration {
        self.last_commit.lock().unwrap().elapsed()
    }

    pub fn take_owner_index_update_ns(&self) -> u64 {
        self.owner_index_update_ns.swap(0, Ordering::Relaxed)
    }

    pub fn owner_set(&self) -> &[Pubkey] {
        &self.owner_set
    }

    pub fn converge_owner_indexes(&self, owners: &[Pubkey]) -> Result<ConvergeReport> {
        let owners = normalize_owner_set(owners)?;
        if owners != self.owner_set {
            return Err(StoreError::Corrupt(
                "owner-index convergence set differs from store owner set".into(),
            ));
        }
        let (report, indexes) = owner_index::converge(
            &self.dir,
            self.base.as_ref(),
            &owners,
            self.bootstrap_slot,
            self.base_count,
            self.store_id,
        )?;
        *self.owner_indexes.lock().unwrap() = Some(indexes);
        Ok(report)
    }

    pub fn indexed_accounts_by_owner(&self, owner: &Pubkey) -> Result<Vec<(Pubkey, AccountView)>> {
        let owner_id = self
            .owner_ids
            .get(owner)
            .copied()
            .ok_or(StoreError::UnindexedOwner { owner: *owner })?;
        {
            let indexes = self.owner_indexes.lock().unwrap();
            let indexes = indexes.as_ref().ok_or(StoreError::OwnerIndexesNotReady)?;
            if self.base.is_some() && !indexes.contains_key(owner) {
                return Err(StoreError::Corrupt(format!(
                    "converged owner index missing configured owner {owner}"
                )));
            }
        }

        let mut out = Vec::new();
        for shard in 0..base::SHARD_COUNT {
            let nominations = {
                let indexes = self.owner_indexes.lock().unwrap();
                let indexes = indexes.as_ref().ok_or(StoreError::OwnerIndexesNotReady)?;
                indexes
                    .get(owner)
                    .map(|index| index.entries_for_shard(shard as u8))
                    .unwrap_or_default()
            };
            let collected = self
                .delta
                .collect_owner_shard(shard, owner_id, &nominations)?;
            out.extend(collected.delta.into_iter().map(|view| (view.pubkey, view)));
            if let Some(base) = &self.base {
                for entry in collected.surviving_base {
                    let view = base.get_at(&entry)?;
                    out.push((view.pubkey, view));
                }
            }
        }
        Ok(out)
    }

    /// Visit current durable accounts for one configured owner. Order is
    /// unspecified. Returning `false` from `visitor` stops traversal cleanly.
    pub fn visit_indexed_accounts_by_owner(
        &self,
        owner: &Pubkey,
        filters: &[GpaFilter],
        data_slice: Option<GpaDataSlice>,
        max_result_bytes: Option<usize>,
        mut should_continue: impl FnMut() -> bool,
        mut visitor: impl FnMut(GpaAccount) -> bool,
    ) -> Result<GpaVisitResult> {
        validate_gpa_filters(filters)?;
        let owner_id = self
            .owner_ids
            .get(owner)
            .copied()
            .ok_or(StoreError::UnindexedOwner { owner: *owner })?;
        {
            let indexes = self.owner_indexes.lock().unwrap();
            let indexes = indexes.as_ref().ok_or(StoreError::OwnerIndexesNotReady)?;
            if self.base.is_some() && !indexes.contains_key(owner) {
                return Err(StoreError::Corrupt(format!(
                    "converged owner index missing configured owner {owner}"
                )));
            }
        }

        let mut accounts_visited = 0u64;
        let mut completed = true;
        let mut budget = GpaBudget::new(max_result_bytes);
        'shards: for shard in 0..base::SHARD_COUNT {
            // Nominations and delta membership are resolved against one shard
            // lock hold, so a concurrent commit cannot make a key miss or emit
            // from both tiers. Delta bytes are projected into owned values
            // before that lock is released; callbacks never run under it.
            let nominations = {
                let indexes = self.owner_indexes.lock().unwrap();
                let indexes = indexes.as_ref().ok_or(StoreError::OwnerIndexesNotReady)?;
                indexes
                    .get(owner)
                    .map(|index| index.entries_for_shard(shard as u8))
                    .unwrap_or_default()
            };
            let collected = self.delta.collect_gpa_shard(
                shard,
                owner_id,
                &nominations,
                GpaQuery {
                    owner: *owner,
                    filters,
                    data_slice,
                },
                &mut should_continue,
                &mut budget,
            )?;
            if !collected.completed {
                completed = false;
                break;
            }
            for account in collected.delta {
                if !should_continue() {
                    completed = false;
                    break 'shards;
                }
                accounts_visited += 1;
                if !visitor(account) {
                    completed = false;
                    break 'shards;
                }
            }
            if let Some(base) = &self.base {
                for entry in collected.surviving_base {
                    if !should_continue() {
                        completed = false;
                        break 'shards;
                    }
                    if let Some(account) =
                        base.get_at_for_gpa(&entry, *owner, filters, data_slice, &mut budget)?
                    {
                        accounts_visited += 1;
                        if !visitor(account) {
                            completed = false;
                            break 'shards;
                        }
                    }
                }
            }
        }
        Ok(GpaVisitResult {
            accounts_visited,
            completed,
            completed_store_slot: self.completed_store_slot(),
            last_commit_age: self.last_commit_age(),
        })
    }

    pub fn delta_tombstones(&self) -> Vec<Pubkey> {
        self.delta.tombstones()
    }

    /// Record a reconciled bank-hash mismatch before the feed declares its fatal
    /// halt. Persistence is refused; the retained dirty marker forces a fresh
    /// snapshot on the next start.
    pub fn record_bank_hash_mismatch(
        &self,
        slot: Slot,
        computed: [u8; 32],
        cluster: [u8; 32],
    ) -> Result<()> {
        let _persistence = self.persistence_gate.lock().unwrap();
        self.refuse_persist.store(true, Ordering::Release);
        if let Err(dirty_error) = self.ensure_dirty_locked() {
            let state_path = self.dir.join(STATE_FILE);
            let invalidate_result = (|| -> Result<()> {
                let mut state = fs::OpenOptions::new().write(true).open(&state_path)?;
                state.seek(SeekFrom::Start(0))?;
                state.write_all(b"INVALID!")?;
                state.sync_all()?;
                Ok(())
            })();
            if let Err(invalidate_error) = invalidate_result {
                return Err(StoreError::Corrupt(format!(
                    "failed to make late mismatch durable: dirty marker: {dirty_error}; state invalidation: {invalidate_error}"
                )));
            }
        }
        tracing::error!(
            slot,
            ?computed,
            ?cluster,
            "store persistence refused after bank-hash mismatch"
        );
        Ok(())
    }

    /// Make an otherwise clean checkpoint permanently unreusable after any
    /// fatal replay exit, including one that occurred before the first durable
    /// account mutation of this process lifetime.
    pub fn record_fatal_exit(&self) -> Result<()> {
        let _persistence = self.persistence_gate.lock().unwrap();
        self.refuse_persist.store(true, Ordering::Release);
        if let Err(dirty_error) = self.ensure_dirty_locked() {
            // A retained clean checkpoint must still fail closed if the dirty
            // marker itself could not be created (for example, a full disk).
            let state_path = self.dir.join(STATE_FILE);
            let invalidate_result = (|| -> Result<()> {
                let mut state = fs::OpenOptions::new().write(true).open(&state_path)?;
                state.seek(SeekFrom::Start(0))?;
                state.write_all(b"INVALID!")?;
                state.sync_all()?;
                Ok(())
            })();
            if let Err(invalidate_error) = invalidate_result {
                return Err(StoreError::Corrupt(format!(
                    "failed to make fatal exit durable: dirty marker: {dirty_error}; state invalidation: {invalidate_error}"
                )));
            }
        }
        Ok(())
    }

    fn ensure_dirty_before_mutation(&self) -> Result<()> {
        if self.dirty_marked.load(Ordering::Acquire) {
            return Ok(());
        }
        let _persistence = self.persistence_gate.lock().unwrap();
        self.ensure_dirty_locked()
    }

    /// `persistence_gate` must be held when this is called from a path that can
    /// race checkpoint publication or mismatch refusal.
    fn ensure_dirty_locked(&self) -> Result<()> {
        if !self.dirty_marked.load(Ordering::Acquire) {
            ensure_dirty(&self.dir)?;
            self.dirty_marked.store(true, Ordering::Release);
        }
        Ok(())
    }

    pub fn len(&self) -> u64 {
        let n = self.base_count as i64 + self.delta.extra_len();
        n.max(0) as u64
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn base_contains(&self, pubkey: &Pubkey) -> bool {
        self.base.as_ref().is_some_and(|b| b.contains(pubkey))
    }

    pub fn get(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
        self.get_with_location(pubkey).map(|(account, _)| account)
    }

    /// Resolve an account and report the canonical tier used by the read. This
    /// is intended for fatal-path diagnostics where distinguishing a tombstone
    /// from a snapshot omission matters.
    pub fn get_with_location(
        &self,
        pubkey: &Pubkey,
    ) -> Result<(Option<AccountView>, AccountLocation)> {
        match self.delta.get(pubkey)? {
            Lookup::Deleted => Ok((None, AccountLocation::DeltaTombstone)),
            Lookup::Found(view) => Ok((Some(view), AccountLocation::Delta)),
            Lookup::NotInDelta => match &self.base {
                Some(base) => match base.get(pubkey)? {
                    Some(view) => Ok((Some(view), AccountLocation::Base)),
                    None => Ok((None, AccountLocation::Absent)),
                },
                None => Ok((None, AccountLocation::Absent)),
            },
        }
    }

    /// Base-only index location for validating extraction-time captured bytes.
    pub fn base_location(&self, pubkey: &Pubkey) -> Option<(u32, u64)> {
        self.base.as_ref().and_then(|base| base.locate(pubkey))
    }

    /// Read the immutable snapshot version without consulting the delta.
    pub fn base_get(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
        match &self.base {
            Some(base) => base.get(pubkey),
            None => Ok(None),
        }
    }

    /// Enumerate the current delta index without walking the immutable base.
    /// Every live account is returned regardless of owner so owner transitions
    /// can be replayed into derived caches; tombstones remain explicit.
    pub fn delta_accounts(&self) -> Result<DeltaAccountScan> {
        let mut live = Vec::new();
        let mut tombstones = Vec::new();
        for (key, is_live) in self.delta.index_snapshot() {
            let pubkey = Pubkey::new_from_array(key);
            if is_live {
                let Lookup::Found(view) = self.delta.get(&pubkey)? else {
                    return Err(StoreError::Corrupt(format!(
                        "live delta index entry {pubkey} did not resolve live"
                    )));
                };
                live.push((pubkey, view));
            } else {
                tombstones.push(pubkey);
            }
        }
        Ok(DeltaAccountScan { live, tombstones })
    }

    /// Return a metadata-only, bounded view of the current delta index.
    /// Account data is read one record at a time and discarded immediately.
    pub fn bounded_delta_account_index(&self, limit: usize) -> Result<DeltaAccountIndex> {
        let (snapshot, live_count, tombstone_count) = self.delta.bounded_index_snapshot(limit);
        let mut entries = Vec::with_capacity(snapshot.len());
        for (key, is_live) in snapshot {
            let pubkey = Pubkey::new_from_array(key);
            if is_live {
                let Lookup::Found(view) = self.delta.get(&pubkey)? else {
                    return Err(StoreError::Corrupt(format!(
                        "live delta index entry {pubkey} did not resolve live"
                    )));
                };
                entries.push(DeltaAccountIndexEntry::Live {
                    pubkey,
                    modification_slot: view.modification_slot,
                    lamports: view.lamports,
                    owner: view.owner,
                    data_len: view.data.len(),
                });
            } else {
                entries.push(DeltaAccountIndexEntry::Tombstone(pubkey));
            }
        }
        Ok(DeltaAccountIndex {
            live_count,
            tombstone_count,
            entries,
        })
    }

    /// Every account currently resolvable in the store whose owner is one of
    /// `owners`, delta shadowing the base (max-slot wins, tombstones excluded).
    /// A full store walk — used once per epoch by the epoch-boundary reward +
    /// stakes recompute (enumerate stake / vote accounts), never on the hot path.
    pub fn accounts_by_owner(&self, owners: &[Pubkey]) -> Result<Vec<(Pubkey, AccountView)>> {
        let owners_set: std::collections::HashSet<Pubkey> = owners.iter().copied().collect();
        let mut out: Vec<(Pubkey, AccountView)> = Vec::new();
        // Delta first: it holds the newest version of every post-snapshot write.
        // Track ALL delta keys (live + tomb) so the base walk skips anything the
        // delta shadows — even if a delta write changed the account's owner.
        let mut seen: std::collections::HashSet<[u8; 32]> = std::collections::HashSet::new();
        for (key, is_live) in self.delta.index_snapshot() {
            seen.insert(key);
            if is_live
                && let Lookup::Found(view) = self.delta.get(&Pubkey::new_from_array(key))?
                && owners_set.contains(&view.owner)
            {
                out.push((view.pubkey, view));
            }
        }
        if let Some(base) = &self.base {
            base.scan_owned(&seen, &owners_set, &mut out)?;
        }
        Ok(out)
    }

    /// Fold `init` over every immutable base-index winner WITHOUT consulting
    /// the delta: this is the exact merged snapshot account image the
    /// bootstrap pipeline landed (one record per pubkey; zero-lamport winners
    /// were dropped at build). Shards fold on rayon from `init.clone()` and
    /// the partials are merged with `combine` — for order-independent
    /// accumulators (e.g. LtHash, sums) the result cannot depend on shard
    /// order. `init` MUST be a `combine`-identity: every shard partial is
    /// seeded from it, so a non-identity value would be counted once per
    /// shard plus once more. A store with no base yields `init` unchanged.
    /// Used once per bootstrap by snapshot account-image verification; not a
    /// hot path.
    pub fn fold_base_winners<T>(
        &self,
        init: T,
        step: impl Fn(&mut T, BaseRecord<'_>) + Sync,
        combine: impl Fn(&mut T, T) + Sync,
    ) -> Result<T>
    where
        T: Send + Sync + Clone,
    {
        match &self.base {
            Some(base) => base.fold_winners(init, step, combine),
            None => Ok(init),
        }
    }

    /// Apply one canonical slot. Any write failure leaves the process dirty and
    /// is fatal; dirty stores are never reopened, so no rollback machinery is
    /// needed inside the store.
    pub fn commit_slot(
        &self,
        bank_slot: Slot,
        writes: &[AccountWrite<'_>],
        deletes: &[Pubkey],
        checkpoint: Option<&Checkpoint>,
    ) -> Result<()> {
        if self.lifecycle.load(Ordering::Acquire) != 0 {
            return Err(StoreError::StoreClosed {
                dir: self.dir.clone(),
            });
        }
        if checkpoint.is_some_and(|checkpoint| checkpoint.running_state.is_empty()) {
            return Err(StoreError::InvalidCheckpoint {
                reason: "running_state is empty",
            });
        }
        self.ensure_dirty_before_mutation()?;
        for pubkey in deletes {
            self.apply_delete(pubkey);
        }
        let mut encoded = Vec::new();
        for write in writes {
            if write.lamports == 0 {
                self.apply_delete(&write.pubkey);
                continue;
            }
            encode::write_record(
                &mut encoded,
                bank_slot,
                write.lamports,
                write.rent_epoch,
                write.owner.as_array(),
                write.executable,
                write.data,
            );
            let owner_lookup = Instant::now();
            let owner_id = self.owner_ids.get(&write.owner).copied().unwrap_or(0);
            self.owner_index_update_ns.fetch_add(
                owner_lookup.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                Ordering::Relaxed,
            );
            let prev = self
                .delta
                .put(write.pubkey.as_array(), &encoded, owner_id)?;
            let present_before = match prev {
                Some(live) => live,
                None => self.base_contains(&write.pubkey),
            };
            if !present_before {
                self.delta.add_extra_len(1);
            }
        }

        *self.last_commit.lock().unwrap() = Instant::now();
        self.bank_slot.store(bank_slot, Ordering::Release);
        if let Some(cp) = checkpoint {
            *self.checkpoint.lock().unwrap() = Some(StoredCheckpoint::from(cp));
            self.lifecycle.store(1, Ordering::Release);
        }
        Ok(())
    }

    fn apply_delete(&self, pubkey: &Pubkey) {
        let base_contains = self.base_contains(pubkey);
        let previous = self.delta.delete(pubkey.as_array(), base_contains);
        let present_before = previous.unwrap_or(base_contains);
        if present_before {
            self.delta.add_extra_len(-1);
        }
    }

    /// Bounded-delta storage stats for the metrics cadence. The bounded
    /// slab/free-list reuses freed slots in place, so there is no `maybe_shrink`
    /// repack pass — capacity plateaus toward the live working set.
    pub fn delta_stats(&self) -> DeltaTierStats {
        let s: DeltaStats = self.delta.stats();
        DeltaTierStats {
            segments: s.segments,
            alive_bytes: s.alive_bytes,
            capacity_bytes: s.capacity_bytes,
            occupied_slot_bytes: s.occupied_slot_bytes,
            allocations: s.allocations,
            reused: s.reused,
            disk_available_bytes: self.delta.disk_available_bytes(),
        }
    }

    pub fn checkpoint_slot(&self) -> Option<Slot> {
        if self.checkpoint.lock().unwrap().is_some() {
            Some(self.bank_slot())
        } else {
            None
        }
    }

    pub fn lt_hash_blob(&self) -> Option<Vec<u8>> {
        self.checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.lt_hash.clone())
    }

    pub fn bank_hashes_blob(&self) -> Option<Vec<u8>> {
        self.checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.bank_hashes.clone())
    }

    pub fn recent_blockhashes_blob(&self) -> Option<Vec<u8>> {
        self.checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.recent_blockhashes.clone())
    }

    /// The epoch-boundary running-state blob (running `capitalization` +
    /// `block_height`). `None` when no checkpoint is present. Mandatory in every
    /// checkpoint under schema v10 (older checkpoints are rejected at open by
    /// the version bump); an empty blob on a present checkpoint is a corruption
    /// signal the caller must refuse, never a "reseed from manifest" hint.
    pub fn running_state_blob(&self) -> Option<Vec<u8>> {
        self.checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.running_state.clone())
    }

    /// The named extension blob `name` from the current checkpoint (see
    /// [`Checkpoint::sections`]). `None` when no checkpoint is present or the
    /// section was never written.
    pub fn checkpoint_section(&self, name: &str) -> Option<Vec<u8>> {
        self.checkpoint.lock().unwrap().as_ref().and_then(|c| {
            c.sections
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, b)| b.clone())
        })
    }

    pub fn persist_on_shutdown(&self) -> Result<()> {
        self.persist_state()
    }

    fn persist_state(&self) -> Result<()> {
        let _persistence = self.persistence_gate.lock().unwrap();
        if self.refuse_persist.load(Ordering::Acquire) {
            return Err(StoreError::PersistenceRefused {
                dir: self.dir.clone(),
            });
        }
        match self.lifecycle.load(Ordering::Acquire) {
            0 => {
                return Err(StoreError::NoShutdownCheckpoint {
                    dir: self.dir.clone(),
                });
            }
            1 => {}
            _ => {
                return Err(StoreError::StoreClosed {
                    dir: self.dir.clone(),
                });
            }
        }
        self.delta.flush_segments()?;
        let bank_slot = self.bank_slot();
        let checkpoint = self.checkpoint.lock().unwrap();
        let state = StoredStateRef {
            bank_slot,
            owner_set: &self.owner_set,
            checkpoint: checkpoint.as_ref(),
            delta: self.delta.snapshot_ref(),
        };
        let tmp = self.dir.join(STATE_TMP_FILE);
        let file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&[0u8; STATE_HEADER_LEN])?;
        let mut hashing = HashingWriter::new(writer);
        bincode_options().serialize_into(&mut hashing, &state)?;
        let (mut writer, payload_len, checksum) = hashing.finish();
        drop(state);
        drop(checkpoint);
        writer.flush()?;
        writer.seek(SeekFrom::Start(0))?;
        writer.write_all(&state_header(bank_slot, payload_len, checksum))?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        fs::rename(&tmp, self.dir.join(STATE_FILE))?;
        // Without the directory fsync the rename can be lost by a crash shortly
        // after a "clean" shutdown, resurrecting the previous state.bin.
        File::open(&self.dir)?.sync_all()?;
        ensure_resume_marker(&self.dir)?;
        self.lifecycle.store(2, Ordering::Release);
        clear_dirty(&self.dir)?;
        self.dirty_marked.store(false, Ordering::Release);
        Ok(())
    }
}

fn validate_gpa_filters(filters: &[GpaFilter]) -> Result<()> {
    if filters.len() > 4 {
        return Err(StoreError::GpaFilterLimit {
            count: filters.len(),
        });
    }
    for filter in filters {
        if let GpaFilter::Memcmp { offset, bytes } = filter {
            if bytes.len() > 128 {
                return Err(StoreError::MalformedGpaFilter {
                    reason: "memcmp byte length exceeds 128",
                });
            }
            let len = u64::try_from(bytes.len()).map_err(|_| StoreError::MalformedGpaFilter {
                reason: "memcmp byte length exceeds u64",
            })?;
            offset
                .checked_add(len)
                .ok_or(StoreError::MalformedGpaFilter {
                    reason: "memcmp offset plus byte length overflows u64",
                })?;
        }
    }
    Ok(())
}

pub(crate) struct GpaAccountFields<'a> {
    pub pubkey: Pubkey,
    pub modification_slot: Slot,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
    pub source: GpaAccountSource,
}

#[derive(Clone, Copy)]
pub(crate) struct GpaQuery<'a> {
    pub owner: Pubkey,
    pub filters: &'a [GpaFilter],
    pub data_slice: Option<GpaDataSlice>,
}

pub(crate) struct GpaBudget {
    limit: Option<usize>,
    used: usize,
}

impl GpaBudget {
    fn new(limit: Option<usize>) -> Self {
        Self { limit, used: 0 }
    }

    pub fn charge(&mut self, projected_data_len: usize) -> Result<()> {
        let added = std::mem::size_of::<GpaAccount>().saturating_add(projected_data_len);
        self.used = self.used.saturating_add(added);
        if self.limit.is_some_and(|limit| self.used > limit) {
            return Err(StoreError::GpaResultLimit {
                limit: self.limit.unwrap(),
            });
        }
        Ok(())
    }
}

pub(crate) fn project_gpa_account(
    fields: GpaAccountFields<'_>,
    filters: &[GpaFilter],
    data_slice: Option<GpaDataSlice>,
    budget: &mut GpaBudget,
) -> Result<Option<GpaAccount>> {
    if fields.lamports == 0 {
        return Ok(None);
    }
    if filters.iter().any(
        |filter| matches!(filter, GpaFilter::DataSize(size) if *size != fields.data.len() as u64),
    ) {
        return Ok(None);
    }
    for filter in filters {
        if let GpaFilter::Memcmp { offset, bytes } = filter {
            let Ok(start) = usize::try_from(*offset) else {
                return Ok(None);
            };
            let Some(end) = start.checked_add(bytes.len()) else {
                return Ok(None);
            };
            if fields.data.get(start..end) != Some(bytes.as_slice()) {
                return Ok(None);
            }
        }
    }
    let projected = match data_slice {
        None => fields.data,
        Some(slice) => {
            let Ok(start) = usize::try_from(slice.offset) else {
                budget.charge(0)?;
                return Ok(Some(GpaAccount {
                    pubkey: fields.pubkey,
                    modification_slot: fields.modification_slot,
                    lamports: fields.lamports,
                    rent_epoch: fields.rent_epoch,
                    owner: fields.owner,
                    executable: fields.executable,
                    space: fields.data.len() as u64,
                    data: Vec::new(),
                    source: fields.source,
                }));
            };
            if start >= fields.data.len() {
                &[]
            } else {
                let length = usize::try_from(slice.length).unwrap_or(usize::MAX);
                let end = start.saturating_add(length).min(fields.data.len());
                &fields.data[start..end]
            }
        }
    };
    budget.charge(projected.len())?;
    Ok(Some(GpaAccount {
        pubkey: fields.pubkey,
        modification_slot: fields.modification_slot,
        lamports: fields.lamports,
        rent_epoch: fields.rent_epoch,
        owner: fields.owner,
        executable: fields.executable,
        space: fields.data.len() as u64,
        data: projected.to_vec(),
        source: fields.source,
    }))
}

fn normalize_owner_set(owners: &[Pubkey]) -> Result<Vec<Pubkey>> {
    let mut owners = owners.to_vec();
    owners.sort_unstable();
    owners.dedup();
    if owners.len() > u16::MAX as usize {
        return Err(StoreError::TooManyOwners {
            count: owners.len(),
        });
    }
    Ok(owners)
}

fn owner_id_map(owners: &[Pubkey]) -> HashMap<Pubkey, u16> {
    owners
        .iter()
        .enumerate()
        .map(|(index, owner)| {
            (
                *owner,
                u16::try_from(index + 1).expect("normalized owner set fits u16 ids"),
            )
        })
        .collect()
}

fn serialize_pubkeys<S>(owners: &[Pubkey], serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    owners
        .iter()
        .map(Pubkey::to_bytes)
        .collect::<Vec<_>>()
        .serialize(serializer)
}

fn deserialize_pubkeys<'de, D>(deserializer: D) -> std::result::Result<Vec<Pubkey>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Vec::<[u8; 32]>::deserialize(deserializer)
        .map(|owners| owners.into_iter().map(Pubkey::new_from_array).collect())
}

fn bootstrap_bank_slot(dir: &Path) -> Result<Slot> {
    match fs::read(meta_dir(dir).join("bank_slot")) {
        Ok(bytes) => parse_u64_le(&bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e.into()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DirtyState {
    Clean,
    Unclean,
}

fn inspect_dirty(dir: &Path) -> Result<DirtyState> {
    let path = delta_dir(dir).join(DIRTY_FILE);
    match fs::read(path) {
        Ok(_) => Ok(DirtyState::Unclean),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(DirtyState::Clean),
        Err(e) => Err(e.into()),
    }
}

/// Durably mark this writable lifetime dirty.
fn ensure_dirty(dir: &Path) -> Result<()> {
    let delta = delta_dir(dir);
    let path = delta.join(DIRTY_FILE);
    if !path.exists() {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        file.write_all(b"dirty\n")?;
        file.sync_all()?;
        File::open(delta)?.sync_all()?;
    }
    Ok(())
}

fn clear_dirty(dir: &Path) -> Result<()> {
    let delta = delta_dir(dir);
    match fs::remove_file(delta.join(DIRTY_FILE)) {
        Ok(()) => File::open(delta)?.sync_all()?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn ensure_resume_marker(dir: &Path) -> Result<()> {
    let meta = meta_dir(dir);
    let path = meta.join(RESUME_MARKER_FILE);
    match fs::metadata(&path) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)?;
    file.write_all(&SCHEMA_VERSION.to_le_bytes())?;
    file.sync_all()?;
    File::open(meta)?.sync_all()?;
    Ok(())
}

/// Take the exclusive advisory flock on `meta/lock`, held for the store's
/// lifetime. Non-blocking: a second opener fails loud with [`StoreError::Locked`]
/// instead of silently sharing (or waiting on) a store another process owns.
fn acquire_exclusive_lock(dir: &Path) -> Result<File> {
    let path = meta_dir(dir).join(LOCK_FILE);
    let file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)?;
    match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(file),
        Err(rustix::io::Errno::WOULDBLOCK) => Err(StoreError::Locked {
            dir: dir.to_path_buf(),
        }),
        Err(e) => Err(std::io::Error::from(e).into()),
    }
}

fn bincode_options() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding()
}

fn state_header(bank_slot: Slot, payload_len: u64, checksum: [u8; 32]) -> [u8; STATE_HEADER_LEN] {
    let mut header = [0u8; STATE_HEADER_LEN];
    header[0..8].copy_from_slice(&STATE_MAGIC);
    header[8..12].copy_from_slice(&SCHEMA_VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&bank_slot.to_le_bytes());
    header[20..28].copy_from_slice(&payload_len.to_le_bytes());
    header[28..60].copy_from_slice(&checksum);
    header
}

/// Validate the fixed header and payload checksum before decoding state.
fn read_validated_state(path: &Path) -> Result<StoredState> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len < STATE_HEADER_LEN as u64 {
        return Err(StoreError::Corrupt(format!(
            "state.bin truncated header: {file_len} < {STATE_HEADER_LEN}"
        )));
    }
    let mut header = [0u8; STATE_HEADER_LEN];
    file.read_exact(&mut header)?;
    if header[0..8] != STATE_MAGIC {
        return Err(StoreError::Corrupt("state.bin magic mismatch".into()));
    }
    let schema_version = u32::from_le_bytes(header[8..12].try_into().unwrap());
    if schema_version != SCHEMA_VERSION {
        return Err(StoreError::SchemaMismatch {
            found: schema_version,
            expected: SCHEMA_VERSION,
        });
    }
    let bank_slot = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let payload_len = u64::from_le_bytes(header[20..28].try_into().unwrap());
    let checksum: [u8; 32] = header[28..60].try_into().unwrap();
    let expected_len = (STATE_HEADER_LEN as u64)
        .checked_add(payload_len)
        .ok_or_else(|| StoreError::Corrupt("state.bin payload length overflow".into()))?;
    if file_len != expected_len {
        return Err(StoreError::Corrupt(format!(
            "state.bin length {file_len} disagrees with declared length {expected_len}"
        )));
    }

    let payload = (&mut file).take(payload_len);
    let mut hashing = HashingReader::new(payload);
    let state: StoredState = bincode_options()
        .with_limit(payload_len)
        .reject_trailing_bytes()
        .deserialize_from(&mut hashing)?;
    let (payload, computed_checksum) = hashing.finish();
    if payload.limit() != 0 {
        return Err(StoreError::Corrupt(format!(
            "state.bin payload has {} undecoded bytes",
            payload.limit()
        )));
    }
    if computed_checksum != checksum {
        return Err(StoreError::Corrupt(
            "state.bin payload checksum mismatch".into(),
        ));
    }
    if state.bank_slot != bank_slot {
        return Err(StoreError::Corrupt(format!(
            "state.bin envelope bank_slot {} disagrees with payload {}",
            bank_slot, state.bank_slot
        )));
    }
    Ok(state)
}

fn parse_u32_le(bytes: &[u8]) -> Result<u32> {
    let arr: [u8; 4] = bytes.try_into().map_err(|_| StoreError::Malformed {
        context: "meta version",
        reason: format!("expected 4 bytes, got {}", bytes.len()),
    })?;
    Ok(u32::from_le_bytes(arr))
}

fn parse_u64_le(bytes: &[u8]) -> Result<u64> {
    let arr: [u8; 8] = bytes.try_into().map_err(|_| StoreError::Malformed {
        context: "meta bank_slot",
        reason: format!("expected 8 bytes, got {}", bytes.len()),
    })?;
    Ok(u64::from_le_bytes(arr))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn persist(store: &AccountsStore) {
        if store.lifecycle.load(Ordering::Acquire) == 0 {
            store
                .commit_slot(store.bank_slot(), &[], &[], Some(&checkpoint()))
                .unwrap();
        }
        store.persist_on_shutdown().unwrap();
    }

    fn checkpoint() -> Checkpoint {
        Checkpoint {
            lt_hash: vec![0; 8],
            bank_hashes: vec![],
            recent_blockhashes: vec![],
            running_state: vec![0; 16],
            sections: vec![],
        }
    }

    fn gpa(
        store: &AccountsStore,
        owner: &Pubkey,
        filters: &[GpaFilter],
        data_slice: Option<GpaDataSlice>,
    ) -> Result<(Vec<GpaAccount>, GpaVisitResult)> {
        let mut accounts = Vec::new();
        let result = store.visit_indexed_accounts_by_owner(
            owner,
            filters,
            data_slice,
            None,
            || true,
            |account| {
                accounts.push(account);
                true
            },
        )?;
        Ok((accounts, result))
    }

    #[test]
    fn open_creates_empty_store() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[test]
    fn schema_mismatch_errors() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        persist(&store);
        drop(store);
        fs::write(meta_dir(dir.path()).join("version"), 99u32.to_le_bytes()).unwrap();
        match AccountsStore::open(dir.path(), &[]) {
            Err(StoreError::FreshSnapshotRequired { .. }) => {}
            Err(other) => panic!("expected fresh-snapshot refusal, got {other:?}"),
            Ok(_) => panic!("old schema must not open"),
        }
    }

    /// Old stores are derived artifacts and always request a fresh snapshot.
    #[test]
    fn older_schema_store_fails_open() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        persist(&store);
        drop(store);
        for old in [6u32, 7u32, 8u32, 9u32, 10u32] {
            fs::write(meta_dir(dir.path()).join("version"), old.to_le_bytes()).unwrap();
            match AccountsStore::open(dir.path(), &[]) {
                Err(StoreError::FreshSnapshotRequired { .. }) => {}
                Err(other) => panic!("expected fresh-snapshot refusal, got {other:?}"),
                Ok(_) => panic!("old schema must not open"),
            }
        }
    }

    #[test]
    fn owner_set_round_trips_and_remaps_delta_ids() {
        let dir = tempdir().unwrap();
        let owner_a = Pubkey::new_from_array([2u8; 32]);
        let owner_b = Pubkey::new_from_array([1u8; 32]);
        let pubkey = Pubkey::new_from_array([7u8; 32]);
        let store = AccountsStore::open(dir.path(), &[owner_a, owner_a]).unwrap();
        assert_eq!(store.owner_set(), &[owner_a]);
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey,
                    lamports: 1,
                    rent_epoch: 0,
                    owner: owner_a,
                    executable: false,
                    data: b"owner-a",
                }],
                &[],
                Some(&checkpoint()),
            )
            .unwrap();
        persist(&store);
        drop(store);

        let reopened = AccountsStore::open(dir.path(), &[owner_a, owner_b]).unwrap();
        assert_eq!(reopened.owner_set(), &[owner_b, owner_a]);
        let collected = reopened
            .delta
            .collect_owner_shard(pubkey.as_array()[0] as usize, 2, &[])
            .unwrap();
        assert_eq!(collected.delta.len(), 1);
        assert_eq!(collected.delta[0].pubkey, pubkey);
    }

    #[test]
    fn freshness_watermarks_advance_on_successful_commit() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        std::thread::sleep(Duration::from_millis(2));
        let age_before = store.last_commit_age();
        store.commit_slot(42, &[], &[], None).unwrap();

        assert_eq!(store.completed_store_slot(), 42);
        assert!(store.last_commit_age() < age_before);
        let _recorded_lookup_time = store.take_owner_index_update_ns();
        assert_eq!(store.take_owner_index_update_ns(), 0);
    }

    #[test]
    fn owner_set_limit_is_checked_after_deduplication() {
        let repeated = vec![Pubkey::new_from_array([9u8; 32]); u16::MAX as usize + 1];
        assert_eq!(normalize_owner_set(&repeated).unwrap().len(), 1);

        let unique: Vec<_> = (0..=u16::MAX as u32)
            .map(|value| {
                let mut bytes = [0u8; 32];
                bytes[..4].copy_from_slice(&value.to_le_bytes());
                Pubkey::new_from_array(bytes)
            })
            .collect();
        assert!(matches!(
            normalize_owner_set(&unique),
            Err(StoreError::TooManyOwners { count }) if count == u16::MAX as usize + 1
        ));
    }

    #[test]
    fn indexed_owner_matches_point_lookup_oracle_under_churn() {
        let dir = tempdir().unwrap();
        let owner_p = Pubkey::new_from_array([1u8; 32]);
        let owner_q = Pubkey::new_from_array([2u8; 32]);
        let unindexed = Pubkey::new_from_array([3u8; 32]);
        let store = AccountsStore::open(dir.path(), &[owner_p, owner_q]).unwrap();
        store.converge_owner_indexes(&[owner_p, owner_q]).unwrap();
        let keys: Vec<_> = (0..64u8)
            .map(|value| {
                let mut bytes = [0u8; 32];
                bytes[0] = value;
                bytes[31] = value.wrapping_mul(17);
                Pubkey::new_from_array(bytes)
            })
            .collect();
        let owners = [owner_p, owner_q, unindexed];
        let mut state = 0x1234_5678u64;
        for slot in 1..=512u64 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let key = keys[(state as usize) % keys.len()];
            if state.is_multiple_of(5) {
                store.commit_slot(slot, &[], &[key], None).unwrap();
            } else {
                let owner = owners[((state >> 8) as usize) % owners.len()];
                let data = state.to_le_bytes();
                store
                    .commit_slot(
                        slot,
                        &[AccountWrite {
                            pubkey: key,
                            lamports: state | 1,
                            rent_epoch: state >> 32,
                            owner,
                            executable: state & 1 != 0,
                            data: &data,
                        }],
                        &[],
                        None,
                    )
                    .unwrap();
            }
        }

        let mut expected = Vec::new();
        for key in &keys {
            if store
                .get(key)
                .unwrap()
                .is_some_and(|view| view.owner == owner_p && view.lamports > 0)
            {
                expected.push(*key);
            }
        }
        expected.sort_unstable();
        let mut actual: Vec<_> = store
            .indexed_accounts_by_owner(&owner_p)
            .unwrap()
            .into_iter()
            .map(|(pubkey, _)| pubkey)
            .collect();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        assert!(matches!(
            store.indexed_accounts_by_owner(&unindexed),
            Err(StoreError::UnindexedOwner { .. })
        ));
    }

    #[test]
    fn gpa_filters_slices_and_admission() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_from_array([1u8; 32]);
        let unindexed = Pubkey::new_from_array([2u8; 32]);
        let store = AccountsStore::open(dir.path(), &[owner]).unwrap();
        assert!(matches!(
            gpa(&store, &unindexed, &[], None),
            Err(StoreError::UnindexedOwner { .. })
        ));
        assert!(matches!(
            gpa(&store, &owner, &[], None),
            Err(StoreError::OwnerIndexesNotReady)
        ));
        store.converge_owner_indexes(&[owner]).unwrap();

        let first = Pubkey::new_from_array([3u8; 32]);
        let second = Pubkey::new_from_array([4u8; 32]);
        store
            .commit_slot(
                9,
                &[
                    AccountWrite {
                        pubkey: first,
                        lamports: 10,
                        rent_epoch: 7,
                        owner,
                        executable: true,
                        data: b"abcdef",
                    },
                    AccountWrite {
                        pubkey: second,
                        lamports: 20,
                        rent_epoch: 8,
                        owner,
                        executable: false,
                        data: b"abcxyz",
                    },
                ],
                &[],
                None,
            )
            .unwrap();

        let filters = [
            GpaFilter::DataSize(6),
            GpaFilter::Memcmp {
                offset: 3,
                bytes: b"def".to_vec(),
            },
        ];
        let (accounts, result) = gpa(
            &store,
            &owner,
            &filters,
            Some(GpaDataSlice {
                offset: 4,
                length: 99,
            }),
        )
        .unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].pubkey, first);
        assert_eq!(accounts[0].data, b"ef");
        assert_eq!(accounts[0].space, 6);
        assert_eq!(accounts[0].source, GpaAccountSource::Delta);
        assert_eq!(result.accounts_visited, 1);
        assert!(result.completed);
        assert_eq!(result.completed_store_slot, 9);

        let (at_end, _) = gpa(
            &store,
            &owner,
            &[GpaFilter::Memcmp {
                offset: 0,
                bytes: b"abcdef".to_vec(),
            }],
            Some(GpaDataSlice {
                offset: 6,
                length: 1,
            }),
        )
        .unwrap();
        assert_eq!(at_end[0].data, b"");
        assert_eq!(at_end[0].space, 6);
        let (past_end, _) = gpa(
            &store,
            &owner,
            &[],
            Some(GpaDataSlice {
                offset: u64::MAX,
                length: u64::MAX,
            }),
        )
        .unwrap();
        assert!(past_end.iter().all(|account| account.data.is_empty()));

        let five = vec![GpaFilter::DataSize(6); 5];
        assert!(matches!(
            gpa(&store, &owner, &five, None),
            Err(StoreError::GpaFilterLimit { count: 5 })
        ));
        assert!(matches!(
            gpa(
                &store,
                &owner,
                &[GpaFilter::Memcmp {
                    offset: u64::MAX,
                    bytes: vec![1],
                }],
                None,
            ),
            Err(StoreError::MalformedGpaFilter { .. })
        ));
        assert!(matches!(
            store.visit_indexed_accounts_by_owner(&owner, &[], None, Some(1), || true, |_| true,),
            Err(StoreError::GpaResultLimit { limit: 1 })
        ));
        assert!(matches!(
            gpa(
                &store,
                &owner,
                &[GpaFilter::Memcmp {
                    offset: 0,
                    bytes: vec![1; 129],
                }],
                None,
            ),
            Err(StoreError::MalformedGpaFilter { .. })
        ));
    }

    #[test]
    fn gpa_owner_transitions_tombstones_and_early_stop() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_from_array([1u8; 32]);
        let other = Pubkey::new_from_array([2u8; 32]);
        let store = AccountsStore::open(dir.path(), &[owner, other]).unwrap();
        store.converge_owner_indexes(&[owner, other]).unwrap();
        let moved_away = Pubkey::new_from_array([3u8; 32]);
        let moved_in = Pubkey::new_from_array([4u8; 32]);
        let deleted = Pubkey::new_from_array([5u8; 32]);
        store
            .commit_slot(
                1,
                &[
                    AccountWrite {
                        pubkey: moved_away,
                        lamports: 1,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"away-old",
                    },
                    AccountWrite {
                        pubkey: moved_in,
                        lamports: 1,
                        rent_epoch: 0,
                        owner: other,
                        executable: false,
                        data: b"in-old",
                    },
                    AccountWrite {
                        pubkey: deleted,
                        lamports: 1,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"deleted",
                    },
                ],
                &[],
                None,
            )
            .unwrap();
        store
            .commit_slot(
                2,
                &[
                    AccountWrite {
                        pubkey: moved_away,
                        lamports: 1,
                        rent_epoch: 0,
                        owner: other,
                        executable: false,
                        data: b"away-new",
                    },
                    AccountWrite {
                        pubkey: moved_in,
                        lamports: 1,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"in-new",
                    },
                ],
                &[deleted],
                None,
            )
            .unwrap();
        // A zero-lamport write follows the same tombstone path and remains absent.
        store
            .commit_slot(
                3,
                &[AccountWrite {
                    pubkey: deleted,
                    lamports: 0,
                    rent_epoch: 0,
                    owner,
                    executable: false,
                    data: b"ignored",
                }],
                &[],
                None,
            )
            .unwrap();

        let (accounts, _) = gpa(&store, &owner, &[], None).unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].pubkey, moved_in);
        let stopped = store
            .visit_indexed_accounts_by_owner(&owner, &[], None, None, || true, |_| false)
            .unwrap();
        assert_eq!(stopped.accounts_visited, 1);
        assert!(!stopped.completed);
    }

    #[test]
    fn gpa_delta_projection_survives_concurrent_overwrite() {
        use std::sync::{Arc, mpsc};

        let dir = tempdir().unwrap();
        let owner = Pubkey::new_from_array([1u8; 32]);
        let key = Pubkey::new_from_array([7u8; 32]);
        let store = Arc::new(AccountsStore::open(dir.path(), &[owner]).unwrap());
        store.converge_owner_indexes(&[owner]).unwrap();
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey: key,
                    lamports: 1,
                    rent_epoch: 0,
                    owner,
                    executable: false,
                    data: b"old-projected-bytes",
                }],
                &[],
                None,
            )
            .unwrap();

        let (entered_tx, entered_rx) = mpsc::sync_channel(0);
        let (written_tx, written_rx) = mpsc::sync_channel(0);
        let writer_store = Arc::clone(&store);
        let writer = std::thread::spawn(move || {
            entered_rx.recv().unwrap();
            writer_store
                .commit_slot(
                    2,
                    &[AccountWrite {
                        pubkey: key,
                        lamports: 2,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"new-bytes-reusing-slot",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            written_tx.send(()).unwrap();
        });
        let result = store
            .visit_indexed_accounts_by_owner(
                &owner,
                &[],
                Some(GpaDataSlice {
                    offset: 4,
                    length: 9,
                }),
                None,
                || true,
                |account| {
                    entered_tx.send(()).unwrap();
                    written_rx.recv().unwrap();
                    assert_eq!(account.data, b"projected");
                    true
                },
            )
            .unwrap();
        writer.join().unwrap();
        assert_eq!(result.accounts_visited, 1);
        assert_eq!(
            store.get(&key).unwrap().unwrap().data,
            b"new-bytes-reusing-slot"
        );
    }

    #[test]
    fn get_missing_returns_none() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert!(store.get(&Pubkey::new_unique()).unwrap().is_none());
    }

    #[test]
    fn commit_slot_writes_and_deletes() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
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
        assert!(view_b.executable);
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
        assert_eq!(view.owner, owner_b);
        assert_eq!(view.data, b"gamma");
    }

    #[test]
    fn bounded_delta_account_index_counts_without_retaining_account_data() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        let owner = Pubkey::new_unique();
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        store
            .commit_slot(
                7,
                &[
                    AccountWrite {
                        pubkey: first,
                        lamports: 10,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"first-data",
                    },
                    AccountWrite {
                        pubkey: second,
                        lamports: 20,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"second-data",
                    },
                ],
                &[],
                None,
            )
            .unwrap();

        let index = store.bounded_delta_account_index(1).unwrap();
        assert_eq!(index.live_count, 2);
        assert_eq!(index.tombstone_count, 0);
        assert_eq!(index.entries.len(), 1);
        let DeltaAccountIndexEntry::Live {
            modification_slot,
            data_len,
            ..
        } = &index.entries[0]
        else {
            panic!("expected live delta summary");
        };
        assert_eq!(*modification_slot, 7);
        assert!([b"first-data".len(), b"second-data".len()].contains(data_len));
    }

    #[test]
    fn accounts_by_owner_overlays_delta_and_skips_tombstones() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        let stake_owner = Pubkey::new_unique();
        let vote_owner = Pubkey::new_unique();
        let other_owner = Pubkey::new_unique();

        let s1 = Pubkey::new_unique();
        let s2 = Pubkey::new_unique();
        let v1 = Pubkey::new_unique();
        let x1 = Pubkey::new_unique();
        let w = |pk, lamports, owner: &Pubkey| AccountWrite {
            pubkey: pk,
            lamports,
            rent_epoch: 0,
            owner: *owner,
            executable: false,
            data: b"d",
        };
        store
            .commit_slot(
                1,
                &[
                    w(s1, 10, &stake_owner),
                    w(s2, 20, &stake_owner),
                    w(v1, 30, &vote_owner),
                    w(x1, 40, &other_owner),
                ],
                &[],
                None,
            )
            .unwrap();
        // Delete one stake account (tombstone) — must be excluded.
        store.commit_slot(2, &[], &[s2], None).unwrap();

        let mut got = store.accounts_by_owner(&[stake_owner, vote_owner]).unwrap();
        got.sort_by_key(|(pk, _)| *pk);
        let mut want = [(s1, 10u64), (v1, 30u64)];
        want.sort_by_key(|(pk, _)| *pk);
        assert_eq!(got.len(), 2, "tombstoned + other-owner excluded");
        for ((gk, gv), (wk, wl)) in got.iter().zip(want.iter()) {
            assert_eq!(gk, wk);
            assert_eq!(gv.lamports, *wl);
        }
    }

    #[test]
    fn zero_lamport_write_deletes() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        let pk = Pubkey::new_unique();
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey: pk,
                    lamports: 50,
                    rent_epoch: 0,
                    owner: Pubkey::new_unique(),
                    executable: false,
                    data: b"x",
                }],
                &[],
                None,
            )
            .unwrap();
        assert!(store.get(&pk).unwrap().is_some());
        assert_eq!(store.len(), 1);

        store
            .commit_slot(
                2,
                &[AccountWrite {
                    pubkey: pk,
                    lamports: 0,
                    rent_epoch: 0,
                    owner: Pubkey::new_unique(),
                    executable: false,
                    data: b"",
                }],
                &[],
                None,
            )
            .unwrap();
        assert!(store.get(&pk).unwrap().is_none());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn checkpoint_persists_and_survives_reopen() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let pk = Pubkey::new_unique();
        let checkpoint = Checkpoint {
            lt_hash: vec![7u8; 2048],
            bank_hashes: b"chain-blob".to_vec(),
            recent_blockhashes: b"window-blob".to_vec(),
            running_state: b"running-blob".to_vec(),
            sections: vec![("oracle".to_string(), b"oracle-blob".to_vec())],
        };
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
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
            persist(&store);
        }

        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert_eq!(store.bank_slot(), 42);
        assert_eq!(store.checkpoint_slot(), Some(42));
        assert_eq!(store.lt_hash_blob().unwrap(), checkpoint.lt_hash);
        assert_eq!(store.bank_hashes_blob().unwrap(), checkpoint.bank_hashes);
        assert_eq!(
            store.recent_blockhashes_blob().unwrap(),
            checkpoint.recent_blockhashes
        );
        assert_eq!(
            store.running_state_blob().unwrap(),
            checkpoint.running_state
        );
        assert_eq!(store.checkpoint_section("oracle").unwrap(), b"oracle-blob");
        let view = store.get(&pk).unwrap().expect("survives reopen");
        assert_eq!(view.modification_slot, 42);
        assert_eq!(view.lamports, 100);
        assert_eq!(view.data, b"data");
    }

    /// Encode one agave-format append-vec record into `buf`; return its offset.
    fn push_av_record(
        buf: &mut Vec<u8>,
        pubkey: &[u8; 32],
        lamports: u64,
        rent_epoch: u64,
        owner: &[u8; 32],
        executable: bool,
        data: &[u8],
    ) -> u64 {
        let start = buf.len();
        // StoredMeta: write_version, data_len, pubkey.
        buf.extend_from_slice(&0u64.to_le_bytes());
        buf.extend_from_slice(&(data.len() as u64).to_le_bytes());
        buf.extend_from_slice(pubkey);
        // AccountMeta: lamports, rent_epoch, owner, executable, 7B pad.
        buf.extend_from_slice(&lamports.to_le_bytes());
        buf.extend_from_slice(&rent_epoch.to_le_bytes());
        buf.extend_from_slice(owner);
        buf.push(executable as u8);
        buf.extend_from_slice(&[0u8; 7]);
        // Legacy AccountHash (ignored).
        buf.extend_from_slice(&[0u8; 32]);
        buf.extend_from_slice(data);
        let unaligned = buf.len() - start;
        let pad = ((unaligned + 7) & !7) - unaligned;
        buf.extend_from_slice(&vec![0u8; pad]);
        start as u64
    }

    #[test]
    fn base_round_trip_through_landed_appendvec() {
        let dir = tempdir().unwrap();
        let owner = [9u8; 32];

        // Synthesize 1500 accounts in one append-vec; record each offset.
        let mut av = Vec::new();
        let mut planned: Vec<([u8; 32], u64, u64)> = Vec::new(); // pubkey, lamports, offset
        for i in 0..1500u32 {
            let mut pk = [0u8; 32];
            pk[..4].copy_from_slice(&i.to_le_bytes());
            pk[31] = (i % 11) as u8;
            let data: Vec<u8> = (0..(i % 23) as usize).map(|j| j as u8).collect();
            let off = push_av_record(
                &mut av,
                &pk,
                i as u64 + 1,
                i as u64,
                &owner,
                i % 9 == 0,
                &data,
            );
            planned.push((pk, i as u64 + 1, off));
        }

        let accounts = accounts_dir(dir.path()).unwrap();
        let av_name = "100.0".to_string();
        fs::write(accounts.join(&av_name), &av).unwrap();

        // Build per-shard sorted index (av_index 0 -> the one landed file).
        let mut by_shard: std::collections::BTreeMap<u8, Vec<IndexEntry>> = Default::default();
        for (pk, _lam, off) in &planned {
            by_shard.entry(pk[0]).or_default().push(IndexEntry {
                pubkey: *pk,
                av_index: 0,
                _pad: 0,
                offset: *off,
            });
        }
        for (shard, mut entries) in by_shard {
            entries.sort_by_key(|entry| entry.pubkey);
            write_base_shard_index(dir.path(), shard, &entries).unwrap();
        }
        write_base_registry(dir.path(), &[av_name]).unwrap();
        write_bootstrap_meta(dir.path(), 100).unwrap();

        let owner = Pubkey::new_from_array(owner);
        let empty_owner = Pubkey::new_from_array([8u8; 32]);
        let owners = [owner, empty_owner];
        let store = AccountsStore::open(dir.path(), &owners).unwrap();
        let report = store.converge_owner_indexes(&owners).unwrap();
        assert_eq!(report.owners.len(), 2);
        let populated = report
            .owners
            .iter()
            .find(|report| report.owner == owner)
            .unwrap();
        assert_eq!(
            populated.disposition,
            owner_index::OwnerIndexDisposition::Built
        );
        assert_eq!(populated.entries, 1500);
        assert_eq!(
            report
                .owners
                .iter()
                .find(|report| report.owner == empty_owner)
                .unwrap()
                .entries,
            0
        );
        assert_eq!(store.indexed_accounts_by_owner(&owner).unwrap().len(), 1500);
        let (base_accounts, _) = gpa(
            &store,
            &owner,
            &[GpaFilter::DataSize(0)],
            Some(GpaDataSlice {
                offset: 0,
                length: 0,
            }),
        )
        .unwrap();
        assert_eq!(base_accounts.len(), 66);
        assert!(
            base_accounts
                .iter()
                .all(|account| account.source == GpaAccountSource::Base && account.data.is_empty())
        );
        assert!(
            store
                .indexed_accounts_by_owner(&empty_owner)
                .unwrap()
                .is_empty()
        );

        let owner_dir = dir.path().join("owner_index");
        fs::write(owner_dir.join("stray.idx"), b"stray").unwrap();
        fs::write(owner_dir.join("abandoned.idx.tmp"), b"tmp").unwrap();
        let populated_path = fs::read_dir(&owner_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.extension().is_some_and(|ext| ext == "idx")
                    && fs::metadata(path).unwrap().len() > 132
            })
            .unwrap();
        let mut corrupt = fs::read(&populated_path).unwrap();
        corrupt[132] ^= 1;
        fs::write(&populated_path, corrupt).unwrap();
        let healed = store.converge_owner_indexes(&owners).unwrap();
        assert_eq!(healed.pruned, 2);
        assert_eq!(
            healed
                .owners
                .iter()
                .find(|report| report.owner == owner)
                .unwrap()
                .disposition,
            owner_index::OwnerIndexDisposition::Built
        );
        let kept = store.converge_owner_indexes(&owners).unwrap();
        assert!(
            kept.owners
                .iter()
                .all(|report| report.disposition == owner_index::OwnerIndexDisposition::Kept)
        );
        assert_eq!(store.bank_slot(), 100);
        assert_eq!(store.len(), 1500);
        for (pk, lam, _off) in &planned {
            let view = store
                .get(&Pubkey::new_from_array(*pk))
                .unwrap()
                .expect("base account present");
            assert_eq!(view.modification_slot, 100);
            assert_eq!(view.lamports, *lam);
            assert_eq!(view.owner, owner);
        }
        // A delta write shadows the base; a delete tombstones it.
        let (pk0, _, _) = planned[0];
        let pk0 = Pubkey::new_from_array(pk0);
        store
            .commit_slot(
                101,
                &[AccountWrite {
                    pubkey: pk0,
                    lamports: 777,
                    rent_epoch: 0,
                    owner,
                    executable: false,
                    data: b"shadow",
                }],
                &[],
                None,
            )
            .unwrap();
        let view = store.get(&pk0).unwrap().unwrap();
        assert_eq!(view.modification_slot, 101);
        assert_eq!(view.lamports, 777);
        assert_eq!(store.len(), 1500); // overwrote a base account, no net change
        assert_eq!(store.indexed_accounts_by_owner(&owner).unwrap().len(), 1500);
        let (shadowed, _) = gpa(&store, &owner, &[], None).unwrap();
        assert_eq!(shadowed.len(), 1500);
        assert_eq!(
            shadowed
                .iter()
                .filter(|account| account.pubkey == pk0)
                .count(),
            1
        );
        let replacement = shadowed
            .iter()
            .find(|account| account.pubkey == pk0)
            .unwrap();
        assert_eq!(replacement.source, GpaAccountSource::Delta);
        assert_eq!(replacement.data, b"shadow");

        store.commit_slot(102, &[], &[pk0], None).unwrap();
        assert!(store.get(&pk0).unwrap().is_none());
        assert_eq!(store.delta.index_snapshot(), vec![(pk0.to_bytes(), false)]);
        assert_eq!(store.len(), 1499);
        assert_eq!(store.indexed_accounts_by_owner(&owner).unwrap().len(), 1499);
        let (after_delete, _) = gpa(&store, &owner, &[], None).unwrap();
        assert_eq!(after_delete.len(), 1499);
        assert!(after_delete.iter().all(|account| account.pubkey != pk0));
        persist(&store);
        drop(store);
        let store = AccountsStore::open(dir.path(), &owners).unwrap();
        store.converge_owner_indexes(&owners).unwrap();
        assert!(store.get(&pk0).unwrap().is_none());
        assert_eq!(store.len(), 1499);
    }

    /// Mini hand-built base (two landed append-vecs, records across shards):
    /// the fold must visit every index winner exactly once, zero-copy, with
    /// the full record view. The index is pre-dedup'd by the bootstrap merge,
    /// so a pubkey that also exists in a second append-vec is visited only at
    /// its indexed (winning) location. An empty store must yield `init`
    /// unchanged.
    #[test]
    fn fold_base_winners_visits_every_indexed_winner_once() {
        let dir = tempdir().unwrap();
        let owner = [3u8; 32];
        let pk = |byte: u8| {
            let mut key = [0u8; 32];
            key[0] = byte; // distinct shards
            key[31] = byte;
            key
        };
        // Older append-vec "10.0": holds pk(1)'s stale version too — the
        // index must only point at the newer "11.0" record.
        let mut older = Vec::new();
        push_av_record(&mut older, &pk(1), 111, 1, &owner, false, b"stale");
        let mut newer = Vec::new();
        let winner_offset = push_av_record(&mut newer, &pk(1), 222, 2, &owner, true, b"winner");
        let other_offset = push_av_record(&mut newer, &pk(2), 33, 3, &owner, false, b"other");
        let accounts = accounts_dir(dir.path()).unwrap();
        fs::write(accounts.join("10.0"), &older).unwrap();
        fs::write(accounts.join("11.0"), &newer).unwrap();

        let entries = [
            IndexEntry {
                pubkey: pk(1),
                av_index: 1,
                _pad: 0,
                offset: winner_offset,
            },
            IndexEntry {
                pubkey: pk(2),
                av_index: 1,
                _pad: 0,
                offset: other_offset,
            },
        ];
        let shard = pk(2)[0];
        write_base_shard_index(dir.path(), shard, &entries[1..]).unwrap();
        write_base_shard_index(dir.path(), pk(1)[0], &entries[..1]).unwrap();
        write_base_registry(dir.path(), &["10.0".to_string(), "11.0".to_string()]).unwrap();
        write_bootstrap_meta(dir.path(), 11).unwrap();

        let store = AccountsStore::open(dir.path()).unwrap();
        let mut seen = store
            .fold_base_winners(
                Vec::new(),
                |acc: &mut Vec<(Pubkey, u64, bool, Vec<u8>)>, rec| {
                    acc.push((rec.pubkey, rec.lamports, rec.executable, rec.data.to_vec()));
                },
                |acc, mut partial| acc.append(&mut partial),
            )
            .unwrap();
        assert_eq!(seen.len(), 2);
        seen.sort_by_key(|(key, _, _, _)| *key);
        assert_eq!(
            seen,
            vec![
                (Pubkey::new_from_array(pk(1)), 222, true, b"winner".to_vec()),
                (Pubkey::new_from_array(pk(2)), 33, false, b"other".to_vec()),
            ]
        );

        // No base at all: the accumulator passes through untouched.
        let empty = tempdir().unwrap();
        let empty_store = AccountsStore::open(empty.path()).unwrap();
        assert_eq!(
            empty_store
                .fold_base_winners(
                    7u32,
                    |_, _| unreachable!("no base winners"),
                    |acc, partial| *acc += partial
                )
                .unwrap(),
            7
        );
    }

    #[test]
    fn delta_modification_slot_survives_frontier_advance_and_reopen() {
        let dir = tempdir().unwrap();
        let key = Pubkey::new_unique();
        let owner = Pubkey::new_unique();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store
                .commit_slot(
                    10,
                    &[AccountWrite {
                        pubkey: key,
                        lamports: 1,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"slot-ten",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.commit_slot(20, &[], &[], None).unwrap();
            assert_eq!(store.get(&key).unwrap().unwrap().modification_slot, 10);
            persist(&store);
        }
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert_eq!(store.bank_slot(), 20);
        assert_eq!(store.get(&key).unwrap().unwrap().modification_slot, 10);
    }

    #[test]
    fn deleting_delta_only_account_removes_index_key() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        let key = Pubkey::new_unique();
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey: key,
                    lamports: 1,
                    rent_epoch: 0,
                    owner: Pubkey::new_unique(),
                    executable: false,
                    data: b"temporary",
                }],
                &[],
                None,
            )
            .unwrap();
        store.commit_slot(2, &[], &[key], None).unwrap();
        assert!(store.delta.index_snapshot().is_empty());
        assert_eq!(store.len(), 0);
        persist(&store);
        drop(store);

        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert!(store.delta.index_snapshot().is_empty());
        assert_eq!(store.len(), 0);
        drop(store);
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert!(store.delta.index_snapshot().is_empty());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn many_writes_round_trip_after_reopen() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let mut keys = Vec::new();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            for i in 0..2000u64 {
                let pk = Pubkey::new_unique();
                keys.push((pk, i));
                let data = vec![(i % 251) as u8; (i % 37) as usize];
                store
                    .commit_slot(
                        i + 1,
                        &[AccountWrite {
                            pubkey: pk,
                            lamports: i + 1,
                            rent_epoch: i,
                            owner,
                            executable: i % 5 == 0,
                            data: &data,
                        }],
                        &[],
                        None,
                    )
                    .unwrap();
            }
            assert_eq!(store.len(), 2000);
            store
                .commit_slot(2000, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }

        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert_eq!(store.len(), 2000);
        for (pk, i) in &keys {
            let view = store.get(pk).unwrap().expect("present after reopen");
            assert_eq!(view.lamports, i + 1);
            assert_eq!(view.rent_epoch, *i);
            assert_eq!(view.data.len(), (i % 37) as usize);
        }
    }

    #[test]
    fn state_envelope_rejects_payload_corruption() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store.commit_slot(1, &[], &[], None).unwrap();
            persist(&store);
        }

        let path = dir.path().join(STATE_FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[STATE_HEADER_LEN] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
        assert!(
            !delta_dir(dir.path()).join(DIRTY_FILE).exists(),
            "a failed clean-state validation must not reclassify the next open as unclean"
        );
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn missing_clean_checkpoint_state_requires_fresh_snapshot() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        fs::remove_file(dir.path().join(STATE_FILE)).unwrap();
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn state_header_rejects_truncation_and_trailing_bytes() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store.commit_slot(1, &[], &[], None).unwrap();
            persist(&store);
        }
        let path = dir.path().join(STATE_FILE);
        let valid = fs::read(&path).unwrap();

        fs::write(&path, &valid[..STATE_HEADER_LEN - 1]).unwrap();
        assert!(read_validated_state(&path).is_err());

        let mut trailing = valid.clone();
        trailing.push(0);
        fs::write(&path, trailing).unwrap();
        assert!(read_validated_state(&path).is_err());
    }

    #[test]
    fn clean_shutdown_clears_dirty_marker() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
        store.commit_slot(1, &[], &[], None).unwrap();
        assert!(delta_dir(dir.path()).join(DIRTY_FILE).exists());
        persist(&store);
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
    }

    #[test]
    fn read_only_clean_reopen_remains_reusable() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            assert_eq!(store.bank_slot(), 10);
            assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
        }
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        assert_eq!(store.bank_slot(), 10);
    }

    #[test]
    fn fatal_before_first_mutation_invalidates_clean_resume() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
            store.record_fatal_exit().unwrap();
        }
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn shutdown_without_new_checkpoint_stays_dirty() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        store.commit_slot(1, &[], &[], None).unwrap();
        assert!(matches!(
            store.persist_on_shutdown(),
            Err(StoreError::NoShutdownCheckpoint { .. })
        ));
        drop(store);
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn crash_after_clean_resume_requires_fresh_snapshot() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store.commit_slot(11, &[], &[], None).unwrap();
            // Drop with dirty present: model a crash outside the clean path.
        }
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn mismatch_refuses_shutdown_checkpoint() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        store
            .commit_slot(10, &[], &[], Some(&checkpoint()))
            .unwrap();
        store
            .record_bank_hash_mismatch(10, [1; 32], [2; 32])
            .unwrap();
        assert!(matches!(
            store.persist_on_shutdown(),
            Err(StoreError::PersistenceRefused { .. })
        ));
    }

    #[test]
    fn checkpoint_closes_store_and_late_mismatch_redirties_it() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        store
            .commit_slot(10, &[], &[], Some(&checkpoint()))
            .unwrap();
        store.persist_on_shutdown().unwrap();
        assert!(matches!(
            store.commit_slot(11, &[], &[], None),
            Err(StoreError::StoreClosed { .. })
        ));
        store
            .record_bank_hash_mismatch(10, [1; 32], [2; 32])
            .unwrap();
        drop(store);
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn empty_running_state_cannot_close_store() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path(), &[]).unwrap();
        let mut invalid = checkpoint();
        invalid.running_state.clear();
        assert!(matches!(
            store.commit_slot(10, &[], &[], Some(&invalid)),
            Err(StoreError::InvalidCheckpoint { .. })
        ));
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
    }

    #[test]
    fn mismatch_before_first_mutation_requires_fresh_snapshot() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path(), &[]).unwrap();
            assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
            store
                .record_bank_hash_mismatch(10, [1; 32], [2; 32])
                .unwrap();
        }
        assert!(matches!(
            AccountsStore::open(dir.path(), &[]),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn mismatch_racing_shutdown_publication_never_leaves_reusable_state() {
        use std::sync::{Arc, Barrier};

        for _ in 0..16 {
            let dir = tempdir().unwrap();
            let store = Arc::new(AccountsStore::open(dir.path(), &[]).unwrap());
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();

            let start = Arc::new(Barrier::new(3));
            let persist_store = store.clone();
            let persist_start = start.clone();
            let persist = std::thread::spawn(move || {
                persist_start.wait();
                persist_store.persist_on_shutdown()
            });
            let mismatch_store = store.clone();
            let mismatch_start = start.clone();
            let mismatch = std::thread::spawn(move || {
                mismatch_start.wait();
                mismatch_store.record_bank_hash_mismatch(10, [1; 32], [2; 32])
            });
            start.wait();
            let _ = persist.join().unwrap();
            mismatch.join().unwrap().unwrap();
            drop(store);

            assert!(matches!(
                AccountsStore::open(dir.path(), &[]),
                Err(StoreError::FreshSnapshotRequired { .. })
            ));
        }
    }

    #[test]
    fn exclusive_lock_refuses_second_opener() {
        let dir = tempdir().unwrap();
        let first = AccountsStore::open(dir.path(), &[]).unwrap();
        match AccountsStore::open(dir.path(), &[]) {
            Err(StoreError::Locked { dir: locked }) => assert_eq!(locked, dir.path()),
            Err(other) => panic!("expected Locked, got {other:?}"),
            Ok(_) => panic!("second opener must not share the store"),
        }
        persist(&first);
        drop(first);
        AccountsStore::open(dir.path(), &[]).unwrap();
    }
}
