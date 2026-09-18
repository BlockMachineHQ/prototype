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

use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use bincode::Options;
use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::base::{self, Base, BaseRecord, IndexEntry};
use crate::delta::{Delta, DeltaSnapshot, DeltaSnapshotRef, DeltaStats, Lookup};
use crate::encode;
use crate::error::{Result, StoreError};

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
pub(crate) const SCHEMA_VERSION: u32 = 10;

const STATE_FILE: &str = "state.bin";
const STATE_TMP_FILE: &str = "state.bin.tmp";
const STATE_MAGIC: [u8; 8] = *b"BMSTAT10";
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
    /// not know. Status-cache persistence is already implemented. Current
    /// restart requirements are owned by [STATUS.md](../../../STATUS.md);
    /// section codecs and required-section validation are owned by replay's
    /// checkpoint consumers.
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
    checkpoint: Option<StoredCheckpoint>,
    delta: DeltaSnapshot,
}

#[derive(Serialize)]
struct StoredStateRef<'a> {
    bank_slot: u64,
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

pub struct AccountsStore {
    dir: PathBuf,
    base: Option<Base>,
    base_count: u64,
    delta: Delta,
    bank_slot: AtomicU64,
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
    write_trace: Option<Mutex<Option<crate::write_trace::WriteTrace>>>,
}

impl AccountsStore {
    /// Open (or create) a store rooted at `dir`. Returns an empty store
    /// (`bank_slot() == 0`) for a directory that was never bootstrapped.
    /// Fails with [`StoreError::Locked`] if another process holds the store.
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        fs::create_dir_all(meta_dir(dir))?;
        fs::create_dir_all(delta_dir(dir))?;

        // Exclusive lock FIRST — everything after this may mutate the store.
        let lock = acquire_exclusive_lock(dir)?;
        Self::open_locked(dir, lock, false, false)
    }

    /// Open exclusively owned snapshot acquisition output, never a prior runtime.
    /// Classification is under the SAME lock honored by ordinary open, before
    /// checkpoint inspection/restore, delta creation or base-sidecar loading.
    /// Unlike ordinary open, this path never repairs a sidecar. The caller must
    /// verify source provenance and visit_verified_base_winners before use.
    pub fn open_pristine_snapshot(dir: &Path) -> Result<Self> {
        Self::open_pristine_snapshot_before_lock(dir, || {})
    }

    /// Open an existing clean checkpoint without creating a runtime tree or
    /// repairing snapshot indices. Classification uses the retained store lock.
    pub fn open_clean_checkpoint(dir: &Path) -> Result<Self> {
        let lock = acquire_exclusive_lock(dir)?;
        if !dir.join(STATE_FILE).is_file()
            || !meta_dir(dir).join(RESUME_MARKER_FILE).is_file()
            || !meta_dir(dir).join("version").is_file()
            || !delta_dir(dir).is_dir()
        {
            return Err(StoreError::FreshSnapshotRequired {
                dir: dir.to_path_buf(),
                reason: "required clean checkpoint artifacts are missing",
            });
        }
        Self::open_locked(dir, lock, false, true)
    }

    fn open_pristine_snapshot_before_lock(dir: &Path, before_lock: impl FnOnce()) -> Result<Self> {
        // Acquisition must have already supplied this directory. Do not create
        // a missing acquisition tree and thereby disguise interrupted work.
        let prior_lock = meta_dir(dir).join("lock").try_exists()?;
        before_lock();
        let lock = acquire_exclusive_lock(dir)?;
        if prior_lock {
            return Err(StoreError::Corrupt(
                "prior snapshot runtime lock refused".into(),
            ));
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir()
                || !["accounts", "base", "meta"].contains(&entry.file_name().to_str().unwrap_or(""))
            {
                return Err(StoreError::Corrupt(
                    "non-pristine snapshot runtime artifact".into(),
                ));
            }
        }
        for entry in fs::read_dir(meta_dir(dir))? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || !["version", "bank_slot", "lock"]
                    .contains(&entry.file_name().to_str().unwrap_or(""))
            {
                return Err(StoreError::Corrupt("non-pristine snapshot metadata".into()));
            }
        }
        if !base::base_dir(dir).join("av_registry").is_file()
            || !meta_dir(dir).join("version").is_file()
            || !meta_dir(dir).join("bank_slot").is_file()
        {
            return Err(StoreError::Corrupt("incomplete pristine snapshot".into()));
        }
        fs::create_dir(delta_dir(dir))?;
        // Once marking succeeds, later base-parsing failure is durably dirty.
        // An I/O failure/crash before marking may leave only an empty delta;
        // pristine reattachment refuses it, but ordinary open need not do so.
        ensure_dirty(dir)?;
        Self::open_locked(dir, lock, true, true)
    }

    fn open_locked(dir: &Path, lock: File, pristine: bool, strict_base: bool) -> Result<Self> {
        let prior_dirty = inspect_dirty(dir)?;
        if !pristine && prior_dirty == DirtyState::Unclean {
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

        // Configuration failures are not corrupt-snapshot/rebuild diagnoses.
        let index_budget = prefetch_budget("BM_INDEX_PREFETCH_BYTES")?;
        let account_budget = prefetch_budget("BM_BASE_PREFETCH_BYTES")?;
        let mut base = (if strict_base {
            Base::load_pristine(dir, account_budget != 0)
        } else {
            Base::load(dir, account_budget != 0)
        })
        .map_err(|error| {
            tracing::error!(%error, "snapshot base is not reusable");
            StoreError::FreshSnapshotRequired {
                dir: dir.to_path_buf(),
                reason: "snapshot base is incomplete or corrupt",
            }
        })?;
        if let Some(base) = &mut base {
            base.configure_index_io(dir, index_budget)?;
            base.configure_account_io(account_budget)?;
        }
        let base_count = base.as_ref().map_or(0, Base::count);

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
        let (bank_slot, checkpoint, delta) = if pristine {
            // Never enter the prior-state decoder on this path.
            (
                bootstrap_bank_slot(dir)?,
                None,
                Delta::create(&delta_dir(dir))?,
            )
        } else if state_exists {
            let state = read_validated_state(&state_path).map_err(|error| {
                tracing::error!(%error, "stored shutdown checkpoint is not reusable");
                StoreError::FreshSnapshotRequired {
                    dir: dir.to_path_buf(),
                    reason: "shutdown checkpoint is incompatible or corrupt",
                }
            })?;
            let delta = Delta::restore(&delta_dir(dir), state.delta).map_err(|error| {
                tracing::error!(%error, "stored delta is not reusable");
                StoreError::FreshSnapshotRequired {
                    dir: dir.to_path_buf(),
                    reason: "shutdown checkpoint delta is incomplete or corrupt",
                }
            })?;
            (state.bank_slot, state.checkpoint, delta)
        } else {
            let bank_slot = bootstrap_bank_slot(dir)?;
            let delta = Delta::create(&delta_dir(dir))?;
            (bank_slot, None, delta)
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            base,
            base_count,
            delta,
            bank_slot: AtomicU64::new(bank_slot),
            refuse_persist: AtomicBool::new(false),
            dirty_marked: AtomicBool::new(pristine),
            lifecycle: AtomicU8::new(0),
            persistence_gate: Mutex::new(()),
            checkpoint: Mutex::new(checkpoint),
            _lock: lock,
            write_trace: crate::write_trace::WriteTrace::from_env()?
                .map(|trace| Mutex::new(Some(trace))),
        })
    }

    pub fn bank_slot(&self) -> Slot {
        self.bank_slot.load(Ordering::Relaxed)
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

    /// Begin a writable runtime before any native in-memory account mutation.
    /// Unlike a fatal-exit marker, this permits a later controlled checkpoint.
    /// The existing store lock remains held throughout admission and use.
    pub fn begin_runtime_session(&self) -> Result<()> {
        let persistence = self.persistence_gate.lock().unwrap();
        if self.lifecycle.load(Ordering::Acquire) != 0 {
            return Err(StoreError::StoreClosed {
                dir: self.dir.clone(),
            });
        }
        if self.refuse_persist.load(Ordering::Acquire) {
            return Err(StoreError::PersistenceRefused {
                dir: self.dir.clone(),
            });
        }
        let result = self.ensure_dirty_locked();
        drop(persistence);
        if result.is_err() {
            // Use the existing fallback to invalidate an old checkpoint when
            // creating the dirty marker itself failed. Never admit a runtime.
            self.record_fatal_exit()?;
        }
        result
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

    pub fn index_prefetch_enabled(&self) -> bool {
        self.base.as_ref().is_some_and(Base::index_prefetch_enabled)
    }

    pub fn account_prefetch_enabled(&self) -> bool {
        self.base
            .as_ref()
            .is_some_and(Base::account_prefetch_enabled)
    }

    /// Metadata-only shadow check; callers coordinating cache publication retain
    /// their hot-view guard so queued/new writes cannot disappear between checks.
    pub fn has_delta_entry(&self, key: &Pubkey) -> bool {
        self.delta.contains_index_entry(key)
    }

    pub fn prefetch_base_accounts<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a Pubkey>,
        consume: impl FnMut(AccountView),
    ) -> Result<()> {
        if let Some(base) = &self.base {
            base.prefetch_accounts(
                keys.into_iter().filter(|key| !self.has_delta_entry(key)),
                consume,
            )?;
        }
        Ok(())
    }

    /// Read-only preparation of immutable base-index locations. Delta presence
    /// (including tombstones) skips unnecessary base work; no values are cached.
    pub fn prefetch_read_indices<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a Pubkey>,
    ) -> Result<()> {
        if let Some(base) = &self.base {
            base.prefetch_indices(
                keys.into_iter()
                    .filter(|key| !self.delta.contains_index_entry(key)),
            )?;
        }
        Ok(())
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
    /// were dropped at build). Append-vecs fold on rayon from `init.clone()` and
    /// the partials are merged with `combine` — for order-independent
    /// accumulators (e.g. LtHash, sums) the result cannot depend on file
    /// order. `init` MUST be a `combine`-identity: every nonempty file partial is
    /// seeded from it, so a non-identity value would be counted once per
    /// nonempty append-vec plus once more. Winners within each file are visited
    /// in ascending offset order. A store with no base yields `init` unchanged.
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

    /// Validate shard membership, strict ordering/uniqueness, every jump sample,
    /// and index-to-record key binding, then visit borrowed winners with their
    /// registry-derived modification slots. No per-winner/per-file scratch
    /// allocations. Provenance validation is the caller's separate obligation.
    pub fn visit_verified_base_winners(
        &self,
        visit: impl FnMut(BaseRecord<'_>, Slot) -> Result<()>,
    ) -> Result<()> {
        self.base
            .as_ref()
            .ok_or_else(|| StoreError::Corrupt("missing snapshot base".into()))?
            .visit_verified_winners(visit)
    }

    /// Visit every mapped registry identity, including files without winners.
    /// These identities are untrusted until compared with acquisition provenance.
    pub fn visit_base_file_identities(
        &self,
        visit: impl FnMut(usize, Slot, u64) -> Result<()>,
    ) -> Result<()> {
        self.base
            .as_ref()
            .ok_or_else(|| StoreError::Corrupt("missing snapshot base".into()))?
            .visit_file_identities(visit)
    }

    /// Bind every source file and live winner locator to a sorted native archive
    /// inventory. Call after visit_verified_base_winners validates lookup shape.
    /// Scratch scales with file count, never account count; caller budgets files.
    /// Account-image hashing remains required to detect omitted live winners.
    pub fn verify_base_inventory(
        &self,
        inventory: &[crate::BaseFile],
        max_account_data: usize,
    ) -> Result<()> {
        self.base
            .as_ref()
            .ok_or_else(|| StoreError::Corrupt("missing snapshot base".into()))?
            .verify_inventory(inventory, max_account_data)
    }

    /// O(files) admission subset of [`Self::verify_base_inventory`]: registry
    /// and native inventory agree on count, order and file identity. No
    /// per-record access, so it is safe for bootstrap admission at mainnet
    /// scale.
    pub fn verify_base_files(&self, inventory: &[crate::BaseFile]) -> Result<()> {
        self.base
            .as_ref()
            .ok_or_else(|| StoreError::Corrupt("missing snapshot base".into()))?
            .verify_inventory_files(inventory)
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
        if let Some(base) = &self.base
            && base.index_prefetch_enabled()
        {
            base.prefetch_required_indices(
                deletes.iter().chain(
                    writes
                        .iter()
                        .filter(|write| {
                            write.lamports == 0 || !self.delta.contains_index_entry(&write.pubkey)
                        })
                        .map(|write| &write.pubkey),
                ),
            )?;
        }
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
            let prev = self.delta.put(write.pubkey.as_array(), &encoded)?;
            let present_before = match prev {
                Some(live) => live,
                None => self.base_contains(&write.pubkey),
            };
            if !present_before {
                self.delta.add_extra_len(1);
            }
        }

        self.bank_slot.store(bank_slot, Ordering::Relaxed);
        if let Some(cp) = checkpoint {
            *self.checkpoint.lock().unwrap() = Some(StoredCheckpoint::from(cp));
            self.lifecycle.store(1, Ordering::Release);
        }
        if let Some(trace) = &self.write_trace {
            let mut trace = trace.lock().unwrap();
            if let Some(active) = trace.as_mut() {
                let result = if checkpoint.is_some() {
                    active.finish().map(|()| true)
                } else {
                    active.record(bank_slot, writes, deletes)
                };
                match result {
                    Ok(false) => {}
                    Ok(true) => {
                        *trace = None;
                    }
                    Err(error) => {
                        tracing::warn!(%error, "rooted write capture failed; discard incomplete trace");
                        *trace = None;
                    }
                }
            }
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

fn prefetch_budget(name: &str) -> Result<usize> {
    match std::env::var(name) {
        Ok(value) => value.parse::<usize>().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("{name} must be an integer"),
            )
            .into()
        }),
        Err(std::env::VarError::NotPresent) => Ok(0),
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{name} is not valid text"),
        )
        .into()),
    }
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
///
/// A short WOULDBLOCK retry window absorbs a transient false conflict: flock
/// lives on the open file description, so between another thread's
/// `posix_spawn`/fork and the child's `exec`, the child's duplicated descriptor
/// keeps an already-dropped store's flock alive. The duplicate is CLOEXEC and
/// vanishes at exec; a real second owner holds the lock indefinitely and still
/// fails loud after the deadline.
fn acquire_exclusive_lock(dir: &Path) -> Result<File> {
    const RETRY_DEADLINE: Duration = Duration::from_millis(500);
    const RETRY_SLEEP: Duration = Duration::from_millis(2);
    let path = meta_dir(dir).join(LOCK_FILE);
    let file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)?;
    let deadline = std::time::Instant::now() + RETRY_DEADLINE;
    loop {
        match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => return Ok(file),
            Err(rustix::io::Errno::WOULDBLOCK) => {
                if std::time::Instant::now() >= deadline {
                    return Err(StoreError::Locked {
                        dir: dir.to_path_buf(),
                    });
                }
                std::thread::sleep(RETRY_SLEEP);
            }
            Err(e) => return Err(std::io::Error::from(e).into()),
        }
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
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    // Bincode decodes fixed arrays a byte at a time. Keep the streamed length
    // and checksum contract while avoiding a read syscall for every key byte.
    let mut file = BufReader::with_capacity(64 * 1024, file);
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

    fn pristine_fixture(path: &Path, count: u32) -> Vec<IndexEntry> {
        let mut bytes = Vec::new();
        let entries: Vec<_> = (0..count)
            .map(|n| {
                let mut key = [0; 32];
                key[0] = 7;
                key[1..5].copy_from_slice(&n.to_be_bytes());
                let offset = push_av_record(&mut bytes, &key, 1, 0, &[9; 32], false, &[]);
                IndexEntry {
                    pubkey: key,
                    av_index: 0,
                    _pad: 0,
                    offset,
                }
            })
            .collect();
        fs::write(accounts_dir(path).unwrap().join("3.0"), bytes).unwrap();
        for shard in 0..=255 {
            write_base_shard_index(path, shard, if shard == 7 { &entries } else { &[] }).unwrap();
        }
        write_base_registry(path, &["3.0".into()]).unwrap();
        write_bootstrap_meta(path, 3).unwrap();
        entries
    }

    #[test]
    fn pristine_scanner_rejects_key_binding_shard_order_and_duplicates() {
        for case in 0..5 {
            let dir = tempdir().unwrap();
            let mut entries = pristine_fixture(dir.path(), 4);
            let mut shard = 7;
            match case {
                0 => entries[1].pubkey[31] = 1, // still sorted, same location
                1 => {
                    shard = 8;
                    write_base_shard_index(dir.path(), 7, &[]).unwrap();
                }
                2 => entries.swap(1, 2),
                3 => entries[2] = entries[1],
                4 => entries[1].offset = entries[2].offset,
                _ => unreachable!(),
            }
            write_base_shard_index(dir.path(), shard, &entries).unwrap();
            let store = AccountsStore::open_pristine_snapshot(dir.path()).unwrap();
            assert!(
                store.visit_verified_base_winners(|_, _| Ok(())).is_err(),
                "case {case}"
            );
            if case == 0 || case == 4 {
                assert!(matches!(
                    store.get(&Pubkey::new_from_array(entries[1].pubkey)),
                    Err(StoreError::Corrupt(_))
                ));
            }
            assert!(!dir.path().join(STATE_FILE).exists());
        }
    }

    #[test]
    fn pristine_scanner_rejects_in_bounds_checksummed_middle_jump_without_repair() {
        let dir = tempdir().unwrap();
        pristine_fixture(dir.path(), 4097);
        let path = dir.path().join("base/shard_007.jump");
        // Internal store serialization, not a protocol wire fixture. Preserve
        // shape, bounds, first/last samples and checksum; change a middle sample.
        let (_, bytes): ([u8; 32], Vec<u8>) =
            bincode::deserialize(&fs::read(&path).unwrap()).unwrap();
        let mut payload: (u32, u32, u64, Vec<[u8; 8]>) = bincode::deserialize(&bytes).unwrap();
        payload.3[1] = payload.3[2];
        let bytes = bincode::serialize(&payload).unwrap();
        let tampered = bincode::serialize(&(*blake3::hash(&bytes).as_bytes(), bytes)).unwrap();
        fs::write(&path, &tampered).unwrap();
        let store = AccountsStore::open_pristine_snapshot(dir.path()).unwrap();
        let error = store
            .visit_verified_base_winners(|_, _| Ok(()))
            .unwrap_err();
        assert!(error.to_string().contains("jump sample mismatch"));
        assert_eq!(fs::read(path).unwrap(), tampered);
    }

    #[test]
    fn pristine_open_classifies_after_lock_against_controlled_runtime_race() {
        let dir = tempdir().unwrap();
        pristine_fixture(dir.path(), 4);
        let result = AccountsStore::open_pristine_snapshot_before_lock(dir.path(), || {
            // Deterministically occupy the old allowlist-to-open gap. A real
            // ordinary opener commits a clean runtime before pristine locks.
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let ordinary = AccountsStore::open(dir.path()).unwrap();
                        ordinary
                            .commit_slot(9, &[], &[], Some(&checkpoint()))
                            .unwrap();
                        ordinary.persist_on_shutdown().unwrap();
                    })
                    .join()
                    .unwrap();
            });
        });
        assert!(
            matches!(result, Err(StoreError::Corrupt(message)) if message.contains("non-pristine"))
        );
        // Refusal did not import, dirty, remove or rewrite the prior runtime.
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
        let ordinary = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(ordinary.bank_slot(), 9);
        assert_eq!(ordinary.checkpoint_slot(), Some(9));
    }

    #[test]
    fn pristine_open_keeps_lock_and_never_repairs_missing_sidecars() {
        let dir = tempdir().unwrap();
        pristine_fixture(dir.path(), 4);
        let missing = dir.path().join("base/shard_007.jump");
        fs::remove_file(&missing).unwrap();
        assert!(AccountsStore::open_pristine_snapshot(dir.path()).is_err());
        assert!(!missing.exists());
        assert!(delta_dir(dir.path()).join(DIRTY_FILE).exists());

        let dir = tempdir().unwrap();
        pristine_fixture(dir.path(), 4);
        let store = AccountsStore::open_pristine_snapshot(dir.path()).unwrap();
        store
            .visit_verified_base_winners(|_, slot| {
                assert_eq!(slot, 3);
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Locked { .. })
        ));
        assert!(store.persist_on_shutdown().is_err());
        drop(store);
        assert!(AccountsStore::open(dir.path()).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pristine_open_honors_linux_prefetch_budgets() {
        const CHILD: &str = "BM_TEST_PRISTINE_PREFETCH_CHILD";
        let Ok(mode) = std::env::var(CHILD) else {
            // Isolate environment configuration from concurrent tests without
            // process-global set_var. Exercise the public opener, not just Base.
            for (mode, index, accounts) in [("disabled", 0, 0), ("enabled", 8 << 20, 64 << 20)] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "store::tests::pristine_open_honors_linux_prefetch_budgets",
                        "--test-threads=1",
                    ])
                    .env(CHILD, mode)
                    .env("BM_INDEX_PREFETCH_BYTES", index.to_string())
                    .env("BM_BASE_PREFETCH_BYTES", accounts.to_string())
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{mode}: {}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        };
        let enabled = mode == "enabled";
        let dir = tempdir().unwrap();
        let entries = pristine_fixture(dir.path(), 4);
        let store = AccountsStore::open_pristine_snapshot(dir.path()).unwrap();
        assert_eq!(store.index_prefetch_enabled(), enabled);
        assert_eq!(store.account_prefetch_enabled(), enabled);
        store.visit_verified_base_winners(|_, _| Ok(())).unwrap();
        let keys: Vec<_> = entries
            .iter()
            .map(|entry| Pubkey::new_from_array(entry.pubkey))
            .collect();
        let mut received = 0;
        store
            .prefetch_base_accounts(&keys, |account| {
                let expected = store.get(&account.pubkey).unwrap().unwrap();
                assert_eq!(account.modification_slot, expected.modification_slot);
                assert_eq!(account.lamports, expected.lamports);
                assert_eq!(account.data, expected.data);
                received += 1;
            })
            .unwrap();
        assert_eq!(received, if enabled { keys.len() } else { 0 });

        // Retaining the registry must not relax strict pristine sidecar loading.
        let bad = tempdir().unwrap();
        pristine_fixture(bad.path(), 4);
        let missing = bad.path().join("base/shard_007.jump");
        fs::remove_file(&missing).unwrap();
        assert!(AccountsStore::open_pristine_snapshot(bad.path()).is_err());
        assert!(!missing.exists());
    }

    #[test]
    fn open_creates_empty_store() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn root_commit_prepares_membership_beyond_optional_io_ceiling() {
        let dir = tempdir().unwrap();
        let mut keys = Vec::new();
        // A metadata-only base: root membership checks do not access AppendVec
        // payloads. Six distinct 48KiB jump windows per shard total72MiB.
        for shard in 0..256u16 {
            let entries: Vec<_> = (0..6144u64)
                .map(|n| {
                    let mut key = [0; 32];
                    key[0] = shard as u8;
                    key[1..9].copy_from_slice(&n.to_be_bytes());
                    if n % 1024 == 512 {
                        keys.push(Pubkey::new_from_array(key));
                    }
                    IndexEntry {
                        pubkey: key,
                        av_index: 0,
                        _pad: 0,
                        offset: n,
                    }
                })
                .collect();
            write_base_shard_index(dir.path(), shard as u8, &entries).unwrap();
        }
        write_base_registry(dir.path(), &[]).unwrap();
        let mut store = AccountsStore::open(dir.path()).unwrap();
        store
            .base
            .as_mut()
            .unwrap()
            .configure_index_io(dir.path(), 32 << 20)
            .unwrap();
        let writes: Vec<_> = keys
            .iter()
            .map(|key| AccountWrite {
                pubkey: *key,
                lamports: 1,
                rent_epoch: 0,
                owner: Pubkey::default(),
                executable: false,
                data: &[],
            })
            .collect();
        store.commit_slot(1, &writes, &[], None).unwrap();
        assert_eq!(keys.len(), 1536);
        assert_eq!(
            store.base.as_ref().unwrap().index_read_count(),
            keys.len() as u64,
            "every required root window must use the batch reader, including the tail beyond64MiB"
        );
    }

    #[test]
    fn schema_mismatch_errors() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        persist(&store);
        drop(store);
        fs::write(meta_dir(dir.path()).join("version"), 99u32.to_le_bytes()).unwrap();
        match AccountsStore::open(dir.path()) {
            Err(StoreError::FreshSnapshotRequired { .. }) => {}
            Err(other) => panic!("expected fresh-snapshot refusal, got {other:?}"),
            Ok(_) => panic!("old schema must not open"),
        }
    }

    /// Old stores are derived artifacts and always request a fresh snapshot.
    #[test]
    fn older_schema_store_fails_open() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        persist(&store);
        drop(store);
        for old in [6u32, 7u32, 8u32, 9u32] {
            fs::write(meta_dir(dir.path()).join("version"), old.to_le_bytes()).unwrap();
            match AccountsStore::open(dir.path()) {
                Err(StoreError::FreshSnapshotRequired { .. }) => {}
                Err(other) => panic!("expected fresh-snapshot refusal, got {other:?}"),
                Ok(_) => panic!("old schema must not open"),
            }
        }
    }

    #[test]
    fn get_missing_returns_none() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(store.get(&Pubkey::new_unique()).unwrap().is_none());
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
        let store = AccountsStore::open(dir.path()).unwrap();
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
        let store = AccountsStore::open(dir.path()).unwrap();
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
        let store = AccountsStore::open(dir.path()).unwrap();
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
            persist(&store);
        }

        let store = AccountsStore::open(dir.path()).unwrap();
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
        base_round_trip(false, false);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn prefetched_index_preserves_values_absence_delta_and_clean_reopen() {
        base_round_trip(true, false);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn prefetched_accounts_match_mmap_including_chunked_eof_record() {
        base_round_trip(true, true);
    }

    fn base_round_trip(prefetch: bool, accounts_prefetch: bool) {
        let dir = tempdir().unwrap();
        let owner = [9u8; 32];

        // Synthesize 1500 accounts in one append-vec; record each offset.
        let mut av = Vec::new();
        let mut planned: Vec<([u8; 32], u64, u64)> = Vec::new(); // pubkey, lamports, offset
        for i in 0..1500u32 {
            let mut pk = [0u8; 32];
            pk[..4].copy_from_slice(&i.to_le_bytes());
            pk[31] = (i % 11) as u8;
            let data_len = if i == 1499 {
                300_003
            } else {
                (i % 23) as usize
            };
            let data: Vec<u8> = (0..data_len).map(|j| j as u8).collect();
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

        let mut store = AccountsStore::open(dir.path()).unwrap();
        let missing = Pubkey::new_from_array([255; 32]);
        if accounts_prefetch {
            store.base = Base::load(dir.path(), true).unwrap();
        }
        if prefetch {
            store
                .base
                .as_mut()
                .unwrap()
                .configure_index_io(dir.path(), 8 << 20)
                .unwrap();
            let mut keys: Vec<_> = planned
                .iter()
                .map(|(key, _, _)| Pubkey::new_from_array(*key))
                .collect();
            keys.push(missing);
            store.prefetch_read_indices(keys.iter()).unwrap();
            if accounts_prefetch {
                store
                    .base
                    .as_mut()
                    .unwrap()
                    .configure_account_io(64 << 20)
                    .unwrap();
                let mut count = 0;
                store
                    .prefetch_base_accounts(keys.iter(), |view| {
                        let expected = store.get(&view.pubkey).unwrap().unwrap();
                        assert_eq!(view.modification_slot, expected.modification_slot);
                        assert_eq!(view.lamports, expected.lamports);
                        assert_eq!(view.owner, expected.owner);
                        assert_eq!(view.rent_epoch, expected.rent_epoch);
                        assert_eq!(view.executable, expected.executable);
                        assert_eq!(view.data, expected.data);
                        count += 1;
                    })
                    .unwrap();
                assert_eq!(count, 1500);
            }
        }
        assert!(store.get(&missing).unwrap().is_none());
        assert_eq!(store.bank_slot(), 100);
        assert_eq!(store.len(), 1500);
        for (pk, lam, _off) in &planned {
            let view = store
                .get(&Pubkey::new_from_array(*pk))
                .unwrap()
                .expect("base account present");
            assert_eq!(view.modification_slot, 100);
            assert_eq!(view.lamports, *lam);
            assert_eq!(view.owner.as_array(), &owner);
        }
        // A delta write shadows the base; a delete tombstones it.
        let (pk0, _, _) = planned[0];
        let pk0 = Pubkey::new_from_array(pk0);
        store
            .commit_slot(
                101,
                &[
                    AccountWrite {
                        pubkey: pk0,
                        lamports: 777,
                        rent_epoch: 0,
                        owner: Pubkey::new_from_array(owner),
                        executable: false,
                        data: b"shadow",
                    },
                    AccountWrite {
                        pubkey: missing,
                        lamports: 9,
                        rent_epoch: 0,
                        owner: Pubkey::new_from_array(owner),
                        executable: false,
                        data: b"cached base absence must not hide a new delta account",
                    },
                ],
                &[],
                None,
            )
            .unwrap();
        let view = store.get(&pk0).unwrap().unwrap();
        assert_eq!(view.modification_slot, 101);
        assert_eq!(view.lamports, 777);
        assert_eq!(store.len(), 1501);
        assert_eq!(store.get(&missing).unwrap().unwrap().lamports, 9);

        store.commit_slot(102, &[], &[pk0, missing], None).unwrap();
        assert!(store.get(&pk0).unwrap().is_none());
        assert!(store.get(&missing).unwrap().is_none());
        assert_eq!(store.delta.index_snapshot(), vec![(pk0.to_bytes(), false)]);
        assert_eq!(store.len(), 1499);
        persist(&store);
        drop(store);
        let store = AccountsStore::open(dir.path()).unwrap();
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
            let store = AccountsStore::open(dir.path()).unwrap();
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
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 20);
        assert_eq!(store.get(&key).unwrap().unwrap().modification_slot, 10);
    }

    #[test]
    fn deleting_delta_only_account_removes_index_key() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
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

        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(store.delta.index_snapshot().is_empty());
        assert_eq!(store.len(), 0);
        drop(store);
        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(store.delta.index_snapshot().is_empty());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn same_allocation_overwrite_clean_reopen_and_dirty_refusal() {
        for len in [100, 2 * 1024 * 1024] {
            let dir = tempdir().unwrap();
            let key = Pubkey::new_unique();
            let owner = Pubkey::new_unique();
            let write = |store: &AccountsStore, slot, byte| {
                store
                    .commit_slot(
                        slot,
                        &[AccountWrite {
                            pubkey: key,
                            lamports: slot,
                            rent_epoch: slot,
                            owner,
                            executable: byte == 2,
                            data: &vec![byte; len],
                        }],
                        &[],
                        None,
                    )
                    .unwrap();
            };
            let store = AccountsStore::open(dir.path()).unwrap();
            write(&store, 1, 1);
            persist(&store);
            drop(store);
            let store = AccountsStore::open(dir.path()).unwrap();
            write(&store, 2, 2);
            assert_eq!(store.delta_stats().allocations, 0);
            assert_eq!(store.len(), 1);
            persist(&store);
            drop(store);
            let store = AccountsStore::open(dir.path()).unwrap();
            let view = store.get(&key).unwrap().unwrap();
            assert_eq!(view.data, vec![2; len]);
            assert_eq!(view.modification_slot, 2);
            assert_eq!(view.lamports, 2);
            assert_eq!(view.rent_epoch, 2);
            assert!(view.executable);
            assert_eq!(view.owner, owner);
            assert_eq!(store.len(), 1);
            write(&store, 3, 3);
            assert_eq!(store.delta_stats().allocations, 0);
            assert_eq!(inspect_dirty(dir.path()).unwrap(), DirtyState::Unclean);
            drop(store);
            assert!(AccountsStore::open(dir.path()).is_err());
        }
    }

    #[test]
    fn many_writes_round_trip_after_reopen() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let mut keys = Vec::new();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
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

        let store = AccountsStore::open(dir.path()).unwrap();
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
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(1, &[], &[], None).unwrap();
            persist(&store);
        }

        let path = dir.path().join(STATE_FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[STATE_HEADER_LEN] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
        assert!(
            !delta_dir(dir.path()).join(DIRTY_FILE).exists(),
            "a failed clean-state validation must not reclassify the next open as unclean"
        );
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn missing_clean_checkpoint_state_requires_fresh_snapshot() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        fs::remove_file(dir.path().join(STATE_FILE)).unwrap();
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn state_header_rejects_truncation_and_trailing_bytes() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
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
        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
        store.commit_slot(1, &[], &[], None).unwrap();
        assert!(delta_dir(dir.path()).join(DIRTY_FILE).exists());
        persist(&store);
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
    }

    #[test]
    fn segment_persistence_failure_keeps_checkpoint_unpublished_and_dirty() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey: Pubkey::new_unique(),
                    lamports: 100,
                    rent_epoch: 0,
                    owner: Pubkey::new_unique(),
                    executable: false,
                    data: b"must survive clean publication",
                }],
                &[],
                Some(&checkpoint()),
            )
            .unwrap();
        // An mmap remains usable after unlink. Shutdown must nevertheless fail
        // before publishing state that references the missing segment inode.
        let segment = fs::read_dir(delta_dir(dir.path()))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "dat"))
            .unwrap();
        fs::remove_file(segment).unwrap();
        assert!(store.persist_on_shutdown().is_err());
        assert!(!dir.path().join(STATE_FILE).exists());
        assert!(delta_dir(dir.path()).join(DIRTY_FILE).exists());
        drop(store);
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn read_only_clean_reopen_remains_reusable() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            assert_eq!(store.bank_slot(), 10);
            assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
        }
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 10);
    }

    #[test]
    fn fatal_before_first_mutation_invalidates_clean_resume() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
            store.record_fatal_exit().unwrap();
        }
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn shutdown_without_new_checkpoint_stays_dirty() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        store.commit_slot(1, &[], &[], None).unwrap();
        assert!(matches!(
            store.persist_on_shutdown(),
            Err(StoreError::NoShutdownCheckpoint { .. })
        ));
        drop(store);
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn crash_after_clean_resume_requires_fresh_snapshot() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(11, &[], &[], None).unwrap();
            // Drop with dirty present: model a crash outside the clean path.
        }
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn mismatch_refuses_shutdown_checkpoint() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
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
        let store = AccountsStore::open(dir.path()).unwrap();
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
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn empty_running_state_cannot_close_store() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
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
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(10, &[], &[], Some(&checkpoint()))
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
            store
                .record_bank_hash_mismatch(10, [1; 32], [2; 32])
                .unwrap();
        }
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn mismatch_racing_shutdown_publication_never_leaves_reusable_state() {
        use std::sync::{Arc, Barrier};

        for _ in 0..16 {
            let dir = tempdir().unwrap();
            let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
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
                AccountsStore::open(dir.path()),
                Err(StoreError::FreshSnapshotRequired { .. })
            ));
        }
    }

    #[test]
    fn exclusive_lock_refuses_second_opener() {
        let dir = tempdir().unwrap();
        let first = AccountsStore::open(dir.path()).unwrap();
        match AccountsStore::open(dir.path()) {
            Err(StoreError::Locked { dir: locked }) => assert_eq!(locked, dir.path()),
            Err(other) => panic!("expected Locked, got {other:?}"),
            Ok(_) => panic!("second opener must not share the store"),
        }
        persist(&first);
        drop(first);
        AccountsStore::open(dir.path()).unwrap();
    }
}
