//! `AccountsStore` — single-version account store over an immutable mmap'd
//! snapshot base (`base.rs`) plus a bounded slab/free-list delta (`delta.rs`).
//! No rocksdb, no fork/version machinery: bm's confirmation-gated linear fork
//! choice hands the store only canonical-chain slots, so exactly one version
//! per pubkey suffices.
//!
//! Read path: `delta` (live record or tombstone) then `base`. Write path:
//! transactionally reserve/write a full slot, then publish its index changes.
//! Periodic checksummed COW generations make unclean restart safe: locations
//! referenced by the last durable `state.bin` are pinned against reuse/unlink
//! until the next generation is atomically published. A dirty reopen restores
//! that generation; invalid dirty state falls back to the immutable base.

use std::fs::{self, File};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bincode::Options;
use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::base::{self, Base, IndexEntry};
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
/// file uses a streamed fixed header. Existing stores are rebuilt, not migrated.
pub(crate) const SCHEMA_VERSION: u32 = 9;

const STATE_FILE: &str = "state.bin";
const STATE_TMP_FILE: &str = "state.bin.tmp";
const STATE_MAGIC: [u8; 8] = *b"BMSTATE9";
const STATE_HEADER_LEN: usize = 76;
/// Durable proof that this store has published at least one state generation.
/// If this marker exists but a CLEAN open cannot find `state.bin`, absence is
/// corruption — never reinterpret it as a pristine base and delete the delta.
const GENERATION_FILE: &str = "generation";
/// Present from the first writable open until a clean shutdown generation is
/// durable. Presence on open means the previous run was unclean; a valid
/// `state.bin` is still safe because COW pins preserve every referenced Loc.
const DIRTY_FILE: &str = "dirty";
const DIRTY_MARKER_LEN: usize = 4096;
const POISON_PREFIX: &[u8] = b"BM_POISONED_V1\n";
const POISON_FILE: &str = "poisoned";
const POISONED_STATE_FILE: &str = "state.bin.poisoned";
/// Advisory exclusive lock under `meta/` held for the process lifetime — two
/// `bm` processes must never mutate one store (audit Backlog #8).
const LOCK_FILE: &str = "lock";
/// 16 random-ish bytes under `meta/` identifying THIS store instance, so a
/// `state.bin` copied from (or left behind by) a different store is refused.
const STORE_ID_FILE: &str = "store_id";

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

/// Current post-snapshot delta state for rebuilding derived replay caches.
pub struct DeltaAccountScan {
    pub live: Vec<(Pubkey, AccountView)>,
    pub tombstones: Vec<Pubkey>,
}

/// Bounded-delta storage stats sampled at the metrics cadence. `allocations`,
/// `reused`, and `read_retries` are cumulative counters (the feed emits them via
/// `.absolute()`); the rest are point-in-time gauges. `occupied_slot_bytes` vs
/// `alive_bytes` exposes slab fragmentation; `pending_free_bytes` should not
/// trend up (reclamation keeping pace with reader quiescence).
pub struct DeltaTierStats {
    pub segments: usize,
    pub alive_bytes: u64,
    pub capacity_bytes: u64,
    pub occupied_slot_bytes: u64,
    pub pending_free_bytes: u64,
    pub allocations: u64,
    pub reused: u64,
    pub read_retries: u64,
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

/// Bank-hash resume checkpoint, stashed in RAM on each `commit_slot` and
/// persisted with the delta at shutdown. The blobs are opaque to the store —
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
    /// Mandatory and nonempty under schema v8+; the replay reader rejects an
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
    // MANDATORY under schema v8+ (no `#[serde(default)]` leniency): a checkpoint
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
    /// Last slot captured by a fully synced + atomically renamed state
    /// generation. Unlike `bank_slot`, this never advances on an in-RAM commit.
    durable_slot: AtomicU64,
    /// Set immediately on any reconciled bank-hash mismatch. Even when the
    /// durable generation predates the mismatch (and is safe to recover), this
    /// process must not persist its newer divergent in-RAM state at shutdown.
    refuse_persist: AtomicBool,
    /// Serializes generation publication against mismatch classification. A
    /// mismatch either wins first (publication sees refuse=true) or waits for an
    /// in-flight publication, then sees its new durable frontier and poisons it.
    generation_gate: Mutex<()>,
    checkpoint: Mutex<Option<StoredCheckpoint>>,
    store_id: [u8; 16],
    #[cfg(test)]
    fail_generation_marker: AtomicBool,
    /// Exclusive advisory flock on `meta/lock`, held for the store's lifetime
    /// (released on drop). Never read — existence IS the mechanism.
    _lock: File,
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
        if meta_dir(dir).join(POISON_FILE).exists() || dir.join(POISONED_STATE_FILE).exists() {
            return Err(StoreError::Poisoned {
                dir: dir.to_path_buf(),
            });
        }
        let prior_dirty = inspect_dirty(dir)?;
        if prior_dirty == DirtyState::Poisoned {
            return Err(StoreError::Poisoned {
                dir: dir.to_path_buf(),
            });
        }
        let was_dirty = prior_dirty == DirtyState::Unclean;
        let store_id = load_or_create_store_id(&meta_dir(dir))?;

        // Version: stamp on first open, validate thereafter.
        let version_path = meta_dir(dir).join("version");
        match fs::read(&version_path) {
            Ok(bytes) => {
                let found = parse_u32_le(&bytes)?;
                if found != SCHEMA_VERSION {
                    return Err(StoreError::SchemaMismatch {
                        found,
                        expected: SCHEMA_VERSION,
                    });
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fs::write(&version_path, SCHEMA_VERSION.to_le_bytes())?;
            }
            Err(e) => return Err(e.into()),
        }

        let base = Base::load(dir)?;
        let base_count = base.as_ref().map_or(0, Base::count);

        let state_path = dir.join(STATE_FILE);
        let state_exists = match fs::metadata(&state_path) {
            Ok(_) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        let generation_path = meta_dir(dir).join(GENERATION_FILE);
        let generation_exists = match fs::metadata(&generation_path) {
            Ok(_) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        if !state_exists && !was_dirty && generation_exists {
            return Err(StoreError::Corrupt(
                "clean store generation marker exists but state.bin is missing".into(),
            ));
        }
        let (bank_slot, checkpoint, delta) = if state_exists {
            match read_validated_state(&state_path, store_id) {
                Ok(state) => {
                    if was_dirty {
                        tracing::warn!(
                            bank_slot = state.bank_slot,
                            "unclean store reopen; restoring last durable COW generation"
                        );
                    }
                    // Delta::restore may clean unlisted COW files, so the dirty
                    // marker must be durable first. If a CLEAN generation fails
                    // restore, remove the marker again: retry must remain a
                    // clean-corruption refusal, never silently downgrade to the
                    // unclean fallback.
                    ensure_dirty(dir)?;
                    match Delta::restore(&delta_dir(dir), state.delta) {
                        Ok(delta) => (state.bank_slot, state.checkpoint, delta),
                        Err(error) if was_dirty => {
                            tracing::error!(
                                %error,
                                "unclean durable generation cannot restore; discarding delta"
                            );
                            discard_state_files(dir)?;
                            let bank_slot = bootstrap_bank_slot(dir)?;
                            let delta = Delta::create(&delta_dir(dir))?;
                            (bank_slot, None, delta)
                        }
                        Err(error) => {
                            let _ = clear_dirty(dir);
                            return Err(error);
                        }
                    }
                }
                Err(error) if was_dirty => {
                    tracing::error!(
                        %error,
                        "unclean store has no valid durable generation; discarding delta"
                    );
                    discard_state_files(dir)?;
                    let bank_slot = bootstrap_bank_slot(dir)?;
                    let delta = Delta::create(&delta_dir(dir))?;
                    (bank_slot, None, delta)
                }
                Err(error) => return Err(error),
            }
        } else {
            if was_dirty {
                tracing::warn!("unclean store had no durable generation; opening pristine base");
            }
            ensure_dirty(dir)?;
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
            durable_slot: AtomicU64::new(bank_slot),
            refuse_persist: AtomicBool::new(false),
            generation_gate: Mutex::new(()),
            checkpoint: Mutex::new(checkpoint),
            store_id,
            #[cfg(test)]
            fail_generation_marker: AtomicBool::new(false),
            _lock: lock,
        })
    }

    pub fn bank_slot(&self) -> Slot {
        self.bank_slot.load(Ordering::Relaxed)
    }

    /// Last slot covered by a synced, checksummed state generation.
    pub fn durable_slot(&self) -> Slot {
        self.durable_slot.load(Ordering::Acquire)
    }

    /// Record a reconciled bank-hash mismatch before the feed declares its fatal
    /// halt. Persistence is refused for the rest of this process. If the bad
    /// slot is already at/below the durable generation, write + fsync a poison
    /// marker and move state.bin aside so NO future open can resume it.
    pub fn record_bank_hash_mismatch(
        &self,
        slot: Slot,
        computed: [u8; 32],
        cluster: [u8; 32],
    ) -> Result<()> {
        let _generation = self.generation_gate.lock().unwrap();
        self.refuse_persist.store(true, Ordering::Release);
        if slot > self.durable_slot() {
            return Ok(());
        }

        // Poison the already-allocated dirty marker FIRST. This needs no new
        // directory entry or disk allocation. Still attempt the independent
        // poison file and state rename if it fails: one damaged evidence path
        // must not leave a known-bad durable generation resumable.
        let mut refusal_durable = false;
        let mut errors = Vec::new();
        let dirty_path = delta_dir(&self.dir).join(DIRTY_FILE);
        let mut marker = vec![0u8; DIRTY_MARKER_LEN];
        let marker_text = format!(
            "BM_POISONED_V1\nslot={slot}\ncomputed={computed:?}\ncluster={cluster:?}\ndurable_slot={}\n",
            self.durable_slot()
        );
        let marker_bytes = marker_text.as_bytes();
        let copy_len = marker_bytes.len().min(marker.len());
        marker[..copy_len].copy_from_slice(&marker_bytes[..copy_len]);
        match (|| -> Result<()> {
            let mut dirty_file = fs::OpenOptions::new().write(true).open(&dirty_path)?;
            dirty_file.write_all(&marker)?;
            dirty_file.sync_all()?;
            Ok(())
        })() {
            Ok(()) => refusal_durable = true,
            Err(error) => errors.push(format!("dirty poison marker: {error}")),
        }

        let meta = meta_dir(&self.dir);
        let poison = meta.join(POISON_FILE);
        let tmp = meta.join("poisoned.tmp");
        let evidence = format!(
            "slot={slot}\ncomputed={computed:?}\ncluster={cluster:?}\ndurable_slot={}\n",
            self.durable_slot()
        );
        match (|| -> Result<()> {
            fs::write(&tmp, evidence)?;
            File::open(&tmp)?.sync_all()?;
            fs::rename(&tmp, &poison)?;
            File::open(&meta)?.sync_all()?;
            Ok(())
        })() {
            Ok(()) => refusal_durable = true,
            Err(error) => errors.push(format!("meta poison marker: {error}")),
        }

        let state = self.dir.join(STATE_FILE);
        match (|| -> Result<bool> {
            match fs::metadata(&state) {
                Ok(_) => {
                    fs::rename(&state, self.dir.join(POISONED_STATE_FILE))?;
                    File::open(&self.dir)?.sync_all()?;
                    Ok(true)
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error.into()),
            }
        })() {
            Ok(renamed) => refusal_durable |= renamed,
            Err(error) => errors.push(format!("state poison rename: {error}")),
        }

        if !refusal_durable {
            return Err(StoreError::Corrupt(format!(
                "failed to poison durable generation: {}",
                errors.join("; ")
            )));
        }
        if !errors.is_empty() {
            return Err(StoreError::Corrupt(format!(
                "store is poison-refused but evidence is incomplete: {}",
                errors.join("; ")
            )));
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
        match self.delta.get(pubkey)? {
            Lookup::Deleted => Ok(None),
            Lookup::Found(view) => Ok(Some(view)),
            Lookup::NotInDelta => match &self.base {
                Some(b) => b.get(pubkey),
                None => Ok(None),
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

    /// Apply one rooted replay commit **transactionally** (audit P0-4B /
    /// Backlog #8). Phase 1 reserves + writes every record without touching the
    /// index — a failure (disk exhaustion, segment-create I/O error) releases
    /// the reservations and leaves account/index state at the prior slot.
    /// Phase 2 publishes: index repoints + tombstones, pure in-memory and
    /// infallible. `bank_slot` and the RAM checkpoint advance only on success.
    pub fn commit_slot(
        &self,
        bank_slot: Slot,
        writes: &[AccountWrite<'_>],
        deletes: &[Pubkey],
        checkpoint: Option<&Checkpoint>,
    ) -> Result<()> {
        let _generation = self.generation_gate.lock().unwrap();
        // Phase 1 — stage. `staged[i]` pairs `writes[i]`; `None` marks a
        // zero-lamport write (a delete, nothing to reserve).
        let mut staged: Vec<Option<crate::delta::Reservation>> = Vec::with_capacity(writes.len());
        let mut encoded = Vec::new();
        for write in writes {
            if write.lamports == 0 {
                staged.push(None);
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
            match self.delta.reserve(&encoded) {
                Ok(res) => staged.push(Some(res)),
                Err(e) => {
                    // Rollback: nothing was published, so readers never saw
                    // these slots — release them synchronously.
                    for res in staged.into_iter().flatten() {
                        self.delta.release(res);
                    }
                    return Err(e);
                }
            }
        }

        // Phase 2 — publish. `writes`/`deletes` key sets are disjoint (the
        // overlay drains a pubkey-keyed map), so ordering between them is
        // immaterial; keep the historical delete-then-write order.
        for pubkey in deletes {
            self.apply_delete(pubkey);
        }
        for (write, res) in writes.iter().zip(staged) {
            match res {
                None => self.apply_delete(&write.pubkey),
                Some(res) => {
                    // `publish` returns the pre-write delta state, so only a key
                    // absent from the delta consults the base for len tracking.
                    let prev = self.delta.publish(write.pubkey.as_array(), res);
                    let present_before = match prev {
                        Some(live) => live,
                        None => self.base_contains(&write.pubkey),
                    };
                    if !present_before {
                        self.delta.add_extra_len(1);
                    }
                }
            }
        }

        self.bank_slot.store(bank_slot, Ordering::Relaxed);
        if let Some(cp) = checkpoint {
            *self.checkpoint.lock().unwrap() = Some(StoredCheckpoint::from(cp));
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
            pending_free_bytes: s.pending_free_bytes,
            allocations: s.allocations,
            reused: s.reused,
            read_retries: s.read_retries,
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
    /// checkpoint under schema v8+ (pre-blob checkpoints are rejected at open by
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

    /// Finish a clean exit: msync the delta segments, stream one checksummed
    /// `state.bin`, and fsync the directory so the rename itself is durable.
    pub fn persist_generation(&self) -> Result<()> {
        self.persist_state(false)
    }

    pub fn persist_on_shutdown(&self) -> Result<()> {
        self.persist_state(true)
    }

    #[cfg(test)]
    fn inject_generation_marker_failure(&self) {
        self.fail_generation_marker.store(true, Ordering::Relaxed);
    }

    fn persist_state(&self, clean_shutdown: bool) -> Result<()> {
        let _generation = self.generation_gate.lock().unwrap();
        if self.refuse_persist.load(Ordering::Acquire) {
            return Err(StoreError::Poisoned {
                dir: self.dir.clone(),
            });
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
        writer.write_all(&state_header(
            bank_slot,
            self.store_id,
            payload_len,
            checksum,
        ))?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        fs::rename(&tmp, self.dir.join(STATE_FILE))?;
        // Without the directory fsync the rename can be lost by a crash shortly
        // after a "clean" shutdown, resurrecting the previous state.bin.
        File::open(&self.dir)?.sync_all()?;
        // The new state is now authoritative. Publish this before any later
        // metadata work can fail so a waiting mismatch poisons the visible file.
        self.durable_slot.store(bank_slot, Ordering::Release);
        #[cfg(test)]
        if self.fail_generation_marker.swap(false, Ordering::Relaxed) {
            return Err(std::io::Error::other("injected generation marker failure").into());
        }
        let generation = meta_dir(&self.dir).join(GENERATION_FILE);
        match fs::metadata(&generation) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fs::write(&generation, SCHEMA_VERSION.to_le_bytes())?;
                File::open(&generation)?.sync_all()?;
                File::open(meta_dir(&self.dir))?.sync_all()?;
            }
            Err(e) => return Err(e.into()),
        }
        // The atomic rename made this generation authoritative. Anything it no
        // longer references can finally enter reader-epoch reclamation; a crash
        // before this point restores the old generation whose Locs stayed pinned.
        self.delta.release_generation_pins();

        if clean_shutdown {
            clear_dirty(&self.dir)?;
        }
        Ok(())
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
    Poisoned,
}

fn inspect_dirty(dir: &Path) -> Result<DirtyState> {
    let path = delta_dir(dir).join(DIRTY_FILE);
    match fs::read(path) {
        Ok(bytes) if bytes.starts_with(POISON_PREFIX) => Ok(DirtyState::Poisoned),
        Ok(_) => Ok(DirtyState::Unclean),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(DirtyState::Clean),
        Err(e) => Err(e.into()),
    }
}

/// Durably mark this writable lifetime dirty. The fixed preallocated block is
/// later overwritten in-place with a poison record; that fail-closed transition
/// does not need free disk space or a new directory entry.
fn ensure_dirty(dir: &Path) -> Result<()> {
    let delta = delta_dir(dir);
    let path = delta.join(DIRTY_FILE);
    if !path.exists() {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        file.write_all(&vec![0u8; DIRTY_MARKER_LEN])?;
        file.sync_all()?;
        File::open(delta)?.sync_all()?;
    } else if fs::metadata(&path)?.len() < DIRTY_MARKER_LEN as u64 {
        let mut file = fs::OpenOptions::new().write(true).open(&path)?;
        file.write_all(&vec![0u8; DIRTY_MARKER_LEN])?;
        file.sync_all()?;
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

fn discard_state_files(dir: &Path) -> Result<()> {
    for name in [STATE_FILE, "state.bin.tmp"] {
        match fs::remove_file(dir.join(name)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    match fs::remove_file(meta_dir(dir).join(GENERATION_FILE)) {
        Ok(()) => File::open(meta_dir(dir))?.sync_all()?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    File::open(dir)?.sync_all()?;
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

/// Load (or mint on first open) the 16-byte store-instance identity. Uniqueness
/// — not secrecy — is the requirement: it only has to distinguish this store
/// instance from any other so a foreign/stale `state.bin` is refused at open.
fn load_or_create_store_id(meta: &Path) -> Result<[u8; 16]> {
    let path = meta.join(STORE_ID_FILE);
    match fs::read(&path) {
        Ok(bytes) => bytes
            .as_slice()
            .try_into()
            .map_err(|_| StoreError::Malformed {
                context: "meta store_id",
                reason: format!("expected 16 bytes, got {}", bytes.len()),
            }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let mut hasher = blake3::Hasher::new();
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            hasher.update(&nanos.to_le_bytes());
            hasher.update(&std::process::id().to_le_bytes());
            hasher.update(path.as_os_str().as_encoded_bytes());
            let id: [u8; 16] = hasher.finalize().as_bytes()[..16]
                .try_into()
                .expect("blake3 output is 32 bytes");
            let tmp = meta.join("store_id.tmp");
            fs::write(&tmp, id)?;
            File::open(&tmp)?.sync_all()?;
            fs::rename(tmp, &path)?;
            File::open(meta)?.sync_all()?;
            Ok(id)
        }
        Err(e) => Err(e.into()),
    }
}

fn bincode_options() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding()
}

fn state_header(
    bank_slot: Slot,
    store_id: [u8; 16],
    payload_len: u64,
    checksum: [u8; 32],
) -> [u8; STATE_HEADER_LEN] {
    let mut header = [0u8; STATE_HEADER_LEN];
    header[0..8].copy_from_slice(&STATE_MAGIC);
    header[8..12].copy_from_slice(&SCHEMA_VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&bank_slot.to_le_bytes());
    header[20..36].copy_from_slice(&store_id);
    header[36..44].copy_from_slice(&payload_len.to_le_bytes());
    header[44..76].copy_from_slice(&checksum);
    header
}

/// Validate the fixed v9 header and payload checksum before decoding state.
fn read_validated_state(path: &Path, store_id: [u8; 16]) -> Result<StoredState> {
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
    let state_store_id: [u8; 16] = header[20..36].try_into().unwrap();
    if state_store_id != store_id {
        return Err(StoreError::Corrupt(
            "state.bin was written by a different store instance".into(),
        ));
    }
    let payload_len = u64::from_le_bytes(header[36..44].try_into().unwrap());
    let checksum: [u8; 32] = header[44..76].try_into().unwrap();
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

    #[test]
    fn open_creates_empty_store() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[test]
    fn schema_mismatch_errors() {
        let dir = tempdir().unwrap();
        AccountsStore::open(dir.path()).unwrap();
        fs::write(meta_dir(dir.path()).join("version"), 99u32.to_le_bytes()).unwrap();
        match AccountsStore::open(dir.path()) {
            Err(StoreError::SchemaMismatch { found, expected }) => {
                assert_eq!(found, 99);
                assert_eq!(expected, SCHEMA_VERSION);
            }
            Err(other) => panic!("expected SchemaMismatch, got error {other:?}"),
            Ok(_) => panic!("expected SchemaMismatch, got Ok(_)"),
        }
    }

    /// Any pre-v8 store fails open: v7 rejected missing `running_state`
    /// checkpoints (audit P0-6 / Backlog #3); v8 rejects any un-enveloped
    /// `state.bin` (audit P0-4 / Backlog #8). Rebuild, never migrate.
    #[test]
    fn older_schema_store_fails_open() {
        let dir = tempdir().unwrap();
        AccountsStore::open(dir.path()).unwrap();
        for old in [6u32, 7u32, 8u32] {
            fs::write(meta_dir(dir.path()).join("version"), old.to_le_bytes()).unwrap();
            match AccountsStore::open(dir.path()) {
                Err(StoreError::SchemaMismatch { found, expected }) => {
                    assert_eq!(found, old);
                    assert_eq!(expected, SCHEMA_VERSION);
                }
                Err(other) => panic!("expected SchemaMismatch, got error {other:?}"),
                Ok(_) => panic!("expected SchemaMismatch, got Ok(_)"),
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
            store.persist_on_shutdown().unwrap();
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

        let store = AccountsStore::open(dir.path()).unwrap();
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
                &[AccountWrite {
                    pubkey: pk0,
                    lamports: 777,
                    rent_epoch: 0,
                    owner: Pubkey::new_from_array(owner),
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

        store.commit_slot(102, &[], &[pk0], None).unwrap();
        assert!(store.get(&pk0).unwrap().is_none());
        assert_eq!(store.delta.index_snapshot(), vec![(pk0.to_bytes(), false)]);
        assert_eq!(store.len(), 1499);
        store.persist_on_shutdown().unwrap();
        drop(store);
        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(store.get(&pk0).unwrap().is_none());
        assert_eq!(store.len(), 1499);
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
            store.persist_on_shutdown().unwrap();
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
        store.persist_on_shutdown().unwrap();
        drop(store);

        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(store.delta.index_snapshot().is_empty());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn delta_only_delete_obeys_generation_cow() {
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
                        data: b"durable-ten",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.persist_generation().unwrap();
            store.commit_slot(11, &[], &[key], None).unwrap();
            assert!(store.get(&key).unwrap().is_none());
        }

        {
            let store = AccountsStore::open(dir.path()).unwrap();
            assert_eq!(store.bank_slot(), 10);
            assert!(store.get(&key).unwrap().is_some());
            store.commit_slot(11, &[], &[key], None).unwrap();
            store.persist_generation().unwrap();
        }

        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 11);
        assert!(store.get(&key).unwrap().is_none());
        assert!(store.delta.index_snapshot().is_empty());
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
                        Some(&Checkpoint {
                            lt_hash: vec![0u8; 8],
                            bank_hashes: vec![],
                            recent_blockhashes: vec![],
                            running_state: vec![],
                            sections: vec![],
                        }),
                    )
                    .unwrap();
            }
            assert_eq!(store.len(), 2000);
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
    fn commit_slot_failure_rolls_back_the_whole_slot() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        let owner = Pubkey::new_unique();
        let existing = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let new_key = Pubkey::new_unique();
        let write = |pubkey, lamports, data: &'static [u8]| AccountWrite {
            pubkey,
            lamports,
            rent_epoch: 0,
            owner,
            executable: false,
            data,
        };
        store
            .commit_slot(
                1,
                &[write(existing, 10, b"old"), write(deleted, 20, b"keep")],
                &[],
                None,
            )
            .unwrap();

        // Reserve the first write, fail the second. Deletes publish only after
        // every reservation succeeds, so NONE of slot 2 may become visible.
        store.delta.inject_reserve_failure_after(1);
        assert!(
            store
                .commit_slot(
                    2,
                    &[write(existing, 30, b"new"), write(new_key, 40, b"new-key"),],
                    &[deleted],
                    None,
                )
                .is_err()
        );

        assert_eq!(store.bank_slot(), 1);
        assert_eq!(store.len(), 2);
        assert_eq!(store.get(&existing).unwrap().unwrap().data, b"old");
        assert_eq!(store.get(&deleted).unwrap().unwrap().data, b"keep");
        assert!(store.get(&new_key).unwrap().is_none());
    }

    #[test]
    fn state_envelope_rejects_payload_corruption() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(1, &[], &[], None).unwrap();
            store.persist_on_shutdown().unwrap();
        }

        let path = dir.path().join(STATE_FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[STATE_HEADER_LEN] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        match AccountsStore::open(dir.path()) {
            Err(StoreError::Corrupt(message)) => {
                assert!(message.contains("checksum"), "unexpected error: {message}");
            }
            Err(other) => panic!("expected checksum corruption, got {other:?}"),
            Ok(_) => panic!("corrupt state.bin must not open"),
        }
        assert!(
            !delta_dir(dir.path()).join(DIRTY_FILE).exists(),
            "a failed clean-state validation must not reclassify the next open as unclean"
        );
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn state_header_rejects_truncation_and_trailing_bytes() {
        let dir = tempdir().unwrap();
        let store_id = {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(1, &[], &[], None).unwrap();
            store.persist_on_shutdown().unwrap();
            store.store_id
        };
        let path = dir.path().join(STATE_FILE);
        let valid = fs::read(&path).unwrap();

        fs::write(&path, &valid[..STATE_HEADER_LEN - 1]).unwrap();
        assert!(read_validated_state(&path, store_id).is_err());

        let mut trailing = valid.clone();
        trailing.push(0);
        fs::write(&path, trailing).unwrap();
        assert!(read_validated_state(&path, store_id).is_err());
    }

    #[test]
    fn unclean_reopen_restores_last_durable_generation() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let key = Pubkey::new_unique();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(
                    10,
                    &[AccountWrite {
                        pubkey: key,
                        lamports: 10,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"generation-10",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.persist_generation().unwrap();
            assert_eq!(store.durable_slot(), 10);

            // Post-generation mutation: the old Loc is generation-pinned, so a
            // crash cannot reuse it underneath slot 10's state.bin.
            store
                .commit_slot(
                    11,
                    &[AccountWrite {
                        pubkey: key,
                        lamports: 11,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"uncheckpointed-11",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            assert_eq!(store.bank_slot(), 11);
            assert!(delta_dir(dir.path()).join(DIRTY_FILE).exists());
            // Drop without persist_on_shutdown: model SIGKILL (the advisory
            // lock releases, the durable dirty marker remains).
        }

        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 10);
        assert_eq!(store.durable_slot(), 10);
        assert_eq!(store.get(&key).unwrap().unwrap().data, b"generation-10");
    }

    #[test]
    fn newer_generation_advances_unclean_recovery_point() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let key = Pubkey::new_unique();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            for slot in [10u64, 20] {
                let data = slot.to_le_bytes();
                store
                    .commit_slot(
                        slot,
                        &[AccountWrite {
                            pubkey: key,
                            lamports: slot,
                            rent_epoch: 0,
                            owner,
                            executable: false,
                            data: &data,
                        }],
                        &[],
                        None,
                    )
                    .unwrap();
                store.persist_generation().unwrap();
            }
            store
                .commit_slot(
                    21,
                    &[AccountWrite {
                        pubkey: key,
                        lamports: 21,
                        rent_epoch: 0,
                        owner,
                        executable: false,
                        data: b"not durable",
                    }],
                    &[],
                    None,
                )
                .unwrap();
        }

        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 20);
        assert_eq!(store.get(&key).unwrap().unwrap().data, 20u64.to_le_bytes());
    }

    #[test]
    fn corrupt_unclean_generation_discards_delta_fail_closed() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(
                    1,
                    &[AccountWrite {
                        pubkey: Pubkey::new_unique(),
                        lamports: 1,
                        rent_epoch: 0,
                        owner: Pubkey::new_unique(),
                        executable: false,
                        data: b"delta-only",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.persist_generation().unwrap();
        }

        let path = dir.path().join(STATE_FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[STATE_HEADER_LEN] ^= 0x80;
        fs::write(&path, bytes).unwrap();

        // Dirty + invalid generation cannot resume. The safe fallback is the
        // immutable base (empty in this synthetic test), never partial delta.
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert!(store.is_empty());
        assert!(!dir.path().join(STATE_FILE).exists());
    }

    #[test]
    fn missing_segment_in_unclean_generation_discards_delta_fail_closed() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(
                    1,
                    &[AccountWrite {
                        pubkey: Pubkey::new_unique(),
                        lamports: 1,
                        rent_epoch: 0,
                        owner: Pubkey::new_unique(),
                        executable: false,
                        data: b"delta-only",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.persist_generation().unwrap();
        }
        let segment = fs::read_dir(delta_dir(dir.path()))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("seg_") && name.ends_with(".dat"))
            })
            .expect("durable generation segment");
        fs::remove_file(segment).unwrap();

        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 0);
        assert!(store.is_empty());
        assert!(!dir.path().join(STATE_FILE).exists());
    }

    #[test]
    fn clean_missing_state_is_corruption_not_pristine_fallback() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store
                .commit_slot(
                    1,
                    &[AccountWrite {
                        pubkey: Pubkey::new_unique(),
                        lamports: 1,
                        rent_epoch: 0,
                        owner: Pubkey::new_unique(),
                        executable: false,
                        data: b"must-not-delete",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }
        assert!(meta_dir(dir.path()).join(GENERATION_FILE).exists());
        let segments_before = fs::read_dir(delta_dir(dir.path())).unwrap().count();
        fs::remove_file(dir.path().join(STATE_FILE)).unwrap();

        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Corrupt(message)) if message.contains("state.bin is missing")
        ));
        assert_eq!(
            fs::read_dir(delta_dir(dir.path())).unwrap().count(),
            segments_before,
            "clean missing state must not delete delta segments"
        );
    }

    #[test]
    fn clean_shutdown_clears_dirty_marker() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        assert!(delta_dir(dir.path()).join(DIRTY_FILE).exists());
        store.persist_on_shutdown().unwrap();
        assert!(!delta_dir(dir.path()).join(DIRTY_FILE).exists());
    }

    #[test]
    fn published_state_is_durable_before_later_metadata_failure() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(10, &[], &[], None).unwrap();
            store.inject_generation_marker_failure();
            let error = store.persist_generation().unwrap_err();
            assert!(error.to_string().contains("generation marker"));
            assert_eq!(store.durable_slot(), 10);
            store
                .record_bank_hash_mismatch(10, [1u8; 32], [2u8; 32])
                .unwrap();
        }
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Poisoned { .. })
        ));
    }

    #[test]
    fn mismatch_after_durable_frontier_refuses_new_persist_but_keeps_safe_generation() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(10, &[], &[], None).unwrap();
            store.persist_generation().unwrap();
            store.commit_slot(11, &[], &[], None).unwrap();
            store
                .record_bank_hash_mismatch(11, [1u8; 32], [2u8; 32])
                .unwrap();
            assert!(matches!(
                store.persist_on_shutdown(),
                Err(StoreError::Poisoned { .. })
            ));
            assert!(!meta_dir(dir.path()).join(POISON_FILE).exists());
        }

        // Slot 10 predates the mismatch and remains a valid fast-restart point.
        let store = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(store.bank_slot(), 10);
    }

    #[test]
    fn mismatch_at_durable_frontier_poison_refuses_resume() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(10, &[], &[], None).unwrap();
            store.persist_generation().unwrap();
            store
                .record_bank_hash_mismatch(10, [1u8; 32], [2u8; 32])
                .unwrap();
            assert!(meta_dir(dir.path()).join(POISON_FILE).exists());
            assert!(dir.path().join(POISONED_STATE_FILE).exists());
        }
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Poisoned { .. })
        ));
    }

    #[test]
    fn mismatch_attempts_other_poison_paths_after_dirty_marker_failure() {
        let dir = tempdir().unwrap();
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store.commit_slot(10, &[], &[], None).unwrap();
            store.persist_generation().unwrap();
            fs::remove_file(delta_dir(dir.path()).join(DIRTY_FILE)).unwrap();

            let error = store
                .record_bank_hash_mismatch(10, [1u8; 32], [2u8; 32])
                .unwrap_err();
            assert!(error.to_string().contains("evidence is incomplete"));
            assert!(meta_dir(dir.path()).join(POISON_FILE).exists());
            assert!(dir.path().join(POISONED_STATE_FILE).exists());
        }
        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Poisoned { .. })
        ));
    }

    #[test]
    fn mismatch_racing_generation_is_either_unpublished_or_poisoned() {
        use std::sync::{Arc, Barrier};

        for _ in 0..32 {
            let dir = tempdir().unwrap();
            let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
            store.commit_slot(10, &[], &[], None).unwrap();
            store.persist_generation().unwrap();
            store.commit_slot(11, &[], &[], None).unwrap();

            let start = Arc::new(Barrier::new(3));
            let persist_store = store.clone();
            let persist_start = start.clone();
            let persist = std::thread::spawn(move || {
                persist_start.wait();
                persist_store.persist_generation()
            });
            let mismatch_store = store.clone();
            let mismatch_start = start.clone();
            let mismatch = std::thread::spawn(move || {
                mismatch_start.wait();
                mismatch_store.record_bank_hash_mismatch(11, [1u8; 32], [2u8; 32])
            });
            start.wait();
            let persist_result = persist.join().unwrap();
            mismatch.join().unwrap().unwrap();

            if store.durable_slot() == 11 {
                assert_eq!(inspect_dirty(dir.path()).unwrap(), DirtyState::Poisoned);
                assert!(dir.path().join(POISONED_STATE_FILE).exists());
            } else {
                assert_eq!(store.durable_slot(), 10);
                assert!(
                    persist_result.is_err(),
                    "mismatch-first must refuse publish"
                );
                assert_ne!(inspect_dirty(dir.path()).unwrap(), DirtyState::Poisoned);
            }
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
        drop(first);
        AccountsStore::open(dir.path()).unwrap();
    }
}
