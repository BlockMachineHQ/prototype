//! `AccountsStore` — single-version account store over an immutable mmap'd
//! snapshot base (`base.rs`) plus a bounded slab/free-list delta (`delta.rs`).
//! No rocksdb, no fork/version machinery: bm's confirmation-gated linear fork
//! choice hands the store only canonical-chain slots, so exactly one version
//! per pubkey suffices.
//!
//! Read path: `delta` (live record or tombstone) then `base`. Write path:
//! write into a delta slab slot (recycling freed slots). Durability is
//! Ctrl+C-only — `persist_on_shutdown`
//! writes one atomic `state.bin` (bank_slot + resume checkpoint + the delta
//! index/segments). After an UNCLEAN exit (`kill -9`, crash) the prior
//! `state.bin` is stale/UNSAFE to resume from (audit P0-4): delta slot reuse +
//! segment unlink mutate the mmap state underneath it, and `commit_slot` is not
//! failure-atomic — the safe fallback is a pristine open of the bootstrap base
//! (or re-extract).

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::base::{self, Base, IndexEntry};
use crate::delta::{Delta, DeltaSnapshot, DeltaStats, Lookup};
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
pub(crate) const SCHEMA_VERSION: u32 = 7;

const STATE_FILE: &str = "state.bin";

/// Owned read result. `data` is copied out of the mmap (no decompress).
pub struct AccountView {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: Vec<u8>,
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
    /// + `block_height`). Empty on a pre-epoch-boundary checkpoint; the reader
    /// treats absent/empty as "reseed from manifest".
    pub running_state: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredCheckpoint {
    lt_hash: Vec<u8>,
    bank_hashes: Vec<u8>,
    recent_blockhashes: Vec<u8>,
    // MANDATORY as of schema v7 (no `#[serde(default)]` leniency): a checkpoint
    // without running state cannot be resumed safely — the old manifest fallback
    // silently reseeded snapshot-slot capitalization/block-height (audit P0-6).
    running_state: Vec<u8>,
}

impl From<&Checkpoint> for StoredCheckpoint {
    fn from(c: &Checkpoint) -> Self {
        StoredCheckpoint {
            lt_hash: c.lt_hash.clone(),
            bank_hashes: c.bank_hashes.clone(),
            recent_blockhashes: c.recent_blockhashes.clone(),
            running_state: c.running_state.clone(),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct StoredState {
    bank_slot: u64,
    checkpoint: Option<StoredCheckpoint>,
    delta: DeltaSnapshot,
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
    checkpoint: Mutex<Option<StoredCheckpoint>>,
}

impl AccountsStore {
    /// Open (or create) a store rooted at `dir`. Returns an empty store
    /// (`bank_slot() == 0`) for a directory that was never bootstrapped.
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        fs::create_dir_all(meta_dir(dir))?;
        fs::create_dir_all(delta_dir(dir))?;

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
        let (bank_slot, checkpoint, delta) = if state_path.exists() {
            let state: StoredState = bincode::deserialize(&fs::read(&state_path)?)?;
            let delta = Delta::restore(&delta_dir(dir), state.delta)?;
            (state.bank_slot, state.checkpoint, delta)
        } else {
            let bank_slot = match fs::read(meta_dir(dir).join("bank_slot")) {
                Ok(bytes) => parse_u64_le(&bytes)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                Err(e) => return Err(e.into()),
            };
            let delta = Delta::create(&delta_dir(dir))?;
            (bank_slot, None, delta)
        };

        Ok(Self {
            dir: dir.to_path_buf(),
            base,
            base_count,
            delta,
            bank_slot: AtomicU64::new(bank_slot),
            checkpoint: Mutex::new(checkpoint),
        })
    }

    pub fn bank_slot(&self) -> Slot {
        self.bank_slot.load(Ordering::Relaxed)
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

    /// Is the account currently resolvable (live in the delta, or present in
    /// the base and not tombstoned)?
    fn present(&self, pubkey: &Pubkey) -> bool {
        match self.delta.peek_present(pubkey.as_array()) {
            Some(live) => live,
            None => self.base_contains(pubkey),
        }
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
            if is_live {
                if let Lookup::Found(view) = self.delta.get(&Pubkey::new_from_array(key))? {
                    if owners_set.contains(&view.owner) {
                        out.push((view.pubkey, view));
                    }
                }
            }
        }
        if let Some(base) = &self.base {
            base.scan_owned(&seen, &owners_set, &mut out)?;
        }
        Ok(out)
    }

    /// Apply one rooted replay commit. Appends writes to the delta, tombstones
    /// deletes (and zero-lamport writes), advances `bank_slot`, and stashes the
    /// resume checkpoint in RAM (persisted at shutdown).
    pub fn commit_slot(
        &self,
        bank_slot: Slot,
        writes: &[AccountWrite<'_>],
        deletes: &[Pubkey],
        checkpoint: Option<&Checkpoint>,
    ) -> Result<()> {
        let mut encoded = Vec::new();

        for pubkey in deletes {
            self.apply_delete(pubkey);
        }

        for write in writes {
            if write.lamports == 0 {
                self.apply_delete(&write.pubkey);
                continue;
            }
            encode::write_record(
                &mut encoded,
                write.lamports,
                write.rent_epoch,
                write.owner.as_array(),
                write.executable,
                write.data,
            );
            // `put` returns the pre-write delta state, so the old per-write
            // `present()` probe (an extra shard read-lock + a base bisect for
            // every delta-absent key) is gone; only a key absent from the delta
            // consults the base.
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
        }
        Ok(())
    }

    fn apply_delete(&self, pubkey: &Pubkey) {
        if self.present(pubkey) {
            self.delta.tombstone(pubkey.as_array());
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
        self.checkpoint.lock().unwrap().as_ref().map(|c| c.lt_hash.clone())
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
    /// checkpoint as of schema v7 (pre-blob checkpoints are rejected at open by
    /// the version bump); an empty blob on a present checkpoint is a corruption
    /// signal the caller must refuse, never a "reseed from manifest" hint.
    pub fn running_state_blob(&self) -> Option<Vec<u8>> {
        self.checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.running_state.clone())
    }

    /// Finish a clean exit: msync the delta segments, then atomically write one
    /// `state.bin` carrying bank_slot + the resume checkpoint + the delta
    /// index/segments. Called once, after the flush worker has drained.
    pub fn persist_on_shutdown(&self) -> Result<()> {
        self.delta.flush_segments()?;
        let state = StoredState {
            bank_slot: self.bank_slot(),
            checkpoint: self.checkpoint.lock().unwrap().clone(),
            delta: self.delta.snapshot(),
        };
        let bytes = bincode::serialize(&state)?;
        let tmp = self.dir.join("state.bin.tmp");
        fs::write(&tmp, &bytes)?;
        File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, self.dir.join(STATE_FILE))?;
        Ok(())
    }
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

    /// Schema v7 exists to reject pre-`running_state` checkpoints at open
    /// (audit P0-6 / Backlog #3): a v6 store's state.bin may carry a forward
    /// checkpoint without running capitalization/block-height, which cannot be
    /// resumed safely — rebuild, never migrate.
    #[test]
    fn v6_store_fails_open_running_state_now_mandatory() {
        let dir = tempdir().unwrap();
        AccountsStore::open(dir.path()).unwrap();
        fs::write(meta_dir(dir.path()).join("version"), 6u32.to_le_bytes()).unwrap();
        match AccountsStore::open(dir.path()) {
            Err(StoreError::SchemaMismatch { found, expected }) => {
                assert_eq!(found, 6);
                assert_eq!(expected, 7);
            }
            Err(other) => panic!("expected SchemaMismatch, got error {other:?}"),
            Ok(_) => panic!("expected SchemaMismatch, got Ok(_)"),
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

        let mut got = store
            .accounts_by_owner(&[stake_owner, vote_owner])
            .unwrap();
        got.sort_by_key(|(pk, _)| *pk);
        let mut want = vec![(s1, 10u64), (v1, 30u64)];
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
        let view = store.get(&pk).unwrap().expect("survives reopen");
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
            let off = push_av_record(&mut av, &pk, i as u64 + 1, i as u64, &owner, i % 9 == 0, &data);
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
            entries.sort_by(|a, b| a.pubkey.cmp(&b.pubkey));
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
        assert_eq!(store.get(&pk0).unwrap().unwrap().lamports, 777);
        assert_eq!(store.len(), 1500); // overwrote a base account, no net change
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
}
