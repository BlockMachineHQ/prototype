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

use std::collections::HashMap;
use std::fmt::Formatter;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, RwLock};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{Error as _, SeqAccess, Visitor},
};
use solana_account::{Account, AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use bm_replay::ports::{
    AccountReader, MAX_CHECKPOINT_SECTION_BYTES, MAX_CHECKPOINT_SECTION_NAME_BYTES,
    MAX_CHECKPOINT_SECTIONS, MAX_CHECKPOINT_SECTIONS_BYTES, ReplayState, ReplayStateError,
    ReplayStateUpdate, VersionedAccount,
};

use crate::base::{self, Base, IndexEntry};
use crate::delta::{Delta, DeltaSnapshot, DeltaStats, Lookup};
use crate::encode;
use crate::error::{Result, StoreError};
use crate::read_cache::ReadCache;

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
/// v8: `state.bin` is wrapped in a typed state envelope (schema version +
/// store identity + blake3 payload checksum, audit P0-4 / Backlog #8) and
/// checkpoints carry named extension `sections` (forward-extensible without a
/// schema bump). A v7 `state.bin` fails at open → rebuild.
/// v9: base indexes and delta records carry exact per-account modification slots.
/// v10: checkpoint extension sections use the bounded canonical lexical encoding.
pub(crate) const SCHEMA_VERSION: u32 = 10;

const STATE_FILE: &str = "state.bin";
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
const MAX_STATE_PAYLOAD_BYTES: u64 = 16 * 1024 * 1024 * 1024;
pub(crate) const MAX_LT_HASH_CHECKPOINT_BYTES: usize = 64 * 1024;
pub(crate) const MAX_BANK_HASHES_CHECKPOINT_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_RECENT_BLOCKHASHES_CHECKPOINT_BYTES: usize = 64 * 1024;
pub(crate) const MAX_RUNNING_STATE_CHECKPOINT_BYTES: usize = 64 * 1024;

/// Owned read result. `data` is copied out of the mmap (no decompress).
pub struct AccountView {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: Vec<u8>,
    pub modified_slot: Slot,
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

pub(crate) struct AccountWrite<'a> {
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
pub(crate) struct Checkpoint {
    pub lt_hash: Vec<u8>,
    pub bank_hashes: Vec<u8>,
    pub recent_blockhashes: Vec<u8>,
    /// Epoch-boundary running state (`bm_replay` encodes running `capitalization`
    /// + `block_height`).
    ///
    /// Mandatory and nonempty under schema v8; the replay reader rejects an
    /// absent, empty, or corrupt value rather than reseeding from the manifest.
    pub running_state: Vec<u8>,
    /// Named opaque extension sections, persisted verbatim with the checkpoint.
    /// Forward-extensible without a schema bump: a reader ignores names it does
    /// not know. Consumers: the oracle's pending-reconciliation state (Backlog
    /// #6); the status cache lands here later (Backlog #13).
    pub(crate) sections: Vec<(String, Vec<u8>)>,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredCheckpoint {
    #[serde(deserialize_with = "deserialize_lt_hash_checkpoint")]
    lt_hash: Vec<u8>,
    #[serde(deserialize_with = "deserialize_bank_hashes_checkpoint")]
    bank_hashes: Vec<u8>,
    #[serde(deserialize_with = "deserialize_recent_blockhashes_checkpoint")]
    recent_blockhashes: Vec<u8>,
    // MANDATORY under schema v8 (no `#[serde(default)]` leniency): a checkpoint
    // without running state cannot be resumed safely — the old manifest fallback
    // silently reseeded snapshot-slot capitalization/block-height (audit P0-6).
    #[serde(deserialize_with = "deserialize_running_state_checkpoint")]
    running_state: Vec<u8>,
    #[serde(
        serialize_with = "serialize_checkpoint_sections",
        deserialize_with = "deserialize_checkpoint_sections"
    )]
    sections: Vec<(String, Vec<u8>)>,
}

fn deserialize_bounded_bytes<'de, D, const MAX: usize>(
    deserializer: D,
    label: &'static str,
) -> std::result::Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    struct BoundedBytesVisitor<const MAX: usize> {
        label: &'static str,
    }

    impl<'de, const MAX: usize> Visitor<'de> for BoundedBytesVisitor<MAX> {
        type Value = Vec<u8>;

        fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "{} with at most {MAX} bytes", self.label)
        }

        fn visit_seq<A>(self, mut sequence: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let declared = sequence
                .size_hint()
                .ok_or_else(|| A::Error::custom(format!("{} length is absent", self.label)))?;
            if declared > MAX {
                return Err(A::Error::custom(format!(
                    "{} has {declared} bytes, limit is {MAX}",
                    self.label
                )));
            }
            // Never reserve an untrusted declared length. The decoder proves a
            // byte remains before each push, so truncated forged lengths cannot
            // cause their claimed allocation.
            let mut bytes = Vec::new();
            while let Some(byte) = sequence.next_element()? {
                if bytes.len() == declared {
                    return Err(A::Error::custom(format!(
                        "{} exceeds its declared length",
                        self.label
                    )));
                }
                bytes.push(byte);
            }
            if bytes.len() != declared {
                return Err(A::Error::custom(format!("{} is truncated", self.label)));
            }
            Ok(bytes)
        }
    }

    deserializer.deserialize_seq(BoundedBytesVisitor::<MAX> { label })
}

macro_rules! bounded_checkpoint_deserializer {
    ($name:ident, $max:ident, $label:literal) => {
        fn $name<'de, D>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserialize_bounded_bytes::<D, $max>(deserializer, $label)
        }
    };
}

bounded_checkpoint_deserializer!(
    deserialize_lt_hash_checkpoint,
    MAX_LT_HASH_CHECKPOINT_BYTES,
    "lt_hash checkpoint"
);
bounded_checkpoint_deserializer!(
    deserialize_bank_hashes_checkpoint,
    MAX_BANK_HASHES_CHECKPOINT_BYTES,
    "bank_hashes checkpoint"
);
bounded_checkpoint_deserializer!(
    deserialize_recent_blockhashes_checkpoint,
    MAX_RECENT_BLOCKHASHES_CHECKPOINT_BYTES,
    "recent_blockhashes checkpoint"
);
bounded_checkpoint_deserializer!(
    deserialize_running_state_checkpoint,
    MAX_RUNNING_STATE_CHECKPOINT_BYTES,
    "running_state checkpoint"
);

const MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES: usize = MAX_CHECKPOINT_SECTIONS_BYTES
    + MAX_CHECKPOINT_SECTIONS * (1 + std::mem::size_of::<u32>())
    + std::mem::size_of::<u16>();

fn encode_checkpoint_sections(
    sections: &[(String, Vec<u8>)],
) -> std::result::Result<Vec<u8>, String> {
    if sections.len() > MAX_CHECKPOINT_SECTIONS {
        return Err(format!(
            "checkpoint has {} sections, limit is {MAX_CHECKPOINT_SECTIONS}",
            sections.len()
        ));
    }
    let aggregate = sections.iter().try_fold(0usize, |total, (name, data)| {
        validate_checkpoint_section(name, data.len())?;
        total
            .checked_add(name.len())
            .and_then(|bytes| bytes.checked_add(data.len()))
            .ok_or_else(|| "checkpoint section byte count overflow".to_string())
    })?;
    if aggregate > MAX_CHECKPOINT_SECTIONS_BYTES {
        return Err(format!(
            "checkpoint sections retain {aggregate} bytes, limit is {MAX_CHECKPOINT_SECTIONS_BYTES}"
        ));
    }
    if !sections.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("checkpoint section names must be unique and lexically ordered".into());
    }
    let capacity = aggregate
        .checked_add(sections.len() * (1 + std::mem::size_of::<u32>()))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<u16>()))
        .ok_or_else(|| "checkpoint section encoding size overflow".to_string())?;
    let mut encoded = Vec::with_capacity(capacity);
    encoded.extend_from_slice(&(sections.len() as u16).to_le_bytes());
    for (name, data) in sections {
        encoded.push(name.len() as u8);
        encoded.extend_from_slice(name.as_bytes());
        encoded.extend_from_slice(&(data.len() as u32).to_le_bytes());
        encoded.extend_from_slice(data);
    }
    Ok(encoded)
}

fn validate_checkpoint_section(name: &str, data_len: usize) -> std::result::Result<(), String> {
    if name.is_empty()
        || name.len() > MAX_CHECKPOINT_SECTION_NAME_BYTES
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(format!("invalid checkpoint section name {name:?}"));
    }
    if data_len > MAX_CHECKPOINT_SECTION_BYTES {
        return Err(format!(
            "checkpoint section {name} has {data_len} bytes, limit is {MAX_CHECKPOINT_SECTION_BYTES}"
        ));
    }
    Ok(())
}

fn decode_checkpoint_sections(
    encoded: &[u8],
) -> std::result::Result<Vec<(String, Vec<u8>)>, String> {
    if encoded.len() < 2 {
        return Err("checkpoint section encoding is truncated".into());
    }
    let count = u16::from_le_bytes([encoded[0], encoded[1]]) as usize;
    if count > MAX_CHECKPOINT_SECTIONS {
        return Err(format!(
            "checkpoint has {count} sections, limit is {MAX_CHECKPOINT_SECTIONS}"
        ));
    }
    let mut cursor = 2usize;
    let mut aggregate = 0usize;
    let mut descriptors = Vec::with_capacity(count);
    let mut previous_name: Option<&[u8]> = None;
    for _ in 0..count {
        let name_len = *encoded
            .get(cursor)
            .ok_or_else(|| "checkpoint section name length is truncated".to_string())?
            as usize;
        cursor += 1;
        let name_end = cursor
            .checked_add(name_len)
            .ok_or_else(|| "checkpoint section name length overflow".to_string())?;
        let name = encoded
            .get(cursor..name_end)
            .ok_or_else(|| "checkpoint section name is truncated".to_string())?;
        cursor = name_end;
        let data_len_end = cursor
            .checked_add(4)
            .ok_or_else(|| "checkpoint section data length overflow".to_string())?;
        let data_len_bytes: [u8; 4] = encoded
            .get(cursor..data_len_end)
            .ok_or_else(|| "checkpoint section data length is truncated".to_string())?
            .try_into()
            .expect("checked four-byte slice");
        cursor = data_len_end;
        let data_len = u32::from_le_bytes(data_len_bytes) as usize;
        let data_end = cursor
            .checked_add(data_len)
            .ok_or_else(|| "checkpoint section data length overflow".to_string())?;
        encoded
            .get(cursor..data_end)
            .ok_or_else(|| "checkpoint section data is truncated".to_string())?;
        let name_str = std::str::from_utf8(name)
            .map_err(|_| "checkpoint section name is not ASCII".to_string())?;
        validate_checkpoint_section(name_str, data_len)?;
        if previous_name.is_some_and(|previous| previous >= name) {
            return Err("checkpoint section names are duplicate or not lexically ordered".into());
        }
        aggregate = aggregate
            .checked_add(name_len)
            .and_then(|bytes| bytes.checked_add(data_len))
            .ok_or_else(|| "checkpoint section aggregate length overflow".to_string())?;
        if aggregate > MAX_CHECKPOINT_SECTIONS_BYTES {
            return Err(format!(
                "checkpoint sections retain {aggregate} bytes, limit is {MAX_CHECKPOINT_SECTIONS_BYTES}"
            ));
        }
        descriptors.push((cursor - 4 - name_len, name_len, cursor, data_len));
        previous_name = Some(name);
        cursor = data_end;
    }
    if cursor != encoded.len() {
        return Err("checkpoint section encoding has trailing bytes".into());
    }
    let mut sections = Vec::with_capacity(count);
    for (name_offset, name_len, data_offset, data_len) in descriptors {
        let name = std::str::from_utf8(&encoded[name_offset..name_offset + name_len])
            .expect("validated checkpoint section name")
            .to_owned();
        sections.push((name, encoded[data_offset..data_offset + data_len].to_vec()));
    }
    Ok(sections)
}

fn serialize_checkpoint_sections<S>(
    sections: &[(String, Vec<u8>)],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let encoded = encode_checkpoint_sections(sections).map_err(serde::ser::Error::custom)?;
    serializer.serialize_bytes(&encoded)
}

struct BoundedCheckpointSectionBytes(Vec<u8>);

impl<'de> Deserialize<'de> for BoundedCheckpointSectionBytes {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct BytesVisitor;

        impl<'de> Visitor<'de> for BytesVisitor {
            type Value = BoundedCheckpointSectionBytes;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
                write!(
                    formatter,
                    "at most {MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES} checkpoint bytes"
                )
            }

            fn visit_seq<A>(self, mut sequence: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let len = sequence.size_hint().ok_or_else(|| {
                    A::Error::custom("checkpoint section encoding has no declared length")
                })?;
                if len > MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES {
                    return Err(A::Error::custom(format!(
                        "checkpoint section encoding has {len} bytes, limit is {MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES}"
                    )));
                }
                let mut bytes = Vec::with_capacity(len);
                while let Some(byte) = sequence.next_element()? {
                    if bytes.len() == MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES {
                        return Err(A::Error::custom(format!(
                            "checkpoint section encoding exceeds {MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES} bytes"
                        )));
                    }
                    bytes.push(byte);
                }
                Ok(BoundedCheckpointSectionBytes(bytes))
            }
        }

        deserializer.deserialize_seq(BytesVisitor)
    }
}

fn deserialize_checkpoint_sections<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<(String, Vec<u8>)>, D::Error>
where
    D: Deserializer<'de>,
{
    let encoded = BoundedCheckpointSectionBytes::deserialize(deserializer)?;
    decode_checkpoint_sections(&encoded.0).map_err(D::Error::custom)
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

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
struct StoredState {
    bank_slot: u64,
    checkpoint: Option<StoredCheckpoint>,
    delta: DeltaSnapshot,
}

#[derive(Serialize)]
struct StoredStateRef<'a> {
    bank_slot: u64,
    checkpoint: Option<&'a StoredCheckpoint>,
    delta: crate::delta::DeltaSnapshotRef<'a>,
}

/// Typed envelope around the persisted `state.bin` payload (audit P0-4 /
/// Backlog #8). Everything needed to REFUSE a wrong / corrupt / foreign state
/// file before decoding the payload: the schema version (duplicated from
/// `meta/version` so the file validates standalone), the bank slot it captures,
/// the identity of the store instance that wrote it, and a blake3 checksum of
/// the payload bytes.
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
    pub(crate) logical: RwLock<LogicalState>,
    max_dirty_suffix_bytes: AtomicU64,
    publication_pressure: Mutex<PublicationPressure>,
    publication_wake: Condvar,
    read_cache: Mutex<Option<ReadCache>>,
    metrics: StoreMetrics,
    store_id: [u8; 16],
    /// Exclusive advisory flock on `meta/lock`, held for the store's lifetime
    /// (released on drop). Never read — existence IS the mechanism.
    _lock: File,
}

pub(crate) struct LogicalState {
    pub(crate) frontier: Slot,
    pub(crate) bytes: usize,
    pub(crate) accounts: HashMap<Pubkey, VersionedAccount>,
}

const HASH_TABLE_ENTRY_OVERHEAD: usize = 32;

fn projected_hash_capacity(entries: usize) -> Option<usize> {
    if entries == 0 {
        return Some(0);
    }
    entries.checked_next_power_of_two()?.checked_mul(2)
}

pub(crate) fn logical_resident_bytes(payload_bytes: usize, map_capacity: usize) -> Option<usize> {
    // `HashMap::capacity` survives retain/clear and excludes control bytes. Two
    // charged buckets per reported usable slot plus explicit overhead covers
    // hashbrown's backing buckets, control table, and allocator rounding.
    let buckets = map_capacity.checked_mul(2)?;
    payload_bytes.checked_add(buckets.checked_mul(
        std::mem::size_of::<(Pubkey, VersionedAccount)>() + HASH_TABLE_ENTRY_OVERHEAD,
    )?)
}

enum PublicationState {
    Unconfigured,
    Running,
    Failed(String),
    Closed,
}

struct PublicationPressure {
    generation: u64,
    admitted_frontier: Slot,
    published_frontier: Slot,
    state: PublicationState,
}

#[derive(Default)]
struct StoreMetrics {
    get_hot: AtomicU64,
    get_base: AtomicU64,
    cache_hit: AtomicU64,
    cache_miss: AtomicU64,
    cache_evicts: AtomicU64,
    cache_seed: AtomicU64,
    slots_committed: AtomicU64,
    accounts_written: AtomicU64,
    commit_ns: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StoreMetricsSnapshot {
    pub get_hot: u64,
    pub get_base: u64,
    pub cache_hit: u64,
    pub cache_miss: u64,
    pub cache_evicts: u64,
    pub cache_seed: u64,
    pub slots_committed: u64,
    pub accounts_written: u64,
    pub commit_ns: u64,
}

pub(crate) fn versioned_size(account: &VersionedAccount) -> usize {
    std::mem::size_of::<Pubkey>()
        + std::mem::size_of::<VersionedAccount>()
        + account.account.data().len()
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
            logical: RwLock::new(LogicalState {
                frontier: bank_slot,
                bytes: 0,
                accounts: HashMap::new(),
            }),
            max_dirty_suffix_bytes: AtomicU64::new(1024 * 1024 * 1024),
            publication_pressure: Mutex::new(PublicationPressure {
                generation: 0,
                admitted_frontier: bank_slot,
                published_frontier: bank_slot,
                state: PublicationState::Unconfigured,
            }),
            publication_wake: Condvar::new(),
            read_cache: Mutex::new(None),
            metrics: StoreMetrics::default(),
            store_id,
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

    /// Is the account currently resolvable (live in the delta, or present in
    /// the base and not tombstoned)?
    fn present(&self, pubkey: &Pubkey) -> bool {
        match self.delta.peek_present(pubkey.as_array()) {
            Some(live) => live,
            None => self.base_contains(pubkey),
        }
    }

    pub fn get(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
        if let Some(versioned) = self.logical.read().unwrap().accounts.get(pubkey).cloned() {
            self.metrics.get_hot.fetch_add(1, Ordering::Relaxed);
            return Ok(
                (versioned.account.lamports() != 0).then(|| account_view(*pubkey, versioned))
            );
        }
        self.metrics.get_base.fetch_add(1, Ordering::Relaxed);
        let mut cache_guard = self.read_cache.lock().unwrap();
        let Some(cache) = cache_guard.as_mut() else {
            drop(cache_guard);
            return self.get_durable(pubkey);
        };
        if let Some(account) = cache.get(pubkey) {
            self.metrics.cache_hit.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(account_view(*pubkey, account)));
        }
        self.metrics.cache_miss.fetch_add(1, Ordering::Relaxed);
        // Keep the cache lock through the authoritative read and fill. Durable
        // publication takes the same lock while invalidating affected keys, so
        // an older in-flight read cannot install stale data after publication.
        let view = self.get_durable(pubkey)?;
        if let Some(view) = &view {
            let versioned = VersionedAccount {
                account: AccountSharedData::from(Account {
                    lamports: view.lamports,
                    data: view.data.clone(),
                    owner: view.owner,
                    executable: view.executable,
                    rent_epoch: view.rent_epoch,
                }),
                modified_slot: view.modified_slot,
            };
            let evicted = cache.insert(*pubkey, versioned);
            self.metrics
                .cache_evicts
                .fetch_add(evicted, Ordering::Relaxed);
        }
        Ok(view)
    }

    fn get_durable(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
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
        let logical = self.logical.read().unwrap();
        let owners_set: std::collections::HashSet<Pubkey> = owners.iter().copied().collect();
        let mut out: Vec<(Pubkey, AccountView)> = Vec::new();
        // Logical state shadows every publication candidate and durable tier.
        // Track every newer key, including tombstones and owner transitions, so
        // each older tier can contribute at most one still-visible account.
        let mut seen: std::collections::HashSet<[u8; 32]> = logical
            .accounts
            .keys()
            .map(|pubkey| *pubkey.as_array())
            .collect();
        for (pubkey, versioned) in &logical.accounts {
            if versioned.account.lamports() != 0 && owners_set.contains(versioned.account.owner()) {
                out.push((*pubkey, account_view(*pubkey, versioned.clone())));
            }
        }
        for (key, is_live) in self.delta.index_snapshot() {
            if !seen.insert(key) {
                continue;
            }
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

    pub fn set_max_dirty_suffix_bytes(&self, bytes: usize) {
        assert!(bytes > 0, "dirty suffix byte bound must be nonzero");
        assert!(
            u64::try_from(bytes).is_ok(),
            "dirty suffix byte bound exceeds u64"
        );
        self.max_dirty_suffix_bytes
            .store(bytes as u64, Ordering::Release);
    }

    pub(crate) fn start_publication(&self, bytes: usize) -> Result<()> {
        self.set_max_dirty_suffix_bytes(bytes);
        let mut pressure = self.publication_pressure.lock().unwrap();
        if !matches!(pressure.state, PublicationState::Unconfigured) {
            return Err(StoreError::Corrupt(
                "store publication service was configured more than once".into(),
            ));
        }
        pressure.state = PublicationState::Running;
        pressure.generation = pressure.generation.wrapping_add(1);
        self.publication_wake.notify_all();
        Ok(())
    }

    pub(crate) fn publication_progress(&self, slot: Slot) {
        let mut pressure = self.publication_pressure.lock().unwrap();
        pressure.published_frontier = pressure.published_frontier.max(slot);
        pressure.generation = pressure.generation.wrapping_add(1);
        self.publication_wake.notify_all();
    }

    pub(crate) fn publication_admitted(&self, slot: Slot) {
        let mut pressure = self.publication_pressure.lock().unwrap();
        pressure.admitted_frontier = pressure.admitted_frontier.max(slot);
        pressure.generation = pressure.generation.wrapping_add(1);
        self.publication_wake.notify_all();
    }

    pub(crate) fn publication_failed(&self, error: String) {
        let mut pressure = self.publication_pressure.lock().unwrap();
        pressure.state = PublicationState::Failed(error);
        pressure.generation = pressure.generation.wrapping_add(1);
        self.publication_wake.notify_all();
    }

    pub(crate) fn publication_closed(&self) {
        let mut pressure = self.publication_pressure.lock().unwrap();
        if !matches!(pressure.state, PublicationState::Failed(_)) {
            pressure.state = PublicationState::Closed;
        }
        pressure.generation = pressure.generation.wrapping_add(1);
        self.publication_wake.notify_all();
    }

    pub fn set_read_cache_bytes(&self, bytes: usize) {
        *self.read_cache.lock().unwrap() = (bytes > 0).then(|| ReadCache::new(bytes));
    }

    pub fn dirty_suffix_bytes(&self) -> usize {
        let logical = self.logical.read().unwrap();
        logical_resident_bytes(logical.bytes, logical.accounts.capacity()).unwrap_or(usize::MAX)
    }

    pub fn dirty_suffix_accounts(&self) -> usize {
        self.logical.read().unwrap().accounts.len()
    }

    pub fn metrics_snapshot(&self) -> StoreMetricsSnapshot {
        let metrics = &self.metrics;
        StoreMetricsSnapshot {
            get_hot: metrics.get_hot.load(Ordering::Relaxed),
            get_base: metrics.get_base.load(Ordering::Relaxed),
            cache_hit: metrics.cache_hit.load(Ordering::Relaxed),
            cache_miss: metrics.cache_miss.load(Ordering::Relaxed),
            cache_evicts: metrics.cache_evicts.load(Ordering::Relaxed),
            cache_seed: metrics.cache_seed.load(Ordering::Relaxed),
            slots_committed: metrics.slots_committed.load(Ordering::Relaxed),
            accounts_written: metrics.accounts_written.load(Ordering::Relaxed),
            commit_ns: metrics.commit_ns.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn record_publication_commit(&self, slots: u64, accounts: u64, elapsed_ns: u64) {
        self.metrics
            .slots_committed
            .fetch_add(slots, Ordering::Relaxed);
        self.metrics
            .accounts_written
            .fetch_add(accounts, Ordering::Relaxed);
        self.metrics
            .commit_ns
            .fetch_add(elapsed_ns, Ordering::Relaxed);
    }

    pub(crate) fn reclaim_published_logical(&self, slot: Slot) {
        let mut logical = self.logical.write().unwrap();
        let old_accounts = std::mem::take(&mut logical.accounts);
        let mut retained = HashMap::new();
        let mut retained_bytes = 0usize;
        let mut cache = self.read_cache.lock().unwrap();
        let mut seeded = 0u64;
        let mut evicted = 0u64;
        for (pubkey, account) in old_accounts {
            if account.modified_slot > slot {
                retained_bytes = retained_bytes.saturating_add(versioned_size(&account));
                retained.insert(pubkey, account);
            } else if account.account.lamports() != 0
                && let Some(cache) = cache.as_mut()
            {
                evicted = evicted.saturating_add(cache.insert(pubkey, account));
                seeded = seeded.saturating_add(1);
            }
        }
        retained.shrink_to_fit();
        logical.accounts = retained;
        logical.bytes = retained_bytes;
        self.metrics.cache_seed.fetch_add(seeded, Ordering::Relaxed);
        self.metrics
            .cache_evicts
            .fetch_add(evicted, Ordering::Relaxed);
    }

    pub(crate) fn generation_scratch_bytes(&self) -> Option<usize> {
        self.delta.snapshot_scratch_bytes()
    }

    /// Apply one rooted replay commit **transactionally** (audit P0-4B /
    /// Backlog #8). Phase 1 reserves + writes every record without touching the
    /// index — a failure (disk exhaustion, segment-create I/O error) releases
    /// the reservations and leaves account/index state at the prior slot.
    /// Phase 2 publishes: index repoints + tombstones, pure in-memory and
    /// infallible. `bank_slot` and the RAM checkpoint advance only on success.
    pub(crate) fn commit_slot(
        &self,
        bank_slot: Slot,
        writes: &[AccountWrite<'_>],
        deletes: &[Pubkey],
        checkpoint: Option<&Checkpoint>,
    ) -> Result<()> {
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

        // Phase 2 — publish. Invalidation shares the cache lock with cache
        // fills, preventing an older durable read from filling after this slot
        // becomes visible. `writes`/`deletes` key sets are disjoint (the
        // overlay drains a pubkey-keyed map), so ordering between them is
        // immaterial; keep the historical delete-then-write order.
        let mut cache = self.read_cache.lock().unwrap();
        if let Some(cache) = cache.as_mut() {
            for pubkey in deletes {
                cache.remove(pubkey);
            }
            for write in writes {
                cache.remove(&write.pubkey);
            }
        }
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
        drop(cache);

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
    /// checkpoint under schema v8 (pre-blob checkpoints are rejected at open by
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

    /// Finish a clean exit: msync the delta segments, then atomically write one
    /// `state.bin` — a checksummed envelope carrying bank_slot + the
    /// resume checkpoint + the delta index/segments — and fsync the directory so
    /// the rename itself is durable. Called once, after the flush worker drained.
    pub fn persist_generation(&self) -> Result<()> {
        self.persist_state(false)
    }

    pub fn persist_on_shutdown(&self) -> Result<()> {
        self.persist_state(true)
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
        let mut counter = HashCountWriter::default();
        bincode::serialize_into(&mut counter, &state)?;
        let payload_len = counter.bytes;
        let checksum = *counter.hasher.finalize().as_bytes();
        let tmp = self.dir.join("state.bin.tmp");
        let mut file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        file.write_all(&SCHEMA_VERSION.to_le_bytes())?;
        file.write_all(&bank_slot.to_le_bytes())?;
        file.write_all(&self.store_id)?;
        file.write_all(&checksum)?;
        file.write_all(&payload_len.to_le_bytes())?;
        bincode::serialize_into(&mut file, &state)?;
        file.sync_all()?;
        fs::rename(&tmp, self.dir.join(STATE_FILE))?;
        // Without the directory fsync the rename can be lost by a crash shortly
        // after a "clean" shutdown, resurrecting the previous state.bin.
        File::open(&self.dir)?.sync_all()?;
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
        self.durable_slot.store(bank_slot, Ordering::Release);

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

#[derive(Default)]
struct HashCountWriter {
    hasher: blake3::Hasher,
    bytes: u64,
}

impl Write for HashCountWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.hasher.update(bytes);
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn account_view(pubkey: Pubkey, versioned: VersionedAccount) -> AccountView {
    let account: Account = versioned.account.into();
    AccountView {
        pubkey,
        lamports: account.lamports,
        rent_epoch: account.rent_epoch,
        owner: account.owner,
        executable: account.executable,
        data: account.data,
        modified_slot: versioned.modified_slot,
    }
}

impl AccountReader for AccountsStore {
    fn load_account(
        &self,
        pubkey: &Pubkey,
    ) -> std::result::Result<Option<VersionedAccount>, ReplayStateError> {
        self.get(pubkey)
            .map(|view| {
                view.map(|view| VersionedAccount {
                    account: AccountSharedData::from(Account {
                        lamports: view.lamports,
                        data: view.data,
                        owner: view.owner,
                        executable: view.executable,
                        rent_epoch: view.rent_epoch,
                    }),
                    modified_slot: view.modified_slot,
                })
            })
            .map_err(ReplayStateError::state)
    }
}

impl ReplayState for AccountsStore {
    fn frontier(&self) -> Slot {
        self.logical.read().unwrap().frontier
    }

    fn accounts_by_owner(
        &self,
        owners: &[Pubkey],
    ) -> std::result::Result<Vec<(Pubkey, VersionedAccount)>, ReplayStateError> {
        AccountsStore::accounts_by_owner(self, owners)
            .map(|accounts| {
                accounts
                    .into_iter()
                    .map(|(pubkey, view)| {
                        (
                            pubkey,
                            VersionedAccount {
                                account: AccountSharedData::from(Account {
                                    lamports: view.lamports,
                                    data: view.data,
                                    owner: view.owner,
                                    executable: view.executable,
                                    rent_epoch: view.rent_epoch,
                                }),
                                modified_slot: view.modified_slot,
                            },
                        )
                    })
                    .collect()
            })
            .map_err(ReplayStateError::state)
    }

    fn apply_block(&self, update: &ReplayStateUpdate) -> std::result::Result<(), ReplayStateError> {
        let slot = update.slot();
        let prepared: Vec<_> = update
            .accounts()
            .iter()
            .map(|update| {
                (
                    update.pubkey,
                    VersionedAccount {
                        account: update.account.clone(),
                        modified_slot: slot,
                    },
                )
            })
            .collect();
        let limit = self.max_dirty_suffix_bytes.load(Ordering::Acquire) as usize;
        let block_bytes = prepared.iter().try_fold(0usize, |bytes, (_, account)| {
            bytes.checked_add(versioned_size(account)).ok_or_else(|| {
                ReplayStateError::Invariant("block account byte count overflow".into())
            })
        })?;
        let block_resident_bytes = logical_resident_bytes(
            block_bytes,
            projected_hash_capacity(prepared.len()).ok_or_else(|| {
                ReplayStateError::Invariant("block account capacity overflow".into())
            })?,
        )
        .ok_or_else(|| ReplayStateError::Invariant("block resident byte count overflow".into()))?;
        if block_resident_bytes > limit {
            return Err(ReplayStateError::ResourceExhausted {
                requested: block_resident_bytes,
                limit,
            });
        }

        loop {
            let observed_generation = self.publication_pressure.lock().unwrap().generation;
            let mut logical = self
                .logical
                .write()
                .map_err(|_| ReplayStateError::Invariant("logical state lock poisoned".into()))?;
            if logical.frontier != update.parent_slot() {
                return Err(ReplayStateError::WrongParent {
                    frontier: logical.frontier,
                    update_parent: update.parent_slot(),
                });
            }
            let mut bytes = logical.bytes;
            for (pubkey, versioned) in &prepared {
                if let Some(previous) = logical.accounts.get(pubkey) {
                    bytes = bytes.saturating_sub(versioned_size(previous));
                }
                bytes = bytes
                    .checked_add(versioned_size(versioned))
                    .ok_or_else(|| {
                        ReplayStateError::Invariant("dirty suffix byte count overflow".into())
                    })?;
            }
            let new_entries = logical
                .accounts
                .len()
                .checked_add(
                    prepared
                        .iter()
                        .filter(|(pubkey, _)| !logical.accounts.contains_key(pubkey))
                        .count(),
                )
                .ok_or_else(|| {
                    ReplayStateError::Invariant("dirty suffix account count overflow".into())
                })?;
            let projected_capacity =
                logical
                    .accounts
                    .capacity()
                    .max(projected_hash_capacity(new_entries).ok_or_else(|| {
                        ReplayStateError::Invariant("dirty suffix account capacity overflow".into())
                    })?);
            let resident_bytes =
                logical_resident_bytes(bytes, projected_capacity).ok_or_else(|| {
                    ReplayStateError::Invariant("dirty suffix resident byte count overflow".into())
                })?;
            if resident_bytes <= limit {
                logical
                    .accounts
                    .try_reserve(prepared.len())
                    .map_err(|error| {
                        ReplayStateError::Invariant(format!("reserve dirty suffix: {error}"))
                    })?;
                if let Some(cache) = self.read_cache.lock().unwrap().as_mut() {
                    for (pubkey, _) in &prepared {
                        cache.remove(pubkey);
                    }
                }
                for (pubkey, versioned) in prepared {
                    logical.accounts.insert(pubkey, versioned);
                }
                logical.bytes = bytes;
                logical.frontier = slot;
                return Ok(());
            }
            drop(logical);

            let mut pressure = self.publication_pressure.lock().unwrap();
            match &pressure.state {
                PublicationState::Failed(error) => {
                    return Err(ReplayStateError::Invariant(format!(
                        "store publisher failed while applying slot {slot}: {error}"
                    )));
                }
                PublicationState::Closed => {
                    return Err(ReplayStateError::Invariant(format!(
                        "store publisher stopped while applying slot {slot}"
                    )));
                }
                PublicationState::Unconfigured => {
                    return Err(ReplayStateError::ResourceExhausted {
                        requested: resident_bytes,
                        limit,
                    });
                }
                PublicationState::Running => {}
            }
            if pressure.admitted_frontier < update.parent_slot()
                || pressure.admitted_frontier <= pressure.published_frontier
            {
                return Err(ReplayStateError::ResourceExhausted {
                    requested: resident_bytes,
                    limit,
                });
            }
            while pressure.generation == observed_generation
                && matches!(pressure.state, PublicationState::Running)
            {
                pressure = self.publication_wake.wait(pressure).unwrap();
            }
        }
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

/// Decode + validate a `state.bin` envelope: schema version, store identity,
/// payload checksum, and envelope/payload slot agreement. Every failure is a
/// refusal — the store is a derived artifact, rebuild rather than trust.
fn read_validated_state(path: &Path, store_id: [u8; 16]) -> Result<StoredState> {
    const HEADER_LEN: u64 = 4 + 8 + 16 + 32 + 8;
    let mut file = File::open(path)?;
    let mut u32_bytes = [0u8; 4];
    file.read_exact(&mut u32_bytes)?;
    let schema_version = u32::from_le_bytes(u32_bytes);
    let mut u64_bytes = [0u8; 8];
    file.read_exact(&mut u64_bytes)?;
    let envelope_slot = u64::from_le_bytes(u64_bytes);
    let mut envelope_store_id = [0u8; 16];
    file.read_exact(&mut envelope_store_id)?;
    let mut checksum = [0u8; 32];
    file.read_exact(&mut checksum)?;
    file.read_exact(&mut u64_bytes)?;
    let payload_len = u64::from_le_bytes(u64_bytes);
    if schema_version != SCHEMA_VERSION {
        return Err(StoreError::SchemaMismatch {
            found: schema_version,
            expected: SCHEMA_VERSION,
        });
    }
    if envelope_store_id != store_id {
        return Err(StoreError::Corrupt(
            "state.bin was written by a different store instance".into(),
        ));
    }
    if payload_len > MAX_STATE_PAYLOAD_BYTES {
        return Err(StoreError::Corrupt(format!(
            "state.bin payload has {payload_len} bytes, limit is {MAX_STATE_PAYLOAD_BYTES}"
        )));
    }
    if file.metadata()?.len() != HEADER_LEN.saturating_add(payload_len) {
        return Err(StoreError::Corrupt(
            "state.bin payload length mismatch".into(),
        ));
    }
    let mut hasher = blake3::Hasher::new();
    let mut remaining = payload_len;
    let mut buffer = vec![0u8; 1024 * 1024];
    while remaining > 0 {
        let take = remaining.min(buffer.len() as u64) as usize;
        file.read_exact(&mut buffer[..take])?;
        hasher.update(&buffer[..take]);
        remaining -= take as u64;
    }
    if *hasher.finalize().as_bytes() != checksum {
        return Err(StoreError::Corrupt(
            "state.bin payload checksum mismatch".into(),
        ));
    }
    file.seek(SeekFrom::Start(HEADER_LEN))?;
    let mut payload = file.take(payload_len);
    let state: StoredState = bincode::deserialize_from(&mut payload)?;
    if payload.limit() != 0 {
        return Err(StoreError::Corrupt(format!(
            "state.bin payload has {} trailing bytes",
            payload.limit()
        )));
    }
    if state.bank_slot != envelope_slot {
        return Err(StoreError::Corrupt(format!(
            "state.bin envelope bank_slot {} disagrees with payload {}",
            envelope_slot, state.bank_slot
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
    use std::sync::Arc;
    use tempfile::tempdir;

    const TEST_STATE_HEADER_LEN: usize = 4 + 8 + 16 + 32 + 8;

    fn rewrite_checksummed_payload(path: &Path, state: &StoredState) {
        let original = fs::read(path).unwrap();
        let payload = bincode::serialize(state).unwrap();
        let mut rewritten = original[..28].to_vec();
        rewritten.extend_from_slice(blake3::hash(&payload).as_bytes());
        rewritten.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        rewritten.extend_from_slice(&payload);
        fs::write(path, rewritten).unwrap();
    }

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
        for old in [6u32, 7u32, 8u32, 9u32] {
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
        assert_eq!(view_b.modified_slot, 10);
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
        assert_eq!(view.modified_slot, 11);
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
    fn accounts_by_owner_logical_state_shadows_delta_without_duplicates() {
        let dir = tempdir().unwrap();
        let store = AccountsStore::open(dir.path()).unwrap();
        let durable_owner = Pubkey::new_unique();
        let logical_owner = Pubkey::new_unique();
        let deleted_owner = Pubkey::new_unique();
        let changed = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        store
            .commit_slot(
                1,
                &[
                    AccountWrite {
                        pubkey: changed,
                        lamports: 10,
                        rent_epoch: 0,
                        owner: durable_owner,
                        executable: false,
                        data: b"durable",
                    },
                    AccountWrite {
                        pubkey: deleted,
                        lamports: 11,
                        rent_epoch: 0,
                        owner: deleted_owner,
                        executable: false,
                        data: b"delete-me",
                    },
                ],
                &[],
                None,
            )
            .unwrap();
        let mut logical = AccountSharedData::new(20, 0, &logical_owner);
        logical.set_data_from_slice(b"logical");
        store
            .apply_block(
                &ReplayStateUpdate::new(
                    0,
                    2,
                    vec![
                        bm_replay::ports::AccountUpdate {
                            pubkey: changed,
                            account: logical,
                        },
                        bm_replay::ports::AccountUpdate {
                            pubkey: deleted,
                            account: AccountSharedData::new(0, 0, &deleted_owner),
                        },
                    ],
                )
                .unwrap(),
            )
            .unwrap();

        let got = store
            .accounts_by_owner(&[durable_owner, logical_owner, deleted_owner])
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, changed);
        assert_eq!(got[0].1.owner, logical_owner);
        assert_eq!(got[0].1.modified_slot, 2);
        assert_eq!(got[0].1.data, b"logical");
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
        assert_eq!(view.modified_slot, 42);
        assert_eq!(view.lamports, 100);
        assert_eq!(view.data, b"data");
    }

    #[test]
    fn checkpoint_section_encoding_rejects_duplicates_bounds_and_noncanonical_restore() {
        assert!(
            encode_checkpoint_sections(
                &[("same".into(), Vec::new()), ("same".into(), Vec::new()),]
            )
            .is_err()
        );
        assert!(validate_checkpoint_section("valid", MAX_CHECKPOINT_SECTION_BYTES + 1).is_err());

        let mut oversized = Vec::new();
        oversized.extend_from_slice(&1u16.to_le_bytes());
        oversized.push(1);
        oversized.push(b'a');
        oversized.extend_from_slice(&((MAX_CHECKPOINT_SECTION_BYTES + 1) as u32).to_le_bytes());
        assert!(decode_checkpoint_sections(&oversized).is_err());

        let out_of_order = {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&2u16.to_le_bytes());
            for name in *b"za" {
                bytes.push(1);
                bytes.push(name);
                bytes.extend_from_slice(&0u32.to_le_bytes());
            }
            bytes
        };
        assert!(decode_checkpoint_sections(&out_of_order).is_err());

        let declared = (MAX_ENCODED_CHECKPOINT_SECTIONS_BYTES as u64 + 1).to_le_bytes();
        assert!(bincode::deserialize::<BoundedCheckpointSectionBytes>(&declared).is_err());
    }

    #[test]
    fn exact_modified_slot_survives_base_cache_logical_publication_and_reopen() {
        let dir = tempdir().unwrap();
        let pubkey = Pubkey::new_unique();
        let base_owner = Pubkey::new_unique();
        let logical_owner = Pubkey::new_unique();
        let mut appendvec = Vec::new();
        let offset = push_av_record(
            &mut appendvec,
            pubkey.as_array(),
            10,
            0,
            base_owner.as_array(),
            false,
            b"base",
        );
        let accounts = accounts_dir(dir.path()).unwrap();
        fs::write(accounts.join("100.0"), appendvec).unwrap();
        write_base_shard_index(
            dir.path(),
            pubkey.as_array()[0],
            &[IndexEntry {
                pubkey: *pubkey.as_array(),
                av_index: 0,
                _pad: 0,
                offset,
                modified_slot: 100,
            }],
        )
        .unwrap();
        write_base_registry(dir.path(), &["100.0".into()]).unwrap();
        write_bootstrap_meta(dir.path(), 100).unwrap();

        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        store.set_read_cache_bytes(1 << 20);
        assert_eq!(store.get(&pubkey).unwrap().unwrap().modified_slot, 100);
        assert_eq!(store.get(&pubkey).unwrap().unwrap().modified_slot, 100);
        let mut account = AccountSharedData::new(20, 0, &logical_owner);
        account.set_data_from_slice(b"logical");
        store
            .apply_block(
                &ReplayStateUpdate::new(
                    100,
                    101,
                    vec![bm_replay::ports::AccountUpdate { pubkey, account }],
                )
                .unwrap(),
            )
            .unwrap();
        let logical = store.get(&pubkey).unwrap().unwrap();
        assert_eq!(logical.modified_slot, 101);
        assert_eq!(logical.owner, logical_owner);

        let (publisher, service) = store
            .publication(crate::PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        publisher
            .observe_checkpoint(
                101,
                bm_replay::ports::ReplayCheckpoint {
                    lt_hash: vec![1],
                    bank_hashes: vec![2],
                    recent_blockhashes: vec![3],
                    running_state: vec![4],
                    sections: bm_replay::ports::CheckpointSections::new(vec![
                        bm_replay::ports::CheckpointSection::new("z_section", vec![9]).unwrap(),
                        bm_replay::ports::CheckpointSection::new("a_section", vec![8]).unwrap(),
                    ])
                    .unwrap(),
                },
            )
            .unwrap();
        publisher.close();
        service.run().unwrap();
        assert_eq!(store.get(&pubkey).unwrap().unwrap().modified_slot, 101);
        assert_eq!(store.checkpoint_section("a_section").unwrap(), vec![8]);
        drop(publisher);
        drop(store);

        let reopened = AccountsStore::open(dir.path()).unwrap();
        let reopened_account = reopened.get(&pubkey).unwrap().unwrap();
        assert_eq!(reopened_account.modified_slot, 101);
        assert_eq!(reopened_account.owner, logical_owner);
        assert_eq!(reopened_account.data, b"logical");
        assert_eq!(reopened.checkpoint_section("z_section").unwrap(), vec![9]);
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
                modified_slot: 100,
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
    fn publication_invalidation_serializes_with_adverse_cache_fill() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        store.set_read_cache_bytes(1 << 20);
        let pubkey = Pubkey::new_unique();
        let owner = Pubkey::new_unique();
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey,
                    lamports: 1,
                    rent_epoch: 0,
                    owner,
                    executable: false,
                    data: b"old",
                }],
                &[],
                None,
            )
            .unwrap();
        assert_eq!(store.get(&pubkey).unwrap().unwrap().data, b"old");

        // Model a cache miss that read the old durable value and is about to
        // fill while publication of the replacement starts. Publication must
        // wait for this lock, then invalidate the old fill before repointing.
        let mut cache_guard = store.read_cache.lock().unwrap();
        let old = cache_guard.as_mut().unwrap().get(&pubkey).unwrap();
        cache_guard.as_mut().unwrap().remove(&pubkey);
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let publishing = store.clone();
        let thread = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            let result = publishing.commit_slot(
                2,
                &[AccountWrite {
                    pubkey,
                    lamports: 2,
                    rent_epoch: 0,
                    owner,
                    executable: false,
                    data: b"new",
                }],
                &[],
                None,
            );
            done_tx.send(result).unwrap();
        });
        started_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
        cache_guard.as_mut().unwrap().insert(pubkey, old);
        drop(cache_guard);

        done_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        thread.join().unwrap();
        let current = store.get(&pubkey).unwrap().unwrap();
        assert_eq!(current.modified_slot, 2);
        assert_eq!(current.data, b"new");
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
        bytes[TEST_STATE_HEADER_LEN] ^= 0x80;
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
    fn checksummed_state_rejects_forged_outer_and_checkpoint_lengths_before_allocation() {
        const HEADER_LEN: usize = 4 + 8 + 16 + 32 + 8;
        let dir = tempdir().unwrap();
        let store_id;
        {
            let store = AccountsStore::open(dir.path()).unwrap();
            store_id = store.store_id;
            store
                .commit_slot(
                    1,
                    &[],
                    &[],
                    Some(&Checkpoint {
                        lt_hash: vec![7; 12_345],
                        bank_hashes: Vec::new(),
                        recent_blockhashes: Vec::new(),
                        running_state: vec![1],
                        sections: Vec::new(),
                    }),
                )
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }

        let path = dir.path().join(STATE_FILE);
        let original = fs::read(&path).unwrap();
        let marker = 12_345u64.to_le_bytes();
        let marker_offset = original[HEADER_LEN..]
            .windows(marker.len())
            .position(|window| window == marker)
            .map(|offset| HEADER_LEN + offset)
            .expect("checkpoint Vec length marker");
        let mut forged = original[..marker_offset + marker.len()].to_vec();
        forged[marker_offset..marker_offset + 8]
            .copy_from_slice(&(MAX_LT_HASH_CHECKPOINT_BYTES as u64 + 1).to_le_bytes());
        let payload_len = forged.len() - HEADER_LEN;
        forged[60..68].copy_from_slice(&(payload_len as u64).to_le_bytes());
        let checksum = blake3::hash(&forged[HEADER_LEN..]);
        forged[28..60].copy_from_slice(checksum.as_bytes());
        fs::write(&path, &forged).unwrap();
        assert!(read_validated_state(&path, store_id).is_err());

        let mut outer = Vec::with_capacity(HEADER_LEN);
        outer.extend_from_slice(&SCHEMA_VERSION.to_le_bytes());
        outer.extend_from_slice(&1u64.to_le_bytes());
        outer.extend_from_slice(&store_id);
        outer.extend_from_slice(blake3::hash(&[]).as_bytes());
        outer.extend_from_slice(&(MAX_STATE_PAYLOAD_BYTES + 1).to_le_bytes());
        fs::write(&path, outer).unwrap();
        assert!(matches!(
            read_validated_state(&path, store_id),
            Err(StoreError::Corrupt(message)) if message.contains("limit")
        ));
    }

    #[test]
    fn checksummed_state_rejects_malformed_delta_location_geometry() {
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
                        data: b"live",
                    }],
                    &[],
                    None,
                )
                .unwrap();
            store.persist_on_shutdown().unwrap();
        }

        let path = dir.path().join(STATE_FILE);
        let bytes = fs::read(&path).unwrap();
        let mut state: StoredState = bincode::deserialize(&bytes[TEST_STATE_HEADER_LEN..]).unwrap();
        state.delta.corrupt_first_live_class();
        rewrite_checksummed_payload(&path, &state);

        assert!(matches!(
            AccountsStore::open(dir.path()),
            Err(StoreError::Corrupt(message)) if message.contains("class/slot size")
        ));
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
        bytes[TEST_STATE_HEADER_LEN] ^= 0x80;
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
