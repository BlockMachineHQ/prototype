//! Exact-bank status ancestry, isolated from the replay driver.
//!
//! Integration: construct from mandatory pristine snapshot wire + its SlotHistory,
//! register each bank with its exact protocol parent, check message hash AFTER
//! age/nonce/compute-budget checks, then insert BOTH message hash and signature
//! only for outer-Ok SVM processing results (including execution failures and
//! FeesOnly). A checkpoint is a rooted projection, never the selected frontier.
//! Missing checkpoint sections must error; bootstrap input is not a fallback.
//!
//! Semantics: Agave f03c7c3521c2fea0ca44507739ad7b1bf0afd374,
//! `runtime/src/status_cache.rs` (`get_status`, `insert`, `add_root`),
//! `bank.rs::update_transaction_statuses` (3473-3501), and
//! `bank/check_transactions.rs::check_status_cache`/`get_processed_slot` (274-319).
//! Adaptation: exact (slot, protocol block ID)
//! ancestry instead of slot-only identities, because bm retains same-slot siblings.

// Shared source leaf, not a bm-snapshot dependency (which would pull gossip into
// replay). Keep this path local and explicit; no new root pins are needed.
#[path = "../../snapshot/src/status_codec.rs"]
#[allow(dead_code)] // Shared leaf also contains extraction-only streaming APIs.
mod codec;

use std::collections::{BTreeMap, HashMap, HashSet, hash_map::Entry};
use std::sync::{Arc, Mutex, Weak};

use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_slot_history::SlotHistory;
use solana_transaction_error::TransactionError;
use wincode::{SchemaRead, SchemaWrite};

use codec::{
    CACHED_KEY_SIZE, KeySlice, MAX_ROOT_ENTRIES, SlotDelta, SnapshotInstructionError,
    SnapshotTransactionError, StatusEntries, StatusResult,
};

pub const STATUS_CACHE_CHECKPOINT_SECTION: &str = "status_cache_v1";
pub type FoundStatus = (Slot, Result<(), TransactionError>);
type CheckpointKeys = Vec<(KeySlice, Vec<Slot>)>;

#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    SchemaRead,
    SchemaWrite,
)]
pub struct StatusBankId {
    pub slot: Slot,
    pub block_id: Hash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origin {
    Root(Slot),
    Bank(StatusBankId),
}

impl Origin {
    fn slot(self) -> Slot {
        match self {
            Self::Root(slot) => slot,
            Self::Bank(bank) => bank.slot,
        }
    }
}

#[derive(Clone, Debug)]
struct BlockhashCache {
    /// Import uses the first populated delta's offset, like insert_with_slice.
    /// Individual delta offsets may differ because short message hashes clamp
    /// a legacy signature offset. Never zero-pad a truncated key into a hash.
    key_index: usize,
    keys: HashMap<KeySlice, Vec<(Origin, StatusResult)>>,
}

#[derive(Debug)]
pub struct BranchStatusCache {
    root: StatusBankId,
    root_bank_hash: Hash,
    parents: HashMap<StatusBankId, Option<StatusBankId>>,
    rooted_deltas: BTreeMap<Slot, StatusEntries>,
    bank_deltas: HashMap<StatusBankId, StatusEntries>,
    cache: HashMap<Hash, BlockhashCache>,
    // Only the token owns the tentative state. Dropping it during unwinding
    // restores the committed view and frees the tentative data without a scan.
    reexecution: Option<Weak<ReexecutionState>>,
    #[cfg(test)]
    maintenance_keys_visited: usize,
}

impl Clone for BranchStatusCache {
    fn clone(&self) -> Self {
        // A copied cache is an independent committed inventory, never a second
        // owner of an in-flight replay attempt or its capability token.
        Self {
            root: self.root,
            root_bank_hash: self.root_bank_hash,
            parents: self.parents.clone(),
            rooted_deltas: self.rooted_deltas.clone(),
            bank_deltas: self.bank_deltas.clone(),
            cache: self.cache.clone(),
            reexecution: None,
            #[cfg(test)]
            maintenance_keys_visited: self.maintenance_keys_visited,
        }
    }
}

#[derive(Debug)]
struct ReexecutionState {
    bank: StatusBankId,
    tentative: Mutex<ReexecutionDelta>,
}

#[derive(Debug, Default)]
struct ReexecutionDelta {
    deltas: StatusEntries,
    cache: HashMap<Hash, BlockhashCache>,
}

/// Exclusive serial replay capability. Not Clone. Finish/abort consumes it;
/// dropping it (including during panic unwinding) aborts automatically. If the
/// caller catches a panic while retaining the token, it must abort/drop it
/// before any further execution or publication. Drain/join all entry workers
/// before finishing, aborting or dropping this serial attempt's token.
#[must_use = "finish or abort the reexecution; dropping this token aborts it"]
pub struct ReexecutionToken {
    state: Arc<ReexecutionState>,
}

impl std::fmt::Debug for ReexecutionToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReexecutionToken")
            .field("bank", &self.state.bank)
            .finish_non_exhaustive()
    }
}

impl ReexecutionToken {
    pub fn bank(&self) -> StatusBankId {
        self.state.bank
    }

    /// Current tentative allocation accounting, NOT a fixed admission bound.
    /// It grows as entries commit. Charge this temporary data separately from
    /// the original bank/descendants and release its charge on finish/abort.
    /// See current_retained_bytes for the collection/allocator accounting limit.
    pub fn retained_bytes(&self) -> u64 {
        let tentative = self
            .state
            .tentative
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        (std::mem::size_of::<ReexecutionState>() + 2 * std::mem::size_of::<usize>()) as u64
            + delta_retained_bytes(&tentative.deltas)
            + cache_retained_bytes(&tentative.cache)
    }
}

fn status_heap_bytes(status: &StatusResult) -> u64 {
    match status {
        Err(SnapshotTransactionError::InstructionError(
            _,
            SnapshotInstructionError::BorshIoError(text),
        )) => text.capacity() as u64,
        _ => 0,
    }
}

fn delta_retained_bytes(deltas: &StatusEntries) -> u64 {
    (deltas.capacity() * std::mem::size_of::<<StatusEntries as IntoIterator>::Item>()) as u64
        + deltas
            .iter()
            .map(|(_, (_, statuses))| {
                (statuses.capacity() * std::mem::size_of::<(KeySlice, StatusResult)>()) as u64
                    + statuses
                        .iter()
                        .map(|(_, status)| status_heap_bytes(status))
                        .sum::<u64>()
            })
            .sum::<u64>()
}

fn map_retained_bytes<K, V>(map: &HashMap<K, V>) -> u64 {
    // Account what std exposes, not a guessed multiple of serialized bytes.
    // Private buckets/control bytes and allocator metadata are not observable.
    (map.capacity() * std::mem::size_of::<(K, V)>()) as u64
}

fn cache_retained_bytes(cache: &HashMap<Hash, BlockhashCache>) -> u64 {
    map_retained_bytes(cache)
        + cache
            .values()
            .map(|block| {
                map_retained_bytes(&block.keys)
                    + block
                        .keys
                        .values()
                        .map(|entries| {
                            (entries.capacity() * std::mem::size_of::<(Origin, StatusResult)>())
                                as u64
                                + entries
                                    .iter()
                                    .map(|(_, status)| status_heap_bytes(status))
                                    .sum::<u64>()
                        })
                        .sum::<u64>()
            })
            .sum::<u64>()
}

#[derive(SchemaRead, SchemaWrite)]
struct Checkpoint {
    magic: [u8; 8],
    version: u32,
    root: StatusBankId,
    bank_hash: Hash,
    deltas: Vec<SlotDelta>,
    // root_slot_deltas alone can lose the global offset when a prior root was
    // purged or archive map order changes. Persist it explicitly for restart.
    // Also keep first-visible insertion order, even if the original snapshot
    // traversed roots out of slot order. Status slices can legitimately collide.
    index: Vec<(Hash, usize, CheckpointKeys)>,
}

impl BranchStatusCache {
    pub fn from_snapshot(
        root: StatusBankId,
        bank_hash: Hash,
        status_wire: &[u8],
        history: &SlotHistory,
    ) -> Result<Self, String> {
        let deltas = codec::decode(status_wire)?;
        Self::from_deltas(root, bank_hash, deltas, history)
    }

    fn from_deltas(
        root: StatusBankId,
        bank_hash: Hash,
        deltas: Vec<SlotDelta>,
        history: &SlotHistory,
    ) -> Result<Self, String> {
        codec::validate(&deltas, root.slot, history)?;
        let mut this = Self {
            root,
            root_bank_hash: bank_hash,
            parents: HashMap::from([(root, None)]),
            rooted_deltas: BTreeMap::new(),
            bank_deltas: HashMap::new(),
            cache: HashMap::new(),
            reexecution: None,
            #[cfg(test)]
            maintenance_keys_visited: 0,
        };
        // Preserve wire traversal order, as Agave append does. Empty map entries
        // do not establish a cache offset until a key is actually inserted.
        for (slot, _, entries) in deltas {
            for (hash, (offset, statuses)) in &entries {
                for (key, status) in statuses {
                    this.cache
                        .entry(*hash)
                        .or_insert_with(|| BlockhashCache {
                            key_index: *offset,
                            keys: HashMap::new(),
                        })
                        .keys
                        .entry(*key)
                        .or_insert_with(|| Vec::with_capacity(1))
                        .push((Origin::Root(slot), status.clone()));
                }
            }
            this.rooted_deltas.insert(slot, entries);
        }
        Ok(this)
    }

    pub fn root(&self) -> StatusBankId {
        self.root
    }

    /// Retained root membership in ascending slot order, including empty roots.
    /// External memory-charge retirement must use these roots, not slot ranges.
    pub fn roots(&self) -> impl Iterator<Item = Slot> + '_ {
        self.rooted_deltas.keys().copied()
    }

    /// Capacity-accounted owned memory, including Vec/String spare capacity and
    /// both the delta and lookup copies. Includes an active token's tentative
    /// state, so do not charge token.retained_bytes twice. O(retained catalog):
    /// use at bootstrap/occasional repricing, NOT on the canonical-root hot path.
    /// std does not expose private hash-table buckets, BTree node slack or
    /// allocator metadata; this is transparent payload/capacity accounting,
    /// NOT exact RSS or a hard upper bound on allocator usage.
    pub fn current_retained_bytes(&self) -> u64 {
        let committed = std::mem::size_of::<Self>() as u64
            + map_retained_bytes(&self.parents)
            + map_retained_bytes(&self.bank_deltas)
            + (self.rooted_deltas.len() * std::mem::size_of::<(Slot, StatusEntries)>()) as u64
            + self
                .rooted_deltas
                .values()
                .chain(self.bank_deltas.values())
                .map(delta_retained_bytes)
                .sum::<u64>()
            + cache_retained_bytes(&self.cache);
        committed
            + self.active_reexecution().map_or_else(
                || {
                    // A dropped token leaves only the Weak allocation until the next
                    // attempt replaces it; its tentative vectors/maps are already freed.
                    if self.reexecution.is_some() {
                        (std::mem::size_of::<ReexecutionState>() + 2 * std::mem::size_of::<usize>())
                            as u64
                    } else {
                        0
                    }
                },
                |state| ReexecutionToken { state }.retained_bytes(),
            )
    }

    /// Per-root delta allocations only. These expire with roots(), unlike a
    /// lifetime bootstrap charge. The shared lookup index/table capacity is
    /// deliberately NOT attributed to roots and must be accounted separately.
    pub fn root_delta_retained_bytes(&self) -> Vec<(Slot, u64)> {
        self.rooted_deltas
            .iter()
            .map(|(slot, delta)| (*slot, delta_retained_bytes(delta)))
            .collect()
    }

    fn active_reexecution(&self) -> Option<Arc<ReexecutionState>> {
        self.reexecution.as_ref().and_then(Weak::upgrade)
    }

    fn require_no_reexecution(&self) -> Result<(), String> {
        if self.active_reexecution().is_some() {
            return Err("finish or abort the active status-cache reexecution first".into());
        }
        Ok(())
    }

    /// Reexecute an already retained, unrooted exact bank without discarding its
    /// descendants. The driver must require its prior frozen hash and compare
    /// the recomputed bank hash independently. Only this bank may insert while
    /// the token lives; roots, graph edits and checkpoints are fenced.
    pub fn begin_reexecution(&mut self, bank: StatusBankId) -> Result<ReexecutionToken, String> {
        self.require_no_reexecution()?;
        self.ancestry(bank)?;
        if !self.bank_deltas.contains_key(&bank) {
            return Err("reexecution requires a retained unrooted bank delta".into());
        }
        let state = Arc::new(ReexecutionState {
            bank,
            tentative: Mutex::new(ReexecutionDelta::default()),
        });
        self.reexecution = Some(Arc::downgrade(&state));
        Ok(ReexecutionToken { state })
    }

    /// Verify identical logical per-key status sequences, independent of the
    /// order in which distinct keys/blockhashes committed. The original delta,
    /// offsets and first-visible order always remain the canonical inventory.
    /// A mismatch aborts just like an explicit abort and returns an error.
    pub fn finish_reexecution(&mut self, token: ReexecutionToken) -> Result<(), String> {
        let active = self
            .active_reexecution()
            .ok_or_else(|| "no active status reexecution".to_string())?;
        if !Arc::ptr_eq(&active, &token.state) {
            return Err("foreign status reexecution token".into());
        }
        let tentative = active.tentative.lock().unwrap_or_else(|e| e.into_inner());
        let original = self
            .bank_deltas
            .get(&active.bank)
            .expect("attempt fences graph mutation");
        let equal = original.len() == tentative.deltas.len()
            && original.iter().all(|(hash, (offset, statuses))| {
                let Some((_, (new_offset, new_statuses))) = tentative
                    .deltas
                    .iter()
                    .find(|(new_hash, _)| new_hash == hash)
                else {
                    return false;
                };
                if offset != new_offset || statuses.len() != new_statuses.len() {
                    return false;
                }
                // Stable sorting retains order within a truncated-key collision.
                let mut old: Vec<_> = statuses.iter().collect();
                let mut new: Vec<_> = new_statuses.iter().collect();
                old.sort_by_key(|(key, _)| *key);
                new.sort_by_key(|(key, _)| *key);
                old == new
            });
        self.reexecution = None;
        if !equal {
            return Err("reexecuted bank status delta differs from its prior exact bank".into());
        }
        Ok(())
    }

    /// Drop only tentative contributions. The committed graph and all lookup,
    /// offset and ordering inventories were never mutated by the attempt.
    pub fn abort_reexecution(&mut self, token: ReexecutionToken) -> Result<(), String> {
        let active = self
            .active_reexecution()
            .ok_or_else(|| "no active status reexecution".to_string())?;
        if !Arc::ptr_eq(&active, &token.state) {
            return Err("foreign status reexecution token".into());
        }
        self.reexecution = None;
        Ok(())
    }

    /// Validate a pristine/restored root without cloning or serializing its
    /// status catalog. Intended for the driver's one-time initialization fence.
    pub fn validate_root(
        &self,
        root: StatusBankId,
        bank_hash: Hash,
        history: &SlotHistory,
    ) -> Result<(), String> {
        self.require_no_reexecution()?;
        if self.root != root
            || self.root_bank_hash != bank_hash
            || self.parents.len() != 1
            || !self.bank_deltas.is_empty()
        {
            return Err("status-cache bootstrap root identity/hash/state mismatch".into());
        }
        self.ancestry(root)?;
        let roots: Vec<_> = self.roots().map(|slot| (slot, true, Vec::new())).collect();
        codec::validate(&roots, root.slot, history)
    }

    /// Must precede any check or insertion, including transaction-free banks.
    pub fn register_bank(
        &mut self,
        bank: StatusBankId,
        parent: StatusBankId,
    ) -> Result<(), String> {
        self.require_no_reexecution()?;
        if bank.slot <= parent.slot || !self.parents.contains_key(&parent) {
            return Err(
                "status-cache bank requires an existing strictly older exact parent".into(),
            );
        }
        self.ancestry(parent)?;
        if let Some(existing) = self.parents.get(&bank) {
            return if *existing == Some(parent) {
                Ok(())
            } else {
                Err("status-cache bank identity registered with a different parent".into())
            };
        }
        self.parents.insert(bank, Some(parent));
        self.bank_deltas.insert(bank, Vec::new());
        Ok(())
    }

    fn ancestry(&self, bank: StatusBankId) -> Result<HashSet<StatusBankId>, String> {
        let mut ancestors = HashSet::new();
        let mut cursor = bank;
        loop {
            let parent = self
                .parents
                .get(&cursor)
                .ok_or_else(|| "unknown exact bank in status-cache ancestry".to_string())?;
            if !ancestors.insert(cursor) {
                return Err("cycle in status-cache ancestry".into());
            }
            match parent {
                Some(parent) if parent.slot < cursor.slot => cursor = *parent,
                Some(_) => return Err("status-cache parent is not older than its child".into()),
                None if cursor == self.root => return Ok(ancestors),
                None => return Err("status-cache ancestry does not reach root".into()),
            }
        }
    }

    /// Classify bank metadata once in slot order, not by walking every bank's
    /// ancestry. No status catalog is visited. Validate before any mutation so
    /// a dangling parent or missing delta cannot turn a partial discard into
    /// an apparently clean checkpoint.
    fn descendants(&self, bank: StatusBankId) -> Result<HashSet<StatusBankId>, String> {
        self.ancestry(bank)?;
        let mut banks: Vec<_> = self.parents.iter().collect();
        banks.sort_unstable_by_key(|(id, _)| **id);
        let mut descendants = HashSet::from([bank]);
        for (id, parent) in banks {
            if *id == self.root {
                if parent.is_some() {
                    return Err("status-cache root has a parent".into());
                }
                continue;
            }
            let parent =
                parent.ok_or_else(|| "unrooted status-cache bank has no parent".to_string())?;
            if parent.slot >= id.slot
                || !self.parents.contains_key(&parent)
                || !self.bank_deltas.contains_key(id)
            {
                return Err("dangling status-cache parent or bank delta".into());
            }
            if descendants.contains(&parent) {
                descendants.insert(*id);
            }
        }
        Ok(descendants)
    }

    /// The slot deltas are the reverse index. Visit only keys owned by the
    /// promoted/expired/discarded slot, preserving other origins and their order.
    fn update_origin(&mut self, origin: Origin, deltas: &StatusEntries, rooted: bool) {
        for (hash, (_, keys)) in deltas {
            if let Entry::Occupied(mut block) = self.cache.entry(*hash) {
                for (key, _) in keys {
                    #[cfg(test)]
                    {
                        self.maintenance_keys_visited += 1;
                    }
                    if let Entry::Occupied(mut entry) = block.get_mut().keys.entry(*key) {
                        if rooted {
                            for (stored, _) in entry.get_mut() {
                                if *stored == origin {
                                    *stored = Origin::Root(origin.slot());
                                }
                            }
                        } else {
                            entry.get_mut().retain(|(stored, _)| *stored != origin);
                            if entry.get().is_empty() {
                                entry.remove();
                            }
                        }
                    }
                }
                if block.get().keys.is_empty() {
                    block.remove();
                }
            }
        }
    }

    /// Same first-visible-insertion rule and key-offset clamp as pinned Agave.
    pub fn get_status(
        &self,
        bank: StatusBankId,
        key: &[u8],
        transaction_blockhash: &Hash,
    ) -> Result<Option<FoundStatus>, String> {
        if key.len() < CACHED_KEY_SIZE {
            return Err("status-cache key shorter than 20 bytes".into());
        }
        if !self.parents.contains_key(&bank) {
            return Err("unknown exact status-cache bank".into());
        }
        let attempt = self.active_reexecution();
        let tentative = attempt
            .as_ref()
            .filter(|attempt| attempt.bank == bank)
            .map(|attempt| attempt.tentative.lock().unwrap_or_else(|e| e.into_inner()));
        let committed = self.cache.get(transaction_blockhash);
        let replayed = tentative
            .as_ref()
            .and_then(|delta| delta.cache.get(transaction_blockhash));
        let Some(block) = committed.or(replayed) else {
            return Ok(None);
        };
        let index = block
            .key_index
            .min(key.len().saturating_sub(CACHED_KEY_SIZE + 1));
        let slice: KeySlice = key[index..index + CACHED_KEY_SIZE]
            .try_into()
            .expect("checked key length");
        let committed_entries = committed.and_then(|block| block.keys.get(&slice));
        let replayed_entries = replayed.and_then(|block| block.keys.get(&slice));
        if committed_entries.is_none() && replayed_entries.is_none() {
            return Ok(None);
        }
        // New messages almost always miss. Avoid rebuilding ancestry per tx on
        // the normal path; resolve exact ancestry only for a possible duplicate.
        let ancestors = self.ancestry(bank)?;
        let found = committed_entries
            .and_then(|entries| {
                entries.iter().find(|(origin, _)| match origin {
                    Origin::Root(slot) => self.rooted_deltas.contains_key(slot),
                    Origin::Bank(id) => {
                        ancestors.contains(id) && !(tentative.is_some() && *id == bank)
                    }
                })
            })
            .or_else(|| replayed_entries.and_then(|entries| entries.first()));
        Ok(found.map(|(origin, result)| {
            (
                origin.slot(),
                result.as_ref().map(|_| ()).map_err(|e| e.to_runtime()),
            )
        }))
    }

    /// Preserve earlier check failures. Invoke after age/nonce/budget validation,
    /// before execution. The cache check does not reserve or insert a transaction.
    pub fn check_transaction<T>(
        &self,
        bank: StatusBankId,
        message_hash: &Hash,
        transaction_blockhash: &Hash,
        prior_check: Result<T, TransactionError>,
    ) -> Result<Result<T, TransactionError>, String> {
        if prior_check.is_err() {
            return Ok(prior_check);
        }
        if self
            .get_status(bank, message_hash.as_ref(), transaction_blockhash)?
            .is_some()
        {
            return Ok(Err(TransactionError::AlreadyProcessed));
        }
        Ok(prior_check)
    }

    /// Input is outer processing result mapped with `processed_tx.status()`.
    /// Outer Err = unprocessed, outer Ok(inner Err) = processed failure/FeesOnly.
    /// Passing an execution-success boolean here would lose charged failures.
    pub fn record_transaction(
        &mut self,
        bank: StatusBankId,
        transaction_blockhash: &Hash,
        message_hash: &Hash,
        signature: &[u8; 64],
        processing_status: &Result<Result<(), TransactionError>, TransactionError>,
    ) -> Result<(), String> {
        if !self.bank_deltas.contains_key(&bank) {
            return Err("status insertion requires a registered unrooted bank".into());
        }
        let attempt = self.active_reexecution();
        if attempt.as_ref().is_some_and(|attempt| attempt.bank != bank) {
            return Err("only the serial reexecution bank may insert statuses".into());
        }
        let Ok(status) = processing_status else {
            return Ok(());
        };
        let status = status
            .as_ref()
            .map(|_| ())
            .map_err(SnapshotTransactionError::from_runtime);
        let keys = [message_hash.as_ref(), signature.as_slice()];
        if let Some(attempt) = attempt {
            let offset = self
                .cache
                .get(transaction_blockhash)
                .map_or(0, |block| block.key_index);
            let mut tentative = attempt.tentative.lock().unwrap_or_else(|e| e.into_inner());
            let ReexecutionDelta { cache, deltas } = &mut *tentative;
            Self::record_into(
                cache,
                deltas,
                transaction_blockhash,
                keys,
                Origin::Bank(bank),
                status,
                offset,
            );
        } else {
            Self::record_into(
                &mut self.cache,
                self.bank_deltas.get_mut(&bank).expect("registered bank"),
                transaction_blockhash,
                keys,
                Origin::Bank(bank),
                status,
                0,
            );
        }
        Ok(())
    }

    fn record_into(
        cache: &mut HashMap<Hash, BlockhashCache>,
        deltas: &mut StatusEntries,
        transaction_blockhash: &Hash,
        keys: [&[u8]; 2],
        origin: Origin,
        status: StatusResult,
        new_offset: usize,
    ) {
        // Ordering is protocol-visible when slices collide: message first.
        for key in keys {
            let block = cache
                .entry(*transaction_blockhash)
                .or_insert_with(|| BlockhashCache {
                    key_index: new_offset, // zero for new pinned-Agave blockhashes
                    keys: HashMap::new(),
                });
            let index = block
                .key_index
                .min(key.len().saturating_sub(CACHED_KEY_SIZE + 1));
            let slice = key[index..index + CACHED_KEY_SIZE]
                .try_into()
                .expect("fixed key lengths");
            block
                .keys
                .entry(slice)
                .or_insert_with(|| Vec::with_capacity(1))
                .push((origin, status.clone()));
            let entry = if let Some(index) = deltas
                .iter()
                .position(|(hash, _)| hash == transaction_blockhash)
            {
                &mut deltas[index].1
            } else {
                deltas.push((*transaction_blockhash, (index, Vec::new())));
                &mut deltas.last_mut().expect("just inserted").1
            };
            entry.1.push((slice, status.clone()));
        }
    }

    /// Explicitly evict a dead/retired branch, including all exact descendants.
    /// Leaves the root and same-slot alternative bank identities untouched.
    pub fn discard_subtree(&mut self, bank: StatusBankId) -> Result<(), String> {
        self.require_no_reexecution()?;
        if bank == self.root {
            return Err("cannot discard status-cache root".into());
        }
        if !self.parents.contains_key(&bank) {
            return Err("unknown status-cache bank".into());
        }
        let removed = self.descendants(bank)?;
        for id in removed {
            let entries = self.bank_deltas.remove(&id).expect("validated bank delta");
            self.update_origin(Origin::Bank(id), &entries, false);
            self.parents.remove(&id);
        }
        Ok(())
    }

    /// Copy only the adjudicated root's ancestry. The live cache is unchanged;
    /// neither higher-slot descendants nor same-slot siblings enter durability.
    pub fn rooted_projection(
        &self,
        root: StatusBankId,
        bank_hash: Hash,
        history: &SlotHistory,
    ) -> Result<Self, String> {
        self.require_no_reexecution()?;
        let ancestors = self.ancestry(root)?;
        if root == self.root && bank_hash != self.root_bank_hash {
            return Err("rooted status projection bank hash mismatch".into());
        }
        let mut selected: BTreeMap<_, _> = self
            .rooted_deltas
            .iter()
            .map(|(slot, entries)| (*slot, entries))
            .collect();
        for bank in &ancestors {
            if *bank != self.root {
                selected.insert(
                    bank.slot,
                    self.bank_deltas
                        .get(bank)
                        .ok_or_else(|| "missing bank status delta".to_string())?,
                );
            }
        }
        // Agave retention counts roots, not slot distance. Empty banks count.
        while selected.len() > MAX_ROOT_ENTRIES {
            selected.pop_first();
        }
        let deltas: Vec<_> = selected.keys().map(|slot| (*slot, true, vec![])).collect();
        codec::validate(&deltas, root.slot, history)?;
        let mut cache = HashMap::new();
        for entries in selected.values() {
            for (hash, (_, statuses)) in *entries {
                if statuses.is_empty() {
                    continue;
                }
                let source = self
                    .cache
                    .get(hash)
                    .ok_or_else(|| "missing rooted status blockhash".to_string())?;
                let block = cache.entry(*hash).or_insert_with(|| BlockhashCache {
                    key_index: source.key_index,
                    keys: HashMap::new(),
                });
                for (key, _) in statuses {
                    if let Entry::Vacant(entry) = block.keys.entry(*key) {
                        let source = source
                            .keys
                            .get(key)
                            .ok_or_else(|| "missing rooted status key".to_string())?;
                        let visible: Vec<_> = source
                            .iter()
                            .filter(|(origin, _)| {
                                selected.contains_key(&origin.slot())
                                    && match origin {
                                        Origin::Root(_) => true,
                                        Origin::Bank(id) => ancestors.contains(id),
                                    }
                            })
                            .map(|(origin, status)| (Origin::Root(origin.slot()), status.clone()))
                            .collect();
                        if visible.is_empty() {
                            return Err("rooted status key has no visible insertion".into());
                        }
                        entry.insert(visible);
                    }
                }
            }
        }
        let rooted_deltas = selected
            .into_iter()
            .map(|(slot, entries)| (slot, entries.clone()))
            .collect();
        Ok(Self {
            root,
            root_bank_hash: bank_hash,
            parents: HashMap::from([(root, None)]),
            rooted_deltas,
            bank_deltas: HashMap::new(),
            cache,
            reexecution: None,
            #[cfg(test)]
            maintenance_keys_visited: 0,
        })
    }

    /// Publish a root on the live cache without losing descendants of that exact
    /// root. Root violations fail before mutation; off-branch banks are retired.
    pub fn advance_root(
        &mut self,
        root: StatusBankId,
        bank_hash: Hash,
        history: &SlotHistory,
    ) -> Result<(), String> {
        self.require_no_reexecution()?;
        let ancestors = self.ancestry(root)?;
        if root == self.root && bank_hash != self.root_bank_hash {
            return Err("status root bank hash mismatch".into());
        }
        let mut roots: std::collections::BTreeSet<_> = self
            .rooted_deltas
            .keys()
            .copied()
            .chain(ancestors.iter().map(|id| id.slot))
            .collect();
        while roots.len() > MAX_ROOT_ENTRIES {
            roots.pop_first();
        }
        let structural: Vec<_> = roots.iter().map(|slot| (*slot, true, vec![])).collect();
        codec::validate(&structural, root.slot, history)?;
        let descendants = self.descendants(root)?;
        let removed: Vec<_> = self
            .parents
            .keys()
            .copied()
            .filter(|id| !descendants.contains(id) && !ancestors.contains(id))
            .collect();
        for id in removed {
            let entries = self.bank_deltas.remove(&id).expect("validated bank delta");
            self.update_origin(Origin::Bank(id), &entries, false);
            self.parents.remove(&id);
        }
        for id in &ancestors {
            if let Some(entries) = self.bank_deltas.remove(id) {
                self.update_origin(Origin::Bank(*id), &entries, true);
                self.rooted_deltas.insert(id.slot, entries);
            }
            self.parents.remove(id);
        }
        self.parents.insert(root, None);
        while self.rooted_deltas.len() > MAX_ROOT_ENTRIES {
            let (slot, entries) = self.rooted_deltas.pop_first().expect("nonempty roots");
            self.update_origin(Origin::Root(slot), &entries, false);
        }
        self.root = root;
        self.root_bank_hash = bank_hash;
        Ok(())
    }

    pub fn checkpoint_blob(&self) -> Result<Vec<u8>, String> {
        self.require_no_reexecution()?;
        if self.parents.len() != 1 || !self.bank_deltas.is_empty() {
            return Err(
                "status checkpoint requires a rooted projection, not a live frontier".into(),
            );
        }
        let mut index: Vec<_> = self
            .cache
            .iter()
            .map(|(hash, block)| {
                let mut keys: Vec<_> = block
                    .keys
                    .iter()
                    .map(|(key, entries)| {
                        (
                            *key,
                            entries
                                .iter()
                                .map(|(origin, _)| origin.slot())
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect();
                keys.sort_unstable_by_key(|(key, _)| *key);
                (*hash, block.key_index, keys)
            })
            .collect();
        index.sort_unstable_by_key(|(hash, _, _)| *hash);
        // References have the same wire as Checkpoint's owned fields. Do not
        // clone every retained error/key just to serialize the section.
        let deltas: Vec<_> = self
            .rooted_deltas
            .iter()
            .map(|(slot, entries)| (*slot, true, entries))
            .collect();
        let checkpoint = (
            *b"BMSCROOT",
            1u32,
            self.root,
            self.root_bank_hash,
            deltas,
            index,
        );
        wincode::config::serialize(&checkpoint, codec::SnapshotConfig::new())
            .map_err(|e| e.to_string())
    }

    pub fn from_checkpoint(
        blob: &[u8],
        expected_root: StatusBankId,
        expected_bank_hash: Hash,
        history: &SlotHistory,
    ) -> Result<Self, String> {
        let mut remaining = blob;
        let checkpoint: Checkpoint =
            wincode::config::deserialize_from(&mut remaining, codec::SnapshotConfig::new())
                .map_err(|e| format!("decode mandatory status-cache checkpoint: {e}"))?;
        if !remaining.is_empty() || checkpoint.magic != *b"BMSCROOT" || checkpoint.version != 1 {
            return Err("invalid/trailing/unsupported status-cache checkpoint".into());
        }
        if checkpoint.root != expected_root || checkpoint.bank_hash != expected_bank_hash {
            return Err("status-cache checkpoint root identity/hash mismatch".into());
        }
        let mut this = Self::from_deltas(
            expected_root,
            expected_bank_hash,
            checkpoint.deltas,
            history,
        )?;
        if checkpoint.index.len() != this.cache.len()
            || !checkpoint
                .index
                .windows(2)
                .all(|pair| pair[0].0 < pair[1].0)
        {
            return Err("status-cache checkpoint offset inventory mismatch".into());
        }
        for (hash, offset, keys) in checkpoint.index {
            let block = this
                .cache
                .get_mut(&hash)
                .ok_or_else(|| "unknown status-cache offset blockhash".to_string())?;
            block.key_index = offset;
            if keys.len() != block.keys.len() || !keys.windows(2).all(|pair| pair[0].0 < pair[1].0)
            {
                return Err("status-cache checkpoint key inventory mismatch".into());
            }
            for (key, slots) in keys {
                let entries = block
                    .keys
                    .get_mut(&key)
                    .ok_or_else(|| "unknown status-cache checkpoint key".to_string())?;
                if slots.len() != entries.len() {
                    return Err("status-cache checkpoint insertion count mismatch".into());
                }
                if entries
                    .iter()
                    .map(|(origin, _)| origin.slot())
                    .eq(slots.iter().copied())
                {
                    continue;
                }
                let mut ordered = Vec::with_capacity(entries.len());
                for slot in slots {
                    let position = entries
                        .iter()
                        .position(|(origin, _)| origin.slot() == slot)
                        .ok_or_else(|| {
                            "status-cache checkpoint insertion slot mismatch".to_string()
                        })?;
                    ordered.push(entries.remove(position));
                }
                *entries = ordered;
            }
        }
        Ok(this)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bank(slot: Slot, identity: u8) -> StatusBankId {
        StatusBankId {
            slot,
            block_id: Hash::new_from_array([identity; 32]),
        }
    }
    fn hash(byte: u8) -> Hash {
        Hash::new_from_array([byte; 32])
    }
    fn fresh() -> BranchStatusCache {
        BranchStatusCache::from_snapshot(
            bank(0, 1),
            hash(9),
            &codec::encode(&[(0, true, vec![])]).unwrap(),
            &SlotHistory::default(),
        )
        .unwrap()
    }

    fn reexecution_fixture() -> (
        BranchStatusCache,
        StatusBankId,
        StatusBankId,
        StatusBankId,
        SlotHistory,
    ) {
        let wire =
            codec::encode(&[(0, true, vec![(hash(5), (37, vec![([90; 20], Ok(()))]))])]).unwrap();
        let mut cache =
            BranchStatusCache::from_snapshot(bank(0, 1), hash(9), &wire, &SlotHistory::default())
                .unwrap();
        let a = bank(2, 2);
        let b = bank(5, 3);
        let sibling = bank(2, 4);
        cache.register_bank(a, cache.root()).unwrap();
        cache.register_bank(b, a).unwrap();
        cache.register_bank(sibling, cache.root()).unwrap();
        for (blockhash, message, signature, status) in [
            (5, 10, 20, Ok(())),
            (
                5,
                11,
                21,
                Err(TransactionError::MaxLoadedAccountsDataSizeExceeded),
            ),
            (
                6,
                12,
                22,
                Err(TransactionError::InstructionError(
                    1,
                    InstructionError::Custom(7),
                )),
            ),
        ] {
            cache
                .record_transaction(
                    a,
                    &hash(blockhash),
                    &hash(message),
                    &[signature; 64],
                    &Ok(status),
                )
                .unwrap();
        }
        // Same truncated key on a child exercises first-visible insertion order.
        cache
            .record_transaction(
                b,
                &hash(5),
                &hash(10),
                &[20; 64],
                &Ok(Err(TransactionError::AccountNotFound)),
            )
            .unwrap();
        cache
            .record_transaction(b, &hash(5), &hash(30), &[40; 64], &Ok(Ok(())))
            .unwrap();
        cache
            .record_transaction(sibling, &hash(5), &hash(50), &[60; 64], &Ok(Ok(())))
            .unwrap();
        let mut history = SlotHistory::default();
        history.add(a.slot);
        history.add(b.slot);
        (cache, a, b, sibling, history)
    }

    #[test]
    fn reexecution_preserves_descendants_offsets_order_and_canonical_checkpoint() {
        let (mut cache, a, b, sibling, history) = reexecution_fixture();
        let before = cache
            .rooted_projection(b, hash(8), &history)
            .unwrap()
            .checkpoint_blob()
            .unwrap();
        let original_pointer = cache.cache[&hash(5)].keys[&[10; 20]].as_ptr();
        let original_bytes = cache.current_retained_bytes();
        let token = cache.begin_reexecution(a).unwrap();
        assert_eq!(token.bank(), a);
        let empty_bytes = token.retained_bytes();
        assert!(empty_bytes > 0);
        assert_eq!(cache.current_retained_bytes(), original_bytes + empty_bytes);
        assert!(cache.begin_reexecution(a).is_err());
        assert!(cache.register_bank(bank(6, 6), b).is_err());
        assert!(cache.discard_subtree(a).is_err());
        assert!(cache.advance_root(b, hash(8), &history).is_err());
        assert!(cache.rooted_projection(b, hash(8), &history).is_err());
        assert!(cache.checkpoint_blob().is_err());
        assert!(
            cache
                .record_transaction(sibling, &hash(5), &hash(51), &[61; 64], &Ok(Ok(())))
                .is_err()
        );
        assert_eq!(
            cache
                .check_transaction(a, &hash(10), &hash(5), Ok(()))
                .unwrap(),
            Ok(())
        );
        assert_eq!(cache.get_status(a, &[20; 64], &hash(5)).unwrap(), None);
        assert_eq!(
            cache.get_status(b, hash(10).as_ref(), &hash(5)).unwrap(),
            Some((a.slot, Ok(())))
        );
        assert_eq!(
            cache.get_status(b, hash(30).as_ref(), &hash(5)).unwrap(),
            Some((b.slot, Ok(())))
        );
        assert_eq!(
            cache
                .get_status(sibling, hash(50).as_ref(), &hash(5))
                .unwrap(),
            Some((sibling.slot, Ok(())))
        );
        assert!(
            cache
                .get_status(sibling, hash(10).as_ref(), &hash(5))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            cache
                .check_transaction(a, &hash(90), &hash(5), Ok(()))
                .unwrap(),
            Err(TransactionError::AlreadyProcessed)
        );

        // Different distinct-key / blockhash commit order is logically equal.
        for (blockhash, message, signature, status) in [
            (
                6,
                12,
                22,
                Err(TransactionError::InstructionError(
                    1,
                    InstructionError::Custom(7),
                )),
            ),
            (
                5,
                11,
                21,
                Err(TransactionError::MaxLoadedAccountsDataSizeExceeded),
            ),
            (5, 10, 20, Ok(())),
        ] {
            assert_eq!(
                cache
                    .check_transaction(a, &hash(message), &hash(blockhash), Ok(()))
                    .unwrap(),
                Ok(())
            );
            cache
                .record_transaction(
                    a,
                    &hash(blockhash),
                    &hash(message),
                    &[signature; 64],
                    &Ok(status.clone()),
                )
                .unwrap();
            assert_eq!(
                cache
                    .get_status(a, &[signature; 64], &hash(blockhash))
                    .unwrap(),
                Some((a.slot, status))
            );
            assert_eq!(
                cache
                    .check_transaction(a, &hash(message), &hash(blockhash), Ok(()))
                    .unwrap(),
                Err(TransactionError::AlreadyProcessed)
            );
            cache
                .record_transaction(
                    a,
                    &hash(blockhash),
                    &hash(message),
                    &[signature; 64],
                    &Err(TransactionError::AlreadyProcessed),
                )
                .unwrap();
        }
        assert!(token.retained_bytes() > empty_bytes);
        assert_eq!(
            token.state.tentative.lock().unwrap().cache[&hash(5)].key_index,
            37
        );
        assert_eq!(
            cache.current_retained_bytes(),
            original_bytes + token.retained_bytes()
        );
        assert_eq!(cache.cache[&hash(5)].key_index, 37);
        assert_eq!(
            cache.cache[&hash(5)].keys[&[10; 20]].as_ptr(),
            original_pointer
        );
        cache.finish_reexecution(token).unwrap();
        assert_eq!(cache.current_retained_bytes(), original_bytes);
        assert_eq!(
            cache.cache[&hash(5)].keys[&[10; 20]].as_ptr(),
            original_pointer
        );
        let after = cache
            .rooted_projection(b, hash(8), &history)
            .unwrap()
            .checkpoint_blob()
            .unwrap();
        assert_eq!(after, before);
        let restored = BranchStatusCache::from_checkpoint(&after, b, hash(8), &history).unwrap();
        assert_eq!(restored.checkpoint_blob().unwrap(), before);
    }

    #[test]
    fn reexecution_partial_abort_mismatch_and_panic_restore_prior_inventory() {
        let (mut cache, a, b, _, history) = reexecution_fixture();
        let before = cache
            .rooted_projection(b, hash(8), &history)
            .unwrap()
            .checkpoint_blob()
            .unwrap();
        let bytes = cache.current_retained_bytes();
        let token = cache.begin_reexecution(a).unwrap();
        cache
            .record_transaction(a, &hash(5), &hash(10), &[20; 64], &Ok(Ok(())))
            .unwrap();
        // A completely new blockhash/offset exists ONLY in this partial attempt.
        cache
            .record_transaction(
                a,
                &hash(99),
                &hash(77),
                &[78; 64],
                &Ok(Err(TransactionError::MaxLoadedAccountsDataSizeExceeded)),
            )
            .unwrap();
        assert!(
            cache
                .get_status(a, hash(77).as_ref(), &hash(99))
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get_status(b, hash(77).as_ref(), &hash(99))
                .unwrap()
                .is_none()
        );
        assert!(!cache.cache.contains_key(&hash(99)));
        assert_eq!(
            token.state.tentative.lock().unwrap().cache[&hash(99)].key_index,
            0
        );
        cache.abort_reexecution(token).unwrap();
        assert_eq!(cache.current_retained_bytes(), bytes);
        assert_eq!(
            cache
                .rooted_projection(b, hash(8), &history)
                .unwrap()
                .checkpoint_blob()
                .unwrap(),
            before
        );

        let token = cache.begin_reexecution(a).unwrap();
        cache
            .record_transaction(a, &hash(5), &hash(10), &[20; 64], &Ok(Ok(())))
            .unwrap();
        assert!(cache.finish_reexecution(token).is_err());
        assert_eq!(cache.current_retained_bytes(), bytes);
        assert_eq!(
            cache.get_status(a, hash(11).as_ref(), &hash(5)).unwrap(),
            Some((
                a.slot,
                Err(TransactionError::MaxLoadedAccountsDataSizeExceeded)
            ))
        );

        // RAII token inside the unwind scope restores automatically.
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _token = cache.begin_reexecution(a).unwrap();
            cache
                .record_transaction(a, &hash(99), &hash(77), &[78; 64], &Ok(Ok(())))
                .unwrap();
            panic!("injected partial bank replay panic");
        }));
        assert!(panic.is_err());
        assert!(cache.active_reexecution().is_none());
        assert_eq!(
            cache
                .rooted_projection(b, hash(8), &history)
                .unwrap()
                .checkpoint_blob()
                .unwrap(),
            before
        );

        // Driver-style catch retains the token outside the closure: abort it
        // explicitly before rethrowing/returning the execution failure.
        let token = cache.begin_reexecution(a).unwrap();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cache
                .record_transaction(a, &hash(5), &hash(11), &[21; 64], &Ok(Ok(())))
                .unwrap();
            panic!("injected caller-caught replay panic");
        }));
        assert!(panic.is_err());
        cache.abort_reexecution(token).unwrap();
        assert_eq!(cache.current_retained_bytes(), bytes);
        assert_eq!(
            cache
                .rooted_projection(b, hash(8), &history)
                .unwrap()
                .checkpoint_blob()
                .unwrap(),
            before
        );
    }

    #[test]
    fn reexecution_empty_bank_foreign_token_and_independent_clone() {
        let mut cache = fresh();
        let a = bank(2, 2);
        let b = bank(5, 3);
        cache.register_bank(a, cache.root()).unwrap();
        cache.register_bank(b, a).unwrap();
        cache
            .record_transaction(b, &hash(5), &hash(10), &[20; 64], &Ok(Ok(())))
            .unwrap();
        let mut history = SlotHistory::default();
        history.add(2);
        history.add(5);
        let before = cache
            .rooted_projection(b, hash(8), &history)
            .unwrap()
            .checkpoint_blob()
            .unwrap();
        assert!(cache.begin_reexecution(cache.root()).is_err());
        assert!(cache.begin_reexecution(bank(99, 99)).is_err());
        let token = cache.begin_reexecution(a).unwrap();
        let mut independent = cache.clone();
        assert!(independent.active_reexecution().is_none());
        let foreign = independent.begin_reexecution(a).unwrap();
        assert!(cache.finish_reexecution(foreign).is_err());
        assert!(cache.active_reexecution().is_some());
        assert!(independent.active_reexecution().is_none());
        assert_eq!(
            cache.get_status(b, hash(10).as_ref(), &hash(5)).unwrap(),
            Some((b.slot, Ok(())))
        );
        cache.finish_reexecution(token).unwrap();
        assert_eq!(
            cache
                .rooted_projection(b, hash(8), &history)
                .unwrap()
                .checkpoint_blob()
                .unwrap(),
            before
        );
    }

    #[test]
    fn reexecution_truncated_collisions_preserve_per_key_first_visible_order() {
        let mut cache = fresh();
        let a = bank(2, 2);
        let b = bank(5, 3);
        cache.register_bank(a, cache.root()).unwrap();
        cache.register_bank(b, a).unwrap();
        let first = hash(10);
        let mut bytes = first.to_bytes();
        bytes[31] = 99;
        let second = Hash::new_from_array(bytes);
        assert_ne!(first, second);
        let failed = Err(TransactionError::InstructionError(
            0,
            InstructionError::Custom(17),
        ));
        cache
            .record_transaction(a, &hash(5), &first, &[20; 64], &Ok(Ok(())))
            .unwrap();
        cache
            .record_transaction(a, &hash(5), &second, &[21; 64], &Ok(failed.clone()))
            .unwrap();
        cache
            .record_transaction(b, &hash(5), &hash(30), &[40; 64], &Ok(Ok(())))
            .unwrap();
        let mut history = SlotHistory::default();
        history.add(2);
        history.add(5);
        let before = cache
            .rooted_projection(b, hash(8), &history)
            .unwrap()
            .checkpoint_blob()
            .unwrap();
        let token = cache.begin_reexecution(a).unwrap();
        // Batch checks precede both insertions, matching the pinned batch path.
        assert_eq!(
            cache
                .check_transaction(a, &first, &hash(5), Ok(()))
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            cache
                .check_transaction(a, &second, &hash(5), Ok(()))
                .unwrap(),
            Ok(())
        );
        cache
            .record_transaction(a, &hash(5), &first, &[20; 64], &Ok(Ok(())))
            .unwrap();
        assert_eq!(
            cache
                .check_transaction(a, &second, &hash(5), Ok(()))
                .unwrap(),
            Err(TransactionError::AlreadyProcessed)
        );
        cache
            .record_transaction(a, &hash(5), &second, &[21; 64], &Ok(failed.clone()))
            .unwrap();
        cache.finish_reexecution(token).unwrap();
        assert_eq!(
            cache
                .rooted_projection(b, hash(8), &history)
                .unwrap()
                .checkpoint_blob()
                .unwrap(),
            before
        );

        let token = cache.begin_reexecution(a).unwrap();
        cache
            .record_transaction(a, &hash(5), &second, &[21; 64], &Ok(failed))
            .unwrap();
        cache
            .record_transaction(a, &hash(5), &first, &[20; 64], &Ok(Ok(())))
            .unwrap();
        assert!(cache.finish_reexecution(token).is_err());
        assert_eq!(
            cache.get_status(b, first.as_ref(), &hash(5)).unwrap(),
            Some((a.slot, Ok(())))
        );
        assert_eq!(
            cache
                .rooted_projection(b, hash(8), &history)
                .unwrap()
                .checkpoint_blob()
                .unwrap(),
            before
        );
    }

    #[test]
    fn retained_byte_accounting_includes_real_capacities_and_root_delta_retirement() {
        let legacy_error_cache = |text: String| {
            let wire = codec::encode(&[(
                0,
                true,
                vec![(
                    hash(5),
                    (
                        37,
                        vec![(
                            [90; 20],
                            Err(SnapshotTransactionError::InstructionError(
                                7,
                                SnapshotInstructionError::BorshIoError(text),
                            )),
                        )],
                    ),
                )],
            )])
            .unwrap();
            BranchStatusCache::from_snapshot(bank(0, 1), hash(9), &wire, &SlotHistory::default())
                .unwrap()
        };
        let empty_error = legacy_error_cache(String::new());
        let text = "legacy".repeat(1024);
        let string_bytes = text.len() as u64;
        let populated_error = legacy_error_cache(text);
        // Imported legacy strings are owned twice: lookup plus per-root delta.
        assert_eq!(
            populated_error.current_retained_bytes() - empty_error.current_retained_bytes(),
            2 * string_bytes
        );
        assert_eq!(
            populated_error.root_delta_retained_bytes()[0].1
                - empty_error.root_delta_retained_bytes()[0].1,
            string_bytes
        );
        let (mut cache, a, _, _, _) = reexecution_fixture();
        let baseline = cache.current_retained_bytes();
        let roots = cache.root_delta_retained_bytes();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].0, 0);
        assert!(roots[0].1 > 0 && roots[0].1 < baseline);
        let mut history = SlotHistory::default();
        history.add(2);
        cache.advance_root(a, hash(8), &history).unwrap();
        assert_eq!(
            cache
                .root_delta_retained_bytes()
                .iter()
                .map(|(slot, _)| *slot)
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        let mut last = a;
        for slot in 3..=MAX_ROOT_ENTRIES as u64 + 2 {
            let next = bank(slot, 7);
            cache.register_bank(next, last).unwrap();
            history.add(slot);
            cache.advance_root(next, hash(8), &history).unwrap();
            last = next;
        }
        assert!(
            !cache
                .root_delta_retained_bytes()
                .iter()
                .any(|(slot, _)| *slot == 0)
        );
        assert_eq!(cache.roots().count(), MAX_ROOT_ENTRIES);
        assert!(
            cache
                .root_delta_retained_bytes()
                .iter()
                .all(|(_, bytes)| *bytes == 0)
        );
        assert!(cache.cache.is_empty());
    }

    #[test]
    fn ancestors_see_processed_failures_siblings_never_do() {
        let mut cache = fresh();
        let a = bank(2, 2);
        let b = bank(2, 3);
        let child = bank(3, 4);
        cache.register_bank(a, cache.root()).unwrap();
        cache.register_bank(b, cache.root()).unwrap();
        cache.register_bank(child, a).unwrap();
        for (msg, outcome) in [
            (hash(10), Ok(Ok(()))),
            (
                hash(11),
                Ok(Err(TransactionError::InstructionError(
                    0,
                    InstructionError::Custom(7),
                ))),
            ),
            (
                hash(12),
                Ok(Err(TransactionError::MaxLoadedAccountsDataSizeExceeded)),
            ), // FeesOnly.status()
            (hash(13), Err(TransactionError::AccountNotFound)),
        ] {
            cache
                .record_transaction(a, &hash(5), &msg, &[msg.as_ref()[0]; 64], &outcome)
                .unwrap();
            for id in [a, child] {
                assert_eq!(
                    cache
                        .get_status(id, msg.as_ref(), &hash(5))
                        .unwrap()
                        .is_some(),
                    outcome.is_ok()
                );
                assert_eq!(
                    cache
                        .get_status(id, &[msg.as_ref()[0]; 64], &hash(5))
                        .unwrap()
                        .is_some(),
                    outcome.is_ok()
                );
            }
            assert!(
                cache
                    .get_status(b, msg.as_ref(), &hash(5))
                    .unwrap()
                    .is_none()
            );
            assert!(
                cache
                    .get_status(child, msg.as_ref(), &hash(6))
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            cache
                .check_transaction(child, &hash(11), &hash(5), Ok(()))
                .unwrap(),
            Err(TransactionError::AlreadyProcessed)
        );
        assert_eq!(
            cache
                .check_transaction(
                    child,
                    &hash(11),
                    &hash(5),
                    Err::<(), _>(TransactionError::BlockhashNotFound)
                )
                .unwrap(),
            Err(TransactionError::BlockhashNotFound)
        );
        assert!(
            cache
                .get_status(bank(3, 99), hash(10).as_ref(), &hash(5))
                .is_err()
        );
        cache.discard_subtree(a).unwrap();
        assert!(
            cache
                .get_status(child, hash(10).as_ref(), &hash(5))
                .is_err()
        );
        assert!(
            cache
                .get_status(b, hash(10).as_ref(), &hash(5))
                .unwrap()
                .is_none()
        );
    }

    use solana_instruction::error::InstructionError;

    #[test]
    fn nonzero_import_offset_clamps_message_and_signature_independently() {
        let msg = Hash::new_from_array(std::array::from_fn(|i| i as u8));
        let sig: [u8; 64] = std::array::from_fn(|i| (i + 32) as u8);
        let entries = vec![(
            hash(5),
            (
                37,
                vec![
                    (msg.as_ref()[11..31].try_into().unwrap(), Ok(())),
                    (
                        sig[37..57].try_into().unwrap(),
                        Err(SnapshotTransactionError::AccountNotFound),
                    ),
                ],
            ),
        )];
        let mut cache = BranchStatusCache::from_snapshot(
            bank(0, 1),
            hash(9),
            &codec::encode(&[(0, true, entries)]).unwrap(),
            &SlotHistory::default(),
        )
        .unwrap();
        assert!(
            cache
                .get_status(cache.root(), msg.as_ref(), &hash(5))
                .unwrap()
                .is_some()
        );
        assert_eq!(
            cache.get_status(cache.root(), &sig, &hash(5)).unwrap(),
            Some((0, Err(TransactionError::AccountNotFound)))
        );
        let a = bank(2, 2);
        cache.register_bank(a, cache.root()).unwrap();
        let mut new_sig = sig;
        new_sig[37] = 99;
        let new_msg = hash(22);
        cache
            .record_transaction(a, &hash(5), &new_msg, &new_sig, &Ok(Ok(())))
            .unwrap();
        assert!(cache.get_status(a, &new_sig, &hash(5)).unwrap().is_some());
        assert!(
            cache
                .get_status(a, new_msg.as_ref(), &hash(5))
                .unwrap()
                .is_some()
        );
        let mut history = SlotHistory::default();
        history.add(2);
        let projected = cache.rooted_projection(a, hash(8), &history).unwrap();
        let resumed = BranchStatusCache::from_checkpoint(
            &projected.checkpoint_blob().unwrap(),
            a,
            hash(8),
            &history,
        )
        .unwrap();
        assert!(resumed.get_status(a, &new_sig, &hash(5)).unwrap().is_some());
        assert!(
            resumed
                .get_status(a, new_msg.as_ref(), &hash(5))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn rooted_checkpoint_excludes_siblings_descendants_and_rejects_bad_input() {
        assert_eq!(STATUS_CACHE_CHECKPOINT_SECTION, "status_cache_v1");
        let mut cache = fresh();
        let a = bank(2, 2);
        let b = bank(2, 3);
        let child = bank(5, 4);
        cache.register_bank(a, cache.root()).unwrap();
        cache.register_bank(b, cache.root()).unwrap();
        cache.register_bank(child, a).unwrap();
        for (id, n) in [(a, 10), (b, 11), (child, 12)] {
            cache
                .record_transaction(id, &hash(5), &hash(n), &[n; 64], &Ok(Ok(())))
                .unwrap();
        }
        assert!(cache.checkpoint_blob().is_err());
        let mut history = SlotHistory::default();
        history.add(2);
        let projected = cache.rooted_projection(a, hash(8), &history).unwrap();
        let blob = projected.checkpoint_blob().unwrap();
        let restored = BranchStatusCache::from_checkpoint(&blob, a, hash(8), &history).unwrap();
        assert_eq!(restored.checkpoint_blob().unwrap(), blob);
        for n in 10..=12 {
            assert_eq!(
                restored
                    .get_status(a, hash(n).as_ref(), &hash(5))
                    .unwrap()
                    .is_some(),
                n == 10
            );
        }
        for end in 0..blob.len() {
            assert!(
                BranchStatusCache::from_checkpoint(&blob[..end], a, hash(8), &history).is_err()
            );
        }
        let mut trailing = blob.clone();
        trailing.push(0);
        assert!(BranchStatusCache::from_checkpoint(&trailing, a, hash(8), &history).is_err());
        let mut version = blob.clone();
        version[8] = 2;
        assert!(BranchStatusCache::from_checkpoint(&version, a, hash(8), &history).is_err());
        assert!(BranchStatusCache::from_checkpoint(&blob, b, hash(8), &history).is_err());
        assert!(BranchStatusCache::from_checkpoint(&blob, a, hash(9), &history).is_err());
        cache.advance_root(a, hash(8), &history).unwrap();
        assert!(
            cache
                .get_status(child, hash(12).as_ref(), &hash(5))
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get_status(child, hash(11).as_ref(), &hash(5))
                .unwrap()
                .is_none()
        );
        assert!(cache.get_status(b, hash(11).as_ref(), &hash(5)).is_err());
    }

    #[test]
    fn checkpoint_preserves_original_first_visible_insertion_not_slot_sort() {
        let mut history = SlotHistory::default();
        history.add(2);
        let entries = |error| vec![(hash(5), (0, vec![([10; 20], error)]))];
        let wire = codec::encode(&[
            (
                2,
                true,
                entries(Err(SnapshotTransactionError::AccountNotFound)),
            ),
            (0, true, entries(Ok(()))),
        ])
        .unwrap();
        let cache = BranchStatusCache::from_snapshot(bank(2, 2), hash(8), &wire, &history).unwrap();
        let expected = Some((2, Err(TransactionError::AccountNotFound)));
        assert_eq!(
            cache
                .get_status(cache.root(), hash(10).as_ref(), &hash(5))
                .unwrap(),
            expected
        );
        let blob = cache.checkpoint_blob().unwrap();
        let restored =
            BranchStatusCache::from_checkpoint(&blob, cache.root(), hash(8), &history).unwrap();
        assert_eq!(
            restored
                .get_status(restored.root(), hash(10).as_ref(), &hash(5))
                .unwrap(),
            expected
        );
        assert_eq!(restored.checkpoint_blob().unwrap(), blob);
    }

    #[test]
    fn root_count_retention_keeps_legacy_global_offset_across_checkpoint() {
        let sig: [u8; 64] = std::array::from_fn(|i| i as u8);
        let mut history = SlotHistory::default();
        let wire = codec::encode(&[(
            0,
            true,
            vec![(
                hash(5),
                (37, vec![(sig[37..57].try_into().unwrap(), Ok(()))]),
            )],
        )])
        .unwrap();
        let mut cache =
            BranchStatusCache::from_snapshot(bank(0, 1), hash(9), &wire, &history).unwrap();
        let mut signature = sig;
        signature[37] = 99;
        for n in 1..=MAX_ROOT_ENTRIES as u64 {
            // Gaps must not consume the root-count budget.
            let id = bank(n * 3, 2);
            cache.register_bank(id, cache.root()).unwrap();
            if n == 1 {
                cache
                    .record_transaction(id, &hash(5), &hash(11), &signature, &Ok(Ok(())))
                    .unwrap();
            }
            history.add(id.slot);
            cache.advance_root(id, hash(8), &history).unwrap();
        }
        assert_eq!(cache.rooted_deltas.len(), MAX_ROOT_ENTRIES);
        assert!(!cache.rooted_deltas.contains_key(&0));
        assert!(
            cache
                .get_status(cache.root(), &sig, &hash(5))
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .get_status(cache.root(), &signature, &hash(5))
                .unwrap()
                .is_some()
        );
        assert_eq!(cache.cache[&hash(5)].key_index, 37);
        let restored = BranchStatusCache::from_checkpoint(
            &cache.checkpoint_blob().unwrap(),
            cache.root(),
            hash(8),
            &history,
        )
        .unwrap();
        assert!(
            restored
                .get_status(restored.root(), &signature, &hash(5))
                .unwrap()
                .is_some()
        );
        assert_eq!(restored.cache[&hash(5)].key_index, 37);
        assert_eq!(
            restored.checkpoint_blob().unwrap(),
            cache.checkpoint_blob().unwrap()
        );
        let next = bank((MAX_ROOT_ENTRIES as u64 + 1) * 3, 3);
        cache.register_bank(next, cache.root()).unwrap();
        history.add(next.slot);
        cache.advance_root(next, hash(7), &history).unwrap();
        assert!(
            cache
                .get_status(next, &signature, &hash(5))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn discard_and_root_refuse_dangling_parents_before_mutation() {
        let mut cache = fresh();
        let a = bank(2, 2);
        let b = bank(2, 3);
        let child = bank(5, 4);
        cache.register_bank(a, cache.root()).unwrap();
        cache.register_bank(b, cache.root()).unwrap();
        cache.register_bank(child, a).unwrap();
        for (id, key) in [(a, 10), (b, 11), (child, 12)] {
            cache
                .record_transaction(id, &hash(5), &hash(key), &[key; 64], &Ok(Ok(())))
                .unwrap();
        }
        let parent = cache.parents.remove(&a).unwrap();
        assert!(cache.register_bank(bank(6, 6), child).is_err());
        let mut history = SlotHistory::default();
        history.add(b.slot);
        assert!(cache.discard_subtree(b).is_err());
        assert!(cache.advance_root(b, hash(8), &history).is_err());
        assert!(cache.bank_deltas.contains_key(&a));
        assert!(cache.bank_deltas.contains_key(&child));
        assert!(
            cache
                .get_status(b, hash(11).as_ref(), &hash(5))
                .unwrap()
                .is_some()
        );
        cache.parents.insert(a, parent);
        cache.discard_subtree(a).unwrap();
        for id in [a, child] {
            assert!(!cache.parents.contains_key(&id));
            assert!(!cache.bank_deltas.contains_key(&id));
            assert!(cache.register_bank(bank(6, 6), id).is_err());
            assert!(
                cache
                    .record_transaction(id, &hash(5), &hash(13), &[13; 64], &Ok(Ok(())))
                    .is_err()
            );
        }
        for key in [10, 12] {
            assert!(!cache.cache[&hash(5)].keys.contains_key(&[key; 20]));
        }
        assert!(
            cache
                .get_status(b, hash(11).as_ref(), &hash(5))
                .unwrap()
                .is_some()
        );
        cache.advance_root(b, hash(8), &history).unwrap();
        let blob = cache.checkpoint_blob().unwrap();
        let restored = BranchStatusCache::from_checkpoint(&blob, b, hash(8), &history).unwrap();
        assert_eq!(restored.checkpoint_blob().unwrap(), blob);
        assert_eq!(restored.parents.len(), 1);
        assert!(restored.bank_deltas.is_empty());
        assert_eq!(restored.cache[&hash(5)].keys.len(), 1);
        restored.validate_root(b, hash(8), &history).unwrap();
        assert!(restored.validate_root(b, hash(9), &history).is_err());
        assert_eq!(restored.roots().collect::<Vec<_>>(), vec![0, 2]);
    }

    #[test]
    fn root_300_with_1000_transactions_touches_only_changed_slot_keys() {
        let started = std::time::Instant::now();
        const TRANSACTIONS: u64 = 1000;
        fn keys(slot: u64, transaction: u64) -> (Hash, [u8; 64]) {
            let mut message = [0u8; 32];
            message[..8].copy_from_slice(&slot.to_le_bytes());
            message[8..16].copy_from_slice(&transaction.to_le_bytes());
            let mut signature = [0u8; 64];
            signature[..32].copy_from_slice(&message);
            signature[16] = 1;
            (Hash::new_from_array(message), signature)
        }
        let mut cache = fresh();
        let mut history = SlotHistory::default();
        for slot in 1..=MAX_ROOT_ENTRIES as u64 + 2 {
            let id = bank(slot, 2);
            cache.register_bank(id, cache.root()).unwrap();
            for transaction in 0..TRANSACTIONS {
                let (message, signature) = keys(slot, transaction);
                cache
                    .record_transaction(id, &hash(5), &message, &signature, &Ok(Ok(())))
                    .unwrap();
            }
            history.add(slot);
            let before = cache.maintenance_keys_visited;
            cache.advance_root(id, hash(8), &history).unwrap();
            assert!(cache.maintenance_keys_visited - before <= 4 * TRANSACTIONS as usize);
        }
        assert_eq!(cache.rooted_deltas.len(), MAX_ROOT_ENTRIES);
        assert_eq!(
            cache.cache[&hash(5)].keys.len(),
            2 * MAX_ROOT_ENTRIES * TRANSACTIONS as usize
        );
        assert!(
            cache.cache[&hash(5)]
                .keys
                .values()
                .all(|entries| entries.len() == 1 && entries.capacity() == 1)
        );
        let root = cache.root();
        let blob = cache.checkpoint_blob().unwrap();
        // Bound fixture peak RAM; the independent restored index is not a clone.
        drop(cache);
        let restored = BranchStatusCache::from_checkpoint(&blob, root, hash(8), &history).unwrap();
        for (slot, exists) in [(2, false), (3, true), (root.slot, true)] {
            let (message, signature) = keys(slot, TRANSACTIONS - 1);
            assert_eq!(
                restored
                    .get_status(root, message.as_ref(), &hash(5))
                    .unwrap()
                    .is_some(),
                exists
            );
            assert_eq!(
                restored
                    .get_status(root, &signature, &hash(5))
                    .unwrap()
                    .is_some(),
                exists
            );
        }
        assert_eq!(restored.checkpoint_blob().unwrap(), blob);
        eprintln!(
            "300 roots x 1000 transactions: 600000 cached keys, checkpoint_bytes={}, elapsed={:?}",
            blob.len(),
            started.elapsed()
        );
    }
}
