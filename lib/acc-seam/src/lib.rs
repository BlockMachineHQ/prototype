//! Native Bank account backend over BM's single-version durable account store.
//! Native Bank owns protocol state; this crate owns bounded account views and
//! the pre-publication rooted-storage barrier.
mod checkpoint;
mod disk_cache;
mod snapshot;
use bm_store::{AccountWrite, AccountsStore};
pub use checkpoint::CheckpointInfo;
pub use snapshot::VERIFICATION_SCRATCH_BYTES;
use solana_account::{Account, AccountSharedData, ReadableAccount};
use solana_accounts_db::external_backend::{BackendResult, BankIdentity, ExternalAccountBackend};
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, RwLock},
};

type Value = Option<(AccountSharedData, Slot)>;
type Map = BTreeMap<Pubkey, Value>;
const VIEW_BYTES: usize = 512;
const ENTRY_BYTES: usize = 256;
// Same source used by native transaction-context and AccountsDb append_vec.
pub const MAX_ACCOUNT_DATA: usize = solana_system_interface::MAX_PERMITTED_DATA_LENGTH as usize;
// AccountsStore copies the record payload into a Vec; conversion moves that Vec
// into AccountSharedData. Reserve two payloads conservatively plus metadata.
pub const READ_SCRATCH_BYTES: usize = 2 * MAX_ACCOUNT_DATA + 2 * ENTRY_BYTES;

// BankIdentity is a native type without Ord. Keep identity semantics unchanged
// and use a local tuple only for the reclaiming registry's ordering.
#[derive(Default)]
struct Registry(BTreeMap<(Slot, u64), State>);
fn identity_key(id: &BankIdentity) -> (Slot, u64) {
    (id.slot, id.bank_id)
}
impl Registry {
    fn get(&self, id: &BankIdentity) -> Option<&State> {
        self.0.get(&identity_key(id))
    }
    fn get_mut(&mut self, id: &BankIdentity) -> Option<&mut State> {
        self.0.get_mut(&identity_key(id))
    }
    fn insert(&mut self, id: BankIdentity, state: State) {
        self.0.insert(identity_key(&id), state);
    }
    fn remove(&mut self, id: &BankIdentity) -> Option<State> {
        self.0.remove(&identity_key(id))
    }
    fn contains_key(&self, id: &BankIdentity) -> bool {
        self.0.contains_key(&identity_key(id))
    }
    fn values(&self) -> impl Iterator<Item = &State> {
        self.0.values()
    }
    fn values_mut(&mut self) -> impl Iterator<Item = &mut State> {
        self.0.values_mut()
    }
    fn len(&self) -> usize {
        self.0.len()
    }
}
impl std::ops::Index<&BankIdentity> for Registry {
    type Output = State;
    fn index(&self, id: &BankIdentity) -> &State {
        &self.0[&identity_key(id)]
    }
}

#[derive(Default)]
struct State {
    parent: Option<BankIdentity>,
    initialized: bool,
    sealed: bool,
    receipt: bool,
    marked: bool,
    removed: bool,
    released: bool,
    // Flat overrides relative to the current single-version disk map. None is
    // an explicit absence anchor. No ancestor chain is retained.
    anchors: Map,
    // Only this Bank's last ordered writes, never inherited writes.
    writes: Map,
    /// Cached `State::bytes()`. Handler-hot `used()` accounting is O(1): the
    /// per-scheduler-batch `admit()` under the write lock must never scan
    /// every view's account maps.
    bytes: usize,
}
impl State {
    /// Recompute the cached byte total after wholesale map construction. All
    /// incremental mutations keep the cache exact via `value_bytes` deltas.
    fn sync_bytes(&mut self) {
        self.bytes = VIEW_BYTES + map_bytes(&self.anchors) + map_bytes(&self.writes);
    }
}
fn value_bytes(v: &Value) -> usize {
    ENTRY_BYTES + v.as_ref().map_or(0, |(a, _)| a.data().len())
}
fn map_bytes(m: &Map) -> usize {
    m.values().map(value_bytes).sum()
}
fn views_bytes(views: &Registry) -> usize {
    let mut total = 0;
    for state in views.0.values() {
        total += VIEW_BYTES + map_bytes(&state.anchors) + map_bytes(&state.writes);
    }
    total
}

struct Inner {
    disk: AccountsStore,
    views: Registry,
    /// Bounded cache of decoded disk reads. Loads are handler-hot: without it
    /// every read-only account load re-decodes its record from the mmap'd
    /// base/delta. Written keys are evicted so cached values always match the
    /// durable single-version map.
    disk_cache: crate::disk_cache::DiskCache,
    /// Cached sum of every view's `State.bytes`; maintained exactly by the
    /// write-lock mutation sites so `used()` stays O(1).
    views_bytes: usize,
    root: Option<BankIdentity>,
    limit: usize,
    poisoned: bool,
    closed: bool,
    peak_reserved: usize,
    capture_reserved: usize,
    disk_reads: usize,
    // A terminal fault hook, deliberately after one successful slot mutation.
    fail_slot: Option<Slot>,
    failure_observer: Option<Box<dyn Fn(Slot) + Send + Sync>>,
    snapshot: Option<solana_accounts_db::external_backend::VerifiedSnapshotImage>,
    restore_attempted: bool,
    attached: bool,
}
impl Inner {
    fn healthy(&self) -> BackendResult<()> {
        if self.poisoned {
            return Err("shared backend terminally poisoned".into());
        }
        Ok(())
    }
    fn writable(&self) -> BackendResult<()> {
        self.healthy()?;
        if self.closed {
            return Err("native account session is closed".into());
        }
        Ok(())
    }
    fn used(&self) -> usize {
        self.views_bytes + self.capture_reserved + self.disk_cache.bytes()
    }
    fn admit(&self, extra: usize) -> BackendResult<()> {
        if extra > self.limit.saturating_sub(self.used()) {
            return Err("shared RAM budget exhausted".into());
        }
        Ok(())
    }
    fn reserve_peak(&mut self, extra: usize) -> BackendResult<()> {
        self.admit(extra)?;
        self.peak_reserved = self.peak_reserved.max(self.used() + extra);
        Ok(())
    }
    fn disk_load(&self, key: &Pubkey) -> BackendResult<Value> {
        if let Some(hit) = self.disk_cache.get(key) {
            return Ok(hit);
        }
        let value = self.disk_load_uncached(key)?;
        self.disk_cache.put(key, &value);
        Ok(value)
    }

    fn disk_load_uncached(&self, key: &Pubkey) -> BackendResult<Value> {
        // Bounded store inputs and validated clean-checkpoint locations imply every delta Loc.size
        // is <= native max + record header. Delta::get/encode::read_record check
        // that exact Loc size against the disk data_len BEFORE rec.data.to_vec().
        // A corrupted larger on-disk length therefore errors before allocation.
        // AccountsStore's diagnostic bounded_delta_account_index is NOT a sizing
        // API: it calls allocating get. Do not use it for scratch admission.
        Ok(self.disk.get(key)?.map(|a| {
            (
                AccountSharedData::from(Account {
                    lamports: a.lamports,
                    data: a.data,
                    owner: a.owner,
                    executable: a.executable,
                    rent_epoch: a.rent_epoch,
                }),
                a.modification_slot,
            )
        }))
    }
    fn load(&self, id: BankIdentity, key: &Pubkey) -> BackendResult<Value> {
        self.healthy()?;
        let s = &self.views[&id];
        // Removal prohibits new mutation/forks, but does not invalidate pinned readers.
        match s.anchors.get(key) {
            Some(v) => Ok(v.clone()),
            None => self.disk_load(key),
        }
    }
}

pub struct View {
    id: BankIdentity,
    inner: Arc<RwLock<Inner>>,
}
impl std::fmt::Debug for View {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("BmView").field(&self.id).finish()
    }
}
impl Drop for View {
    fn drop(&mut self) {
        let mut i = self.inner.write().unwrap();
        if let Some(state) = i.views.remove(&self.id) {
            i.views_bytes -= state.bytes;
        }
    }
}
impl View {
    /// Create a new genesis account store. Existing directories require explicit
    /// snapshot attachment or native checkpoint restoration.
    pub fn fresh(path: &Path, limit: usize) -> BackendResult<Arc<Self>> {
        if path.exists() {
            return Err("native genesis requires a new store directory".into());
        }
        let disk = AccountsStore::open(path)?;
        // Even failure before the first durable root must leave a dirty store.
        disk.begin_runtime_session()?;
        if limit < VIEW_BYTES {
            return Err("shared RAM budget exhausted".into());
        }
        let id = BankIdentity {
            slot: 0,
            bank_id: 0,
        };
        let mut views = Registry::default();
        let mut genesis = State::default();
        genesis.sync_bytes();
        views.insert(id, genesis);
        let views_bytes = views_bytes(&views);
        Ok(Arc::new(Self {
            id,
            inner: Arc::new(RwLock::new(Inner {
                disk,
                disk_cache: disk_cache::DiskCache::new(limit / 2),
                views,
                views_bytes,
                root: None,
                limit,
                poisoned: false,
                closed: false,
                peak_reserved: VIEW_BYTES,
                capture_reserved: 0,
                disk_reads: 0,
                fail_slot: None,
                failure_observer: None,
                snapshot: None,
                restore_attempted: false,
                attached: false,
            })),
        }))
    }
    pub fn budget_used(&self) -> usize {
        self.inner.read().unwrap().used()
    }
    /// Decoded-read cache counters; hits/misses/bytes. Cache fill is a benign
    /// read-path side effect and may advance `budget_used` without any
    /// durable-state change.
    pub fn disk_cache_stats(&self) -> crate::disk_cache::DiskCacheStats {
        self.inner.read().unwrap().disk_cache.stats()
    }
    pub fn durable_load(&self, key: &Pubkey) -> BackendResult<Value> {
        let i = self.inner.read().unwrap();
        i.healthy()?;
        i.disk_load(key)
    }
    /// Diagnostic counters remain readable after poison; they cannot mutate state.
    pub fn budget_peak(&self) -> usize {
        self.inner.read().unwrap().peak_reserved
    }
    pub fn preflight_disk_reads(&self) -> usize {
        self.inner.read().unwrap().disk_reads
    }
    pub fn view_count(&self) -> usize {
        self.inner.read().unwrap().views.len()
    }
    pub fn durable_slot(&self) -> Slot {
        self.inner.read().unwrap().disk.bank_slot()
    }

    /// Capture exact sealed per-Bank writes before rooting clears them. This is
    /// a trusted lifecycle API: the owner must supply the backend transferred to
    /// the native replay session, and only publish after verify_applied succeeds.
    /// The complete path must extend this backend's current durable root.
    /// Native account data and bridge conversion scratch remain charged until
    /// the returned receipt drops, including when oracle authorization defers.
    pub fn capture_root_updates(&self, path: &[BankIdentity]) -> BackendResult<RootUpdates> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        let target = *path.last().ok_or("empty root update path")?;
        let mut parent = i.root;
        let mut bytes = 0usize;
        for id in path {
            let state = i.views.get(id).ok_or("unknown root update Bank")?;
            if state.parent != parent
                || !state.sealed
                || state.receipt
                || state.removed
                || state.released
            {
                return Err("root updates require an exact new sealed rooted suffix".into());
            }
            bytes = bytes
                .checked_add(VIEW_BYTES)
                .and_then(|bytes| bytes.checked_add(map_bytes(&state.writes).checked_mul(2)?))
                .ok_or("root update budget overflow")?;
            parent = Some(*id);
        }
        i.reserve_peak(bytes)?;
        let batches = path
            .iter()
            .map(|id| {
                (
                    *id,
                    i.views[id]
                        .writes
                        .iter()
                        .map(|(key, value)| {
                            (
                                *key,
                                value
                                    .as_ref()
                                    .map(|(account, _)| account.clone())
                                    .unwrap_or_default(),
                            )
                        })
                        .collect(),
                )
            })
            .collect();
        i.capture_reserved += bytes;
        Ok(RootUpdates {
            inner: self.inner.clone(),
            target,
            bytes,
            batches,
        })
    }
    #[cfg(feature = "dev-context-only-utils")]
    pub fn inject_root_failure(&self, slot: Slot) {
        self.inner.write().unwrap().fail_slot = Some(slot);
    }
    #[cfg(feature = "dev-context-only-utils")]
    pub fn observe_root_failure(&self, observer: impl Fn(Slot) + Send + Sync + 'static) {
        self.inner.write().unwrap().failure_observer = Some(Box::new(observer));
    }
}

/// Bounded write receipt, not root authorization. Failed/partial native rooting
/// cannot pass verify_applied, and dropping an unpublished receipt refunds it.
pub struct RootUpdates {
    inner: Arc<RwLock<Inner>>,
    target: BankIdentity,
    bytes: usize,
    batches: Vec<(BankIdentity, Vec<(Pubkey, AccountSharedData)>)>,
}

impl RootUpdates {
    pub fn verify_applied(&self) -> BackendResult<()> {
        let i = self.inner.read().unwrap();
        i.writable()?;
        if i.root != Some(self.target)
            || i.disk.bank_slot() != self.target.slot
            || !i
                .views
                .get(&self.target)
                .is_some_and(|state| state.receipt && state.marked)
        {
            return Err("root updates have no completed native root receipt".into());
        }
        Ok(())
    }

    pub fn batches(&self) -> impl Iterator<Item = (Slot, &[(Pubkey, AccountSharedData)])> {
        self.batches
            .iter()
            .map(|(identity, updates)| (identity.slot, updates.as_slice()))
    }
}

impl Drop for RootUpdates {
    fn drop(&mut self) {
        drop(std::mem::take(&mut self.batches));
        self.inner.write().unwrap().capture_reserved -= self.bytes;
    }
}

#[cfg(test)]
mod root_update_tests;
impl ExternalAccountBackend for View {
    fn identity(&self) -> BankIdentity {
        self.id
    }
    fn parent_identity(&self) -> Option<BankIdentity> {
        self.inner.read().unwrap().views[&self.id].parent
    }
    fn initialize_empty_genesis(&self) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        if i.snapshot.is_some() {
            return Err("snapshot view cannot initialize genesis".into());
        }
        let s = i.views.get_mut(&self.id).unwrap();
        if s.initialized || s.parent.is_some() || !s.anchors.is_empty() {
            return Err("not fresh genesis".into());
        }
        s.initialized = true;
        Ok(())
    }
    fn initialize_verified_snapshot(
        &self,
        image: &solana_accounts_db::external_backend::VerifiedSnapshotImage,
    ) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        let result = snapshot::initialize(self.id, &mut i, image);
        if result.is_err() {
            i.poisoned = true;
        }
        result
    }
    fn load(&self, key: &Pubkey) -> BackendResult<Value> {
        self.inner.read().unwrap().load(self.id, key)
    }
    fn store(&self, accounts: &[(Pubkey, AccountSharedData)]) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        if i.snapshot
            .as_ref()
            .is_some_and(|image| self.id.slot == image.slot)
        {
            i.poisoned = true;
            return Err(
                "native snapshot restore is frozen: initialization writes are unsupported".into(),
            );
        }
        if accounts
            .iter()
            .any(|(_, a)| a.data().len() > MAX_ACCOUNT_DATA)
        {
            return Err("account exceeds native maximum data length".into());
        }
        let s = &i.views[&self.id];
        if !s.initialized || s.sealed || s.removed || s.released {
            return Err("view is not writable".into());
        }
        // Conservative admission before cloning; repeated writes consume no
        // retained history. Input batch transient storage is native-owned.
        let extra: usize = accounts
            .iter()
            .map(|(_, a)| 2 * (ENTRY_BYTES + a.data().len()))
            .sum();
        i.admit(extra)?;
        let mut views_delta = 0usize;
        for (k, _) in accounts {
            i.disk_cache.evict(k);
        }
        {
            let s = i.views.get_mut(&self.id).unwrap();
            for (k, a) in accounts {
                let v = (a.lamports() != 0).then(|| (a.clone(), self.id.slot));
                let anchor_delta = match s.anchors.get(k) {
                    Some(old) => value_bytes(&v).saturating_sub(value_bytes(old)),
                    None => value_bytes(&v),
                };
                s.anchors.insert(*k, v.clone());
                let write_delta = match s.writes.get(k) {
                    Some(old) => value_bytes(&v).saturating_sub(value_bytes(old)),
                    None => value_bytes(&v),
                };
                s.writes.insert(*k, v);
                s.bytes += anchor_delta + write_delta;
                views_delta += anchor_delta + write_delta;
            }
        }
        i.views_bytes += views_delta;
        Ok(())
    }
    fn fork_child(&self, child: BankIdentity) -> BackendResult<Arc<dyn ExternalAccountBackend>> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        let s = &i.views[&self.id];
        if !s.sealed
            || s.removed
            || s.released
            || child.slot <= self.id.slot
            || i.views.contains_key(&child)
        {
            return Err("invalid child identity or parent lifetime".into());
        }
        i.admit(VIEW_BYTES + map_bytes(&s.anchors))?;
        let anchors = s.anchors.clone();
        let mut child_state = State {
            parent: Some(self.id),
            initialized: true,
            anchors,
            ..State::default()
        };
        child_state.sync_bytes();
        i.views_bytes += child_state.bytes;
        i.views.insert(child, child_state);
        Ok(Arc::new(Self {
            id: child,
            inner: self.inner.clone(),
        }))
    }
    fn seal(&self) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        let s = i.views.get_mut(&self.id).unwrap();
        if s.removed || !s.initialized || (s.released && !s.receipt) {
            return Err("cannot seal invalid view".into());
        }
        s.sealed = true;
        Ok(())
    }
    fn apply_root(&self, path: &[BankIdentity]) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        let result = Self::apply_root_inner(self.id, &mut i, path);
        // ALL root errors are contract-terminal, including validation/admission
        // errors before mutation. Native callers abort; direct callers cannot retry.
        if result.is_err() {
            i.poisoned = true;
        }
        result
    }
    fn mark_root(&self) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.writable()?;
        let s = i.views.get_mut(&self.id).unwrap();
        if !s.receipt || !s.sealed || s.removed {
            return Err("missing root barrier receipt".into());
        }
        s.marked = true;
        Ok(())
    }
    fn remove_unrooted(&self, banks: &[BankIdentity]) -> BackendResult<()> {
        let mut i = self.inner.write().unwrap();
        i.healthy()?;
        for id in banks {
            if i.views.get(id).is_some_and(|s| s.receipt) {
                return Err("cannot remove receipted root".into());
            }
        }
        for id in banks {
            if let Some(s) = i.views.get_mut(id) {
                s.removed = true;
            }
        }
        Ok(())
    }
    fn release_bank(&self) -> BackendResult<()> {
        // Cleanup is permitted after poison; it cannot make a view usable again.
        self.inner
            .write()
            .unwrap()
            .views
            .get_mut(&self.id)
            .unwrap()
            .released = true;
        Ok(())
    }
}
impl View {
    fn apply_root_inner(
        target: BankIdentity,
        i: &mut Inner,
        path: &[BankIdentity],
    ) -> BackendResult<()> {
        if i.snapshot.is_some() && !i.attached {
            return Err("snapshot restore has not succeeded".into());
        }
        if path.last() != Some(&target) {
            return Err("root path endpoint mismatch".into());
        }
        let mut previous = None;
        let mut new_started = false;
        for id in path {
            let s = i.views.get(id).ok_or("unknown root identity")?;
            if !s.sealed || s.removed || (s.released && !s.receipt) {
                return Err("unsealed, removed or released unreceipted root".into());
            }
            if let Some(p) = previous
                && s.parent != Some(p)
            {
                return Err("discontinuous root path".into());
            }
            if s.receipt {
                if new_started {
                    return Err("rooted suffix after new path".into());
                }
            } else {
                if !new_started && s.parent != i.root {
                    return Err("path does not extend durable root".into());
                }
                new_started = true;
            }
            previous = Some(*id);
        }
        // Preflight the ENTIRE suffix while holding the shared lock. Charge
        // disk-old and every path-new value for every possible survivor anchor,
        // plus temporary maps/vectors. Deliberately conservative; there is no
        // partial mutation on admission refusal and no version-chain fallback.
        let has_new = path.iter().any(|id| !i.views[id].receipt);
        let scratch = if has_new { READ_SCRATCH_BYTES } else { 0 };
        // Must succeed BEFORE the very first allocating AccountsStore::get.
        i.reserve_peak(scratch)?;
        let mut extra = scratch;
        for id in path {
            if i.views[id].receipt {
                continue;
            }
            extra = extra
                .checked_add(map_bytes(&i.views[id].writes))
                .ok_or("budget overflow")?;
            for (key, new) in &i.views[id].writes {
                i.disk_reads += 1;
                let old = i.disk_load(key)?;
                let anchors = value_bytes(&old)
                    .checked_add(value_bytes(new))
                    .and_then(|bytes| bytes.checked_mul(i.views.len() + 1))
                    .ok_or("budget overflow")?;
                extra = extra.checked_add(anchors).ok_or("budget overflow")?;
            }
        }
        i.reserve_peak(extra)?;
        // Pure retries never apply writes again.
        for id in path {
            if i.views[id].receipt {
                continue;
            }
            let writes = i.views[id].writes.clone();
            for key in writes.keys() {
                let old = i.disk_load(key)?;
                for s in i.views.values_mut() {
                    if s.anchors.contains_key(key) {
                        continue;
                    }
                    let bytes = value_bytes(&old);
                    s.anchors.insert(*key, old.clone());
                    s.bytes += bytes;
                    i.views_bytes += bytes;
                }
            }
            if i.fail_slot == Some(id.slot) {
                if let Some(observer) = &i.failure_observer {
                    observer(i.disk.bank_slot());
                }
                return Err("injected second-slot root failure".into());
            }
            let live: Vec<_> = writes
                .iter()
                .filter_map(|(k, v)| {
                    v.as_ref().map(|(a, _)| AccountWrite {
                        pubkey: *k,
                        lamports: a.lamports(),
                        rent_epoch: a.rent_epoch(),
                        owner: *a.owner(),
                        executable: a.executable(),
                        data: a.data(),
                    })
                })
                .collect();
            let deletes: Vec<_> = writes
                .iter()
                .filter_map(|(k, v)| v.is_none().then_some(*k))
                .collect();
            // The immutable image is already the disk root. Native snapshot
            // reconstruction is frozen and permits no initialization writes.
            if !(i
                .snapshot
                .as_ref()
                .is_some_and(|image| image.slot == id.slot)
                && writes.is_empty())
            {
                i.disk.commit_slot(id.slot, &live, &deletes, None)?;
                for key in writes.keys() {
                    i.disk_cache.evict(key);
                }
            }
            // Rebase every surviving view, including losers and released-but-pinned readers.
            for s in i.views.values_mut() {
                for (key, new) in &writes {
                    if s.anchors.get(key) == Some(new) {
                        let bytes = value_bytes(new);
                        s.anchors.remove(key);
                        s.bytes -= bytes;
                        i.views_bytes -= bytes;
                    }
                }
            }
            let s = i.views.get_mut(id).unwrap();
            i.views_bytes -= map_bytes(&s.writes);
            s.bytes -= map_bytes(&s.writes);
            s.writes.clear();
            s.receipt = true;
            i.root = Some(*id);
        }
        Ok(())
    }
}
