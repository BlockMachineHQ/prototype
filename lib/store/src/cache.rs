//! Experimental rooted RAM cache. The I/O gate serializes publication, misses,
//! eviction and close. Hits only take `state`; backing I/O never holds `state`.
//! This deliberately starts with one I/O lane, not per-key writer generations.
//! Replay keeps exact speculative/history semantics and its publication gate.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, Weak};

use solana_account::{Account, AccountSharedData, ReadableAccount};
use solana_pubkey::Pubkey;

use crate::{AccountLocation, AccountView, AccountsStore, Result, StoreError};

// Conservative entry/hash/clock/allocation metadata reservation, not RSS.
pub(crate) const ENTRY_BYTES: usize = 512;

#[derive(Clone)]
pub struct SharedAccount {
    pub account: AccountSharedData,
    pub modification_slot: u64,
}

impl From<AccountView> for SharedAccount {
    fn from(view: AccountView) -> Self {
        Self {
            modification_slot: view.modification_slot,
            account: AccountSharedData::from(Account {
                lamports: view.lamports,
                data: view.data,
                owner: view.owner,
                executable: view.executable,
                rent_epoch: view.rent_epoch,
            }),
        }
    }
}

impl SharedAccount {
    pub(crate) fn owned_view(&self, pubkey: Pubkey) -> AccountView {
        AccountView {
            pubkey,
            modification_slot: self.modification_slot,
            lamports: self.account.lamports(),
            rent_epoch: self.account.rent_epoch(),
            owner: *self.account.owner(),
            executable: self.account.executable(),
            data: self.account.data().to_vec(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RamStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub publications: u64,
    pub superseded_dirty: u64,
    pub resident_bytes: usize,
    pub retired_bytes: usize,
    pub dirty_entries: usize,
    pub entries: usize,
    /// Conservative retained container-capacity estimate, separate from records.
    pub container_bytes: usize,
    pub workspace_bytes: usize,
}

struct Entry {
    value: Option<SharedAccount>,
    location: AccountLocation,
    dirty: bool,
    referenced: bool,
}

fn charge(value: &Option<SharedAccount>) -> usize {
    ENTRY_BYTES.saturating_add(value.as_ref().map_or(0, |v| v.account.capacity()))
}

fn shared(value: &Option<SharedAccount>) -> bool {
    value.as_ref().is_some_and(|v| v.account.is_shared())
}

#[derive(Default)]
struct State {
    entries: HashMap<Pubkey, Entry>,
    clock: VecDeque<Pubkey>,
    // Retained replaced versions cannot be rematerialized by rooted lookup;
    // historical readers already hold their exact native allocation. Keep our
    // weak identity and conservative charge until escaped inner handles release.
    // A strong retirement handle would itself pin a metadata-only successor
    // sharing the same native data allocation and prevent its reclamation.
    retired: HashMap<usize, Retired>,
    stats: RamStats,
}

struct Retired {
    data: Weak<Vec<u8>>,
    bytes: usize,
}

impl State {
    fn reap_retired(&mut self) {
        let mut released = 0;
        self.retired.retain(|_, v| {
            if v.data.strong_count() > 0 {
                true
            } else {
                released += v.bytes;
                false
            }
        });
        self.stats.retired_bytes -= released;
        let capacity = self.retired.len().saturating_mul(2);
        self.retired.shrink_to(capacity);
    }
}

pub(crate) struct RamCache {
    pub(crate) io: Mutex<()>,
    state: Mutex<State>,
    limit: usize,
    pub(crate) workspace: Mutex<Vec<u8>>,
    workspace_limit: usize,
}

impl RamCache {
    pub(crate) fn new(limit: usize) -> Result<Self> {
        if limit < ENTRY_BYTES {
            return Err(StoreError::CapacityExceeded {
                requested: ENTRY_BYTES,
                available: limit,
            });
        }
        // Separate, preallocated reclamation headroom. The experimental record
        // limit is explicit; it is not a guessed protocol maximum or exemption.
        let workspace_limit = limit.min(16 << 20);
        let mut workspace = Vec::new();
        workspace
            .try_reserve_exact(workspace_limit)
            .map_err(|e| StoreError::Corrupt(format!("writeback workspace reserve: {e}")))?;
        Ok(Self {
            io: Mutex::new(()),
            state: Mutex::new(State::default()),
            limit,
            workspace: Mutex::new(workspace),
            workspace_limit,
        })
    }

    pub(crate) fn stats(&self) -> RamStats {
        let state = self.state.lock().unwrap();
        let mut stats = state.stats;
        stats.entries = state.entries.len();
        stats.container_bytes = state.entries.capacity() * (size_of::<(Pubkey, Entry)>() + 8) * 2
            + state.clock.capacity() * size_of::<Pubkey>()
            + state.retired.capacity() * (size_of::<(usize, Retired)>() + 8) * 2;
        stats.workspace_bytes = self.workspace_limit;
        stats
    }

    fn hit(&self, key: &Pubkey) -> Option<(Option<SharedAccount>, AccountLocation)> {
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.get_mut(key)?;
        entry.referenced = true;
        let result = (entry.value.clone(), entry.location);
        state.stats.hits += 1;
        Some(result)
    }

    pub(crate) fn get(
        &self,
        store: &AccountsStore,
        key: &Pubkey,
    ) -> Result<(Option<SharedAccount>, AccountLocation)> {
        if let Some(value) = self.hit(key) {
            return Ok(value);
        }
        let _io = self.io.lock().unwrap();
        // Single flight including followers that waited for another key's I/O.
        if let Some(value) = self.hit(key) {
            return Ok(value);
        }
        self.make_room(store, ENTRY_BYTES)?;
        let available = {
            let state = self.state.lock().unwrap();
            self.limit - state.stats.resident_bytes - state.stats.retired_bytes - ENTRY_BYTES
        };
        let max_data = self
            .workspace_limit
            .saturating_sub(crate::encode::HEADER_LEN);
        let loaded = match store.backing_get_bounded(key, available.min(max_data)) {
            Err(StoreError::CapacityExceeded { requested, .. }) => {
                if requested > max_data {
                    return Err(StoreError::CapacityExceeded {
                        requested,
                        available: max_data,
                    });
                }
                self.make_room(store, requested.saturating_add(ENTRY_BYTES))?;
                store.backing_get_bounded(key, requested)?
            }
            result => result?,
        };
        let (view, location) = loaded;
        let value = view.map(SharedAccount::from);
        let mut state = self.state.lock().unwrap();
        state.stats.misses += 1;
        state.stats.resident_bytes += charge(&value);
        state.clock.push_back(*key);
        state.entries.insert(
            *key,
            Entry {
                value: value.clone(),
                location,
                dirty: false,
                referenced: true,
            },
        );
        Ok((value, location))
    }

    // Caller holds io. No waiting on pin release: only independently reclaimable
    // entries can fund admission. Native releases are discovered on pressure.
    fn make_room(&self, store: &AccountsStore, requested: usize) -> Result<()> {
        let rounds = {
            let mut state = self.state.lock().unwrap();
            state.reap_retired();
            state.clock.len().saturating_mul(2)
        };
        for _ in 0..=rounds {
            let victim = {
                let mut state = self.state.lock().unwrap();
                let available = self.limit - state.stats.resident_bytes - state.stats.retired_bytes;
                if requested <= available {
                    return Ok(());
                }
                let Some(key) = state.clock.pop_front() else {
                    break;
                };
                state.clock.push_back(key);
                let entry = state.entries.get_mut(&key).expect("clock identity");
                if entry.referenced {
                    entry.referenced = false;
                    continue;
                }
                if shared(&entry.value) {
                    continue;
                }
                (key, entry.value.clone(), entry.dirty)
            };
            let (key, value, dirty) = victim;
            if dirty {
                store.write_shared_record(&key, value.as_ref())?;
            }
            drop(value);
            let mut state = self.state.lock().unwrap();
            let entry = state.entries.get_mut(&key).unwrap();
            entry.dirty = false;
            if dirty {
                state.stats.dirty_entries -= 1;
            }
            // A fast hit may have issued a native handle during backing I/O.
            if !shared(&state.entries[&key].value) {
                let entry = state.entries.remove(&key).unwrap();
                state.stats.resident_bytes -= charge(&entry.value);
                state.stats.evictions += 1;
                // Selected key is the back of the clock; hits do not reorder it.
                assert_eq!(state.clock.pop_back(), Some(key));
            }
        }
        let mut state = self.state.lock().unwrap();
        state.reap_retired();
        let available = self.limit - state.stats.resident_bytes - state.stats.retired_bytes;
        if requested <= available {
            Ok(())
        } else {
            Err(StoreError::CapacityExceeded {
                requested,
                available,
            })
        }
    }

    /// io is held by the store, including lifecycle closure and watermark update.
    pub(crate) fn publish(
        &self,
        store: &AccountsStore,
        slot: u64,
        writes: &[(Pubkey, AccountSharedData)],
        deletes: &[Pubkey],
    ) -> Result<()> {
        for (_, value) in writes {
            let requested = crate::encode::HEADER_LEN.saturating_add(value.data().len());
            if requested > self.workspace_limit {
                return Err(StoreError::CapacityExceeded {
                    requested,
                    available: self.workspace_limit,
                });
            }
        }
        let requested = writes
            .iter()
            .fold(deletes.len().checked_mul(ENTRY_BYTES), |sum, (_, value)| {
                sum?.checked_add(ENTRY_BYTES)?.checked_add(value.capacity())
            })
            .ok_or(StoreError::CapacityExceeded {
                requested: usize::MAX,
                available: self.limit,
            })?;
        // Reserve complete incoming batch before any authoritative mutation.
        self.make_room(store, requested)?;
        let mut state = self.state.lock().unwrap();
        state
            .entries
            .try_reserve(writes.len() + deletes.len())
            .map_err(|e| StoreError::Corrupt(format!("cache reserve: {e}")))?;
        state
            .clock
            .try_reserve(writes.len() + deletes.len())
            .map_err(|e| StoreError::Corrupt(format!("clock reserve: {e}")))?;
        state
            .retired
            .try_reserve(writes.len() + deletes.len())
            .map_err(|e| StoreError::Corrupt(format!("retired reserve: {e}")))?;
        for (key, value) in deletes
            .iter()
            .map(|key| (*key, None))
            .chain(writes.iter().map(|(key, account)| {
                (
                    *key,
                    (account.lamports() != 0).then(|| SharedAccount {
                        account: account.clone(),
                        modification_slot: slot,
                    }),
                )
            }))
        {
            let before = state.entries.get(&key).map_or_else(
                || store.backing_contains(&key),
                |entry| entry.value.is_some(),
            );
            store.update_logical_len(before, value.is_some());
            let location = if value.is_some() {
                AccountLocation::Ram
            } else {
                AccountLocation::RamTombstone
            };
            if let Some(old) = state.entries.remove(&key) {
                state.stats.resident_bytes -= charge(&old.value);
                if old.dirty {
                    state.stats.superseded_dirty += 1;
                    state.stats.dirty_entries -= 1;
                }
                if let Some(old) = old.value
                    && old.account.is_shared()
                    && !value.as_ref().is_some_and(|next| {
                        Arc::ptr_eq(&old.account.data_clone(), &next.account.data_clone())
                    })
                {
                    let bytes = ENTRY_BYTES + old.account.capacity();
                    let data = Arc::downgrade(&old.account.data_clone());
                    let identity = data.as_ptr() as usize;
                    if let std::collections::hash_map::Entry::Vacant(entry) =
                        state.retired.entry(identity)
                    {
                        entry.insert(Retired { data, bytes });
                        state.stats.retired_bytes += bytes;
                    }
                }
            } else {
                state.clock.push_back(key);
            }
            state.stats.resident_bytes += charge(&value);
            state.stats.dirty_entries += 1;
            state.stats.publications += 1;
            state.entries.insert(
                key,
                Entry {
                    value,
                    location,
                    dirty: true,
                    referenced: true,
                },
            );
        }
        Ok(())
    }

    /// Explicit evidence/checkpoint drain only; never periodic or per-bank.
    /// Caller holds io, so no stale completion can overwrite a newer publication.
    pub(crate) fn drain(&self, store: &AccountsStore) -> Result<()> {
        // The I/O gate fixes clock membership/order. Hits only set reference bits.
        // Stack-bounded batches avoid a full-cache key allocation at shutdown.
        let total = self.state.lock().unwrap().clock.len();
        for offset in (0..total).step_by(64) {
            let mut keys = [Pubkey::default(); 64];
            let mut count = 0;
            {
                let state = self.state.lock().unwrap();
                for index in offset..(offset + 64).min(total) {
                    let key = state.clock[index];
                    if state.entries[&key].dirty {
                        keys[count] = key;
                        count += 1;
                    }
                }
            }
            for key in &keys[..count] {
                let value = self.state.lock().unwrap().entries[key].value.clone();
                store.write_shared_record(key, value.as_ref())?;
                let mut state = self.state.lock().unwrap();
                state.entries.get_mut(key).unwrap().dirty = false;
                state.stats.dirty_entries -= 1;
            }
        }
        Ok(())
    }
}
