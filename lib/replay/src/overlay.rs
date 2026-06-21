use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{Builder, JoinHandle};

use ::metrics::counter;
use bm_store::{AccountView, AccountWrite, AccountsStore, Result as StoreResult};
use crossbeam_channel::{Receiver, Sender};
use solana_account::{AccountSharedData, ReadableAccount, WritableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::metrics::{OVERLAY_ACCOUNTS_WRITTEN, OVERLAY_SLOTS_COMMITTED};

#[derive(Debug, Error)]
pub enum OverlayError {
    #[error(transparent)]
    Store(#[from] bm_store::StoreError),
    #[error("flush worker stopped")]
    FlushStopped,
    #[error("flush worker failed: {0}")]
    FlushFailed(String),
}

type Result<T> = std::result::Result<T, OverlayError>;

#[derive(Clone)]
pub struct OverlayAccount {
    pub account: AccountSharedData,
    pub slot: Slot,
    durable: bool,
}

pub struct OverlayStore {
    inner: Arc<OverlayInner>,
    flush_tx: Sender<FlushRequest>,
}

pub struct OverlayFlushWorker {
    thread: JoinHandle<()>,
}

struct OverlayInner {
    base: Arc<AccountsStore>,
    indexed_owners: Vec<Pubkey>,
    max_hot_accounts: usize,
    writes: RwLock<HashMap<Pubkey, HotEntry>>,
    flush_error: Mutex<Option<String>>,
}

struct FlushRequest {
    slot: Slot,
    writes: Vec<(Pubkey, AccountSharedData)>,
    deletes: Vec<Pubkey>,
}

#[derive(Clone)]
enum HotEntry {
    Account(OverlayAccount),
    Deleted { slot: Slot, durable: bool },
}

impl OverlayStore {
    pub fn spawn(
        base: Arc<AccountsStore>,
        indexed_owners: Vec<Pubkey>,
        max_hot_accounts: usize,
    ) -> (Self, OverlayFlushWorker) {
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base,
            indexed_owners,
            max_hot_accounts,
            writes: RwLock::new(HashMap::new()),
            flush_error: Mutex::new(None),
        });
        let worker_inner = inner.clone();
        let thread = Builder::new()
            .name("bmReplayFlush".into())
            .spawn(move || run_flush_worker(worker_inner, flush_rx))
            .expect("spawn replay flush worker");

        (Self { inner, flush_tx }, OverlayFlushWorker { thread })
    }

    pub fn base(&self) -> &Arc<AccountsStore> {
        &self.inner.base
    }

    pub fn get(&self, pubkey: &Pubkey) -> StoreResult<Option<OverlayAccount>> {
        if let Some(entry) = self.inner.writes.read().unwrap().get(pubkey).cloned() {
            return Ok(match entry {
                HotEntry::Account(account) => Some(account),
                HotEntry::Deleted { .. } => None,
            });
        }
        self.inner
            .base
            .get(pubkey)
            .map(|view| view.map(|view| account_from_view(view, self.inner.base.bank_slot())))
    }

    pub fn stage_commit(
        &self,
        slot: Slot,
        writes: Vec<(Pubkey, AccountSharedData)>,
        deletes: Vec<Pubkey>,
    ) -> Result<()> {
        self.check_flush_error()?;

        let mut flush_writes = Vec::with_capacity(writes.len());
        let mut flush_deletes = deletes;
        {
            let mut hot = self.inner.writes.write().unwrap();
            for pubkey in &flush_deletes {
                hot.insert(
                    *pubkey,
                    HotEntry::Deleted {
                        slot,
                        durable: false,
                    },
                );
            }
            for (pubkey, account) in writes {
                if account.lamports() == 0 {
                    hot.insert(
                        pubkey,
                        HotEntry::Deleted {
                            slot,
                            durable: false,
                        },
                    );
                    flush_deletes.push(pubkey);
                    continue;
                }
                hot.insert(
                    pubkey,
                    HotEntry::Account(OverlayAccount {
                        account: account.clone(),
                        slot,
                        durable: false,
                    }),
                );
                flush_writes.push((pubkey, account));
            }
        }

        self.flush_tx
            .send(FlushRequest {
                slot,
                writes: flush_writes,
                deletes: flush_deletes,
            })
            .map_err(|_| OverlayError::FlushStopped)
    }

    pub fn check_flush_error(&self) -> Result<()> {
        match self.inner.flush_error.lock().unwrap().clone() {
            Some(error) => Err(OverlayError::FlushFailed(error)),
            None => Ok(()),
        }
    }

    pub fn hot_len(&self) -> usize {
        self.inner.writes.read().unwrap().len()
    }

    /// Pending slot commits queued for the flush worker. Grows when replay
    /// stages writes faster than rocksdb `commit_slot` drains them.
    pub fn flush_backlog(&self) -> usize {
        self.flush_tx.len()
    }

    pub fn is_empty(&self) -> bool {
        self.hot_len() == 0
    }
}

impl OverlayFlushWorker {
    pub fn join(self) -> std::thread::Result<()> {
        self.thread.join()
    }
}

fn run_flush_worker(inner: Arc<OverlayInner>, rx: Receiver<FlushRequest>) {
    while let Ok(request) = rx.recv() {
        if let Err(error) = flush_request(&inner, request) {
            *inner.flush_error.lock().unwrap() = Some(error.to_string());
            break;
        }
    }
}

fn flush_request(inner: &OverlayInner, request: FlushRequest) -> Result<()> {
    let writes: Vec<AccountWrite<'_>> = request
        .writes
        .iter()
        .map(|(pubkey, account)| AccountWrite {
            pubkey: *pubkey,
            lamports: account.lamports(),
            rent_epoch: account.rent_epoch(),
            owner: *account.owner(),
            executable: account.executable(),
            data: account.data(),
        })
        .collect();
    inner.base.commit_slot(
        request.slot,
        &inner.indexed_owners,
        &writes,
        &request.deletes,
    )?;
    counter!(OVERLAY_SLOTS_COMMITTED).increment(1);
    counter!(OVERLAY_ACCOUNTS_WRITTEN).increment(request.writes.len() as u64);
    mark_durable_and_evict(inner, request.slot, &request.writes, &request.deletes);
    Ok(())
}

fn mark_durable_and_evict(
    inner: &OverlayInner,
    slot: Slot,
    writes: &[(Pubkey, AccountSharedData)],
    deletes: &[Pubkey],
) {
    let mut hot = inner.writes.write().unwrap();
    for (pubkey, _) in writes {
        if let Some(HotEntry::Account(account)) = hot.get_mut(pubkey) {
            if account.slot == slot {
                account.durable = true;
            }
        }
    }
    for pubkey in deletes {
        if matches!(hot.get(pubkey), Some(HotEntry::Deleted { slot: entry_slot, .. }) if *entry_slot == slot)
        {
            hot.remove(pubkey);
        }
    }

    if inner.max_hot_accounts == 0 || hot.len() <= inner.max_hot_accounts {
        return;
    }

    let over = hot.len() - inner.max_hot_accounts;
    let mut candidates: Vec<(Slot, Pubkey)> = hot
        .iter()
        .filter_map(|(pubkey, entry)| match entry {
            HotEntry::Account(account) => account.durable.then_some((account.slot, *pubkey)),
            HotEntry::Deleted { slot, durable } => durable.then_some((*slot, *pubkey)),
        })
        .collect();
    candidates.sort_unstable_by_key(|(slot, pubkey)| (*slot, *pubkey));
    for (_, pubkey) in candidates.into_iter().take(over) {
        hot.remove(&pubkey);
    }
}

fn account_from_view(view: AccountView, slot: Slot) -> OverlayAccount {
    let mut account = AccountSharedData::new_rent_epoch(
        view.lamports,
        view.data.len(),
        &view.owner,
        view.rent_epoch,
    );
    account.set_data_from_slice(&view.data);
    account.set_executable(view.executable);
    OverlayAccount {
        account,
        slot,
        durable: true,
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    #[test]
    fn delete_tombstone_hides_base_until_flush_is_durable() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pubkey = Pubkey::new_unique();
        base.commit_slot(
            1,
            &[],
            &[AccountWrite {
                pubkey,
                lamports: 10,
                rent_epoch: 0,
                owner,
                executable: false,
                data: b"old",
            }],
            &[],
        )
        .unwrap();

        let (overlay, rx) = overlay_without_worker(base.clone());
        overlay.stage_commit(2, Vec::new(), vec![pubkey]).unwrap();

        assert!(overlay.get(&pubkey).unwrap().is_none());
        assert!(base.get(&pubkey).unwrap().is_some());

        let request = rx.try_recv().unwrap();
        flush_request(overlay.inner.as_ref(), request).unwrap();

        assert!(overlay.is_empty());
        assert!(base.get(&pubkey).unwrap().is_none());

        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn overlay_without_worker(base: Arc<AccountsStore>) -> (OverlayStore, Receiver<FlushRequest>) {
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base,
            indexed_owners: Vec::new(),
            max_hot_accounts: 1024,
            writes: RwLock::new(HashMap::new()),
            flush_error: Mutex::new(None),
        });
        (OverlayStore { inner, flush_tx }, flush_rx)
    }

    fn temp_store_dir() -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "bm-replay-overlay-test-{}-{nanos}",
            std::process::id()
        ))
    }
}
