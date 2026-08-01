use std::sync::{Arc, Condvar, Mutex, Weak};

use bm_replay::ports::{CheckpointSection, ReplayCheckpoint, VersionedAccount};
use solana_account::ReadableAccount;
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::{
    AccountsStore, StoreError,
    store::{
        AccountWrite, Checkpoint, MAX_BANK_HASHES_CHECKPOINT_BYTES, MAX_LT_HASH_CHECKPOINT_BYTES,
        MAX_RECENT_BLOCKHASHES_CHECKPOINT_BYTES, MAX_RUNNING_STATE_CHECKPOINT_BYTES,
        logical_resident_bytes,
    },
};

const SERIALIZATION_SCRATCH_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy)]
pub struct PublicationConfig {
    pub checkpoint_interval_slots: Slot,
    pub max_candidate_bytes: usize,
    pub max_dirty_suffix_bytes: usize,
}

#[derive(Debug, Error)]
pub enum PublisherError {
    #[error("publisher stopped")]
    Stopped,
    #[error("publisher failed: {0}")]
    Failed(String),
    #[error("publisher panicked: {0}")]
    Panicked(String),
    #[error("publication candidate needs {requested} reserved bytes, limit is {limit}")]
    ByteBudget { requested: usize, limit: usize },
    #[error("checkpoint slot {slot} does not equal logical frontier {frontier}")]
    WrongFrontier { slot: Slot, frontier: Slot },
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublisherExit {
    Shutdown,
}

pub struct PublicationController {
    store: Arc<AccountsStore>,
    shared: Arc<Shared>,
}

pub struct PublicationService {
    store: Arc<AccountsStore>,
    shared: Arc<Shared>,
    checkpoint_interval_slots: Slot,
}

struct Shared {
    state: Mutex<QueueState>,
    admission: Mutex<()>,
    wake: Condvar,
    max_candidate_bytes: usize,
    #[cfg(test)]
    fail_publish: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    panic_publish: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pause_publish: std::sync::atomic::AtomicBool,
}

struct QueueState {
    pending: Option<Candidate>,
    executing_bytes: usize,
    retained_bytes: usize,
    closed: bool,
    persist_on_close: bool,
    failure: Option<PublisherFailure>,
    coalesced: u64,
}

#[derive(Clone)]
enum PublisherFailure {
    Failed(String),
    Panicked(String),
}

struct Candidate {
    slot: Slot,
    accounts: Vec<(Pubkey, VersionedAccount)>,
    checkpoint: ReplayCheckpoint,
    reserved_bytes: usize,
    _permit: BytePermit,
}

struct BytePermit {
    shared: Weak<Shared>,
    bytes: usize,
}

impl AccountsStore {
    pub fn publication(
        self: &Arc<Self>,
        config: PublicationConfig,
    ) -> Result<(PublicationController, PublicationService), PublisherError> {
        if config.checkpoint_interval_slots == 0
            || config.max_candidate_bytes == 0
            || config.max_dirty_suffix_bytes == 0
        {
            return Err(PublisherError::Failed(
                "publication bounds and checkpoint interval must be nonzero".into(),
            ));
        }
        self.start_publication(config.max_dirty_suffix_bytes)?;
        let shared = Arc::new(Shared {
            state: Mutex::new(QueueState {
                pending: None,
                executing_bytes: 0,
                retained_bytes: 0,
                closed: false,
                persist_on_close: true,
                failure: None,
                coalesced: 0,
            }),
            admission: Mutex::new(()),
            wake: Condvar::new(),
            max_candidate_bytes: config.max_candidate_bytes,
            #[cfg(test)]
            fail_publish: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            panic_publish: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            pause_publish: std::sync::atomic::AtomicBool::new(false),
        });
        Ok((
            PublicationController {
                store: self.clone(),
                shared: shared.clone(),
            },
            PublicationService {
                store: self.clone(),
                shared,
                checkpoint_interval_slots: config.checkpoint_interval_slots,
            },
        ))
    }
}

impl PublicationController {
    pub fn observe_checkpoint(
        &self,
        slot: Slot,
        checkpoint: ReplayCheckpoint,
    ) -> Result<(), PublisherError> {
        let _admission = self.shared.admission.lock().unwrap();
        for (name, actual, limit) in [
            (
                "lt_hash",
                checkpoint.lt_hash.len(),
                MAX_LT_HASH_CHECKPOINT_BYTES,
            ),
            (
                "bank_hashes",
                checkpoint.bank_hashes.len(),
                MAX_BANK_HASHES_CHECKPOINT_BYTES,
            ),
            (
                "recent_blockhashes",
                checkpoint.recent_blockhashes.len(),
                MAX_RECENT_BLOCKHASHES_CHECKPOINT_BYTES,
            ),
            (
                "running_state",
                checkpoint.running_state.len(),
                MAX_RUNNING_STATE_CHECKPOINT_BYTES,
            ),
        ] {
            if actual > limit {
                return Err(PublisherError::Failed(format!(
                    "checkpoint {name} has {actual} bytes, limit is {limit}"
                )));
            }
        }
        let (logical_bytes, account_count, logical_capacity) = {
            let logical = self.store.logical.read().unwrap();
            if logical.frontier != slot {
                return Err(PublisherError::WrongFrontier {
                    slot,
                    frontier: logical.frontier,
                });
            }
            (
                logical.bytes,
                logical.accounts.len(),
                logical.accounts.capacity(),
            )
        };
        let checkpoint_bytes = checkpoint_size(&checkpoint).ok_or(PublisherError::ByteBudget {
            requested: usize::MAX,
            limit: self.shared.max_candidate_bytes,
        })?;
        let logical_resident = logical_resident_bytes(logical_bytes, logical_capacity).ok_or(
            PublisherError::ByteBudget {
                requested: usize::MAX,
                limit: self.shared.max_candidate_bytes,
            },
        )?;
        let container_bytes = std::mem::size_of::<Candidate>()
            .checked_add(std::mem::size_of::<Vec<(Pubkey, VersionedAccount)>>())
            .and_then(|bytes| {
                bytes.checked_add(
                    account_count.checked_mul(std::mem::size_of::<(Pubkey, VersionedAccount)>())?,
                )
            })
            .and_then(|bytes| {
                bytes.checked_add(
                    checkpoint
                        .sections
                        .len()
                        .checked_mul(std::mem::size_of::<CheckpointSection>())?,
                )
            })
            .ok_or(PublisherError::ByteBudget {
                requested: usize::MAX,
                limit: self.shared.max_candidate_bytes,
            })?;
        // Peak while one candidate publishes. Count the still-readable logical
        // HashMap, its cloned candidate payload, all per-account grouping and
        // commit reservation vectors, the largest encoded record, all checkpoint
        // clones/codec output, and canonical delta-generation scratch. Multiple
        // executing/pending candidates each hold an independent permit.
        let per_account_scratch = std::mem::size_of::<Slot>()
            .checked_add(std::mem::size_of::<AccountWrite<'static>>())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Pubkey>()))
            .and_then(|bytes| bytes.checked_add(64))
            .and_then(|bytes| bytes.checked_mul(account_count))
            .ok_or(PublisherError::ByteBudget {
                requested: usize::MAX,
                limit: self.shared.max_candidate_bytes,
            })?;
        let largest_record = {
            let logical = self.store.logical.read().unwrap();
            logical
                .accounts
                .values()
                .map(|account| account.account.data().len())
                .max()
                .unwrap_or(0)
                .checked_add(crate::encode::HEADER_LEN)
                .ok_or(PublisherError::ByteBudget {
                    requested: usize::MAX,
                    limit: self.shared.max_candidate_bytes,
                })?
        };
        let generation_scratch =
            self.store
                .generation_scratch_bytes()
                .ok_or(PublisherError::ByteBudget {
                    requested: usize::MAX,
                    limit: self.shared.max_candidate_bytes,
                })?;
        let reserved_bytes = logical_resident
            .checked_add(logical_bytes)
            .and_then(|bytes| bytes.checked_add(checkpoint_bytes.checked_mul(3)?))
            .and_then(|bytes| bytes.checked_add(container_bytes))
            .and_then(|bytes| bytes.checked_add(per_account_scratch))
            .and_then(|bytes| bytes.checked_add(largest_record))
            .and_then(|bytes| bytes.checked_add(generation_scratch))
            .and_then(|bytes| bytes.checked_add(SERIALIZATION_SCRATCH_BYTES))
            .ok_or(PublisherError::ByteBudget {
                requested: usize::MAX,
                limit: self.shared.max_candidate_bytes,
            })?;
        let permit = self.reserve(reserved_bytes)?;
        let accounts = {
            let logical = self.store.logical.read().unwrap();
            if logical.frontier != slot {
                return Err(PublisherError::WrongFrontier {
                    slot,
                    frontier: logical.frontier,
                });
            }
            logical
                .accounts
                .iter()
                .map(|(pubkey, account)| (*pubkey, account.clone()))
                .collect::<Vec<_>>()
        };
        let candidate = Candidate {
            slot,
            accounts,
            checkpoint,
            reserved_bytes,
            _permit: permit,
        };
        let mut queue = self.shared.state.lock().unwrap();
        if let Some(error) = &queue.failure {
            return Err(error.as_error());
        }
        if queue.closed {
            return Err(PublisherError::Stopped);
        }
        let replaced = queue.pending.replace(candidate);
        if replaced.is_some() {
            queue.coalesced = queue.coalesced.saturating_add(1);
        }
        self.shared.wake.notify_one();
        drop(queue);
        drop(replaced);
        self.store.publication_admitted(slot);
        Ok(())
    }

    fn reserve(&self, bytes: usize) -> Result<BytePermit, PublisherError> {
        if bytes > self.shared.max_candidate_bytes {
            return Err(PublisherError::ByteBudget {
                requested: bytes,
                limit: self.shared.max_candidate_bytes,
            });
        }
        let mut queue = self.shared.state.lock().unwrap();
        loop {
            if let Some(error) = &queue.failure {
                return Err(error.as_error());
            }
            if queue.closed {
                return Err(PublisherError::Stopped);
            }
            let requested =
                queue
                    .retained_bytes
                    .checked_add(bytes)
                    .ok_or(PublisherError::ByteBudget {
                        requested: usize::MAX,
                        limit: self.shared.max_candidate_bytes,
                    })?;
            if requested <= self.shared.max_candidate_bytes {
                queue.retained_bytes = requested;
                return Ok(BytePermit {
                    shared: Arc::downgrade(&self.shared),
                    bytes,
                });
            }
            queue = self.shared.wake.wait(queue).unwrap();
        }
    }

    pub fn check_failure(&self) -> Result<(), PublisherError> {
        match &self.shared.state.lock().unwrap().failure {
            Some(error) => Err(error.as_error()),
            None => Ok(()),
        }
    }

    pub fn pending(&self) -> usize {
        self.shared.state.lock().unwrap().pending.is_some() as usize
    }

    pub fn close(&self) {
        let mut state = self.shared.state.lock().unwrap();
        state.closed = true;
        state.persist_on_close = true;
        drop(state);
        self.store.publication_closed();
        self.shared.wake.notify_all();
    }

    /// Stop without publishing a clean generation. Used only by a host-handle
    /// safety-net Drop; the composition root performs clean close explicitly
    /// after replay producers and shred/feed workers are joined.
    pub fn abort(&self) {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.closed = true;
        state.persist_on_close = false;
        drop(state);
        self.store.publication_closed();
        self.shared.wake.notify_all();
    }

    #[cfg(test)]
    pub fn inject_failure(&self) {
        self.shared
            .fail_publish
            .store(true, std::sync::atomic::Ordering::Release);
        self.shared.wake.notify_one();
    }

    #[cfg(test)]
    pub fn inject_panic(&self) {
        self.shared
            .panic_publish
            .store(true, std::sync::atomic::Ordering::Release);
        self.shared.wake.notify_one();
    }

    #[cfg(test)]
    fn pause(&self) {
        self.shared
            .pause_publish
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    fn resume(&self) {
        self.shared
            .pause_publish
            .store(false, std::sync::atomic::Ordering::Release);
        self.shared.wake.notify_all();
    }

    #[cfg(test)]
    fn retained_state(&self) -> (usize, usize, usize) {
        let queue = self.shared.state.lock().unwrap();
        (
            queue.retained_bytes,
            usize::from(queue.executing_bytes != 0),
            usize::from(queue.pending.is_some()),
        )
    }
}

impl PublicationService {
    pub fn run(self) -> Result<PublisherExit, PublisherError> {
        let store = self.store.clone();
        let shared = self.shared.clone();
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.run_inner())) {
            Ok(result) => result,
            Err(payload) => {
                let message = panic_message(payload);
                latch_failure(&store, &shared, PublisherFailure::Panicked(message.clone()));
                Err(PublisherError::Panicked(message))
            }
        }
    }

    fn run_inner(self) -> Result<PublisherExit, PublisherError> {
        loop {
            let candidate = {
                let mut queue = self.shared.state.lock().unwrap();
                while queue.pending.is_none() && !queue.closed {
                    queue = self.shared.wake.wait(queue).unwrap();
                }
                match queue.pending.take() {
                    Some(candidate) => {
                        queue.executing_bytes = candidate.reserved_bytes;
                        #[cfg(test)]
                        while self
                            .shared
                            .pause_publish
                            .load(std::sync::atomic::Ordering::Acquire)
                        {
                            queue = self.shared.wake.wait(queue).unwrap();
                        }
                        candidate
                    }
                    None => break,
                }
            };
            if let Err(error) = self.publish(candidate) {
                self.fail(error.to_string());
                return Err(error);
            }
            self.shared.state.lock().unwrap().executing_bytes = 0;
            self.shared.wake.notify_all();
        }
        let persist_on_close = self.shared.state.lock().unwrap().persist_on_close;
        if persist_on_close && let Err(error) = self.store.persist_on_shutdown() {
            self.fail(error.to_string());
            return Err(error.into());
        }
        Ok(PublisherExit::Shutdown)
    }

    fn publish(&self, candidate: Candidate) -> Result<(), PublisherError> {
        #[cfg(test)]
        if self
            .shared
            .panic_publish
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            panic!("injected publisher panic");
        }
        #[cfg(test)]
        if self
            .shared
            .fail_publish
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(PublisherError::Failed(
                "injected publication failure".into(),
            ));
        }
        let mut modified_slots: Vec<Slot> = candidate
            .accounts
            .iter()
            .map(|(_, account)| account.modified_slot)
            .collect();
        modified_slots.sort_unstable();
        modified_slots.dedup();
        let checkpoint = Checkpoint {
            lt_hash: candidate.checkpoint.lt_hash,
            bank_hashes: candidate.checkpoint.bank_hashes,
            recent_blockhashes: candidate.checkpoint.recent_blockhashes,
            running_state: candidate.checkpoint.running_state,
            sections: candidate
                .checkpoint
                .sections
                .into_iter()
                .map(CheckpointSection::into_parts)
                .collect(),
        };
        for modified_slot in modified_slots {
            let writes: Vec<AccountWrite<'_>> = candidate
                .accounts
                .iter()
                .filter(|(_, account)| {
                    account.modified_slot == modified_slot && account.account.lamports() != 0
                })
                .map(|(pubkey, versioned)| AccountWrite {
                    pubkey: *pubkey,
                    lamports: versioned.account.lamports(),
                    rent_epoch: versioned.account.rent_epoch(),
                    owner: *versioned.account.owner(),
                    executable: versioned.account.executable(),
                    data: versioned.account.data(),
                })
                .collect();
            let deletes: Vec<Pubkey> = candidate
                .accounts
                .iter()
                .filter(|(_, account)| {
                    account.modified_slot == modified_slot && account.account.lamports() == 0
                })
                .map(|(pubkey, _)| *pubkey)
                .collect();
            let final_checkpoint = (modified_slot == candidate.slot).then_some(&checkpoint);
            let commit_start = std::time::Instant::now();
            self.store
                .commit_slot(modified_slot, &writes, &deletes, final_checkpoint)?;
            let commit_ns = commit_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            self.store
                .record_publication_commit(1, writes.len() as u64, commit_ns);
        }
        if self.store.bank_slot() != candidate.slot {
            let commit_start = std::time::Instant::now();
            self.store
                .commit_slot(candidate.slot, &[], &[], Some(&checkpoint))?;
            let commit_ns = commit_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            self.store.record_publication_commit(1, 0, commit_ns);
        }
        self.store.reclaim_published_logical(candidate.slot);
        self.store.publication_progress(candidate.slot);
        if candidate.slot.saturating_sub(self.store.durable_slot())
            >= self.checkpoint_interval_slots
        {
            self.store.persist_generation()?;
        }
        Ok(())
    }

    fn fail(&self, error: String) {
        latch_failure(&self.store, &self.shared, PublisherFailure::Failed(error));
    }
}

impl PublisherFailure {
    fn as_error(&self) -> PublisherError {
        match self {
            Self::Failed(message) => PublisherError::Failed(message.clone()),
            Self::Panicked(message) => PublisherError::Panicked(message.clone()),
        }
    }
}

impl Drop for BytePermit {
    fn drop(&mut self) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        let mut queue = shared
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        queue.retained_bytes = queue
            .retained_bytes
            .checked_sub(self.bytes)
            .expect("publication byte permits cannot over-release");
        drop(queue);
        shared.wake.notify_all();
    }
}

fn latch_failure(store: &AccountsStore, shared: &Shared, failure: PublisherFailure) {
    let message = match &failure {
        PublisherFailure::Failed(message) | PublisherFailure::Panicked(message) => message.clone(),
    };
    let mut queue = shared
        .state
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if queue.failure.is_none() {
        queue.failure = Some(failure);
    }
    drop(queue);
    store.publication_failed(message);
    shared.wake.notify_all();
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_string())
}

fn checkpoint_size(checkpoint: &ReplayCheckpoint) -> Option<usize> {
    checkpoint
        .lt_hash
        .len()
        .checked_add(checkpoint.bank_hashes.len())
        .and_then(|bytes| bytes.checked_add(checkpoint.recent_blockhashes.len()))
        .and_then(|bytes| bytes.checked_add(checkpoint.running_state.len()))
        .and_then(|bytes| {
            checkpoint
                .sections
                .iter()
                .try_fold(bytes, |bytes, section| {
                    bytes
                        .checked_add(section.name().len())
                        .and_then(|bytes| bytes.checked_add(section.data().len()))
                })
        })
}

#[cfg(test)]
mod tests {
    use bm_replay::ports::{AccountUpdate, ReplayState, ReplayStateError, ReplayStateUpdate};
    use solana_account::AccountSharedData;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    fn checkpoint() -> ReplayCheckpoint {
        ReplayCheckpoint {
            lt_hash: vec![1; 16],
            bank_hashes: vec![2; 16],
            recent_blockhashes: vec![3; 16],
            running_state: vec![4; 16],
            sections: bm_replay::ports::CheckpointSections::default(),
        }
    }

    fn update(parent: Slot, slot: Slot, pubkey: Pubkey) -> ReplayStateUpdate {
        ReplayStateUpdate::new(
            parent,
            slot,
            vec![AccountUpdate {
                pubkey,
                account: AccountSharedData::new(slot, 8, &Pubkey::new_unique()),
            }],
        )
        .unwrap()
    }

    fn sized_update(parent: Slot, slot: Slot, pubkey: Pubkey, bytes: usize) -> ReplayStateUpdate {
        let mut account = AccountSharedData::new(slot, 0, &Pubkey::new_unique());
        account.set_data_from_slice(&vec![slot as u8; bytes]);
        ReplayStateUpdate::new(parent, slot, vec![AccountUpdate { pubkey, account }]).unwrap()
    }

    fn config(bytes: usize) -> PublicationConfig {
        PublicationConfig {
            checkpoint_interval_slots: 1,
            max_candidate_bytes: bytes,
            max_dirty_suffix_bytes: bytes,
        }
    }

    #[test]
    fn pending_candidate_coalesces_and_final_publication_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store.publication(config(1 << 20)).unwrap();
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        store.apply_block(&update(0, 1, first)).unwrap();
        controller.observe_checkpoint(1, checkpoint()).unwrap();
        store.apply_block(&update(1, 2, second)).unwrap();
        controller.observe_checkpoint(2, checkpoint()).unwrap();
        assert_eq!(controller.pending(), 1);
        controller.close();
        assert_eq!(service.run().unwrap(), PublisherExit::Shutdown);
        drop(controller);
        drop(store);

        let reopened = AccountsStore::open(dir.path()).unwrap();
        assert_eq!(reopened.bank_slot(), 2);
        assert_eq!(reopened.get(&first).unwrap().unwrap().modified_slot, 1);
        assert_eq!(reopened.get(&second).unwrap().unwrap().modified_slot, 2);
    }

    #[test]
    fn candidate_byte_budget_is_checked_before_admission() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, _service) = store
            .publication(PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 128,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        store
            .apply_block(&update(0, 1, Pubkey::new_unique()))
            .unwrap();
        assert!(matches!(
            controller.observe_checkpoint(1, checkpoint()),
            Err(PublisherError::ByteBudget { .. })
        ));
        assert_eq!(controller.pending(), 0);
    }

    #[test]
    fn publisher_failure_is_typed_and_refuses_later_admission() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store.publication(config(1 << 20)).unwrap();
        store
            .apply_block(&update(0, 1, Pubkey::new_unique()))
            .unwrap();
        controller.observe_checkpoint(1, checkpoint()).unwrap();
        controller.inject_failure();
        controller.close();
        assert!(matches!(service.run(), Err(PublisherError::Failed(_))));
        assert!(matches!(
            controller.check_failure(),
            Err(PublisherError::Failed(_))
        ));
        assert!(matches!(
            controller.observe_checkpoint(1, checkpoint()),
            Err(PublisherError::Failed(_))
        ));
    }

    #[test]
    fn executing_pending_and_third_candidate_never_escape_byte_bound() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let limit = 150 * 1024;
        let (controller, service) = store.publication(config(limit)).unwrap();
        let controller = Arc::new(controller);
        controller.pause();

        store
            .apply_block(&update(0, 1, Pubkey::new_unique()))
            .unwrap();
        controller.observe_checkpoint(1, checkpoint()).unwrap();
        let service_thread = std::thread::spawn(move || service.run());
        while controller.retained_state().1 == 0 {
            std::thread::yield_now();
        }
        store
            .apply_block(&update(1, 2, Pubkey::new_unique()))
            .unwrap();
        controller.observe_checkpoint(2, checkpoint()).unwrap();
        let (retained, executing, pending) = controller.retained_state();
        assert_eq!((executing, pending), (1, 1));
        assert!(retained <= limit);

        store
            .apply_block(&update(2, 3, Pubkey::new_unique()))
            .unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let third = controller.clone();
        let third_thread = std::thread::spawn(move || {
            done_tx
                .send(third.observe_checkpoint(3, checkpoint()))
                .unwrap();
        });
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
        assert!(controller.retained_state().0 <= limit);

        controller.resume();
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("publication progress wakes third admission")
            .unwrap();
        third_thread.join().unwrap();
        assert!(controller.retained_state().0 <= limit);
        controller.close();
        assert_eq!(
            service_thread.join().unwrap().unwrap(),
            PublisherExit::Shutdown
        );
    }

    #[test]
    fn owner_scan_uses_logical_value_over_executing_pending_and_delta_versions() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let pubkey = Pubkey::new_unique();
        let delta_owner = Pubkey::new_unique();
        let executing_owner = Pubkey::new_unique();
        let pending_owner = Pubkey::new_unique();
        store
            .commit_slot(
                1,
                &[AccountWrite {
                    pubkey,
                    lamports: 1,
                    rent_epoch: 0,
                    owner: delta_owner,
                    executable: false,
                    data: b"delta",
                }],
                &[],
                None,
            )
            .unwrap();
        let (controller, service) = store.publication(config(1 << 20)).unwrap();
        let controller = Arc::new(controller);
        controller.pause();
        let account = |owner, data: &[u8]| {
            let mut account = AccountSharedData::new(2, 0, &owner);
            account.set_data_from_slice(data);
            account
        };
        store
            .apply_block(
                &ReplayStateUpdate::new(
                    0,
                    2,
                    vec![AccountUpdate {
                        pubkey,
                        account: account(executing_owner, b"executing"),
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        controller.observe_checkpoint(2, checkpoint()).unwrap();
        let service_thread = std::thread::spawn(move || service.run());
        while controller.retained_state().1 == 0 {
            std::thread::yield_now();
        }
        store
            .apply_block(
                &ReplayStateUpdate::new(
                    2,
                    3,
                    vec![AccountUpdate {
                        pubkey,
                        account: account(pending_owner, b"pending"),
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        controller.observe_checkpoint(3, checkpoint()).unwrap();

        let accounts = AccountsStore::accounts_by_owner(
            &store,
            &[delta_owner, executing_owner, pending_owner],
        )
        .unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].0, pubkey);
        assert_eq!(accounts[0].1.owner, pending_owner);
        assert_eq!(accounts[0].1.modified_slot, 3);
        assert_eq!(accounts[0].1.data, b"pending");

        controller.resume();
        controller.close();
        service_thread.join().unwrap().unwrap();
    }

    #[test]
    fn dirty_suffix_backpressure_wakes_on_progress_failure_and_shutdown() {
        for outcome in ["progress", "failure", "shutdown"] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
            let (controller, service) = store
                .publication(PublicationConfig {
                    checkpoint_interval_slots: 1,
                    max_candidate_bytes: 2 * 1024 * 1024,
                    max_dirty_suffix_bytes: 24 * 1024,
                })
                .unwrap();
            let controller = Arc::new(controller);
            controller.pause();
            store
                .apply_block(&sized_update(0, 1, Pubkey::new_unique(), 16 * 1024))
                .unwrap();
            controller.observe_checkpoint(1, checkpoint()).unwrap();
            let service_thread = std::thread::spawn(move || service.run());
            while controller.retained_state().1 == 0 {
                std::thread::yield_now();
            }

            let blocked_store = store.clone();
            let (done_tx, done_rx) = mpsc::channel();
            let blocked = std::thread::spawn(move || {
                done_tx
                    .send(blocked_store.apply_block(&sized_update(
                        1,
                        2,
                        Pubkey::new_unique(),
                        16 * 1024,
                    )))
                    .unwrap();
            });
            assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
            match outcome {
                "progress" => controller.resume(),
                "failure" => {
                    controller.inject_failure();
                    controller.resume();
                }
                "shutdown" => {
                    controller.close();
                    controller.resume();
                }
                _ => unreachable!(),
            }
            let result = done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("publisher state change wakes dirty suffix");
            if outcome == "progress" {
                result.unwrap();
                controller.close();
                assert!(service_thread.join().unwrap().is_ok());
            } else {
                assert!(matches!(result, Err(ReplayStateError::Invariant(_))));
                let _ = service_thread.join().unwrap();
            }
            blocked.join().unwrap();
        }
    }

    #[test]
    fn saturated_small_account_suffix_progresses_from_prior_admission() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store
            .publication(PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 16 * 1024 * 1024,
                max_dirty_suffix_bytes: 220 * 1024,
            })
            .unwrap();
        let controller = Arc::new(controller);
        controller.pause();
        let small_updates = |parent, slot| {
            ReplayStateUpdate::new(
                parent,
                slot,
                (0..256)
                    .map(|_| AccountUpdate {
                        pubkey: Pubkey::new_unique(),
                        account: AccountSharedData::new(1, 0, &Pubkey::new_unique()),
                    })
                    .collect(),
            )
            .unwrap()
        };
        store.apply_block(&small_updates(0, 1)).unwrap();
        controller.observe_checkpoint(1, checkpoint()).unwrap();
        let service_thread = std::thread::spawn(move || service.run());
        while controller.retained_state().1 == 0 {
            std::thread::yield_now();
        }

        let blocked_store = store.clone();
        let second = small_updates(1, 2);
        let (done_tx, done_rx) = mpsc::channel();
        let blocked = std::thread::spawn(move || {
            done_tx.send(blocked_store.apply_block(&second)).unwrap();
        });
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());

        controller.resume();
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the prior admitted checkpoint releases suffix capacity")
            .unwrap();
        blocked.join().unwrap();
        assert_eq!(store.dirty_suffix_accounts(), 256);
        assert!(store.dirty_suffix_bytes() <= 220 * 1024);

        controller.observe_checkpoint(2, checkpoint()).unwrap();
        controller.close();
        assert_eq!(
            service_thread.join().unwrap().unwrap(),
            PublisherExit::Shutdown
        );
    }

    #[test]
    fn store_metrics_report_reads_publication_and_warm_handoff() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        store.set_read_cache_bytes(1 << 20);
        let pubkey = Pubkey::new_unique();
        assert!(store.get(&pubkey).unwrap().is_none());
        store.apply_block(&update(0, 1, pubkey)).unwrap();
        assert!(store.get(&pubkey).unwrap().is_some());

        let (controller, service) = store.publication(config(1 << 20)).unwrap();
        controller.observe_checkpoint(1, checkpoint()).unwrap();
        controller.close();
        service.run().unwrap();
        assert_eq!(store.dirty_suffix_accounts(), 0);
        assert!(store.get(&pubkey).unwrap().is_some());

        let metrics = store.metrics_snapshot();
        assert_eq!(metrics.get_hot, 1);
        assert_eq!(metrics.get_base, 2);
        assert_eq!(metrics.cache_hit, 1);
        assert_eq!(metrics.cache_miss, 1);
        assert_eq!(metrics.cache_seed, 1);
        assert_eq!(metrics.slots_committed, 1);
        assert_eq!(metrics.accounts_written, 1);
        assert!(metrics.commit_ns > 0);
    }

    #[test]
    fn oversized_single_block_fails_before_logical_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store
            .publication(PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1024,
            })
            .unwrap();
        assert!(matches!(
            store.apply_block(&sized_update(0, 1, Pubkey::new_unique(), 2048)),
            Err(ReplayStateError::ResourceExhausted { .. })
        ));
        assert_eq!(store.frontier(), 0);
        assert_eq!(store.dirty_suffix_bytes(), 0);
        controller.close();
        service.run().unwrap();
    }

    #[test]
    fn publisher_panic_is_latched_and_refuses_admission() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store.publication(config(1 << 20)).unwrap();
        store
            .apply_block(&update(0, 1, Pubkey::new_unique()))
            .unwrap();
        controller.observe_checkpoint(1, checkpoint()).unwrap();
        controller.inject_panic();
        assert!(matches!(service.run(), Err(PublisherError::Panicked(_))));
        assert!(matches!(
            controller.check_failure(),
            Err(PublisherError::Panicked(_))
        ));
        assert!(matches!(
            controller.observe_checkpoint(1, checkpoint()),
            Err(PublisherError::Panicked(_))
        ));
    }

    #[test]
    fn small_accounts_charge_hash_capacity_and_all_publication_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let updates = (0..4096)
            .map(|_| AccountUpdate {
                pubkey: Pubkey::new_unique(),
                account: AccountSharedData::new(1, 0, &Pubkey::new_unique()),
            })
            .collect();
        let update = ReplayStateUpdate::new(0, 1, updates).unwrap();
        let (controller, service) = store
            .publication(PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1024 * 1024,
                max_dirty_suffix_bytes: 16 * 1024 * 1024,
            })
            .unwrap();
        store.apply_block(&update).unwrap();
        assert!(store.dirty_suffix_bytes() > 1024 * 1024);
        assert!(matches!(
            controller.observe_checkpoint(1, checkpoint()),
            Err(PublisherError::ByteBudget { .. })
        ));
        controller.abort();
        service.run().unwrap();
    }
}
