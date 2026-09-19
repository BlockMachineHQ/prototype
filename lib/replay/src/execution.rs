//! Native Bank replay over an already admitted native ledger.
//!
//! Agave's
//! production `process_single_slot` owns entry/tick/signature verification,
//! account locks, execution/commit, block identity and freeze. BankForks owns
//! Bank lifetimes and applies the external account-backend root barrier when
//! built against the paired storage-boundary revision.
//!
//! The caller supplies a frozen genesis/snapshot Bank, admitted Blockstore data,
//! the real slot leader and shred version. This module neither admits network
//! shreds nor selects consensus roots. Execution uses native Rayon replay or a
//! caller-supplied native scheduler pool. `feed` integrates original-shred
//! admission, native selection/checks and checkpoint-root handoff through `driver`;
//! application bootstrap and live lifecycle adoption remain pending. The Bank count
//! limit bounds the registry, not RSS or Banks pinned by readers/idle handlers;
//! account-view bytes remain charged by the backend until final release.

use std::{
    num::NonZeroUsize,
    sync::{Arc, RwLock},
};

use rayon::ThreadPool;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_leader_schedule::SlotLeader;
use solana_ledger::{
    blockstore::{Blockstore, BlockstoreError},
    blockstore_processor::{
        BlockstoreProcessorError, ConfirmationProgress, ProcessOptions, TransactionStatusSender,
        process_single_slot,
    },
    entry_notifier_service::EntryNotifierSender,
};
use solana_runtime::{
    bank::Bank, bank_forks::BankForks, installed_scheduler_pool::InstalledSchedulerPoolArc,
    runtime_config::RuntimeConfig, vote_sender_types::ReplayVoteSender,
};
use solana_svm_timings::ExecuteTimings;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("native replay is terminal after an interrupted native operation")]
    Interrupted,
    #[error("native replay requires a frozen, parentless genesis or snapshot root")]
    InvalidInitialRoot,
    #[error("slot {0} is not a complete, non-dead ledger slot")]
    Unavailable(Slot),
    #[error("slot {slot} has unavailable or invalid parent {parent:?}")]
    Parent { slot: Slot, parent: Option<Slot> },
    #[error("slot {0} already has a retained Bank")]
    AlreadyRetained(Slot),
    #[error("native replay Bank admission limit reached")]
    Capacity,
    #[error("slot {0} did not produce a complete frozen Bank")]
    NotFrozen(Slot),
    #[error("slot {0} is not a retained descendant of the applied root")]
    InvalidRoot(Slot),
    #[error("slot {0} no longer names the expected frozen native Bank")]
    Identity(Slot),
    #[error("slot {0} is rooted or still has retained descendants")]
    NotDiscardable(Slot),
    #[error(transparent)]
    Ledger(#[from] BlockstoreError),
    #[error(transparent)]
    Replay(#[from] BlockstoreProcessorError),
}

/// Results become visible only after native execution AND asynchronous
/// verification have completed successfully. No account-write batch is exported
/// for a second BM commit path.
pub struct ReplayedSlot {
    pub bank: Arc<Bank>,
    pub progress: ConfirmationProgress,
    pub timings: ExecuteTimings,
    pub used_scheduler: bool,
}

/// A process-local frozen Bank identity. The hash binds protocol state while
/// BankId distinguishes separate native lifetimes, including equal-hash replay.
/// Never persist BankId as a restart identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrozenBankIdentity {
    pub slot: Slot,
    pub bank_id: u64,
    pub hash: Hash,
}

impl FrozenBankIdentity {
    pub fn of(bank: &Bank) -> Option<Self> {
        bank.is_frozen().then(|| Self {
            slot: bank.slot(),
            bank_id: bank.bank_id(),
            hash: bank.hash(),
        })
    }
}

/// Native event destinations. These are provisional execution/verification
/// notifications, not BM commitment or frozen-bank publication. Consumers must
/// follow native BankId/message-hash correlation and invalid/completed messages.
/// Bounded channels require concurrent consumers while replay and joins run.
/// An installed scheduler must be configured with the same vote/status sinks;
/// those execution-side sinks belong to the native pool's handler context.
#[derive(Clone, Copy, Default)]
pub struct ReplayNotifications<'a> {
    pub transactions: Option<&'a TransactionStatusSender>,
    pub entries: Option<&'a EntryNotifierSender>,
    pub votes: Option<&'a ReplayVoteSender>,
}

pub struct Replay {
    forks: Arc<RwLock<BankForks>>,
    max_banks: NonZeroUsize,
    // Set before native code can mutate state. If it unwinds, catching the panic
    // does not make a half-constructed/executed Bank eligible for publication.
    interrupted: bool,
}

impl Replay {
    /// External-backed roots use BankForks' pre-publication storage barrier.
    /// This does not create a clean checkpoint or authorize store reuse.
    pub fn from_root(root: Bank, max_banks: NonZeroUsize) -> Result<Self, ReplayError> {
        if !root.is_frozen() || root.parent().is_some() {
            return Err(ReplayError::InvalidInitialRoot);
        }
        Ok(Self {
            forks: BankForks::new_rw_arc(root),
            max_banks,
            interrupted: false,
        })
    }

    /// Install native execution ownership before admitting any children. Pool
    /// sizing, native cache policy and handler notification sinks are supplied
    /// by the caller; this coordinator does not implement a second scheduler.
    /// Transfer pool ownership: keep only Weak references outside the coordinator.
    /// Native BankForks teardown waits for outstanding pool strong references.
    pub fn from_root_with_scheduler(
        root: Bank,
        max_banks: NonZeroUsize,
        scheduler: InstalledSchedulerPoolArc,
    ) -> Result<Self, ReplayError> {
        let replay = Self::from_root(root, max_banks)?;
        replay
            .forks
            .write()
            .unwrap()
            .install_scheduler_pool(scheduler);
        Ok(replay)
    }

    pub fn root(&self) -> Slot {
        self.forks.read().unwrap().root()
    }

    /// Only successfully frozen Banks are exposed by this serial coordinator.
    pub fn bank(&self, slot: Slot) -> Option<Arc<Bank>> {
        if self.interrupted {
            return None;
        }
        self.forks.read().unwrap().get(slot)
    }

    /// Revalidate queued selection/publication work against the actual retained
    /// lifetime, rather than resolving a stale slot to a replacement Bank.
    pub fn bank_exact(&self, identity: FrozenBankIdentity) -> Option<Arc<Bank>> {
        self.bank(identity.slot)
            .filter(|bank| FrozenBankIdentity::of(bank) == Some(identity))
    }

    /// Actual retained fork tree for pinned production consensus calls. This
    /// stays crate-private: the driver is the sole mutation/root coordinator.
    pub(crate) fn bank_forks(&self) -> &std::sync::RwLock<BankForks> {
        &self.forks
    }

    /// End execution ownership before serializing a clean checkpoint. All
    /// unrooted descendants must first retire; queued identities are revalidated.
    /// Dropping BankForks joins its native pool before the frozen root is returned.
    /// The consumed coordinator cannot admit work after checkpoint publication.
    pub fn into_checkpoint_root(
        self,
        identity: FrozenBankIdentity,
    ) -> Result<Arc<Bank>, ReplayError> {
        if self.interrupted {
            return Err(ReplayError::Interrupted);
        }
        let root = self
            .bank_exact(identity)
            .ok_or(ReplayError::Identity(identity.slot))?;
        {
            let forks = self.forks.read().unwrap();
            if forks.root() != identity.slot
                || forks.banks().keys().any(|slot| *slot > identity.slot)
            {
                return Err(ReplayError::InvalidRoot(identity.slot));
            }
        }
        drop(self);
        Ok(root)
    }

    /// Admit work only while its exact frozen parent is retained. Ledger metadata
    /// is checked before native child construction; normal native chaining and
    /// all verification remain enabled in the underlying processor.
    #[allow(clippy::too_many_arguments)]
    pub fn replay_child(
        &mut self,
        blockstore: &Blockstore,
        slot: Slot,
        parent: FrozenBankIdentity,
        leader: SlotLeader,
        shred_version: u16,
        pool: &ThreadPool,
        log_messages_bytes_limit: Option<usize>,
        notifications: ReplayNotifications<'_>,
    ) -> Result<ReplayedSlot, ReplayError> {
        if self.interrupted {
            return Err(ReplayError::Interrupted);
        }
        self.bank_exact(parent)
            .ok_or(ReplayError::Identity(parent.slot))?;
        let ledger_parent = blockstore.meta(slot)?.and_then(|meta| meta.parent_slot);
        if ledger_parent != Some(parent.slot) {
            return Err(ReplayError::Parent {
                slot,
                parent: ledger_parent,
            });
        }
        self.replay_slot_with_notifications(
            blockstore,
            slot,
            leader,
            shred_version,
            pool,
            log_messages_bytes_limit,
            notifications,
        )
    }

    /// Root selection is bound to a frozen native lifetime, not just a slot or
    /// hash. Revalidation and application are serialized by coordinator ownership.
    pub fn apply_selected_bank(
        &mut self,
        identity: FrozenBankIdentity,
        highest_supermajority_root: Option<Slot>,
    ) -> Result<(), ReplayError> {
        if self.interrupted {
            return Err(ReplayError::Interrupted);
        }
        self.bank_exact(identity)
            .ok_or(ReplayError::Identity(identity.slot))?;
        self.apply_selected_root(identity.slot, highest_supermajority_root)
    }

    /// Retire an exact unrooted leaf before replacing its ledger contents. Use
    /// native clear-bank controller semantics: drain outside the forks lock,
    /// clear account ownership/status/program deployments, then clear the ledger.
    /// Descendants must be retired first; never leave a child attached to an old
    /// same-slot parent. Existing external account pins retain their old values.
    /// This operation does not choose a replacement or authorize network input.
    pub fn discard_leaf(
        &mut self,
        blockstore: &Blockstore,
        identity: FrozenBankIdentity,
    ) -> Result<(), ReplayError> {
        if self.interrupted {
            return Err(ReplayError::Interrupted);
        }
        self.bank_exact(identity)
            .ok_or(ReplayError::Identity(identity.slot))?;
        let forks = self.forks.read().unwrap();
        if identity.slot <= forks.root()
            || forks
                .descendants()
                .get(&identity.slot)
                .is_some_and(|descendants| !descendants.is_empty())
        {
            return Err(ReplayError::NotDiscardable(identity.slot));
        }
        let bank = forks.get_with_scheduler(identity.slot).unwrap();
        drop(forks);
        self.interrupted = true;
        if let Some((result, _)) = bank.wait_for_completed_scheduler() {
            result.map_err(BlockstoreProcessorError::from)?;
        }
        drop(bank);
        self.forks.write().unwrap().clear_bank(identity.slot, false);
        blockstore.clear_unconfirmed_slot(identity.slot);
        self.interrupted = false;
        Ok(())
    }

    /// Replay a complete slot once, using the parent named by native ledger
    /// metadata. A retained same-slot Bank is never overwritten: explicitly
    /// retire its descendants and exact leaf before admitting replacement data.
    /// Queued live-feed work should use `replay_child` to bind its parent lifetime.
    ///
    /// A rejected candidate is removed after all native verification jobs drain.
    /// Backend faults remain native terminal aborts, never ordinary block errors.
    pub fn replay_slot(
        &mut self,
        blockstore: &Blockstore,
        slot: Slot,
        leader: SlotLeader,
        shred_version: u16,
        pool: &ThreadPool,
        log_messages_bytes_limit: Option<usize>,
    ) -> Result<ReplayedSlot, ReplayError> {
        self.replay_slot_with_notifications(
            blockstore,
            slot,
            leader,
            shred_version,
            pool,
            log_messages_bytes_limit,
            ReplayNotifications::default(),
        )
    }

    /// Replay with the native event streams wired to their actual consumers.
    /// Error returns have drained both execution and verification; an unwind
    /// terminally disables further admission, Bank access and root application.
    #[allow(clippy::too_many_arguments)]
    pub fn replay_slot_with_notifications(
        &mut self,
        blockstore: &Blockstore,
        slot: Slot,
        leader: SlotLeader,
        shred_version: u16,
        pool: &ThreadPool,
        log_messages_bytes_limit: Option<usize>,
        notifications: ReplayNotifications<'_>,
    ) -> Result<ReplayedSlot, ReplayError> {
        if self.interrupted {
            return Err(ReplayError::Interrupted);
        }
        let meta = blockstore
            .meta(slot)?
            .filter(|meta| meta.is_full() && !blockstore.is_dead(slot))
            .ok_or(ReplayError::Unavailable(slot))?;
        let forks = self.forks.read().unwrap();
        if forks.get(slot).is_some() {
            return Err(ReplayError::AlreadyRetained(slot));
        }
        let parent = meta
            .parent_slot
            .filter(|parent| *parent < slot && *parent >= forks.root())
            .and_then(|parent| forks.get(parent))
            .filter(|bank| bank.is_frozen())
            .ok_or(ReplayError::Parent {
                slot,
                parent: meta.parent_slot,
            })?;
        if forks.len() >= self.max_banks.get() {
            return Err(ReplayError::Capacity);
        }
        let migration = forks.migration_status();
        drop(forks);

        self.interrupted = true;
        let mut progress = ConfirmationProgress::new(parent.last_blockhash());
        let create_started = std::time::Instant::now();
        let child = Bank::new_from_parent(parent, leader, slot);
        let bank = self.forks.write().unwrap().insert_from_ledger(child);
        let create_ms = create_started.elapsed().as_millis() as u64;
        let used_scheduler = bank.has_installed_scheduler();
        let mut timings = ExecuteTimings::default();
        // The default ProcessOptions disables verification. Never expose that
        // switch here. Other defaults are unused startup/snapshot options in
        // process_single_slot; required runtime inputs are supplied explicitly.
        let options = ProcessOptions {
            run_verification: true,
            skip_inter_slot_verification: false,
            allow_dead_slots: false,
            runtime_config: RuntimeConfig {
                log_messages_bytes_limit,
                ..RuntimeConfig::default()
            },
            ..ProcessOptions::default()
        };
        let native_started = std::time::Instant::now();
        let result = process_single_slot(
            blockstore,
            &bank,
            shred_version,
            pool,
            &options,
            &mut progress,
            notifications.transactions,
            notifications.entries,
            notifications.votes,
            &mut timings,
            &migration,
        );
        let native_ms = native_started.elapsed().as_millis() as u64;
        if native_ms > 500 {
            let details = format!(
                "txs={} entries={} shreds={}",
                progress.num_txs, progress.num_entries, progress.num_shreds
            );
            tracing::info!(
                slot,
                native_ms,
                create_ms,
                details,
                "slow process_single_slot"
            );
        }
        // Native early errors can precede scheduler completion as well as
        // PoH/signature jobs. Drain BOTH before removing a candidate, even when
        // one fails. Completion on the successful native path has already taken
        // the scheduler, so this does not double-count its timings.
        let execution = bank
            .wait_for_completed_scheduler()
            .map_or(Ok(()), |(result, elapsed)| {
                timings.accumulate(&elapsed);
                result.map_err(BlockstoreProcessorError::from)
            });
        let verification = progress.wait_for_all_verification_results(&mut 0, &mut 0);
        let result = result
            .and(execution)
            .and(verification)
            .map_err(ReplayError::from)
            .and_then(|()| {
                if bank.is_complete() && bank.is_frozen() {
                    Ok(())
                } else {
                    // Native chained-block checking may return Ok without replay
                    // when data is unavailable. That is not a frozen result.
                    Err(ReplayError::NotFrozen(slot))
                }
            });
        if let Err(error) = result {
            self.forks.write().unwrap().remove(slot);
            self.interrupted = false;
            return Err(error);
        }
        self.interrupted = false;
        Ok(ReplayedSlot {
            bank: bank.clone_without_scheduler(),
            progress,
            timings,
            used_scheduler,
        })
    }

    /// Apply a root selected by the caller's consensus layer. The supermajority
    /// root is native pruning input, not a second root-selection trigger.
    /// External storage application completes before native root publication.
    /// No snapshot controller or checkpoint writer is installed in this slice.
    pub fn apply_selected_root(
        &mut self,
        slot: Slot,
        highest_supermajority_root: Option<Slot>,
    ) -> Result<(), ReplayError> {
        if self.interrupted {
            return Err(ReplayError::Interrupted);
        }
        let mut forks = self.forks.write().unwrap();
        let root = forks.root();
        let bank = forks.get(slot).ok_or(ReplayError::InvalidRoot(slot))?;
        if !bank.is_frozen() || slot < root || (slot != root && !bank.ancestors.contains_key(&root))
        {
            return Err(ReplayError::InvalidRoot(slot));
        }
        self.interrupted = true;
        // Match native root_utils::set_bank_forks_root: prune deployments while
        // the old ancestry is still available, before BankForks removes it.
        // Every admitted Bank here has already drained its scheduler.
        forks.prune_program_cache(slot);
        drop(forks.set_root(slot, None, highest_supermajority_root));
        self.interrupted = false;
        Ok(())
    }
}
