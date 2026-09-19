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
//!
//! Replay is split into `admit_child` (coordinator-thread checks, native child
//! construction and BankForks insertion), `AdmittedSlot::execute` (the pinned
//! native `process_single_slot` plus execution/verification joins, runnable on
//! any thread) and attempt settlement (`finish_admitted`/`fail_admitted`/
//! `drop_admitted`). Multiple admitted attempts may execute concurrently on
//! distinct slots; every mutation of the shared fork tree stays with the
//! coordinator. Only successfully frozen Banks are ever published.

use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, RwLock},
};

use agave_votor_messages::migration::MigrationStatus;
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
    bank::Bank,
    bank_forks::BankForks,
    installed_scheduler_pool::{BankWithScheduler, InstalledSchedulerPoolArc},
    runtime_config::RuntimeConfig,
    vote_sender_types::ReplayVoteSender,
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

/// One admitted, not-yet-settled native replay attempt. `execute` runs the
/// pinned native processor (including both execution and verification joins)
/// and touches no shared replay state, so it may run on any thread. The
/// coordinator must settle every attempt through exactly one of
/// `finish_admitted`, `fail_admitted` or `drop_admitted`.
pub struct AdmittedSlot {
    slot: Slot,
    bank_id: u64,
    bank: BankWithScheduler,
    progress: ConfirmationProgress,
    migration: Arc<MigrationStatus>,
    shred_version: u16,
    log_messages_bytes_limit: Option<usize>,
    used_scheduler: bool,
}

impl AdmittedSlot {
    pub fn slot(&self) -> Slot {
        self.slot
    }

    pub fn bank_id(&self) -> u64 {
        self.bank_id
    }

    /// Replay the admitted slot once. Error returns have drained both
    /// execution and verification; the caller remains responsible for removing
    /// the candidate Bank from the fork tree (`fail_admitted`). The default
    /// ProcessOptions disables verification. Never expose that switch here.
    /// Other defaults are unused startup/snapshot options in
    /// process_single_slot; required runtime inputs were supplied at admission.
    pub fn execute(
        self,
        blockstore: &Blockstore,
        pool: &ThreadPool,
        notifications: ReplayNotifications<'_>,
    ) -> Result<ReplayedSlot, ReplayError> {
        let Self {
            slot,
            bank_id: _,
            bank,
            mut progress,
            migration,
            shred_version,
            log_messages_bytes_limit,
            used_scheduler,
        } = self;
        let mut timings = ExecuteTimings::default();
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
            tracing::info!(slot, native_ms, details, "slow process_single_slot");
        }
        // Native early errors can precede scheduler completion as well as
        // PoH/signature jobs. Drain BOTH before the caller removes the
        // candidate, even when one fails. Completion on the successful native
        // path has already taken the scheduler, so this does not double-count
        // its timings.
        let execution = bank
            .wait_for_completed_scheduler()
            .map_or(Ok(()), |(result, elapsed)| {
                timings.accumulate(&elapsed);
                result.map_err(BlockstoreProcessorError::from)
            });
        let verification = progress.wait_for_all_verification_results(&mut 0, &mut 0);
        result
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
            })?;
        Ok(ReplayedSlot {
            bank: bank.clone_without_scheduler(),
            progress,
            timings,
            used_scheduler,
        })
    }
}

pub struct Replay {
    forks: Arc<RwLock<BankForks>>,
    max_banks: NonZeroUsize,
    // Latched only when native code may have unwound mid-mutation: a poisoned
    // coordinator never admits, publishes or roots again. Ordinary errors are
    // settled explicitly and never poison.
    poisoned: bool,
    // Admitted attempts awaiting settlement, by slot -> bank_id. Only the
    // coordinator thread mutates this set; workers hold no shared state.
    in_flight: BTreeMap<Slot, u64>,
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
            poisoned: false,
            in_flight: BTreeMap::new(),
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

    /// Only successfully frozen Banks are exposed by this coordinator. Banks
    /// with admitted in-flight attempts are visible only as unfrozen
    /// placeholders; exact frozen identity checks never match them.
    pub fn bank(&self, slot: Slot) -> Option<Arc<Bank>> {
        if self.poisoned {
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
        if self.poisoned {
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

    /// Admit a child slot: validate the exact frozen parent (when given), the
    /// complete native ledger slot, capacity, then construct and insert the
    /// native child Bank. The returned attempt is registered in-flight until
    /// settled. `parent: None` resolves the parent from native ledger metadata
    /// (`replay_slot` semantics); `Some` additionally binds the caller's exact
    /// frozen parent lifetime (`replay_child` semantics).
    pub fn admit_child(
        &mut self,
        blockstore: &Blockstore,
        slot: Slot,
        parent: Option<FrozenBankIdentity>,
        leader: SlotLeader,
        shred_version: u16,
        log_messages_bytes_limit: Option<usize>,
    ) -> Result<AdmittedSlot, ReplayError> {
        if self.poisoned {
            return Err(ReplayError::Interrupted);
        }
        if let Some(parent) = parent {
            self.bank_exact(parent)
                .ok_or(ReplayError::Identity(parent.slot))?;
            let ledger_parent = blockstore.meta(slot)?.and_then(|meta| meta.parent_slot);
            if ledger_parent != Some(parent.slot) {
                return Err(ReplayError::Parent {
                    slot,
                    parent: ledger_parent,
                });
            }
        }
        let meta = blockstore
            .meta(slot)?
            .filter(|meta| meta.is_full() && !blockstore.is_dead(slot))
            .ok_or(ReplayError::Unavailable(slot))?;
        let forks = self.forks.read().unwrap();
        if forks.get(slot).is_some() {
            return Err(ReplayError::AlreadyRetained(slot));
        }
        let parent_bank = meta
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

        // A panic during child construction or insertion can poison the
        // fork-tree lock. Latch the coordinator before the panic escapes so
        // later guards fail closed without touching the poisoned lock.
        let bank = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let child = Bank::new_from_parent(parent_bank.clone(), leader, slot);
            self.forks.write().unwrap().insert_from_ledger(child)
        })) {
            Ok(bank) => bank,
            Err(payload) => {
                self.poisoned = true;
                std::panic::resume_unwind(payload);
            }
        };
        let bank_id = bank.bank_id();
        let used_scheduler = bank.has_installed_scheduler();
        self.in_flight.insert(slot, bank_id);
        Ok(AdmittedSlot {
            slot,
            bank_id,
            bank,
            progress: ConfirmationProgress::new(parent_bank.last_blockhash()),
            migration,
            shred_version,
            log_messages_bytes_limit,
            used_scheduler,
        })
    }

    /// Settle a successfully executed attempt: the frozen Bank stays in the
    /// fork tree and the slot becomes eligible for selection/publication.
    pub fn finish_admitted(&mut self, slot: Slot, bank_id: u64) -> Result<(), ReplayError> {
        if self.poisoned {
            return Err(ReplayError::Interrupted);
        }
        match self.in_flight.remove(&slot) {
            Some(id) if id == bank_id => Ok(()),
            Some(id) => {
                self.in_flight.insert(slot, id);
                Err(ReplayError::Identity(slot))
            }
            None => Err(ReplayError::Identity(slot)),
        }
    }

    /// Settle a failed attempt by removing the candidate Bank from the fork
    /// tree. Ordinary native errors do not poison the coordinator; callers
    /// must additionally `poison` after an unwound worker.
    pub fn fail_admitted(&mut self, slot: Slot, bank_id: u64) -> Result<(), ReplayError> {
        if self.in_flight.remove(&slot) != Some(bank_id) {
            return Err(ReplayError::Identity(slot));
        }
        self.forks.write().unwrap().remove(slot);
        Ok(())
    }

    /// Settle an attempt whose Bank was pruned from the fork tree by a root
    /// application while it executed. The tree no longer holds the slot; the
    /// caller discards the attempt's results and ledger data.
    pub fn drop_admitted(&mut self, slot: Slot, bank_id: u64) -> Result<(), ReplayError> {
        if self.in_flight.remove(&slot) != Some(bank_id) {
            return Err(ReplayError::Identity(slot));
        }
        if self.forks.read().unwrap().get(slot).is_some() {
            self.in_flight.insert(slot, bank_id);
            return Err(ReplayError::Identity(slot));
        }
        Ok(())
    }

    /// Latch the coordinator after native code may have unwound mid-mutation.
    pub fn poison(&mut self) {
        self.poisoned = true;
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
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
        self.replay_admitted(
            blockstore,
            slot,
            Some(parent),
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
        if self.poisoned {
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
        if self.poisoned {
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
        if let Some((result, _)) = bank.wait_for_completed_scheduler() {
            result.map_err(BlockstoreProcessorError::from)?;
        }
        drop(bank);
        self.forks.write().unwrap().clear_bank(identity.slot, false);
        blockstore.clear_unconfirmed_slot(identity.slot);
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
        self.replay_admitted(
            blockstore,
            slot,
            None,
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
        self.replay_admitted(
            blockstore,
            slot,
            None,
            leader,
            shred_version,
            pool,
            log_messages_bytes_limit,
            notifications,
        )
    }

    /// Synchronous admit + execute + settle, preserving the historical
    /// single-attempt semantics used by tests and the driver's inline path.
    #[allow(clippy::too_many_arguments)]
    fn replay_admitted(
        &mut self,
        blockstore: &Blockstore,
        slot: Slot,
        parent: Option<FrozenBankIdentity>,
        leader: SlotLeader,
        shred_version: u16,
        pool: &ThreadPool,
        log_messages_bytes_limit: Option<usize>,
        notifications: ReplayNotifications<'_>,
    ) -> Result<ReplayedSlot, ReplayError> {
        let admitted = self.admit_child(
            blockstore,
            slot,
            parent,
            leader,
            shred_version,
            log_messages_bytes_limit,
        )?;
        let bank_id = admitted.bank_id();
        match admitted.execute(blockstore, pool, notifications) {
            Ok(result) => {
                self.finish_admitted(slot, bank_id)?;
                Ok(result)
            }
            Err(error) => {
                self.fail_admitted(slot, bank_id)?;
                Err(error)
            }
        }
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
        if self.poisoned {
            return Err(ReplayError::Interrupted);
        }
        let mut forks = self.forks.write().unwrap();
        let root = forks.root();
        let bank = forks.get(slot).ok_or(ReplayError::InvalidRoot(slot))?;
        if !bank.is_frozen() || slot < root || (slot != root && !bank.ancestors.contains_key(&root))
        {
            return Err(ReplayError::InvalidRoot(slot));
        }
        // Match native root_utils::set_bank_forks_root: prune deployments while
        // the old ancestry is still available, before BankForks removes it.
        // Every admitted Bank here has already drained its scheduler.
        forks.prune_program_cache(slot);
        drop(forks.set_root(slot, None, highest_supermajority_root));
        Ok(())
    }
}
