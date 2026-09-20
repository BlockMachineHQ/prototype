//! Slot-local ownership around the pinned native transaction FIFO scheduler.
//! The coordinator is a fresh scoped thread: native tokens may be initialized
//! exactly once per thread lifetime, not once per slot on the feed thread.

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};

use solana_pubkey::Pubkey;
pub(crate) use solana_unified_scheduler_logic::Task;
use solana_unified_scheduler_logic::{SchedulingStateMachine, TaskInner, UsageQueue};

use crate::{ReplayTransaction, overlay::RetainedCharge};

/// Conservative metadata allowance, excluding the moved transaction payload.
/// Native private layout at the source-manifest pin: LockContext=16,
/// TokenCell<UsageQueueInner>=56, UsageFromTask=(RequestedUsage, Task)=16.
/// Four queue cells per request cover VecDeque's minimum/geometric growth;
/// four map buckets cover HashMap slack. Shared keys are deliberately overcharged
/// per request, but no address pays for the native default 128 blocked cells.
pub(crate) fn retained_bytes(transactions: usize, requests: usize) -> u64 {
    // Two crossbeam channels allocate blocks, even for a tiny slot. Reserve
    // fixed block slack here rather than pretending it scales down to one task.
    let baseline = size_of::<SchedulingStateMachine>() + 1024 * size_of::<Task>() + 2 * 32 * 512;
    // Pending inputs own the moved inline transaction until native admission.
    // Charge their allocation even after popping (VecDeque retains capacity),
    // including minimum/geometric growth, independently of native task storage.
    let per_task =
        size_of::<TaskInner>() + 2 * size_of::<usize>() + 512 + 4 * size_of::<ReplayTransaction>();
    // Native entry-admission lock maps, validation/lock-result vectors and
    // duplicate-message sets coexist with scheduler-owned queues.
    let admission_per_request = 512;
    let per_request = 16
        + 4 * 16
        + 56
        + 2 * size_of::<usize>()
        + 4 * (size_of::<(Pubkey, UsageQueue)>() + 1)
        + admission_per_request;
    (baseline as u64)
        .saturating_add((transactions as u64).saturating_mul(per_task as u64))
        .saturating_add((requests as u64).saturating_mul(per_request as u64))
}

/// The closure must join all of its workers before returning or unwinding.
/// Own dispatch senders *inside* its worker scope so unwinding disconnects
/// idle workers before scope join. Cleanup runs after that join, never in Drop.
pub(crate) fn with_scheduler<R: Send>(
    width: usize,
    charge: RetainedCharge,
    run: impl FnOnce(&mut Scheduler) -> R + Send,
) -> std::thread::Result<R> {
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                let _dispatch = tracing::dispatcher::set_default(&dispatch);
                let _charge = charge;
                // SAFETY: this fresh dedicated thread initializes native tokens only
                // here, once in its lifetime. The !Send state machine and queue cache
                // stay here; no queue is reused by another coordinator. None disables
                // the native active-hash cap and its silent dropping/deduplication.
                let state = unsafe {
                    SchedulingStateMachine::exclusively_initialize_current_thread_for_scheduling(
                        Some(width.max(1)),
                        None,
                    )
                };
                let mut scheduler = Scheduler {
                    state,
                    queues: HashMap::new(),
                    dispatched: Vec::new(),
                    pending: VecDeque::new(),
                    running: 0,
                };
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&mut scheduler)));
                scheduler.clear_after_worker_join();
                match result {
                    Ok(result) => result,
                    Err(panic) => std::panic::resume_unwind(panic),
                }
            })
            .join()
    })
}

pub(crate) struct Scheduler {
    state: SchedulingStateMachine,
    queues: HashMap<Pubkey, UsageQueue>,
    dispatched: Vec<Option<Task>>,
    pending: VecDeque<ReplayTransaction>,
    running: usize,
}

impl Scheduler {
    /// Caller admits original entries and reserves all metadata before this.
    /// Retain inputs in ledger order; native admission happens only on demand.
    pub(crate) fn buffer(&mut self, transaction: ReplayTransaction) {
        self.pending.push_back(transaction);
    }

    fn create_next(
        pending: &mut VecDeque<ReplayTransaction>,
        queues: &mut HashMap<Pubkey, UsageQueue>,
        dispatched: &mut Vec<Option<Task>>,
    ) -> Option<Task> {
        let transaction = pending.pop_front()?;
        let id = dispatched.len();
        let task = SchedulingStateMachine::create_task(transaction, id as u128, &mut |key| {
            queues
                .entry(key)
                .or_insert_with(|| UsageQueue::new_fifo(0))
                .clone()
        });
        dispatched.push(None);
        Some(task)
    }

    pub(crate) fn is_done(&self) -> bool {
        self.pending.is_empty() && self.state.has_no_active_task()
    }

    pub(crate) fn has_running(&self) -> bool {
        !self.state.has_no_running_task()
    }

    pub(crate) fn pop_runnable(&mut self) -> Option<Task> {
        // Native selection owns capacity checks and unblocked-first admission.
        // BM supplies ledger-ordered inputs and budgeted per-slot usage queues;
        // no input is consumed while the configured running width is saturated.
        let pending = &mut self.pending;
        let queues = &mut self.queues;
        let dispatched = &mut self.dispatched;
        let task = self
            .state
            .schedule_next_task(|| Self::create_next(pending, queues, dispatched))?;
        assert!(
            self.dispatched[task.task_id() as usize]
                .replace(task.clone())
                .is_none()
        );
        self.running += 1;
        Some(task)
    }

    /// Receive the SAME task only after every execution/commit effect is complete.
    pub(crate) fn finish(&mut self, task: Task) {
        let saved = self.dispatched[task.task_id() as usize]
            .take()
            .expect("task dispatched once");
        assert!(Arc::ptr_eq(&saved, &task));
        self.state.deschedule_task(&task);
        self.running -= 1;
    }

    fn clear_after_worker_join(&mut self) {
        // Handles survive a coordinator receive/spawn panic. All workers have
        // joined before this fallback releases their native locks.
        for task in self.dispatched.iter_mut().filter_map(Option::take) {
            self.state.deschedule_task(&task);
            self.running -= 1;
        }
        assert_eq!(self.running, 0);
        assert!(self.state.has_no_running_task());
        self.state.clear_and_reinitialize();
        self.pending.clear();
        assert!(self.is_done());
        assert!(self.state.has_no_active_task());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overlay::RetainedBudget;
    use solana_accounts_db::account_locks::validate_account_locks;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_svm_transaction::svm_message::SVMMessage;
    use solana_transaction::Transaction;
    use std::collections::HashSet;

    fn transfer(payer: &Keypair) -> ReplayTransaction {
        let tx = Transaction::new_signed_with_payer(
            &[solana_system_interface::instruction::transfer(
                &payer.pubkey(),
                &Pubkey::new_unique(),
                1,
            )],
            Some(&payer.pubkey()),
            &[payer],
            Hash::default(),
        );
        ReplayTransaction::try_create(
            tx.into(),
            solana_transaction::sanitized::MessageHash::Compute,
            None,
            solana_message::SimpleAddressLoader::Disabled,
            &HashSet::new(),
            false,
        )
        .unwrap()
    }

    fn drive(txs: Vec<ReplayTransaction>, width: usize) -> (Vec<usize>, usize) {
        let contexts: Vec<Vec<_>> = txs
            .iter()
            .map(|tx| {
                validate_account_locks(tx.account_keys(), 128).unwrap();
                tx.account_keys()
                    .iter()
                    .enumerate()
                    .map(|(i, k)| (*k, tx.is_writable(i)))
                    .collect()
            })
            .collect();
        let budget = Arc::new(RetainedBudget::default());
        let charge = budget
            .reserve(retained_bytes(
                txs.len(),
                contexts.iter().map(Vec::len).sum(),
            ))
            .unwrap();
        let result = with_scheduler(width, charge, |sched| {
            for tx in txs {
                sched.buffer(tx);
            }
            let mut running: Vec<Task> = Vec::new();
            let mut order = Vec::new();
            let mut peak = 0;
            while !sched.is_done() {
                while let Some(task) = sched.pop_runnable() {
                    for other in &running {
                        assert!(!contexts[task.task_id() as usize].iter().any(|(k, w)| {
                            contexts[other.task_id() as usize]
                                .iter()
                                .any(|(k2, w2)| k == k2 && (*w || *w2))
                        }));
                    }
                    running.push(task);
                    assert!(running.len() <= width.max(1));
                }
                peak = peak.max(running.len());
                assert!(!running.is_empty(), "active scheduler must make progress");
                let task = running.remove(0);
                order.push(task.task_id() as usize);
                sched.finish(task);
            }
            assert!(!sched.has_running());
            (order, peak)
        })
        .unwrap();
        assert_eq!(budget.used(), 0);
        result
    }

    #[test]
    fn disjoint_tasks_run_concurrently() {
        assert_eq!(
            drive((0..3).map(|_| transfer(&Keypair::new())).collect(), 3).1,
            3
        );
    }

    #[test]
    fn write_conflict_serializes_in_fifo_order() {
        let payer = Keypair::new();
        assert_eq!(
            drive((0..3).map(|_| transfer(&payer)).collect(), 8),
            (vec![0, 1, 2], 1)
        );
    }

    #[test]
    fn independent_task_between_conflict_stays_parallel() {
        let payer = Keypair::new();
        assert_eq!(
            drive(
                vec![
                    transfer(&payer),
                    transfer(&Keypair::new()),
                    transfer(&payer)
                ],
                8
            ),
            (vec![0, 1, 2], 2)
        );
    }

    #[test]
    fn shared_readonly_runs_concurrently() {
        assert_eq!(
            drive(
                vec![transfer(&Keypair::new()), transfer(&Keypair::new())],
                8
            )
            .1,
            2
        );
    }

    #[test]
    fn single_handler_serializes_everything_but_completes() {
        assert_eq!(
            drive((0..5).map(|_| transfer(&Keypair::new())).collect(), 1).1,
            1
        );
    }

    #[test]
    fn empty_schedule_is_immediately_done() {
        assert_eq!(drive(vec![], 4), (vec![], 0));
    }

    #[test]
    fn incremental_admission_prioritizes_unblocked_chain_over_independent_backlog() {
        // Hold task 3 while completing the other handler deterministically.
        // Both policies use the SAME pinned FIFO account-lock implementation;
        // eager reproduces the former production buffer-all admission path.
        let payer = Keypair::new();
        let transactions: Vec<_> = (0..3)
            .map(|_| transfer(&payer))
            .chain((0..9).map(|_| transfer(&Keypair::new())))
            .collect();
        let mut orders = Vec::new();
        for eager in [true, false] {
            let budget = Arc::new(RetainedBudget::default());
            let charge = budget.reserve(retained_bytes(12, 36)).unwrap();
            let order = with_scheduler(2, charge, |sched| {
                for tx in &transactions {
                    sched.buffer(
                        ReplayTransaction::try_create(
                            tx.to_versioned_transaction(),
                            solana_transaction::sanitized::MessageHash::Compute,
                            None,
                            solana_message::SimpleAddressLoader::Disabled,
                            &HashSet::new(),
                            false,
                        )
                        .unwrap(),
                    );
                }
                assert!(!sched.is_done(), "unadmitted inputs are unfinished");
                assert!(sched.state.has_no_active_task());
                if eager {
                    while let Some(task) = Scheduler::create_next(
                        &mut sched.pending,
                        &mut sched.queues,
                        &mut sched.dispatched,
                    ) {
                        sched.state.buffer_task(task);
                    }
                }
                let mut order = Vec::new();
                let mut running = Vec::<Task>::new();
                while !sched.is_done() {
                    while let Some(task) = sched.pop_runnable() {
                        order.push(task.task_id() as usize);
                        running.push(task);
                        assert!(running.len() <= 2);
                    }
                    if order.len() == 2 {
                        assert_eq!(order, [0, 3]);
                        assert_eq!(sched.pending.len(), if eager { 0 } else { 8 });
                        assert_eq!(sched.state.total_task_count(), if eager { 12 } else { 4 });
                        // Repeated polling at capacity must not admit the tail.
                        assert!(sched.pop_runnable().is_none());
                        assert_eq!(sched.state.total_task_count(), if eager { 12 } else { 4 });
                    }
                    let index = running
                        .iter()
                        .position(|task| task.task_id() != 3)
                        .unwrap_or(0);
                    sched.finish(running.remove(index));
                }
                assert_eq!(sched.state.dropped_task_count(), 0);
                // The chain's conflicting transactions retain ledger order.
                assert_eq!(
                    order
                        .iter()
                        .copied()
                        .filter(|id| *id < 3)
                        .collect::<Vec<_>>(),
                    [0, 1, 2]
                );
                order
            })
            .unwrap();
            assert_eq!(budget.used(), 0);
            orders.push(order);
        }
        assert_eq!(orders[0], [0, 3, 4, 5, 6, 7, 8, 9, 10, 11, 1, 2]);
        assert_eq!(orders[1], [0, 3, 1, 2, 4, 5, 6, 7, 8, 9, 10, 11]);
        eprintln!(
            "controlled native dispatch: eager={:?}, incremental={:?}",
            orders[0], orders[1]
        );
    }

    #[test]
    fn unwind_releases_running_blocked_and_unadmitted_inputs() {
        let budget = Arc::new(RetainedBudget::default());
        let charge = budget.reserve(retained_bytes(12, 36)).unwrap();
        let (send, recv) = std::sync::mpsc::channel();
        assert!(
            with_scheduler(2, charge, |sched| {
                let payer = Keypair::new();
                sched.buffer(transfer(&payer));
                sched.buffer(transfer(&payer));
                for _ in 0..10 {
                    sched.buffer(transfer(&Keypair::new()));
                }
                let first = sched.pop_runnable().unwrap();
                // Capture a weak handle to a native blocked task, not merely a
                // dispatched one, to prove cleanup breaks native ownership cycles.
                let blocked = Scheduler::create_next(
                    &mut sched.pending,
                    &mut sched.queues,
                    &mut sched.dispatched,
                )
                .unwrap();
                send.send(Arc::downgrade(&blocked)).unwrap();
                assert!(
                    sched
                        .state
                        .schedule_or_buffer_task(blocked, false)
                        .is_none()
                );
                let second = sched.pop_runnable().unwrap();
                send.send(Arc::downgrade(&first)).unwrap();
                send.send(Arc::downgrade(&second)).unwrap();
                assert_eq!(sched.pending.len(), 9);
                std::thread::scope(|scope| {
                    scope.spawn(move || drop((first, second)));
                    panic!("failure with running, native-blocked and unadmitted work");
                });
            })
            .is_err()
        );
        drop(send);
        for task in recv {
            assert!(task.upgrade().is_none());
        }
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn repeated_slots_do_not_reinitialize_thread_tokens() {
        for width in [1, 2, 1, 2] {
            assert_eq!(
                drive((0..10).map(|_| transfer(&Keypair::new())).collect(), width)
                    .0
                    .len(),
                10
            );
        }
    }

    #[test]
    fn coordinator_unwind_clears_running_and_buffered_cycles_after_join() {
        let budget = Arc::new(RetainedBudget::default());
        let charge = budget.reserve(retained_bytes(10, 30)).unwrap();
        let (send, recv) = std::sync::mpsc::channel();
        assert!(
            with_scheduler(2, charge, |sched| {
                let payer = Keypair::new();
                for _ in 0..10 {
                    sched.buffer(transfer(&payer));
                }
                let task = sched.pop_runnable().unwrap();
                send.send(Arc::downgrade(&task)).unwrap();
                std::thread::scope(|scope| {
                    scope.spawn(move || drop(task));
                    panic!("coordinator failure with a running task");
                });
            })
            .is_err()
        );
        assert!(recv.recv().unwrap().upgrade().is_none());
        assert_eq!(budget.used(), 0);
        drive(vec![transfer(&Keypair::new())], 1);
    }

    #[test]
    fn readers_never_jump_a_queued_writer() {
        let shared = Pubkey::new_unique();
        let txs = [
            false, false, true, false, false, true, false, true, false, false,
        ]
        .into_iter()
        .map(|writable| {
            let payer = Keypair::new();
            let instruction = solana_instruction::Instruction::new_with_bytes(
                solana_sdk_ids::system_program::id(),
                &[],
                vec![solana_instruction::AccountMeta {
                    pubkey: shared,
                    is_signer: false,
                    is_writable: writable,
                }],
            );
            ReplayTransaction::try_create(
                Transaction::new_signed_with_payer(
                    &[instruction],
                    Some(&payer.pubkey()),
                    &[&payer],
                    Hash::default(),
                )
                .into(),
                solana_transaction::sanitized::MessageHash::Compute,
                None,
                solana_message::SimpleAddressLoader::Disabled,
                &HashSet::new(),
                false,
            )
            .unwrap()
        })
        .collect();
        let (order, peak) = drive(txs, 4);
        assert_eq!(order, (0..10).collect::<Vec<_>>());
        assert_eq!(peak, 2);
    }

    #[test]
    fn native_scheduler_never_silently_deduplicates_tasks() {
        let transaction = transfer(&Keypair::new());
        let duplicate = ReplayTransaction::try_create(
            transaction.to_versioned_transaction(),
            solana_transaction::sanitized::MessageHash::Compute,
            None,
            solana_message::SimpleAddressLoader::Disabled,
            &HashSet::new(),
            false,
        )
        .unwrap();
        assert_eq!(drive(vec![duplicate, transaction], 2), (vec![0, 1], 1));
    }

    #[test]
    fn metadata_refusal_refunds_without_a_coordinator_or_partial_native_tasks() {
        let budget = Arc::new(RetainedBudget::default());
        let bytes = retained_bytes(10, 30);
        budget.set_limit(bytes - 1);
        assert!(budget.reserve(bytes).is_err());
        assert_eq!(budget.used(), 0);
        budget.set_limit(bytes);
        let charge = budget.reserve(bytes).unwrap();
        with_scheduler(2, charge, |sched| {
            for _ in 0..10 {
                sched.buffer(transfer(&Keypair::new()));
            }
        })
        .unwrap();
        assert_eq!(budget.used(), 0);
    }
}
