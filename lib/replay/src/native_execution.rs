//! Execution adapter for the shared native scheduler/session engine.
use solana_ledger::blockstore_processor::ReplayEntry;
use {
    super::*,
    crate::driver::{ExecutionLease, SlotExecEnv},
    solana_runtime::installed_scheduler_pool::{
        SchedulerStatus, finish_scheduler_attachment, initialized_result_with_timings,
        recover_scheduler_error_with, with_active_scheduler,
    },
    solana_svm_timings::ExecuteTimings,
    solana_transaction_error::TransactionResult,
    solana_unified_scheduler_logic::Task,
    solana_unified_scheduler_pool::replay_session::{
        ExecutionFault, ReplaySession, ReplaySessionContext, ReplaySessionHandler,
    },
};

#[derive(Clone)]
pub(crate) struct NativeContext(Arc<Execution>);

struct Execution {
    lease: Arc<ExecutionLease>,
    env: SlotExecEnv,
    slot: Slot,
    positions: Vec<(usize, usize)>,
    results: Mutex<Vec<Option<TransactionDone>>>,
    infrastructure_error: Mutex<Option<ReplayFeedError>>,
    transaction_error: Mutex<Option<solana_transaction_error::TransactionError>>,
    panicked: AtomicBool,
    wake_panicked_loaders: Box<dyn Fn() + Send + Sync>,
    dispatch: tracing::Dispatch,
    _charge: crate::overlay::RetainedCharge,
    #[cfg(test)]
    completion_hook: Option<CompletionHook>,
    #[cfg(test)]
    lifetime_hook: Option<HandlerLifetimeHook>,
}

impl std::fmt::Debug for NativeContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeContext")
            .field("lease", &self.0.lease)
            .finish()
    }
}

impl ReplaySessionContext for NativeContext {
    fn slot(&self) -> Slot {
        self.0.slot
    }
}

#[derive(Debug)]
pub(crate) struct NativeTaskHandler;

impl ReplaySessionHandler for NativeTaskHandler {
    type Context = NativeContext;
    type Services = ();

    fn handle(
        result: &mut TransactionResult<()>,
        _timings: &mut ExecuteTimings,
        context: &NativeContext,
        task: &Task,
        _services: &(),
    ) -> Result<(), ExecutionFault> {
        let context = &context.0;
        let _dispatch = tracing::dispatcher::set_default(&context.dispatch);
        let _timings = crate::svm_metrics::WorkerTimings::new();
        #[cfg(test)]
        let _lifetime = HandlerLifetimeGuard::new(context.lifetime_hook.clone());
        let id = usize::try_from(task.task_id()).expect("task index");
        let (entry_index, transaction_index) = context.positions[id];
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            context.lease.with_driver(|driver| {
                let result = execute_and_commit_entry(driver, &context.env, context.slot,
                    std::slice::from_ref(task.transaction()),
                    Some(crate::driver::TransactionPosition { task_id: id, entry_index, transaction_index }));
                if let Err(error) = &result {
                    tracing::warn!(slot = context.slot, entry_index, transaction_index, task_id = id,
                        %error, "transaction execution/commit failed");
                }
                result
            })
        }));
        #[cfg(test)]
        if let Some(hook) = &context.completion_hook {
            hook(id, false);
        }
        match outcome {
            Ok(Ok(done)) => {
                assert!(context.results.lock().unwrap()[id].replace(done).is_none());
            }
            Ok(Err(ReplayFeedError::Transaction(error))) => {
                context
                    .transaction_error
                    .lock()
                    .unwrap()
                    .get_or_insert(error.clone());
                *result = Err(error);
            }
            Ok(Err(error)) => {
                let mut failure = context.infrastructure_error.lock().unwrap();
                if failure.is_none()
                    || (matches!(
                        failure.as_ref(),
                        Some(ReplayFeedError::Overlay(
                            OverlayError::RetentionExceeded { .. }
                        ))
                    ) && !matches!(
                        &error,
                        ReplayFeedError::Overlay(OverlayError::RetentionExceeded { .. })
                    ))
                {
                    *failure = Some(error);
                }
                drop(failure);
                return Err(ExecutionFault);
            }
            Err(panic) => {
                context.panicked.store(true, Ordering::Release);
                (context.wake_panicked_loaders)();
                std::panic::resume_unwind(panic);
            }
        }
        Ok(())
    }

    fn task_delivered(context: &NativeContext, id: u128) {
        #[cfg(test)]
        if let Some(hook) = &context.0.completion_hook {
            hook(id as usize, true);
        }
        #[cfg(not(test))]
        let _ = (context, id);
    }
}

pub(super) fn retained_bytes(task_count: usize, requests: usize) -> u64 {
    65536u64
        .saturating_add((task_count as u64).saturating_mul(2048))
        .saturating_add((requests as u64).saturating_mul(2048))
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) fn execute_slot_dataflow(
    slot: Slot,
    driver: &ReplayDriver,
    exec_env: &SlotExecEnv,
    _exec_pool: &ThreadPool,
    exec_threads: usize,
    entry_txs: Vec<Vec<ReplayTransaction>>,
    positions: &[(usize, usize)],
    svm_ns_by_transaction: &mut [u64],
    profile: &mut SlotProfile,
    votes: &mut Vec<(Pubkey, Slot, Hash)>,
) -> Result<(), ReplayFeedError> {
    #[cfg(test)]
    if TEST_LEGACY_EXECUTION.with(|flag| flag.get()) {
        return execute_slot_dataflow_legacy(
            slot,
            driver,
            exec_env,
            _exec_pool,
            exec_threads,
            entry_txs,
            positions,
            svm_ns_by_transaction,
            profile,
            votes,
        );
    }
    assert!(exec_threads > 0);
    assert!(exec_threads <= _exec_pool.current_num_threads());
    if entry_txs.is_empty() {
        return Ok(());
    }
    let task_count = entry_txs.iter().map(Vec::len).sum::<usize>();
    assert_eq!(positions.len(), task_count);
    let requests = entry_txs
        .iter()
        .flatten()
        .map(|tx| tx.account_keys().len())
        .sum::<usize>();
    execute_slot_ranges(
        slot,
        driver,
        exec_env,
        _exec_pool,
        exec_threads,
        positions,
        requests,
        0,
        u64::MAX,
        svm_ns_by_transaction,
        profile,
        votes,
        |submit, _profile| {
            let mut starting_index = 0;
            let entries = entry_txs
                .into_iter()
                .map(|txs| {
                    let index = starting_index;
                    starting_index += txs.len();
                    ReplayEntry {
                        entry: EntryType::Transactions(txs),
                        starting_index: index,
                    }
                })
                .collect();
            submit(entries).map(|_| ())
        },
    )
}

type SubmitRange<'a> = dyn FnMut(Vec<ReplayEntry>) -> Result<u64, ReplayFeedError> + 'a;

/// Keep one native attachment across preparation/delivery of all input ranges.
/// Coordinates and an account-request upper bound are reserved from raw input;
/// sanitation is deliberately performed by `deliver` after attachment creation.
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_slot_ranges(
    slot: Slot,
    driver: &ReplayDriver,
    exec_env: &SlotExecEnv,
    exec_pool: &ThreadPool,
    exec_threads: usize,
    positions: &[(usize, usize)],
    requests: usize,
    mut tick_height: u64,
    max_tick_height: u64,
    svm_ns_by_transaction: &mut [u64],
    profile: &mut SlotProfile,
    votes: &mut Vec<(Pubkey, Slot, Hash)>,
    deliver: impl FnOnce(&mut SubmitRange<'_>, &mut SlotProfile) -> Result<(), ReplayFeedError>,
) -> Result<(), ReplayFeedError> {
    assert!(exec_threads > 0);
    assert!(exec_threads <= exec_pool.current_num_threads());
    let task_count = positions.len();
    if task_count == 0 {
        // Tick-only banks need no scheduler or lease. In particular, do not
        // retain an idle worker context merely to register a blockhash.
        let start = Instant::now();
        let result = deliver(
            &mut |entries| {
                crate::delivery::deliver_entries(
                    entries,
                    driver.tx_account_lock_limit(),
                    &mut tick_height,
                    max_tick_height,
                    |txs, _| {
                        assert!(txs.is_empty());
                        Ok(())
                    },
                    |hash| {
                        driver
                            .register_replay_blockhash(slot, *hash)
                            .map_err(Into::into)
                    },
                )?;
                Ok(tick_height)
            },
            profile,
        );
        profile.execute_ns = profile.execute_ns.saturating_add(elapsed_ns(start));
        return result;
    }
    // Covers channel blocks, tasks, results, position tables and zero-preallocated
    // FIFO usage queues with geometric capacity slack. Queues are released each
    // session; the charge follows contexts retained by idle native workers.
    let bytes = retained_bytes(task_count, requests);
    let charge = match driver.store.reserve_retained_bytes(bytes) {
        Ok(charge) => charge,
        Err(OverlayError::RetentionExceeded { .. }) => {
            // Reclaim idle ownership before refusing capacity held by ourselves.
            let idle = driver.native_session.lock().unwrap().take();
            drop(idle);
            driver.store.reserve_retained_bytes(bytes)?
        }
        Err(error) => return Err(error.into()),
    };
    let lease = driver.execution_lease();
    let program_cache = driver
        .processor
        .read()
        .unwrap()
        .global_program_cache
        .clone();
    let loading_waiter = program_cache.read().unwrap().loading_task_waiter.clone();
    let context = NativeContext(Arc::new(Execution {
        lease: lease.0.clone(),
        env: exec_env.clone(),
        slot,
        positions: positions.to_vec(),
        results: Mutex::new((0..task_count).map(|_| None).collect()),
        infrastructure_error: Mutex::new(None),
        panicked: AtomicBool::new(false),
        transaction_error: Mutex::new(None),
        wake_panicked_loaders: Box::new(move || {
            if !program_cache.is_poisoned()
                && let Ok(mut cache) = program_cache.write()
            {
                cache.fork_graph = None;
            }
            loading_waiter.notify();
        }),
        dispatch: tracing::dispatcher::get_default(Clone::clone),
        _charge: charge,
        #[cfg(test)]
        completion_hook: TEST_COMPLETION_HOOK.with(|hook| hook.borrow().clone()),
        #[cfg(test)]
        lifetime_hook: TEST_HANDLER_LIFETIME_HOOK.with(|hook| hook.borrow().clone()),
    }));
    let start = Instant::now();
    let cached = driver.native_session.lock().unwrap().take();
    let session = match cached {
        Some((width, idle)) if width == exec_threads => idle.resume(context.clone()),
        other => {
            drop(other);
            ReplaySession::<NativeTaskHandler>::new(
                lease.0.generation(),
                context.clone(),
                (),
                exec_threads,
            )
            .with_fifo_initial_capacity(0)
        }
    };
    let attachment = std::sync::RwLock::new(SchedulerStatus::<_, ()>::new(Some(session)));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut next = 0;
        let delivery = deliver(
            &mut |entries| {
                crate::delivery::deliver_entries(
                    entries,
                    driver.tx_account_lock_limit(),
                    &mut tick_height,
                    max_tick_height,
                    |txs, indexes| {
                        assert_eq!(indexes.start, next);
                        let scheduled = with_active_scheduler(
                            &attachment,
                            |_, _| unreachable!("full-slot attachment has no arrival timeout"),
                            |_| {},
                            |session| {
                                for tx in txs {
                                    session.schedule_execution(tx, next as u128)?;
                                    next += 1;
                                }
                                Ok(())
                            },
                        );
                        if scheduled.is_err() {
                            return Err(
                                match recover_scheduler_error_with(&attachment, Ok, |session| {
                                    session.recover_error_after_abort()
                                }) {
                                    Ok(error) => ReplayFeedError::Transaction(error),
                                    Err(ExecutionFault) => context
                                        .0
                                        .infrastructure_error
                                        .lock()
                                        .unwrap()
                                        .take()
                                        .expect("execution backend fault must have typed evidence"),
                                },
                            );
                        }
                        Ok(())
                    },
                    |hash| {
                        finish_scheduler_attachment(
                            &attachment,
                            true,
                            |session| session.pause_for_recent_blockhash(),
                            |_| unreachable!("tick registration only pauses the attachment"),
                        );
                        driver
                            .register_replay_blockhash(slot, *hash)
                            .map_err(Into::into)
                    },
                )?;
                Ok(tick_height)
            },
            profile,
        );
        let mut backend_fault = false;
        let (_, execution) = finish_scheduler_attachment(
            &attachment,
            false,
            |session| session.pause_for_recent_blockhash(),
            |session| {
                let (execution, idle) = match session.finish_outcome() {
                    Ok(outcome) => outcome,
                    Err(ExecutionFault) => {
                        backend_fault = true;
                        return initialized_result_with_timings();
                    }
                };
                if let Some(mut idle) = idle.filter(|_| delivery.is_ok()) {
                    idle.clear_usage_queues();
                    *driver.native_session.lock().unwrap() = Some((exec_threads, idle));
                }
                execution
            },
        );
        let execution = execution.expect("active native attachment result");
        delivery?;
        if backend_fault {
            return Err(context
                .0
                .infrastructure_error
                .lock()
                .unwrap()
                .take()
                .expect("execution backend fault must have typed evidence"));
        }
        execution.0.map_err(ReplayFeedError::Transaction)
    }));
    // On an adapter/coordinator unwind, dropping the active attachment invokes
    // the facade's explicit drain before revoking state access.
    let drained = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(attachment)));
    let result = result.and_then(|outcome| drained.map(|_| outcome));
    // Revocation waits for all state access and breaks the idle-context/driver
    // ownership cycle before branch restoration is permitted.
    drop(lease);
    profile.execute_ns = profile.execute_ns.saturating_add(elapsed_ns(start));
    if context.0.panicked.load(Ordering::Acquire) || result.is_err() {
        return Err(ReplayFeedError::SlotReplayPanicked { slot });
    }
    let mut outcome = result.expect("panics handled above");
    if let Some(error) = context.0.infrastructure_error.lock().unwrap().take()
        && (!matches!(
            &error,
            ReplayFeedError::Overlay(OverlayError::RetentionExceeded { .. })
        ) || outcome.is_ok())
    {
        outcome = Err(error);
    }
    if matches!(
        &outcome,
        Err(ReplayFeedError::Overlay(
            OverlayError::RetentionExceeded { .. }
        ))
    ) && let Some(invalid) = context.0.transaction_error.lock().unwrap().take()
    {
        return Err(ReplayFeedError::Transaction(invalid));
    }
    outcome?;
    driver.store.check_flush_worker()?;
    for (id, done) in context.0.results.lock().unwrap().iter_mut().enumerate() {
        let done = done
            .take()
            .expect("successful native session completed every task");
        profile.execute_check_ns = profile.execute_check_ns.saturating_add(done.check_ns);
        profile.execute_svm_ns = profile.execute_svm_ns.saturating_add(done.svm_ns);
        profile.svm_load_ns = profile.svm_load_ns.saturating_add(done.load_ns);
        profile.svm_load_count = profile.svm_load_count.saturating_add(done.load_count);
        profile.commit_collect_ns = profile.commit_collect_ns.saturating_add(done.collect_ns);
        profile.execute_commit_ns = profile.execute_commit_ns.saturating_add(done.commit_ns);
        profile.apply_writes_ns = profile.apply_writes_ns.saturating_add(done.apply_ns);
        profile.apply_writes_calls = profile.apply_writes_calls.saturating_add(done.apply_calls);
        profile.staged_writes = profile.staged_writes.saturating_add(done.staged_writes);
        profile.vote_scan_ns = profile.vote_scan_ns.saturating_add(done.vote_scan_ns);
        profile.execute_batches = profile.execute_batches.saturating_add(1);
        profile.exec_groups = profile.exec_groups.saturating_add(1);
        svm_ns_by_transaction[id] = done.svm_ns;
        votes.extend(done.votes);
    }
    Ok(())
}
