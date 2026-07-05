//! Continuous-dataflow (barrier-free) execution scheduler for replay — a
//! faithful port of agave's `unified-scheduler-logic` **Fifo** path
//! (`unified-scheduler-logic/src/lib.rs`, the `SchedulingStateMachine` +
//! `UsageQueueInner::Fifo`) at bm's **entry granularity**.
//!
//! ## Why this exists (W4)
//!
//! The level-barrier scheduler (`locks::schedule_levels`) is bulk-synchronous:
//! it groups entries into dependency levels and commits a barrier between each,
//! so every handler waits for the slowest entry in a level before any starts the
//! next. Measured on mainnet that realizes only ~2.0x of the ~3.8-4.0x true-DAG
//! ceiling (`docs/design/agave-parity-throughput.md`) — the idle-core problem.
//!
//! This scheduler removes the barriers: an entry-task becomes runnable the
//! instant its last conflicting predecessor finishes (agave's
//! `blocked_usage_count` hits 0), exactly the continuous-dataflow dispatch the
//! unified scheduler performs. The fundamental limit is then the longest
//! write-conflict chain — the true-DAG critical path
//! (`locks::critical_path_dag_ns`) — not the sum-of-level-maxima.
//!
//! ## Entry granularity vs agave's transaction granularity
//!
//! agave's tasks are single transactions; bm's execute/commit unit is an
//! **entry** (`EntryLocks`, `driver::execute_entry`/`commit_group`). The measured
//! DAG ceiling is computed at entry granularity, so dispatching entry-tasks
//! continuously realizes exactly that measured ceiling while keeping the
//! execute/commit path — and therefore the bank hash — byte-identical. This is a
//! faithful analog, not a deviation: the unified scheduler is about *dispatch
//! discipline* (continuous vs barrier), independent of task granularity, and
//! bm's "concurrently-running entries are write-disjoint, commit in any order"
//! fidelity argument (`docs/design/multicore-replay.md`) is unchanged.
//!
//! ## The load-bearing fidelity invariant
//!
//! bm's lattice capture (`driver::apply_writes`) is first-write-wins for an
//! account's pre-slot value and last-write-wins for its post-slot value, keyed by
//! overlay state at commit time. That stays byte-identical **iff conflicting
//! writers commit in slot order**, which two properties guarantee:
//!
//!   1. Tasks are **buffered in slot/entry order** (`buffer`), so each address's
//!      FIFO `blocked` queue serializes its writers in slot order (agave
//!      `prepare_lock` rejects a new locker whenever anyone is already queued,
//!      `lib.rs:919-929`).
//!   2. A finished task is **committed before `finish`** (deschedule). Since S2
//!      the handler that executed the task commits it (off the feed thread) before
//!      signalling done; the feed calls `finish` only on receiving that signal, so
//!      commit still happens-before `finish`. A dependent reader is unblocked only
//!      by `finish`, so it always observes the committed write. Concurrently-
//!      committing tasks touch disjoint accounts (they are non-conflicting by
//!      dispatch), so the parallel commits stay order-equivalent to a serial one.
//!
//! Only the Fifo path is ported: replay is block *verification*, never block
//! production, so agave's `Priority`/reblocking machinery is intentionally
//! omitted.

use std::collections::{HashMap, VecDeque};

use solana_pubkey::Pubkey;

use crate::locks::EntryLocks;

/// How a task requests to use one address — agave `RequestedUsage`
/// (`lib.rs:662-667`). A pubkey that an entry both reads and writes is a
/// `Writable` (mirrors `schedule_levels`' hazard rule, where a key in both sets
/// is treated as a write).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Req {
    Readonly,
    Writable,
}

/// The current hold on one address — agave `FifoUsage` (`lib.rs:613`). Readonly
/// carries the count of concurrent readers; Writable is exclusive.
#[derive(Clone, Copy, Debug)]
enum CurUsage {
    Readonly(u32),
    Writable,
}

/// Per-address scheduling state — agave `UsageQueueInner::Fifo` (`lib.rs:699-727`):
/// the current hold plus a FIFO queue of `(requested usage, task id)` blocked
/// behind it, in arrival (= slot) order.
#[derive(Default)]
struct AddrQueue {
    current: Option<CurUsage>,
    blocked: VecDeque<(Req, usize)>,
}

impl AddrQueue {
    /// agave `prepare_lock` (Fifo, `lib.rs:919-929`): a fresh locker may proceed
    /// only when nobody is already queued on this address — the rule that keeps
    /// the global ordering FIFO (a later task never jumps ahead of an
    /// already-blocked earlier one, even when it could otherwise lock).
    fn prepare_lock(&self) -> bool {
        self.blocked.is_empty()
    }

    /// agave `try_lock` (Fifo, `lib.rs:751-762`): acquire the address if the
    /// usages are compatible (reader joins readers; everything else conflicts
    /// with a held lock). Returns whether the lock was acquired.
    fn try_lock(&mut self, req: Req) -> bool {
        match (self.current, req) {
            (None, Req::Readonly) => {
                self.current = Some(CurUsage::Readonly(1));
                true
            }
            (None, Req::Writable) => {
                self.current = Some(CurUsage::Writable);
                true
            }
            (Some(CurUsage::Readonly(count)), Req::Readonly) => {
                self.current = Some(CurUsage::Readonly(count + 1));
                true
            }
            (Some(CurUsage::Readonly(_)), Req::Writable) => false,
            (Some(CurUsage::Writable), _) => false,
        }
    }

    /// agave `unlock` (Fifo, `lib.rs:784-808`): release one hold of `req`. When
    /// that frees the address (last reader, or the writer), clear it and pop the
    /// FIFO-front blocked task so the caller can relock it for that task. Returns
    /// the popped `(usage, task id)`, or `None` if the address is still held.
    fn unlock(&mut self, req: Req) -> Option<(Req, usize)> {
        let newly_lockable = match (self.current, req) {
            (Some(CurUsage::Readonly(count)), Req::Readonly) => {
                if count == 1 {
                    true
                } else {
                    self.current = Some(CurUsage::Readonly(count - 1));
                    false
                }
            }
            (Some(CurUsage::Writable), Req::Writable) => true,
            _ => unreachable!("unlock of an address not held with the matching usage"),
        };
        if newly_lockable {
            self.current = None;
            self.blocked.pop_front()
        } else {
            None
        }
    }

    /// agave `pop_lockable_readonly` (Fifo, `lib.rs:842-848`): when the just-
    /// unblocked task took a read lock and the next blocked task also reads, pop
    /// it too so multiple readers run concurrently (the readonly-run parallelism
    /// optimization).
    fn pop_lockable_readonly(&mut self) -> Option<(Req, usize)> {
        if matches!(self.blocked.front(), Some((Req::Readonly, _))) {
            debug_assert!(matches!(self.current, Some(CurUsage::Readonly(_))));
            self.blocked.pop_front()
        } else {
            None
        }
    }
}

/// Per-task scheduling state. `contexts` is the task's deduped per-address lock
/// set, retained until `finish` so the locks can be released; `blocked_count` is
/// agave's `TaskInner::blocked_usage_count` (`lib.rs:474-477`) — the number of
/// addresses still occupied by earlier tasks. A task is runnable when it hits 0.
struct TaskState {
    contexts: Vec<(Pubkey, Req)>,
    blocked_count: u32,
}

/// Entry-granularity continuous-dataflow scheduler — bm's port of agave
/// `SchedulingStateMachine` (Fifo path, `lib.rs:1039-1276`).
///
/// Single-threaded by construction (driven by the replay feed thread): agave's
/// `TokenCell`/`Token` interior-mutability machinery — which proves single-
/// threaded access to `Arc`-shared `UsageQueue`s — collapses to plain owned
/// `HashMap` entries here, since the one scheduler thread owns all the queues.
pub struct Scheduler {
    queues: HashMap<Pubkey, AddrQueue>,
    tasks: Vec<TaskState>,
    /// Runnable task ids (`blocked_count == 0`), in the order they unblocked —
    /// agave `unblocked_task_queue` (`lib.rs:1040`).
    unblocked: VecDeque<usize>,
    /// Tasks dispatched to a handler and not yet finished — agave
    /// `running_task_count` (`lib.rs:1051`).
    running: usize,
    /// Tasks buffered and not yet finished (running or blocked) — agave
    /// `active_task_count` (`lib.rs:1045`).
    active: usize,
    /// Max concurrently-dispatched tasks — agave `max_running_task_count`
    /// (`lib.rs:1056`). Set to the handler-thread count: agave defaults handlers
    /// to `cores/4`, which would cap parallelism at ~3x and regress bm's exec
    /// pool, so the caller passes its full auto-sized pool width instead.
    max_running: usize,
}

impl Scheduler {
    pub fn new(max_running: usize) -> Self {
        Self {
            queues: HashMap::new(),
            tasks: Vec::new(),
            unblocked: VecDeque::new(),
            running: 0,
            active: 0,
            max_running: max_running.max(1),
        }
    }

    /// Buffer one entry-task — agave `schedule_or_buffer_task(.., force_buffering
    /// = true)` (`lib.rs:1160-1190`) on the block-verification path. Acquires
    /// every address it can and queues on the rest; a task that gets all its
    /// locks immediately joins `unblocked`.
    ///
    /// **Must be called in slot/entry order** (task id = call order) — that is
    /// what makes the per-address FIFO queues serialize conflicting writers in
    /// slot order, the invariant the lattice pre/post capture relies on.
    pub fn buffer(&mut self, locks: &EntryLocks) {
        let id = self.tasks.len();
        let contexts: Vec<(Pubkey, Req)> = locks
            .contexts()
            .into_iter()
            .map(|(pubkey, writable)| {
                (
                    pubkey,
                    if writable {
                        Req::Writable
                    } else {
                        Req::Readonly
                    },
                )
            })
            .collect();
        self.active += 1;

        // agave `try_lock_usage_queues` (`lib.rs:1225-1248`): lock what's free,
        // block on (and FIFO-queue behind) the rest.
        let mut blocked_count = 0u32;
        for (pubkey, req) in &contexts {
            let queue = self.queues.entry(*pubkey).or_default();
            let locked = queue.prepare_lock() && queue.try_lock(*req);
            if !locked {
                blocked_count += 1;
                queue.blocked.push_back((*req, id));
            }
        }

        self.tasks.push(TaskState {
            contexts,
            blocked_count,
        });
        if blocked_count == 0 {
            self.unblocked.push_back(id);
        }
    }

    /// agave `has_no_active_task` negated (`lib.rs:1070-1072`): true until every
    /// buffered task has finished. The caller's dispatch loop runs while this is
    /// true.
    pub fn has_active(&self) -> bool {
        self.active > 0
    }

    /// agave `schedule_next_unblocked_task` (`lib.rs:1193-1202`): the next
    /// runnable task id if a handler slot is free, marking it running. The caller
    /// dispatches it to a handler.
    pub fn pop_runnable(&mut self) -> Option<usize> {
        if self.running >= self.max_running {
            return None;
        }
        let id = self.unblocked.pop_front()?;
        self.running += 1;
        Some(id)
    }

    /// agave `deschedule_task` (`lib.rs:1214-1222`): release the finished task's
    /// locks, surfacing any tasks that thereby become runnable into `unblocked`.
    ///
    /// **The caller must commit the task's writes before calling this** — `finish`
    /// is what unblocks dependents, and a dependent must observe the committed
    /// state when it runs.
    pub fn finish(&mut self, id: usize) {
        self.running -= 1;
        self.active -= 1;
        // Take the contexts out to release the queue borrow during unlock; the
        // task is finished, so it never needs them again.
        let contexts = std::mem::take(&mut self.tasks[id].contexts);
        for (pubkey, req) in &contexts {
            self.unlock(*pubkey, *req);
        }
    }

    /// agave `unlock_usage_queues` (`lib.rs:1250-1276`): release one address, pop
    /// the FIFO-front blocked task(s) it frees, relock the address for them, and
    /// move any that thereby reach `blocked_count == 0` onto `unblocked`. The
    /// readonly-run optimization unblocks a run of consecutive readers at once.
    fn unlock(&mut self, pubkey: Pubkey, req: Req) {
        let mut unblocked_ids: Vec<usize> = Vec::new();
        {
            let queue = self
                .queues
                .get_mut(&pubkey)
                .expect("unlock of an address with no queue");
            let mut newly = queue.unlock(req);
            while let Some((lockable_req, lockable_task)) = newly {
                // The popped task is at the FIFO front, so relocking it always
                // succeeds (the address was just freed / is read-shared).
                let relocked = queue.try_lock(lockable_req);
                debug_assert!(relocked, "relock of a freed address must succeed");
                unblocked_ids.push(lockable_task);
                newly = if matches!(lockable_req, Req::Readonly) {
                    queue.pop_lockable_readonly()
                } else {
                    None
                };
            }
        }
        // agave `try_unblock` (`lib.rs:534-540`): each freed usage decrements the
        // dependent's blocked count; at 0 the task is runnable.
        for id in unblocked_ids {
            let task = &mut self.tasks[id];
            task.blocked_count -= 1;
            if task.blocked_count == 0 {
                self.unblocked.push_back(id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    use solana_keypair::Keypair;
    use solana_message::Message;
    use solana_signer::Signer;
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction::Transaction;
    use solana_transaction::sanitized::SanitizedTransaction;

    // A system-transfer: payer (writable signer) -> `to` (writable); the system
    // program id is read-only and shared across all transfers.
    fn transfer(payer: &Keypair, to: &Pubkey) -> SanitizedTransaction {
        let ix = system_instruction::transfer(&payer.pubkey(), to, 1);
        let message = Message::new(&[ix], Some(&payer.pubkey()));
        let tx = Transaction::new(&[payer], message, solana_hash::Hash::default());
        SanitizedTransaction::try_from_legacy_transaction(tx, &HashSet::new())
            .expect("sanitize legacy transfer")
    }

    fn entry(txs: &[SanitizedTransaction]) -> EntryLocks {
        EntryLocks::from_entry(txs, false).expect("entry locks")
    }

    fn contexts(locks: &EntryLocks) -> Vec<(Pubkey, Req)> {
        locks
            .contexts()
            .into_iter()
            .map(|(k, w)| (k, if w { Req::Writable } else { Req::Readonly }))
            .collect()
    }

    fn conflicts(a: &[(Pubkey, Req)], b: &[(Pubkey, Req)]) -> bool {
        a.iter().any(|(ka, ra)| {
            b.iter().any(|(kb, rb)| {
                ka == kb
                    && (matches!(ra, Req::Writable) || matches!(rb, Req::Writable))
            })
        })
    }

    /// Drive the scheduler to completion under a simple execution model: pop all
    /// currently-runnable tasks (capped by `max_running`), then finish the
    /// oldest. Asserts the scheduler never runs two conflicting tasks at once and
    /// every task eventually finishes. Returns the order tasks finished in.
    fn drive(locks: &[EntryLocks], max_running: usize) -> (Vec<usize>, usize) {
        let ctx: Vec<Vec<(Pubkey, Req)>> = locks.iter().map(contexts).collect();
        let mut sched = Scheduler::new(max_running);
        for l in locks {
            sched.buffer(l);
        }

        let mut finish_order = Vec::new();
        let mut running: Vec<usize> = Vec::new();
        let mut peak_concurrency = 0;
        while sched.has_active() {
            while let Some(id) = sched.pop_runnable() {
                for &other in &running {
                    assert!(
                        !conflicts(&ctx[id], &ctx[other]),
                        "scheduled conflicting tasks {id} and {other} concurrently"
                    );
                }
                running.push(id);
            }
            peak_concurrency = peak_concurrency.max(running.len());
            assert!(
                !running.is_empty(),
                "no progress: active tasks but nothing runnable (deadlock)"
            );
            let id = running.remove(0);
            finish_order.push(id);
            sched.finish(id);
        }
        assert!(running.is_empty());
        (finish_order, peak_concurrency)
    }

    #[test]
    fn disjoint_tasks_run_concurrently() {
        // Three independent transfers share only the read-only system program, so
        // all three run at once.
        let locks: Vec<EntryLocks> = (0..3)
            .map(|_| entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]))
            .collect();
        let (order, peak) = drive(&locks, 3);
        assert_eq!(peak, 3);
        assert_eq!(order.len(), 3);
    }

    #[test]
    fn write_conflict_serializes_in_fifo_order() {
        // Three transfers from the SAME payer (write/write on the payer) can never
        // be concurrent and must finish in slot (FIFO) order — the invariant the
        // lattice last-write-wins capture depends on.
        let payer = Keypair::new();
        let locks: Vec<EntryLocks> = (0..3)
            .map(|_| entry(&[transfer(&payer, &Pubkey::new_unique())]))
            .collect();
        let (order, peak) = drive(&locks, 8);
        assert_eq!(peak, 1, "write-conflicting tasks ran concurrently");
        assert_eq!(order, vec![0, 1, 2], "writers committed out of slot order");
    }

    #[test]
    fn independent_task_between_conflict_stays_parallel() {
        // e0 and e2 share a payer (serialize); e1 is independent. A barrier
        // scheduler would stall e1 behind e0's level boundary; the dataflow
        // scheduler runs e0 and e1 together, then e2.
        let shared = Keypair::new();
        let e0 = entry(&[transfer(&shared, &Pubkey::new_unique())]);
        let e1 = entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]);
        let e2 = entry(&[transfer(&shared, &Pubkey::new_unique())]);
        let (order, peak) = drive(&[e0, e1, e2], 8);
        assert_eq!(peak, 2, "the independent entry did not run in parallel");
        // e2 (the second writer of `shared`) must land after e0.
        let p0 = order.iter().position(|&x| x == 0).unwrap();
        let p2 = order.iter().position(|&x| x == 2).unwrap();
        assert!(p0 < p2, "second writer of the shared account ran before the first");
    }

    #[test]
    fn shared_readonly_runs_concurrently() {
        // Two entries that only READ the same account (here via the read-only
        // system program, plus an explicitly shared read account) run together —
        // the readonly-run path must not serialize readers.
        let a = entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]);
        let b = entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]);
        let (_, peak) = drive(&[a, b], 8);
        assert_eq!(peak, 2);
    }

    #[test]
    fn single_handler_serializes_everything_but_completes() {
        // With one handler slot, even disjoint tasks run one at a time, and the
        // run still completes (no deadlock).
        let locks: Vec<EntryLocks> = (0..5)
            .map(|_| entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]))
            .collect();
        let (order, peak) = drive(&locks, 1);
        assert_eq!(peak, 1);
        assert_eq!(order.len(), 5);
    }

    #[test]
    fn empty_schedule_is_immediately_done() {
        let mut sched = Scheduler::new(4);
        assert!(!sched.has_active());
        assert!(sched.pop_runnable().is_none());
    }
}
