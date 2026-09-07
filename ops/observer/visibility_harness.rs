//! Test doubles around the verbatim pinned resolver method. No SVM or live hooks.
use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{Arc, RwLock},
};

type Slot = u64;

macro_rules! debug {
    ($($arg:tt)*) => { let _ = format_args!($($arg)*); };
}
macro_rules! warn {
    ($($arg:tt)*) => { let _ = format_args!($($arg)*); };
}

#[derive(Clone, Copy, Debug, Default)]
enum CommitmentLevel {
    Processed,
    Confirmed,
    #[default]
    Finalized,
}

#[derive(Clone, Copy, Debug, Default)]
struct CommitmentConfig {
    commitment: CommitmentLevel,
}

impl CommitmentConfig {
    fn is_confirmed(self) -> bool {
        matches!(self.commitment, CommitmentLevel::Confirmed)
    }
}

struct Bank(u64);
impl Bank {
    fn slot(&self) -> u64 {
        self.0
    }
}

struct BankForks {
    banks: HashMap<u64, Arc<Bank>>,
    root: Arc<Bank>,
}
impl BankForks {
    fn get(&self, slot: u64) -> Option<Arc<Bank>> {
        self.banks.get(&slot).cloned()
    }
    fn root_bank(&self) -> Arc<Bank> {
        self.root.clone()
    }
}

struct BlockCommitmentCache(u64);
impl BlockCommitmentCache {
    fn slot(&self) -> u64 {
        self.0
    }
    fn highest_gossip_confirmed_slot(&self) -> u64 {
        panic!("confirmed must resolve through the optimistic pointer")
    }
    fn highest_super_majority_root(&self) -> u64 {
        0
    }
    // PINNED_COMMITMENT_DISPATCH
}

struct OptimisticallyConfirmedBank {
    bank: Arc<Bank>,
}

#[derive(Clone)]
struct JsonRpcRequestProcessor {
    bank_forks: Arc<RwLock<BankForks>>,
    block_commitment_cache: Arc<RwLock<BlockCommitmentCache>>,
    optimistically_confirmed_bank: Arc<RwLock<OptimisticallyConfirmedBank>>,
}

impl JsonRpcRequestProcessor {
    // PINNED_RPC_BANK
}

thread_local! {
    static AFTER_CACHE_READ: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
}

fn after_cache_read() {
    let hook = AFTER_CACHE_READ.with(|hook| hook.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

fn fixture() -> JsonRpcRequestProcessor {
    let root = Arc::new(Bank(0));
    JsonRpcRequestProcessor {
        bank_forks: Arc::new(RwLock::new(BankForks {
            banks: HashMap::from([
                (0, root.clone()),
                (1, Arc::new(Bank(1))),
                (2, Arc::new(Bank(2))),
            ]),
            root: root.clone(),
        })),
        block_commitment_cache: Arc::new(RwLock::new(BlockCommitmentCache(1))),
        optimistically_confirmed_bank: Arc::new(RwLock::new(OptimisticallyConfirmedBank {
            bank: root,
        })),
    }
}

fn processed() -> Option<CommitmentConfig> {
    Some(CommitmentConfig {
        commitment: CommitmentLevel::Processed,
    })
}

#[test]
fn stale_cache_read_returns_fallback_never_selected_by_joint_source_state() {
    let rpc = fixture();
    assert_eq!(rpc.bank(processed()).slot(), 1);
    let mutator = rpc.clone();
    AFTER_CACHE_READ.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            mutator.block_commitment_cache.write().unwrap().0 = 2;
            assert_eq!(mutator.bank(processed()).slot(), 2);
            mutator.bank_forks.write().unwrap().banks.remove(&1);
            assert_eq!(mutator.bank(processed()).slot(), 2);
        }));
    });
    // Joint source states during this invocation are 1 -> 2 -> 2, never 0.
    assert_eq!(rpc.bank(processed()).slot(), 0);
    assert_eq!(rpc.bank(processed()).slot(), 2);
}

#[test]
fn method_hook_inside_outer_forks_guard_can_report_an_unservable_fallback() {
    let rpc = fixture();
    assert_eq!(rpc.bank(processed()).slot(), 1);
    {
        let mut forks = rpc.bank_forks.write().unwrap();
        forks.banks.remove(&1);
        let method_hook_state = forks.get(1).unwrap_or_else(|| forks.root_bank());
        assert_eq!(method_hook_state.slot(), 0);
        // Real readers cannot observe this method boundary under the outer guard.
        assert!(rpc.bank_forks.try_read().is_err());
        rpc.block_commitment_cache.write().unwrap().0 = 2;
    }
    assert_eq!(rpc.bank(processed()).slot(), 2);
}

#[test]
fn taking_joint_source_locks_inside_mutation_hook_would_self_deadlock() {
    let rpc = fixture();
    let _write = rpc.bank_forks.write().unwrap();
    assert!(rpc.bank_forks.try_read().is_err());
    let _confirmed_write = rpc.optimistically_confirmed_bank.write().unwrap();
    assert!(rpc.optimistically_confirmed_bank.try_read().is_err());
}

#[test]
fn root_fallback_and_confirmed_pointer_are_actual_resolver_branches() {
    let rpc = fixture();
    rpc.block_commitment_cache.write().unwrap().0 = 99;
    assert_eq!(rpc.bank(processed()).slot(), 0);
    rpc.optimistically_confirmed_bank.write().unwrap().bank = Arc::new(Bank(8));
    let confirmed = Some(CommitmentConfig {
        commitment: CommitmentLevel::Confirmed,
    });
    assert_eq!(rpc.bank(confirmed).slot(), 8);
    assert_eq!(rpc.bank(None).slot(), 0);
}
