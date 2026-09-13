//! RAM-only retirement experiment: exact production keys and RAII reservations.
use super::*;
use crate::overlay::{RetainedBudget, RetainedOwner};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    hint::black_box,
    time::Instant,
};

// Count only the calling thread, in a separate untimed pass. Normal tests and
// timing passes delegate to System without incrementing counters.
#[derive(Clone, Copy, Debug, Default)]
struct Churn {
    allocations: usize,
    allocated_bytes: usize,
    frees: usize,
    freed_bytes: usize,
}
thread_local! {
    static CHURN: Cell<Option<Churn>> = const { Cell::new(None) };
}
struct CountingAllocator;
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
// SAFETY: all pointers/layouts are forwarded unchanged to the system allocator;
// the thread-local counters allocate nothing and never affect allocation results.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        let _ = CHURN.try_with(|cell| {
            if let Some(mut count) = cell.get() {
                count.allocations += 1;
                count.allocated_bytes += layout.size();
                cell.set(Some(count));
            }
        });
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = CHURN.try_with(|cell| {
            if let Some(mut count) = cell.get() {
                count.frees += 1;
                count.freed_bytes += layout.size();
                cell.set(Some(count));
            }
        });
        unsafe { System.dealloc(ptr, layout) };
    }
}

type Gossip = BTreeMap<(Slot, Hash, Pubkey), RetainedCharge>;
type Retirement = fn(&mut Gossip, Slot);

fn split(gossip: &mut Gossip, root: Slot) {
    if gossip
        .first_key_value()
        .is_some_and(|(key, _)| key.0 < root)
    {
        *gossip = gossip.split_off(&(root, Hash::default(), Pubkey::default()));
    }
}

fn pop(gossip: &mut Gossip, root: Slot) {
    while gossip
        .first_key_value()
        .is_some_and(|(key, _)| key.0 < root)
    {
        gossip.pop_first();
    }
}

fn retain(gossip: &mut Gossip, root: Slot) {
    gossip.retain(|(slot, _, _), _| *slot >= root);
}

fn fixture(n: usize) -> (Gossip, Arc<RetainedBudget>) {
    let budget = Arc::new(RetainedBudget::default());
    budget.set_limit(1 << 30);
    let mut gossip = Gossip::new();
    for i in 0..n {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
        let key = (
            1024 + (i % 256) as u64,
            Hash::new_from_array([(i % 2) as u8; 32]),
            Pubkey::new_from_array(bytes),
        );
        let charge = budget
            .reserve_below_as(RetainedOwner::Gossip, 512, budget.limit() * 3 / 4)
            .unwrap();
        assert!(gossip.insert(key, charge).is_none());
    }
    (gossip, budget)
}

#[test]
fn gossip_retirement_exact_siblings_and_charge_leases() {
    assert_eq!(Hash::default().to_bytes(), [0; 32]);
    assert_eq!(Pubkey::default().to_bytes(), [0; 32]);
    let budget = Arc::new(RetainedBudget::default());
    budget.set_limit(1 << 20);
    let mut frozen = FrozenBanks::default();
    let mut expected = BTreeSet::new();
    // Includes the exact zero split boundary, maximal bytes, same-slot hash
    // siblings, and multiple voters. Distinct byte charges detect wrong leases.
    for slot in [0, 9, 10, 11, u64::MAX] {
        for byte in [0, 1, 128, 255] {
            for voter in [0, 255] {
                let key = (
                    slot,
                    Hash::new_from_array([byte; 32]),
                    Pubkey::new_from_array([voter; 32]),
                );
                assert!(key >= (slot, Hash::default(), Pubkey::default()));
                expected.insert(key);
                frozen.gossip.insert(
                    key,
                    budget
                        .reserve_as(RetainedOwner::Gossip, 512 + byte as u64)
                        .unwrap(),
                );
            }
        }
    }
    let leased_key = (9, Hash::default(), Pubkey::default());
    let lease = frozen.gossip[&leased_key].clone();
    let retained_key = (10, Hash::new_from_array([255; 32]), Pubkey::default());
    let retained_lease = frozen.gossip[&retained_key].clone();
    for root in [0, 10, 10, 11, u64::MAX] {
        frozen.retire((root, Hash::default())).unwrap();
        expected.retain(|key| key.0 >= root);
        assert_eq!(
            frozen.gossip.keys().copied().collect::<BTreeSet<_>>(),
            expected
        );
        for (key, charge) in &frozen.gossip {
            assert_eq!(charge.bytes(), 512 + key.1.to_bytes()[0] as u64);
        }
        let external = if root > 9 { lease.bytes() } else { 0 }
            + if root > 10 { retained_lease.bytes() } else { 0 };
        let bytes = frozen
            .gossip
            .values()
            .map(RetainedCharge::bytes)
            .sum::<u64>()
            + external;
        assert_eq!(budget.used(), bytes);
        assert_eq!(budget.owner_bytes(RetainedOwner::Gossip), bytes);
    }
    drop(frozen);
    assert_eq!(budget.used(), lease.bytes() + retained_lease.bytes());
    drop(lease);
    assert_eq!(budget.used(), retained_lease.bytes());
    drop(retained_lease);
    assert_eq!(budget.used(), 0);
    assert_eq!(budget.owner_bytes(RetainedOwner::Gossip), 0);
}

#[test]
#[ignore = "bounded RAM-only experiment; run release, --ignored --nocapture --test-threads=1"]
fn gossip_retirement_benchmark() {
    let methods: [(&str, Retirement); 4] = [
        ("retain", retain),
        ("split", split),
        ("pop", pop),
        ("range", retire_gossip),
    ];
    println!(
        "kind,n,scenario,round,method,step,root,before,removed,ns,allocations,allocated_bytes,frees,freed_bytes"
    );
    for n in [0, 50_000, 200_000, 393_216] {
        for (scenario, start) in [("none", 100), ("some", 1025), ("all", 1280)] {
            // Six rounds, forward/reverse order alternates. No fixture cloning:
            // every entry owns an independent real reservation, so timed drops
            // include final-owner atomics and Arc deallocation, just like BM.
            for round in 0..7 {
                for index in 0..methods.len() {
                    let (name, method) = methods[if round % 2 == 0 {
                        index
                    } else {
                        methods.len() - 1 - index
                    }];
                    let (mut gossip, budget) = fixture(n);
                    for step in 0..16 {
                        let root = start + step;
                        let before = gossip.len();
                        let (ns, churn) = if round == 6 {
                            CHURN.with(|cell| cell.set(Some(Churn::default())));
                            method(&mut gossip, black_box(root));
                            (0, CHURN.with(|cell| cell.replace(None).unwrap()))
                        } else {
                            let now = Instant::now();
                            method(black_box(&mut gossip), black_box(root));
                            (now.elapsed().as_nanos(), Churn::default())
                        };
                        // Independently validate every key and charge after every
                        // moving root. Verification, output and construction are untimed.
                        let expected = (0..n).filter(|i| 1024 + (i % 256) as u64 >= root).count();
                        assert_eq!(gossip.len(), expected);
                        assert!(gossip.iter().all(|(key, charge)| {
                            let bytes = key.2.to_bytes();
                            let i = u64::from_be_bytes(bytes[..8].try_into().unwrap());
                            i < n as u64
                                && bytes[8..] == [0; 24]
                                && key.0 == 1024 + i % 256
                                && key.0 >= root
                                && key.1 == Hash::new_from_array([(i % 2) as u8; 32])
                                && charge.bytes() == 512
                        }));
                        assert_eq!(budget.used(), expected as u64 * 512);
                        assert_eq!(budget.owner_bytes(RetainedOwner::Gossip), budget.used());
                        if round == 6
                            && (name == "pop"
                                || name == "range"
                                || (name == "split" && before == expected))
                        {
                            assert_eq!(churn.allocations, 0);
                        }
                        if round == 6 && name == "split" {
                            // Bounded boundary-node churn for this <=393216-entry
                            // experiment, not a new runtime memory-budget policy.
                            assert!(churn.allocations <= 16);
                            assert!(churn.allocated_bytes <= 16 * 1024);
                            assert!(churn.frees >= before - expected);
                        }
                        println!(
                            "{},{n},{scenario},{round},{name},{step},{root},{before},{},{ns},{},{},{},{}",
                            if round == 6 { "churn" } else { "time" },
                            before - expected,
                            churn.allocations,
                            churn.allocated_bytes,
                            churn.frees,
                            churn.freed_bytes
                        );
                    }
                    drop(gossip);
                    assert_eq!(budget.used(), 0);
                }
            }
        }
    }
}
