//! Scoped allocator accounting for registry fanout (no native background threads).
use native_bank_store_experiment::{MAX_ACCOUNT_DATA, READ_SCRATCH_BYTES, View};
use solana_accounts_db::external_backend::{BankIdentity, ExternalAccountBackend};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

struct Counted;
thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}
fn count(delta: isize) {
    let _ = ENABLED.try_with(|enabled| {
        if enabled.get() {
            if delta > 0 {
                let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(delta as usize)));
            }
            let _ = LIVE.try_with(|live| live.set(live.get() + delta));
        }
    });
}

#[test]
fn corrupted_oversized_disk_header_refuses_before_payload_allocation() {
    use solana_account::AccountSharedData;
    use solana_pubkey::Pubkey;
    use std::io::{Read, Seek, SeekFrom, Write};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let view = View::fresh(&path, READ_SCRATCH_BYTES + 1024 * 1024).unwrap();
    let key = Pubkey::from([20; 32]);
    view.initialize_empty_genesis().unwrap();
    view.store(&[(key, AccountSharedData::new(7, 128, &Pubkey::default()))])
        .unwrap();
    view.seal().unwrap();
    view.apply_root(&[view.identity()]).unwrap();
    let child = view
        .fork_child(BankIdentity {
            slot: 1,
            bank_id: 1,
        })
        .unwrap();
    child.store(&[(key, AccountSharedData::default())]).unwrap();
    child.seal().unwrap();
    let segments: Vec<_> = std::fs::read_dir(path.join("delta"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "dat"))
        .collect();
    assert_eq!(segments.len(), 1);
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&segments[0])
        .unwrap();
    // Fixture-specific physical corruption, pinned to bm-store encode.rs's
    // 64-byte header. Verify the sole first record before altering data_len.
    let mut header = [0u8; 64];
    file.read_exact(&mut header).unwrap();
    assert_eq!(u64::from_le_bytes(header[8..16].try_into().unwrap()), 7);
    assert_eq!(u32::from_le_bytes(header[60..64].try_into().unwrap()), 128);
    file.seek(SeekFrom::Start(60)).unwrap();
    file.write_all(&((MAX_ACCOUNT_DATA + 1) as u32).to_le_bytes())
        .unwrap();
    file.sync_all().unwrap();
    drop(file);
    LARGEST.set(0);
    ENABLED.set(true);
    let result = child.apply_root(&[view.identity(), child.identity()]);
    let largest = LARGEST.get();
    ENABLED.set(false);
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("record length disagrees")
    );
    assert!(
        largest < MAX_ACCOUNT_DATA,
        "malformed disk length must not drive payload allocation"
    );
    assert!(
        child
            .apply_root(&[view.identity(), child.identity()])
            .unwrap_err()
            .to_string()
            .contains("poisoned")
    );
    assert_eq!(view.durable_slot(), 0);
}
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            count(layout.size() as isize);
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe {
            System.dealloc(ptr, layout);
        }
    }
}
#[global_allocator]
static ALLOCATOR: Counted = Counted;

#[test]
fn high_fanout_registry_returns_real_allocations_not_only_logical_charge() {
    let dir = tempfile::tempdir().unwrap();
    let view = View::fresh(
        &dir.path().join("store"),
        READ_SCRATCH_BYTES + 8 * 1024 * 1024,
    )
    .unwrap();
    view.initialize_empty_genesis().unwrap();
    view.seal().unwrap();
    let baseline = view.budget_used();
    for round in 0..3 {
        LIVE.set(0);
        ENABLED.set(true);
        let children: Vec<_> = (1..4097)
            .map(|slot| {
                view.fork_child(BankIdentity {
                    slot,
                    bank_id: slot + round * 4096,
                })
                .unwrap()
            })
            .collect();
        let peak = LIVE.get();
        assert_eq!(view.view_count(), 4097);
        drop(children);
        let remaining = LIVE.get();
        ENABLED.set(false);
        assert!(peak > 4096 * 128);
        assert_eq!(
            remaining, 0,
            "registry must return its high-water allocation"
        );
        assert_eq!(view.view_count(), 1);
        assert_eq!(view.budget_used(), baseline);
    }
}
