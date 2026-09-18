use super::*;

#[test]
fn receipt_preserves_multislot_writes_deletes_and_refunds_deferred_capture() {
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let view = View::fresh(&dir.path().join("store"), 64 * 1024 * 1024).unwrap();
        let key = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let owner = Pubkey::new_unique();
        let account = |lamports| AccountSharedData::new(lamports, 0, &owner);
        view.initialize_empty_genesis().unwrap();
        view.store(&[(key, account(10)), (deleted, account(10))])
            .unwrap();
        view.seal().unwrap();
        view.apply_root(&[view.identity()]).unwrap();
        view.mark_root().unwrap();
        let one_id = BankIdentity {
            slot: 1,
            bank_id: 1,
        };
        let two_id = BankIdentity {
            slot: 2,
            bank_id: 2,
        };
        let one = view.fork_child(one_id).unwrap();
        one.store(&[(key, account(20)), (key, account(21))])
            .unwrap();
        one.seal().unwrap();
        let two = one.fork_child(two_id).unwrap();
        two.store(&[(key, account(30)), (deleted, AccountSharedData::default())])
            .unwrap();
        two.seal().unwrap();
        let sibling = view
            .fork_child(BankIdentity {
                slot: 3,
                bank_id: 3,
            })
            .unwrap();
        sibling.store(&[(key, account(999))]).unwrap();
        sibling.seal().unwrap();
        let before = view.budget_used();
        let path = [one_id, two_id];
        let deferred = view.capture_root_updates(&path).unwrap();
        assert!(view.budget_used() > before);
        assert!(deferred.verify_applied().is_err());
        drop(deferred);
        assert_eq!(view.budget_used(), before);
        assert!(view.capture_root_updates(&[two_id]).is_err());
        let receipt = view.capture_root_updates(&path).unwrap();
        if fail {
            view.inner.write().unwrap().fail_slot = Some(2);
        }
        if fail {
            assert!(two.apply_root(&path).is_err());
            assert_eq!(view.durable_slot(), 1);
            assert!(receipt.verify_applied().is_err());
        } else {
            two.apply_root(&path).unwrap();
            assert!(
                receipt.verify_applied().is_err(),
                "native logical marks must complete too"
            );
            one.mark_root().unwrap();
            two.mark_root().unwrap();
            receipt.verify_applied().unwrap();
            let batches: Vec<_> = receipt.batches().collect();
            assert_eq!(
                batches.iter().map(|(slot, _)| *slot).collect::<Vec<_>>(),
                vec![1, 2]
            );
            assert_eq!(batches[0].1, &[(key, account(21))]);
            assert_eq!(
                batches[1].1.iter().find(|(k, _)| *k == key).unwrap().1,
                account(30)
            );
            assert_eq!(
                batches[1].1.iter().find(|(k, _)| *k == deleted).unwrap().1,
                AccountSharedData::default()
            );
            assert_eq!(sibling.load(&key).unwrap().unwrap().0, account(999));
        }
        let charged = receipt.bytes;
        let before_drop = view.budget_used();
        drop(receipt);
        assert_eq!(view.budget_used(), before_drop - charged);
    }
}
