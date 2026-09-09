fn reject_poh_candidate(
    f: &mut AdversarialReplay,
    parent: &crate::driver::FrozenBank,
    amount: u64,
) -> (bm_shred::CompletedSlotVersion, Vec<Entry>) {
    let mut entries = f.transfer(parent, amount);
    entries.last_mut().unwrap().hash = Hash::new_unique();
    let metadata = insert_retained_version(&f.window, 2, 1, &entries, parent.id.block_id);
    f.slots.insert(2, 1);
    f.forks.admit_validated(metadata, &f.driver.store).unwrap();
    for _ in 0..32 {
        f.step().unwrap();
        if f.chain
            .frozen
            .rejected_candidates
            .contains_key(&(2, metadata.version_tag))
        {
            return (metadata, entries);
        }
    }
    panic!("protocol candidate did not fail");
}

#[test]
fn duplicate_repair_hashless_rejection_event_orders_and_udp_freeze() {
    for confirmation_first in [false, true] {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let replacement = f.transfer(&base, 200);
        let preview = f.preview(2, &base, replacement.clone());
        let expected = preview.hash;
        f.driver.discard_status_bank(preview.id).unwrap();
        drop(preview);
        let checkpoint = f.driver.shutdown_checkpoint(1);
        if confirmation_first {
            f.gossip((2, expected));
            f.adjudicate().unwrap();
            assert!(f.window.duplicate_repair(2).is_none());
        }
        let (metadata, _) = reject_poh_candidate(&mut f, &base, 100);
        let rejection = &f.chain.frozen.rejected_candidates[&(2, metadata.version_tag)];
        assert_eq!(rejection.metadata, metadata);
        assert_eq!(rejection.computed_hash, None);
        assert_eq!(
            rejection.reason,
            crate::observer::DeadClass::ExecutionFailed
        );
        assert!(f.chain.frozen.banks.is_empty());
        assert_eq!(f.chain.frozen.evidence.stats().computed, 0);
        assert_eq!(f.tower.selected_total, 0);
        assert_eq!(f.driver.store.unsealed_slots(), 0);
        assert_retained_checkpoint_unchanged(&f.driver, &checkpoint);
        if !confirmation_first {
            assert!(f.window.duplicate_repair(2).is_none());
            f.gossip((2, expected));
            f.adjudicate().unwrap();
        }
        let ticket = f.window.duplicate_repair(2).unwrap();
        assert_eq!(ticket.expected_bank_hash, expected);
        let (_, second_entries) = reject_poh_candidate(&mut f, &base, 101);
        assert_eq!(f.window.duplicate_repair(2), Some(ticket));
        assert_eq!(f.chain.frozen.rejected_candidates.len(), 2);
        // Losing observer history cannot resurrect a protocol rejection.
        f.forks = crate::observer::ObserverForks::new();
        f.forks.admit_validated(metadata, &f.driver.store).unwrap();
        for _ in 0..4 {
            f.ready().unwrap();
            assert_eq!(
                f.forks.last_visit_peeks, 0,
                "tombstone suppresses payload rediscovery"
            );
        }
        assert_eq!(f.chain.frozen.rejected_candidates.len(), 2);
        assert_eq!(f.window.duplicate_repair(2), Some(ticket));
        // Both rejected versions remain unavailable; completion is not a freeze.
        f.repair_from_peer(&base, &replacement, &second_entries, false);
        assert_eq!(f.window.duplicate_repair(2), Some(ticket));
        for _ in 0..32 {
            f.step().unwrap();
            if f.window.duplicate_repair(2).is_none() {
                break;
            }
        }
        assert!(f.chain.frozen.banks.contains_key(&(2, expected)));
        assert!(f.window.duplicate_repair(2).is_none());
        assert_eq!(f.chain.frozen.rejected_candidates.len(), 2);
        f.ready().unwrap();
        assert!(f.window.duplicate_repair(2).is_none());
        f.chain.frozen.retire((2, expected)).unwrap();
        f.window.prune_below(2).unwrap();
        assert!(f.chain.frozen.rejected_candidates.is_empty());
        assert!(f.chain.frozen.duplicate_repairs.is_empty());
        drop(base);
        f.finish();
    }
}

#[test]
fn duplicate_repair_hashless_rejection_matching_local_sibling_never_requests() {
    for local_only in [false, true] {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let winner = f.freeze(2, &base, f.transfer(&base, 200));
        if local_only {
            f.shadow.mark_fork_valid_candidate((2, winner.hash));
            f.gossip((2, Hash::new_unique()));
        } else {
            f.gossip((2, winner.hash));
        }
        f.adjudicate().unwrap();
        reject_poh_candidate(&mut f, &base, 100);
        assert!(f.chain.frozen.banks.contains_key(&(2, winner.hash)));
        assert!(f.window.duplicate_repair(2).is_none());
        f.ready().unwrap();
        assert!(f.window.duplicate_repair(2).is_none());
        drop((winner, base));
        f.finish();
    }
}

#[test]
fn duplicate_repair_hashless_rejection_wrong_hash_and_merkle_claim_keep_ticket() {
    for merkle_claim in [false, true] {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let incoming = f.transfer(&base, 200);
        let preview = f.preview(2, &base, incoming.clone());
        let real_hash = preview.hash;
        let expected = if merkle_claim {
            preview.metadata.block_id
        } else {
            Hash::new_unique()
        };
        f.driver.discard_status_bank(preview.id).unwrap();
        drop(preview);
        let (_, old_entries) = reject_poh_candidate(&mut f, &base, 100);
        f.gossip((2, expected));
        f.adjudicate().unwrap();
        let ticket = f.window.duplicate_repair(2).unwrap();
        let metadata = f.repair_from_peer(&base, &incoming, &old_entries, true);
        for _ in 0..32 {
            f.step().unwrap();
            if f.chain
                .frozen
                .rejected_versions
                .contains_key(&(2, metadata.version_tag))
            {
                break;
            }
        }
        assert_eq!(
            f.chain.frozen.rejected_versions[&(2, metadata.version_tag)],
            (2, real_hash)
        );
        assert_eq!(f.window.duplicate_repair(2), Some(ticket));
        assert!(f.chain.frozen.banks.is_empty());
        f.ready().unwrap();
        assert_eq!(f.window.duplicate_repair(2), Some(ticket));
        drop(base);
        f.finish();
    }
}

#[test]
fn duplicate_repair_rejection_byte_capacity_cannot_forget_existing_state() {
    let f = AdversarialReplay::new();
    let mut frozen = crate::frozen_banks::FrozenBanks::default();
    let metadata = retained_metadata(2, 1, f.driver.current_bank_id().block_id);
    frozen
        .reject_candidate(
            metadata,
            crate::observer::DeadClass::ExecutionFailed,
            None,
            &f.driver.store,
        )
        .unwrap();
    let used = f.driver.store.retained_bytes();
    f.driver.store.set_retained_limit(used);
    frozen
        .reject_candidate(
            metadata,
            crate::observer::DeadClass::ExecutionFailed,
            None,
            &f.driver.store,
        )
        .unwrap();
    assert!(matches!(
        frozen.reject_candidate(
            bm_shred::CompletedSlotVersion {
                slot: 3,
                ..metadata
            },
            crate::observer::DeadClass::ExecutionFailed,
            None,
            &f.driver.store,
        ),
        Err(crate::frozen_banks::evidence::EvidenceError::Capacity(
            OverlayError::RetentionExceeded { .. }
        ))
    ));
    assert_eq!(frozen.rejected_candidates.len(), 1);
    assert_eq!(f.driver.store.retained_bytes(), used);
    frozen.retire((2, Hash::new_unique())).unwrap();
    assert_eq!(f.driver.store.retained_bytes(), used - 1024);
    drop(frozen);
    f.finish();
}

#[test]
fn duplicate_repair_hashless_rejection_direct_conflict_still_fatals_first() {
    let mut f = AdversarialReplay::new();
    let base = f.driver.pin_current_bank().unwrap();
    reject_poh_candidate(&mut f, &base, 100);
    f.gossip((2, Hash::new_unique()));
    f.adjudicate().unwrap();
    let ticket = f.window.duplicate_repair(2).unwrap();
    f.gossip((2, Hash::new_unique()));
    assert!(matches!(
        f.adjudicate(),
        Err(ReplayFeedError::RetainedInvariant(
            "conflicting duplicate-confirmed crossing"
        ))
    ));
    assert_eq!(f.window.duplicate_repair(2), Some(ticket));
    drop(base);
    f.finish();
}

#[test]
fn duplicate_repair_protocol_execution_failure_not_eviction_creates_intent() {
    let mut f = AdversarialReplay::new();
    let base = f.driver.pin_current_bank().unwrap();
    let checkpoint = f.driver.shutdown_checkpoint(1);
    let payer = Keypair::new();
    let blockhash = Hash::new_from_array(base.bank_snapshot().unwrap().latest_blockhash().hash);
    let transaction = Transaction::new_signed_with_payer(
        &[solana_system_interface::instruction::transfer(
            &payer.pubkey(),
            &f.payer.pubkey(),
            1,
        )],
        Some(&payer.pubkey()),
        &[&payer],
        blockhash,
    );
    let entries = retained_entries(blockhash, Some(transaction));
    let metadata = insert_retained_version(&f.window, 2, 1, &entries, base.id.block_id);
    f.slots.insert(2, 1);
    f.forks.admit_validated(metadata, &f.driver.store).unwrap();
    f.forks
        .mark_dead(2, metadata.version_tag, crate::observer::DeadClass::Evicted);
    f.gossip((2, Hash::new_unique()));
    f.adjudicate().unwrap();
    assert!(f.chain.frozen.rejected_candidates.is_empty());
    assert!(f.window.duplicate_repair(2).is_none());
    for _ in 0..32 {
        f.step().unwrap();
        if f.window.duplicate_repair(2).is_some() {
            break;
        }
    }
    assert!(f.window.duplicate_repair(2).is_some());
    assert_eq!(
        f.chain.frozen.rejected_candidates[&(2, metadata.version_tag)].computed_hash,
        None
    );
    assert_eq!(f.chain.frozen.evidence.stats().computed, 0);
    assert_retained_checkpoint_unchanged(&f.driver, &checkpoint);
    drop(base);
    f.finish();
}

#[test]
fn duplicate_repair_rejection_entry_cap_fatals_production_feed_after_rollback() {
    use crate::overlay::RetainedOwner;

    let mut f = AdversarialReplay::with_accounts_and_hashes(3, &[]);
    let base = f.driver.pin_current_bank().unwrap();
    let first = f.transfer(&base, 100).remove(0);
    let receiver = Pubkey::new_from_array([99; 32]);
    let payer_before = f
        .driver
        .store
        .get(&f.payer.pubkey())
        .unwrap()
        .unwrap()
        .account;
    let receiver_before = f.driver.store.get(&receiver).unwrap().map(|a| a.account);

    // Control: this exact first transaction really writes a transfer and pays
    // a fee. The repeated transaction in the next entry must then reject the
    // entire attempt, including its already-staged writes and status insertion.
    let control = f.preview(
        2,
        &base,
        vec![first.clone(), Entry::new(&first.hash, 2, vec![])],
    );
    assert!(
        control
            .accounts
            .get(&f.payer.pubkey())
            .unwrap()
            .unwrap()
            .account
            .lamports()
            < payer_before.lamports() - 100
    );
    f.driver.discard_status_bank(control.id).unwrap();
    drop(control);
    let second = Entry {
        num_hashes: 1,
        hash: solana_entry::entry::next_hash(&first.hash, 1, &first.transactions),
        transactions: first.transactions.clone(),
    };
    let tick = Entry::new(&second.hash, 1, vec![]);
    let entries = vec![first, second, tick];
    let metadata = insert_retained_version(&f.window, 2, 1, &entries, base.id.block_id);
    f.slots.insert(2, 1);
    f.forks.admit_validated(metadata, &f.driver.store).unwrap();

    let registry_before = f.driver.store.retained_owner_bytes(RetainedOwner::Registry);
    for slot in 3..3 + 8192 {
        f.chain
            .frozen
            .reject_candidate(
                bm_shred::CompletedSlotVersion { slot, ..metadata },
                crate::observer::DeadClass::ExecutionFailed,
                None,
                &f.driver.store,
            )
            .unwrap();
    }
    assert_eq!(f.chain.frozen.rejected_candidates.len(), 8192);
    assert_eq!(
        f.driver.store.retained_owner_bytes(RetainedOwner::Registry) - registry_before,
        8192 * 1024
    );
    assert!(
        !f.chain.frozen.admission_full(),
        "only the rejection entry cap is full"
    );
    assert!(f.driver.store.retained_bytes() < retained_high_water(f.driver.store.retained_limit()));
    let tombstones = || {
        f.chain
            .frozen
            .rejected_candidates
            .iter()
            .map(|(key, record)| (*key, record.metadata, record.reason, record.computed_hash))
            .collect::<Vec<_>>()
    };
    let before = tombstones();
    let checkpoint = f.driver.shutdown_checkpoint(1);
    let status = f.driver.status_checkpoint_sections(&base).unwrap();
    let status_bytes = f
        .driver
        .store
        .retained_owner_bytes(RetainedOwner::StatusBank);
    let registry_bytes = f.driver.store.retained_owner_bytes(RetainedOwner::Registry);
    let published = [
        bm_bridge::Commitment::Processed,
        bm_bridge::Commitment::Confirmed,
        bm_bridge::Commitment::Finalized,
    ]
    .map(|level| f.bridge.pin_bank(level).unwrap().bank);

    let result = f.step();
    assert!(
        matches!(
            result,
            Err(ReplayFeedError::BankEvidence(
                crate::frozen_banks::evidence::EvidenceError::Invalid(
                    "mandatory protocol rejection capacity exhausted"
                )
            ))
        ),
        "must fail at rejection recording, not optional admission: {result:?}"
    );
    let after: Vec<_> = f
        .chain
        .frozen
        .rejected_candidates
        .iter()
        .map(|(key, record)| (*key, record.metadata, record.reason, record.computed_hash))
        .collect();
    assert_eq!(after, before);
    assert_eq!(
        f.driver.store.retained_owner_bytes(RetainedOwner::Registry),
        registry_bytes
    );
    assert_eq!(
        f.driver
            .store
            .retained_owner_bytes(RetainedOwner::StatusBank),
        status_bytes
    );
    assert_retained_checkpoint_unchanged(&f.driver, &checkpoint);
    assert_eq!(f.driver.status_checkpoint_sections(&base).unwrap(), status);
    assert_eq!(f.driver.current_bank_id(), base.id);
    assert!(f.driver.bank_hash_at(2).is_none());
    assert_eq!(f.driver.store.unsealed_slots(), 0);
    assert_eq!(
        f.driver
            .store
            .get(&f.payer.pubkey())
            .unwrap()
            .unwrap()
            .account,
        payer_before
    );
    assert_eq!(
        f.driver.store.get(&receiver).unwrap().map(|a| a.account),
        receiver_before
    );
    assert!(f.chain.frozen.banks.is_empty());
    assert!(f.forks.frozen_hashes_at(2).is_empty());
    assert_eq!(f.chain.frozen.evidence.stats().computed, 0);
    assert_eq!(f.chain.frozen.evidence.stats().overcost, 0);
    assert_eq!(f.tower.selected_total, 0);
    assert_eq!(f.shadow.best(), (base.id.slot, base.hash));
    assert!(f.chain.frozen.duplicate_repairs.is_empty());
    assert!(f.window.duplicate_repair(2).is_none());
    for (level, before) in [
        bm_bridge::Commitment::Processed,
        bm_bridge::Commitment::Confirmed,
        bm_bridge::Commitment::Finalized,
    ]
    .into_iter()
    .zip(published)
    {
        assert!(Arc::ptr_eq(
            &f.bridge.pin_bank(level).unwrap().bank,
            &before
        ));
    }
    drop(base);
    f.finish();
}

#[test]
fn duplicate_repair_rejection_capacity_is_mandatory_idempotent_and_root_released() {
    let f = AdversarialReplay::new();
    let mut frozen = crate::frozen_banks::FrozenBanks::default();
    let before = f.driver.store.retained_bytes();
    let metadata = retained_metadata(2, 1, f.driver.current_bank_id().block_id);
    for slot in 2..2 + crate::observer::MAX_OBSERVER_BANKS as u64 {
        frozen
            .reject_candidate(
                bm_shred::CompletedSlotVersion { slot, ..metadata },
                crate::observer::DeadClass::ExecutionFailed,
                None,
                &f.driver.store,
            )
            .unwrap();
    }
    assert_eq!(f.driver.store.retained_bytes() - before, 8192 * 1024);
    frozen
        .reject_candidate(
            metadata,
            crate::observer::DeadClass::ExecutionFailed,
            None,
            &f.driver.store,
        )
        .unwrap();
    assert_eq!(f.driver.store.retained_bytes() - before, 8192 * 1024);
    assert!(
        frozen
            .reject_candidate(
                bm_shred::CompletedSlotVersion {
                    slot: 10_000,
                    ..metadata
                },
                crate::observer::DeadClass::ExecutionFailed,
                None,
                &f.driver.store,
            )
            .is_err()
    );
    assert_eq!(frozen.rejected_candidates.len(), 8192);
    frozen.retire((10_000, Hash::new_unique())).unwrap();
    assert!(frozen.rejected_candidates.is_empty());
    assert_eq!(f.driver.store.retained_bytes(), before);
    drop(frozen);
    f.finish();
}
