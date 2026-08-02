use std::{collections::BTreeMap, sync::Arc};

use crate::epoch::{EpochPublicationController, load_epoch_artifacts};
use bm_epoch::{GeneratedEpochData, artifacts::decode_artifact_refs};
use bm_replay::ports::{ReplayCheckpoint, ReplayState, ReplayStateUpdate};
use bm_store::{AccountsStore, PublicationConfig};
use solana_account::AccountSharedData;
use solana_clock::Clock;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::Pubkey;
use solana_vote_interface::state::{VoteInit, VoteStateV3, VoteStateVersions};

fn generated_epoch(epoch: u64, schedule: &EpochSchedule) -> GeneratedEpochData {
    let vote_pubkey = Pubkey::new_unique();
    let vote_state = VoteStateV3::new(
        &VoteInit {
            node_pubkey: Pubkey::new_unique(),
            authorized_voter: Pubkey::new_unique(),
            authorized_withdrawer: Pubkey::new_unique(),
            commission: 0,
        },
        &Clock::default(),
    );
    let versioned = VoteStateVersions::new_v3(vote_state);
    let mut data = vec![0; VoteStateV3::size_of()];
    VoteStateV3::serialize(&versioned, &mut data).unwrap();
    let mut account = AccountSharedData::new(1, data.len(), &solana_vote_interface::program::id());
    account.set_data_from_slice(&data);
    let artifact = bm_epoch::artifacts::EpochArtifact::new(epoch, vec![(vote_pubkey, 42, account)]);
    let execution =
        bm_epoch::leaders::execution_data(epoch, schedule, &artifact.vote_stakes).unwrap();
    GeneratedEpochData {
        artifact,
        execution,
    }
}

#[test]
fn pristine_store_restores_no_generated_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(&dir.path().join("db")).unwrap();

    assert!(
        load_epoch_artifacts(&store, dir.path(), 0)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn new_publication_controller_has_an_empty_checkpoint_reference_set() {
    let dir = tempfile::tempdir().unwrap();
    let schedule = EpochSchedule::custom(32, 32, false);
    let publication = EpochPublicationController::new(
        dir.path(),
        &BTreeMap::new(),
        bm_epoch::EpochStakeCatalog::new(schedule.clone()),
        bm_shred::SharedSlotPubkeys::default(),
        schedule,
    )
    .unwrap();

    let refs = decode_artifact_refs(&publication.checkpoint_blob().unwrap()).unwrap();
    assert_eq!(refs.iter().count(), 0);
}

#[test]
fn forward_checkpoint_without_epoch_artifact_refs_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
    let (publisher, service) = store
        .publication(PublicationConfig {
            checkpoint_interval_slots: 1,
            max_candidate_bytes: 1 << 20,
            max_dirty_suffix_bytes: 1 << 20,
        })
        .unwrap();
    ReplayState::apply_block(
        store.as_ref(),
        &ReplayStateUpdate::new(0, 1, Vec::new()).unwrap(),
    )
    .unwrap();
    publisher
        .observe_checkpoint(
            1,
            ReplayCheckpoint {
                lt_hash: Vec::new(),
                bank_hashes: Vec::new(),
                recent_blockhashes: Vec::new(),
                running_state: Vec::new(),
                sections: Default::default(),
            },
        )
        .unwrap();
    publisher.close();
    service.run().unwrap();

    let error = load_epoch_artifacts(store.as_ref(), dir.path(), 0).unwrap_err();
    assert!(
        error.contains(bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION),
        "{error}"
    );
}

#[test]
fn publication_failures_do_not_add_checkpoint_references() {
    for boundary in ["artifact", "catalog", "shred leaders"] {
        let dir = tempfile::tempdir().unwrap();
        let schedule = EpochSchedule::custom(32, 32, false);
        let generated = generated_epoch(20, &schedule);
        let catalog = bm_epoch::EpochStakeCatalog::new(schedule.clone());
        let leaders = bm_shred::SharedSlotPubkeys::default();

        match boundary {
            "artifact" => {
                std::fs::create_dir_all(dir.path().join("db/meta")).unwrap();
                std::fs::write(
                    dir.path().join("db/meta/epoch-artifacts"),
                    b"not a directory",
                )
                .unwrap();
            }
            "catalog" => {
                let mut records = generated.execution.stakes.records().to_vec();
                records[0].stake += 1;
                catalog
                    .publish(bm_epoch::EpochStakeContext::new(20, records).unwrap())
                    .unwrap();
            }
            "shred leaders" => {
                let (&slot, &installed) = generated.execution.shred_leaders.iter().next().unwrap();
                let incoming = Pubkey::new_unique();
                assert_ne!(installed, incoming);
                leaders
                    .install([(slot, incoming)].into_iter().collect(), None)
                    .unwrap();
            }
            _ => unreachable!(),
        }

        let mut publication = EpochPublicationController::new(
            dir.path(),
            &BTreeMap::new(),
            catalog,
            leaders,
            schedule,
        )
        .unwrap();

        assert!(publication.publish_generated(generated).is_err());
        let refs = decode_artifact_refs(&publication.checkpoint_blob().unwrap()).unwrap();
        assert_eq!(
            refs.iter().count(),
            0,
            "{boundary} failure must not publish a checkpoint reference"
        );
    }
}
