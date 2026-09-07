//! Gossip vote listener - bm's port of agave `ClusterInfoVoteListener`'s
//! verified-gossip-vote path (`core/src/cluster_info_vote_listener.rs`).
//!
//! Every 100 ms (`GOSSIP_SLEEP_MILLIS`) it drains new CRDS vote transactions,
//! performs full tx sigverify, then parses and checks that the voted epoch's
//! authorized voter signed (`verify_votes` / `filter_verified_votes` in the
//! pinned source). Verified `(voter, slot, bank hash)` evidence reaches the
//! exact-hash commitment tracker and the feed's switch-proof input.
//!
//! Gossip NEVER supplies HSF subtree stake: Agave's
//! `LatestValidatorVotesForFrozenBanks` dirties those weights for replay votes
//! only. It also never supplies the replay oracle, whose source remains
//! sig-verified, successfully executed replay votes. The parsed gossip root is
//! diagnostic only, not selected-bank landed vote-account finalization evidence.

use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use ::metrics::counter;
use bm_bridge::Bridge;
use bm_replay::commitment::CommitmentTracker;
use bm_replay::shadow::GossipVoteBatch;
use bm_shred::EpochStakeCatalog;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use solana_clock::Slot;
use solana_gossip::cluster_info::ClusterInfo;
use solana_gossip::crds::Cursor;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_sanitize::Sanitize;
use solana_transaction::Transaction;
use solana_vote::vote_parser;

use crate::metrics::{
    VOTELISTENER_DRAINED, VOTELISTENER_HEARTBEAT, VOTELISTENER_PARSE_FAILED,
    VOTELISTENER_SIGVERIFY_FAILED, VOTELISTENER_UNAUTHORIZED, VOTELISTENER_UNSUPPORTED_EPOCH,
};

/// agave `GOSSIP_SLEEP_MILLIS` (`gossip/src/cluster_info.rs:99`).
const POLL_INTERVAL: Duration = Duration::from_millis(100);

pub fn spawn(
    cluster_info: Arc<ClusterInfo>,
    epoch_stake_catalog: EpochStakeCatalog,
    commitment: Arc<Mutex<CommitmentTracker>>,
    bridge: Arc<Bridge>,
    shadow_votes: Sender<GossipVoteBatch>,
    stop: Receiver<()>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmVoteListener".into())
        .spawn(move || {
            run(
                cluster_info,
                epoch_stake_catalog,
                commitment,
                bridge,
                shadow_votes,
                stop,
            )
        })
        .expect("spawn gossip vote listener")
}

fn run(
    cluster_info: Arc<ClusterInfo>,
    epoch_stake_catalog: EpochStakeCatalog,
    commitment: Arc<Mutex<CommitmentTracker>>,
    bridge: Arc<Bridge>,
    shadow_votes: Sender<GossipVoteBatch>,
    stop: Receiver<()>,
) {
    let mut cursor = Cursor::default();
    let contexts = epoch_stake_catalog.snapshot();
    let supported_epochs: Vec<_> = contexts.keys().copied().collect();
    let authorized_voters: usize = contexts
        .values()
        .map(|context| context.authorized_voters().len())
        .sum();
    tracing::info!(
        poll_ms = POLL_INTERVAL.as_millis() as u64,
        ?supported_epochs,
        authorized_voters,
        "gossip vote listener started (exact-hash confirmation and switch evidence)",
    );

    // Main owns the stop sender until feed join, including its root drain.
    // Dropping that owner also stops us on setup failure or unwinding.
    while matches!(stop.try_recv(), Err(TryRecvError::Empty)) {
        counter!(VOTELISTENER_HEARTBEAT).increment(1);
        let votes = cluster_info.get_votes(&mut cursor);
        if !votes.is_empty() {
            let mut stats = TickStats {
                drained: votes.len() as u64,
                ..TickStats::default()
            };
            // Keep crypto outside the commitment lock and retain exact hashes.
            let verified: Vec<(Pubkey, Slot, Hash, Option<Slot>)> = votes
                .iter()
                .filter_map(|tx| match verify_vote(tx, &epoch_stake_catalog) {
                    Ok(vote) => Some(vote),
                    Err(reject) => {
                        stats.count_reject(reject);
                        None
                    }
                })
                .collect();
            apply_votes(&commitment, &bridge, &verified);
            // The FULL verified stream also feeds the shadow selector's
            // switch-proof input (the design's gossip rule: latest-votes
            // evidence only, never subtree weights). The parking structure on the
            // feed side decides what becomes frozen-bank evidence; a
            // closed channel only means the feed stopped first.
            let batch: GossipVoteBatch = verified
                .iter()
                .map(|&(voter, slot, hash, _root)| (voter, slot, hash))
                .collect();
            let _ = shadow_votes.send(batch);
            stats.flush();
        }
        if !matches!(
            stop.recv_timeout(POLL_INTERVAL),
            Err(RecvTimeoutError::Timeout)
        ) {
            break;
        }
    }
}

/// Why a drained vote transaction was rejected before evidence intake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VoteReject {
    /// A transaction signature failed ed25519 verification.
    SigverifyFailed,
    /// Not parseable as a vote transaction, or the vote names no slot.
    ParseFailed,
    /// The vote names a slot whose frozen epoch stake context is unavailable.
    UnsupportedEpoch,
    /// The voted epoch's authorized voter for the vote account did not sign.
    Unauthorized,
}

/// agave-order verification of one gossip vote tx: full sigverify
/// (`verify_votes`), then parse + authorized-voter-is-signer
/// (`filter_verified_votes` in the pinned source).
/// Returns the vote account, last voted slot, exact attested bank hash and
/// diagnostic root. Only the first three feed confirmation/switch evidence.
fn verify_vote(
    tx: &Transaction,
    epoch_stake_catalog: &EpochStakeCatalog,
) -> Result<(Pubkey, Slot, Hash, Option<Slot>), VoteReject> {
    // Agave `perf::sigverify::ed25519_verify` first builds a sanitized tx view,
    // rejects non-simple votes, then verifies signatures. Reproduce the
    // reachable legacy-Transaction checks here: sanitized shape, 1-2 sigs,
    // exactly one instruction, and that instruction targets the vote program.
    if tx.sanitize().is_err()
        || tx.signatures.is_empty()
        || tx.signatures.len() > 2
        || tx.signatures.len() != usize::from(tx.message.header.num_required_signatures)
        || tx.message.instructions.len() != 1
        || tx.message.instructions.first().and_then(|ix| {
            tx.message
                .account_keys
                .get(usize::from(ix.program_id_index))
        }) != Some(&solana_sdk_ids::vote::id())
    {
        return Err(VoteReject::ParseFailed);
    }
    if tx.verify().is_err() {
        return Err(VoteReject::SigverifyFailed);
    }
    let (vote_pubkey, vote, _switch_proof, _signature) =
        vote_parser::parse_vote_transaction(tx).ok_or(VoteReject::ParseFailed)?;
    let (slot, hash) = vote.last_voted_slot_hash().ok_or(VoteReject::ParseFailed)?;
    // Preserve the parsed root for diagnostics/tests. It is NOT the root in a
    // selected bank's landed vote account and never authorizes finalization.
    let root = match &vote {
        solana_vote::vote_transaction::VoteTransaction::TowerSync(tower_sync) => tower_sync.root,
        solana_vote::vote_transaction::VoteTransaction::VoteStateUpdate(update)
        | solana_vote::vote_transaction::VoteTransaction::CompactVoteStateUpdate(update) => {
            update.root
        }
        solana_vote::vote_transaction::VoteTransaction::Vote(_) => None,
    };
    let context = epoch_stake_catalog
        .for_slot(slot)
        .ok_or(VoteReject::UnsupportedEpoch)?;
    let authorized = context
        .authorized_voters()
        .get(&vote_pubkey)
        .ok_or(VoteReject::Unauthorized)?;
    let mut keys = tx.message.account_keys.iter().enumerate();
    if !keys.any(|(i, key)| tx.message.is_signer(i) && key == authorized) {
        return Err(VoteReject::Unauthorized);
    }
    Ok((vote_pubkey, slot, hash, root))
}

/// Feed every verified exact hash to the commitment tracker. Its own root,
/// frozen-bank and capacity rules govern admission; no replay-distance gate
/// filters live-tip confirmation evidence during catch-up.
fn apply_votes(
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    verified: &[(Pubkey, Slot, Hash, Option<Slot>)],
) {
    if verified.is_empty() {
        return;
    }
    let mut cluster_visible = Vec::new();
    {
        let mut tracker = commitment.lock().unwrap();
        for &(voter, slot, hash, _gossip_root) in verified {
            if let Some(visible) = tracker.observe_vote(voter, slot, hash) {
                cluster_visible.push(visible);
            }
        }
    }
    bm_replay::publish_cluster_confirmed(bridge, &cluster_visible, commitment);
}

#[derive(Default)]
struct TickStats {
    drained: u64,
    sigverify_failed: u64,
    parse_failed: u64,
    unauthorized: u64,
    unsupported_epoch: u64,
}

impl TickStats {
    fn count_reject(&mut self, reject: VoteReject) {
        match reject {
            VoteReject::SigverifyFailed => self.sigverify_failed += 1,
            VoteReject::ParseFailed => self.parse_failed += 1,
            VoteReject::UnsupportedEpoch => self.unsupported_epoch += 1,
            VoteReject::Unauthorized => self.unauthorized += 1,
        }
    }

    fn flush(&self) {
        counter!(VOTELISTENER_DRAINED).increment(self.drained);
        counter!(VOTELISTENER_SIGVERIFY_FAILED).increment(self.sigverify_failed);
        counter!(VOTELISTENER_PARSE_FAILED).increment(self.parse_failed);
        counter!(VOTELISTENER_UNAUTHORIZED).increment(self.unauthorized);
        counter!(VOTELISTENER_UNSUPPORTED_EPOCH).increment(self.unsupported_epoch);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    use bm_bridge::{BridgeEvent, SlotEvent, SlotPhase};
    use bm_shred::{EpochStakeContext, EpochStakeRecord};
    use solana_clock::Epoch;
    use solana_epoch_schedule::EpochSchedule;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_vote::vote_transaction::new_tower_sync_transaction;
    use solana_vote_program::vote_state::TowerSync;

    /// A signed TowerSync vote tx naming `(slot, bank_hash)`, with the node as
    /// fee payer and `authorized_voter` signing — the shape mainnet gossip
    /// votes carry.
    fn vote_tx(
        node: &Keypair,
        vote_account: &Keypair,
        authorized_voter: &Keypair,
        slot: Slot,
        bank_hash: Hash,
    ) -> Transaction {
        new_tower_sync_transaction(
            TowerSync::new_from_slot(slot, bank_hash),
            Hash::new_unique(), // recent blockhash
            node,
            vote_account,
            authorized_voter,
            None, // no switch proof
        )
    }

    fn attested(bank_hash: Hash) -> Hash {
        bank_hash
    }

    /// The default attested bank hash for `slot` in these tests.
    fn slot_hash(slot: Slot) -> Hash {
        Hash::new_from_array([slot as u8; 32])
    }

    fn test_epoch_schedule() -> EpochSchedule {
        EpochSchedule::custom(64, 64, false)
    }

    fn epoch_context(
        epoch: Epoch,
        vote_account: &Keypair,
        authorized_voter: &Keypair,
    ) -> EpochStakeContext {
        EpochStakeContext::new(
            epoch,
            vec![EpochStakeRecord {
                vote_pubkey: vote_account.pubkey(),
                stake: 1,
                authorized_voter: authorized_voter.pubkey(),
            }],
        )
        .unwrap()
    }

    fn catalog_with_context(
        epoch_schedule: &EpochSchedule,
        epoch: Epoch,
        vote_account: &Keypair,
        authorized_voter: &Keypair,
    ) -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(epoch_schedule.clone());
        catalog
            .publish(epoch_context(epoch, vote_account, authorized_voter))
            .unwrap();
        catalog
    }

    #[test]
    fn shutdown_before_root_drain_keeps_listener_alive() {
        for owner_panics in [false, true] {
            let epoch_schedule = test_epoch_schedule();
            let (node, vote_account, voter) =
                (Arc::new(Keypair::new()), Keypair::new(), Keypair::new());
            let epoch = 3;
            let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
            let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &voter);
            let cluster_info = Arc::new(ClusterInfo::new(
                solana_gossip::contact_info::ContactInfo::new(node.pubkey(), 0, 0),
                node.clone(),
                solana_net_utils::SocketAddrSpace::Unspecified,
            ));
            cluster_info.push_vote_at_index(
                vote_tx(&node, &vote_account, &voter, slot, slot_hash(slot)),
                0,
                &node,
            );
            let commitment = Arc::new(Mutex::new(CommitmentTracker::new(
                slot - 40,
                catalog.clone(),
            )));
            let (tx, rx) = crossbeam_channel::unbounded();
            // Force the adverse ordering: global shutdown is visible before the
            // listener's first poll, while the feed has not entered its drain.
            let exit = Arc::new(AtomicBool::new(true));
            let (lifetime, stop) = crossbeam_channel::bounded(0);
            let listener = spawn(
                cluster_info,
                catalog.clone(),
                commitment.clone(),
                Bridge::new(),
                tx,
                stop,
            );
            let batch = rx.recv_timeout(Duration::from_secs(2));
            assert!(exit.load(Ordering::Relaxed));
            assert!(
                !listener.is_finished(),
                "global shutdown cannot retire the listener"
            );
            // Normal completion drops this owner after feed join (clean, fatal,
            // or panic). A setup error or main unwind must also retire the listener.
            let result = std::panic::catch_unwind(move || {
                let _lifetime = lifetime;
                assert!(!owner_panics, "injected listener owner unwind");
            });
            assert_eq!(result.is_err(), owner_panics);
            listener.join().unwrap();
            assert_eq!(
                batch.unwrap(),
                vec![(vote_account.pubkey(), slot, slot_hash(slot))]
            );
            let tracker = commitment.lock().unwrap();
            assert_eq!(
                tracker.supermajority_root(),
                slot - 40,
                "gossip's parsed root must not authorize bank-state finalization"
            );
            assert_eq!(tracker.root_source_bank(), None);
        }
    }

    #[test]
    fn verified_vote_passes() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        let tx = vote_tx(&node, &vote_account, &voter, slot, slot_hash(slot));
        let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &voter);
        assert_eq!(
            verify_vote(&tx, &catalog),
            Ok((
                vote_account.pubkey(),
                slot,
                attested(slot_hash(slot)),
                Some(slot - 31)
            ))
        );
    }

    #[test]
    fn corrupt_signature_is_rejected() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        let mut tx = vote_tx(&node, &vote_account, &voter, slot, slot_hash(slot));
        // Flip a byte in the first signature: ed25519 verification must fail.
        let mut bytes: [u8; 64] = tx.signatures[0].as_ref().try_into().unwrap();
        bytes[0] ^= 0x01;
        tx.signatures[0] = solana_signature::Signature::from(bytes);
        let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &voter);
        assert_eq!(verify_vote(&tx, &catalog), Err(VoteReject::SigverifyFailed));
    }

    #[test]
    fn wrong_authorized_voter_is_rejected() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        let tx = vote_tx(&node, &vote_account, &voter, slot, slot_hash(slot));
        // The epoch map names a DIFFERENT authorized voter: the signer check fails.
        let other = Keypair::new();
        let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &other);
        assert_eq!(verify_vote(&tx, &catalog), Err(VoteReject::Unauthorized));
    }

    #[test]
    fn n_plus_one_vote_uses_n_plus_one_authorized_voter() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, epoch_n_voter, epoch_n_plus_one_voter) = (
            Keypair::new(),
            Keypair::new(),
            Keypair::new(),
            Keypair::new(),
        );
        let epoch_n = 3;
        let epoch_n_plus_one = epoch_n + 1;
        let next_slot = epoch_schedule.get_first_slot_in_epoch(epoch_n_plus_one) + 1;
        let catalog = EpochStakeCatalog::new(epoch_schedule);
        catalog
            .publish(epoch_context(epoch_n, &vote_account, &epoch_n_voter))
            .unwrap();
        catalog
            .publish(epoch_context(
                epoch_n_plus_one,
                &vote_account,
                &epoch_n_plus_one_voter,
            ))
            .unwrap();

        let next_tx = vote_tx(
            &node,
            &vote_account,
            &epoch_n_plus_one_voter,
            next_slot,
            slot_hash(next_slot),
        );
        assert_eq!(
            verify_vote(&next_tx, &catalog),
            Ok((
                vote_account.pubkey(),
                next_slot,
                attested(slot_hash(next_slot)),
                Some(next_slot - 31)
            ))
        );

        let stale_tx = vote_tx(
            &node,
            &vote_account,
            &epoch_n_voter,
            next_slot,
            slot_hash(next_slot),
        );
        assert_eq!(
            verify_vote(&stale_tx, &catalog),
            Err(VoteReject::Unauthorized)
        );
    }

    #[test]
    fn unknown_epoch_is_rejected() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let known_epoch = 3;
        let far_slot = epoch_schedule.get_first_slot_in_epoch(known_epoch + 2);
        let tx = vote_tx(&node, &vote_account, &voter, far_slot, slot_hash(far_slot));
        let catalog = catalog_with_context(&epoch_schedule, known_epoch, &vote_account, &voter);
        assert_eq!(
            verify_vote(&tx, &catalog),
            Err(VoteReject::UnsupportedEpoch)
        );
    }

    #[test]
    fn multi_instruction_vote_is_rejected_before_sigverify() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        let mut tx = vote_tx(&node, &vote_account, &voter, slot, slot_hash(slot));
        // A validly signed legacy tx whose first instruction is a vote but which
        // carries a second instruction is NOT an agave simple vote.
        tx.message
            .instructions
            .push(tx.message.instructions[0].clone());
        let blockhash = tx.message.recent_blockhash;
        tx.sign(&[&node, &voter], blockhash);

        let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &voter);
        assert!(tx.verify().is_ok());
        assert_eq!(verify_vote(&tx, &catalog), Err(VoteReject::ParseFailed));
    }

    #[test]
    fn extra_valid_signature_is_rejected_before_sigverify() {
        let epoch_schedule = test_epoch_schedule();
        let (node_and_voter, vote_account) = (Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        // Reusing one key as fee payer + authorized voter gives a valid simple
        // vote requiring exactly one signature.
        let mut tx = vote_tx(
            &node_and_voter,
            &vote_account,
            &node_and_voter,
            slot,
            slot_hash(slot),
        );
        assert_eq!(tx.message.header.num_required_signatures, 1);
        // Transaction::sanitize permits extra signatures and Transaction::verify
        // zips them against account keys. Make the extra signature valid for the
        // vote-account key: both calls pass, but Agave's sanitized view rejects
        // the non-exact signature count before sigverify.
        tx.signatures
            .push(vote_account.sign_message(&tx.message_data()));
        assert!(tx.sanitize().is_ok());
        assert!(tx.verify().is_ok());

        let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &node_and_voter);
        assert_eq!(verify_vote(&tx, &catalog), Err(VoteReject::ParseFailed));
    }

    #[test]
    fn exact_hash_confirmation_survives_far_ahead_gossip() {
        // Seven of ten equally staked voters must attest the same hash for
        // optimistic confirmation. A later far-ahead vote cannot erase it.
        let voters: Vec<Pubkey> = (0..10u8).map(|b| Pubkey::new_from_array([b; 32])).collect();
        let root = 100;

        let catalog =
            bm_shred::EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    voters
                        .iter()
                        .map(|pk| EpochStakeRecord {
                            vote_pubkey: *pk,
                            stake: 10,
                            authorized_voter: *pk,
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        let commitment = Mutex::new(CommitmentTracker::new(root, catalog));

        let hash_101 = Hash::new_from_array([101; 32]);
        let mut votes: Vec<(Pubkey, Slot, Hash, Option<Slot>)> = voters[..6]
            .iter()
            .map(|pk| (*pk, 101, hash_101, Some(99)))
            .collect();
        votes.push((voters[6], 101, Hash::new_unique(), Some(99)));
        let far_slot = root + 1_000;
        let far_hash = Hash::new_unique();
        votes.extend(
            voters[..7]
                .iter()
                .map(|pk| (*pk, far_slot, far_hash, Some(far_slot - 31))),
        );
        let bridge = Bridge::new();
        // Model the startup seed (main.rs): the snapshot root is confirmed.
        bridge.view.advance_cluster_confirmed_slot(root);
        let sub = bridge.hub.subscribe_default();
        apply_votes(&commitment, &bridge, &votes);
        assert_eq!(commitment.lock().unwrap().confirmed_hash(101), None);
        assert_eq!(
            commitment.lock().unwrap().confirmed_hash(far_slot),
            Some(far_hash)
        );
        apply_votes(
            &commitment,
            &bridge,
            &[(voters[6], 101, hash_101, Some(99))],
        );

        // Both exact-hash crossings are retained, but no bank is frozen yet.
        assert_eq!(
            commitment
                .lock()
                .unwrap()
                .confirmed_entries()
                .collect::<Vec<_>>(),
            vec![(101, hash_101), (far_slot, far_hash)]
        );
        assert_eq!(commitment.lock().unwrap().supermajority_root(), root);
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
        assert_eq!(bridge.view.cluster_confirmed_slot(), 100);
        // Freezing 101 flushes the pending crossing: one `Confirmed` event,
        // view advanced.
        let visible = commitment.lock().unwrap().note_frozen(101);
        bm_replay::publish_cluster_confirmed(&bridge, &visible, &commitment);
        assert_eq!(bridge.view.cluster_confirmed_slot(), 101);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(101, SlotPhase::Confirmed))
        );
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());

        // A crossing received after freeze is published immediately by intake.
        let frozen_slot = 102;
        assert!(
            commitment
                .lock()
                .unwrap()
                .note_frozen(frozen_slot)
                .is_empty()
        );
        let frozen_hash = Hash::new_unique();
        let votes: Vec<_> = voters[..7]
            .iter()
            .map(|pk| (*pk, frozen_slot, frozen_hash, Some(99)))
            .collect();
        apply_votes(&commitment, &bridge, &votes);
        assert_eq!(bridge.view.cluster_confirmed_slot(), frozen_slot);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(frozen_slot, SlotPhase::Confirmed))
        );
        apply_votes(&commitment, &bridge, &votes);
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
    }
}
