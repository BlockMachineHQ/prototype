//! Gossip vote listener — bm's port of agave `ClusterInfoVoteListener`'s
//! verified-gossip-vote path (`core/src/cluster_info_vote_listener.rs`).
//!
//! Every 100 ms (`GOSSIP_SLEEP_MILLIS`, the cadence agave's `recv_loop` polls
//! `get_votes` at, `cluster_info_vote_listener.rs:492-513`) it drains new vote
//! transactions from the in-process CRDS table, verifies them exactly as agave
//! does — full tx sigverify (`verify_votes`, `:515-528`), then
//! parse + the-voted-epoch's-authorized-voter-must-be-a-signer
//! (`filter_verified_votes`, `:530-559`) — and feeds the verified
//! `(voter, last_voted_slot)` pairs into the shared fork choice.
//!
//! ## Why this exists
//!
//! Without it, fork choice's 52% commit gate is fed ONLY by `harvest_votes`
//! peeking vote txs out of completed descendant *blocks* — so confirming the
//! frontier's child waits on those vote-blocks arriving over turbine/repair.
//! Gossip votes arrive ahead of the blocks that embed them; counting them
//! matches agave, whose 52% duplicate/optimistic-confirmation tally counts
//! verified gossip votes alongside replayed ones (`process_votes` chains both,
//! `cluster_info_vote_listener.rs:855-859`).
//!
//! ## Deviation from agave (documented, deliberate)
//!
//! Agave feeds gossip votes to the confirmation *tally* but NOT to
//! `HeaviestSubtreeForkChoice` subtree weights — those take replayed votes only
//! (`latest_validator_votes_for_frozen_banks.rs:41-47`). bm's `ForkChoice`
//! conflates both roles (subtree weight IS the gate input), so verified gossip
//! votes here also steer repair prioritization. For a non-voting observer that
//! is benign — repair simply chases the cluster's live preference sooner.
//! Gossip votes are NEVER fed to the replay oracle: bank-hash reconciliation
//! stays restricted to sig-verified, successfully *executed* replay votes.
//!
//! ## The window gate (catch-up safety)
//!
//! A verified vote is applied only when its slot has a frozen stake context and
//! lies inside `(root, root + HARVEST_WINDOW]`; anything else is DROPPED with a
//! counter, not buffered. `add_vote` is
//! latest-vote-only, so feeding live-tip votes while the frontier is far behind
//! (catch-up) would pin every voter's `latest_vote` above the frontier and turn
//! the nearby block-harvested votes — the ones that actually confirm the next
//! child — into no-ops, wedging the gate (see `bm_shred::fork_choice`,
//! `HARVEST_WINDOW`). Nothing is lost by dropping: each voter re-votes every
//! slot (~400 ms), so fresh votes flow the moment the gap closes; during
//! catch-up the block harvest drives confirmation as before. (Agave instead
//! buffers unfrozen-bank votes in `UnfrozenGossipVerifiedVoteHashes`; bm's
//! "frozen" analog — a linked completed block — is already tolerated by
//! `add_vote`'s vote-before-block parking, so only the far-ahead case needs
//! handling, and a drop is strictly simpler than a bounded buffer that would
//! sit unused at tip-hold.)

use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use ::metrics::counter;
use bm_bridge::Bridge;
use bm_replay::commitment::CommitmentTracker;
use bm_replay::shadow::GossipVoteBatch;
use bm_shred::fork_choice::HARVEST_WINDOW;
use bm_shred::{EpochStakeCatalog, ForkChoice};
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
    VOTELISTENER_APPLIED, VOTELISTENER_DRAINED, VOTELISTENER_HEARTBEAT, VOTELISTENER_OUT_OF_WINDOW,
    VOTELISTENER_PARSE_FAILED, VOTELISTENER_SIGVERIFY_FAILED, VOTELISTENER_UNAUTHORIZED,
    VOTELISTENER_UNSUPPORTED_EPOCH,
};

/// agave `GOSSIP_SLEEP_MILLIS` (`gossip/src/cluster_info.rs:99`).
const POLL_INTERVAL: Duration = Duration::from_millis(100);

#[allow(clippy::too_many_arguments)]
pub fn spawn(
    cluster_info: Arc<ClusterInfo>,
    epoch_stake_catalog: EpochStakeCatalog,
    fork_choice: Arc<Mutex<ForkChoice>>,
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
                fork_choice,
                commitment,
                bridge,
                shadow_votes,
                stop,
            )
        })
        .expect("spawn gossip vote listener")
}

#[allow(clippy::too_many_arguments)]
fn run(
    cluster_info: Arc<ClusterInfo>,
    epoch_stake_catalog: EpochStakeCatalog,
    fork_choice: Arc<Mutex<ForkChoice>>,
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
        harvest_window = HARVEST_WINDOW,
        "gossip vote listener started (verified votes → fork choice)",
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
            // Verify + parse OUTSIDE the fork-choice lock (sigverify is the
            // expensive part — the same parse-first-lock-last rule
            // harvest_votes follows so the repair thread's 10 Hz tick is never
            // held behind crypto work). The verified triple carries the
            // attested bank hash for the cluster-confirmation tracker (the
            // observer-bank design's parsing change: gossip vote verification
            // retains slot, hash — not slot alone).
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
            apply_votes(&fork_choice, &commitment, &bridge, &verified, &mut stats);
            // The FULL verified stream also feeds the shadow selector's
            // switch-proof input (the design's gossip rule: latest-votes
            // evidence only, never subtree weights — the window gate above
            // stays a latch-input concern). The parking structure on the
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

/// Why a drained vote tx was not fed to fork choice.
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
/// (`filter_verified_votes`, `cluster_info_vote_listener.rs:530-559`).
/// Returns the `(vote_account, last_voted_slot, attested_bank_hash)` triple —
/// the same shape the replayed-vote path extracts — so one verified source
/// feeds both subtree weights (slot) and the exact-hash confirmation tally
/// (slot + hash).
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
    // The Tower root the vote carries (TowerSync/VoteStateUpdate `root`;
    // pre-Tower `Vote` instructions have none) feeds the finalized
    // commitment's root aggregation.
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

/// Feed verified votes through the window gate under ONE fork-choice lock per
/// tick. Unstaked voters are ignored inside `add_vote` (they cannot move the
/// heaviest subtree), matching the block-harvest path. Slots whose 52% latch
/// fires are published as `ConfirmedGate` bridge events AFTER the lock is
/// released — this thread and the feed's harvest path are the two gate
/// observers, which is why the view's confirmed tip advances monotonically.
///
/// In-window votes also feed the cluster-confirmation tracker (exact-hash
/// two-thirds supermajority, agave `confirmed`) under its own lock; a
/// crossing on a slot bm already committed publishes a Confirmed event
/// immediately.
fn apply_votes(
    fork_choice: &Mutex<ForkChoice>,
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    verified: &[(Pubkey, Slot, Hash, Option<Slot>)],
    stats: &mut TickStats,
) {
    if verified.is_empty() {
        return;
    }
    let mut newly_confirmed = Vec::new();
    {
        let mut fc = fork_choice.lock().unwrap();
        let root = fc.root();
        let hi = root.saturating_add(HARVEST_WINDOW);
        for &(voter, slot, _hash, _root) in verified {
            if slot > root && slot <= hi {
                newly_confirmed.extend(fc.add_vote(voter, slot));
                stats.applied += 1;
            } else {
                stats.out_of_window += 1;
            }
        }
    }
    bm_replay::publish_confirmed(bridge, &newly_confirmed);
    let mut cluster_visible = Vec::new();
    let mut newly_finalized = None;
    {
        let mut tracker = commitment.lock().unwrap();
        for &(voter, slot, hash, root) in verified {
            if let Some(visible) = tracker.observe_vote(voter, slot, hash) {
                cluster_visible.push(visible);
            }
            if let Some(finalized) = tracker.observe_root(voter, root, slot) {
                newly_finalized = Some(finalized);
            }
        }
    }
    bm_replay::publish_cluster_confirmed(bridge, &cluster_visible, commitment);
    if let Some(slot) = newly_finalized {
        bm_replay::publish_cluster_finalized(bridge, slot, commitment);
    }
}

#[derive(Default)]
struct TickStats {
    drained: u64,
    sigverify_failed: u64,
    parse_failed: u64,
    unauthorized: u64,
    unsupported_epoch: u64,
    applied: u64,
    out_of_window: u64,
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
        counter!(VOTELISTENER_APPLIED).increment(self.applied);
        counter!(VOTELISTENER_OUT_OF_WINDOW).increment(self.out_of_window);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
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
                Arc::new(Mutex::new(ForkChoice::new_with_catalog(slot - 1, catalog))),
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
            assert_eq!(commitment.lock().unwrap().supermajority_root(), slot - 31);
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
    fn window_gate_applies_near_votes_and_drops_far_ones() {
        // 10 voters × 10 stake, threshold 52: 6 in-window votes confirm the
        // child. The cluster-confirmation tracker (frontier = root = 100,
        // supermajority cutoff 66) additionally needs 7 distinct voters on the
        // same (slot, hash) to publish a `Confirmed` event.
        let voters: Vec<Pubkey> = (0..10u8).map(|b| Pubkey::new_from_array([b; 32])).collect();
        let stakes: HashMap<Pubkey, u64> = voters.iter().map(|pk| (*pk, 10)).collect();
        let root = 100;
        let fc = Mutex::new(ForkChoice::new(root, stakes.clone(), 100));
        fc.lock().unwrap().insert(101, 100);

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

        let mut stats = TickStats::default();
        // 7 voters inside the window attesting (101, H101), 2 far above it
        // (live-tip votes during catch-up), 1 at/below root (stale).
        let hash_101 = Hash::new_from_array([101; 32]);
        let mut votes: Vec<(Pubkey, Slot, Hash, Option<Slot>)> = voters[..7]
            .iter()
            .map(|pk| (*pk, 101, hash_101, Some(99)))
            .collect();
        votes.push((voters[7], root + HARVEST_WINDOW + 1, hash_101, Some(99)));
        votes.push((voters[8], root + 10_000, hash_101, Some(99)));
        votes.push((voters[9], root, hash_101, Some(99)));
        let bridge = Bridge::new();
        // Model the startup seed (main.rs): the snapshot root is confirmed.
        bridge.view.advance_cluster_confirmed_slot(root);
        let sub = bridge.hub.subscribe_default();
        apply_votes(&fc, &commitment, &bridge, &votes, &mut stats);

        assert_eq!(stats.applied, 7);
        assert_eq!(stats.out_of_window, 3);
        let fc = fc.lock().unwrap();
        assert_eq!(fc.subtree_stake(101), 70);
        assert!(fc.is_confirmed(101));
        // The far votes were dropped, not parked: no latest-vote poisoning —
        // voters 7/8 can still confirm near-frontier slots via block harvest.
        assert_eq!(fc.subtree_stake(root + 10_000), 0);
        drop(fc);

        // The 6th in-window vote crossed the 52% latch: the gate published the
        // ConfirmedGate event and advanced the view's confirmed tip.
        assert_eq!(bridge.view.confirmed_slot(), 101);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(101, SlotPhase::ConfirmedGate))
        );
        // The 7th voter crossed the exact-hash >2/3 tally; slot 101 is not
        // committed (tracker frontier = 100) so the crossing PENDS — no
        // `Confirmed` event yet.
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
        assert_eq!(bridge.view.cluster_confirmed_slot(), 100);
        // Committing 101 flushes the pending crossing: one `Confirmed` event,
        // view advanced.
        let visible = commitment.lock().unwrap().note_committed(101);
        bm_replay::publish_cluster_confirmed(&bridge, &visible, &commitment);
        assert_eq!(bridge.view.cluster_confirmed_slot(), 101);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(101, SlotPhase::Confirmed))
        );
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
    }
}
