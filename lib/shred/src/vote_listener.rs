//! Gossip vote listener — bm's port of agave `ClusterInfoVoteListener`'s
//! verified-gossip-vote path (`core/src/cluster_info_vote_listener.rs`).
//!
//! Every 100 ms (`GOSSIP_SLEEP_MILLIS`, the cadence agave's `recv_loop` polls
//! `get_votes` at, `cluster_info_vote_listener.rs:492-513`) it drains new vote
//! transactions from the in-process CRDS table, verifies them exactly as agave
//! does — full tx sigverify (`verify_votes`, `:515-528`), then
//! parse + the-voted-epoch's-authorized-voter-must-be-a-signer
//! (`filter_verified_votes`, `:530-559`) — and forwards normalized
//! `(voter, last_voted_slot)` pairs over a bounded link. They are retained as
//! non-authoritative observations until an exact Tower BlockId mapping exists.
//!
//! ## Why this exists
//!
//! Gossip votes arrive ahead of the blocks that embed them, but their bank hash
//! is not Tower's last-data-shred Merkle root. Applying one to the first complete
//! version could irreversibly latch the wrong duplicate. Selection therefore
//! bounds and measures these observations without weighting a version. Raw
//! descendant-block harvest remains the catch-up input and keeps P0-2 open.
//!
//! ## Deviation from agave (documented, deliberate)
//!
//! Agave can map gossip confirmation through its Bank/blockstore machinery. bm
//! cannot currently make that exact mapping, so forwarding is deliberately
//! non-authoritative. Gossip votes are NEVER fed to the replay oracle: bank-hash
//! reconciliation stays restricted to successfully executed replay votes.
//!
//! ## The window gate (catch-up safety)
//!
//! A verified vote is forwarded only when its slot has a frozen stake context and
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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::selection::{HARVEST_WINDOW, NormalizedVote, RepairView, VerifiedVoteBatch};
use ::metrics::{counter, gauge};
use bm_epoch::EpochStakeCatalog;
use crossbeam_channel::{SendTimeoutError, Sender};
use solana_clock::Slot;
use solana_gossip::cluster_info::ClusterInfo;
use solana_gossip::crds::Cursor;
use solana_pubkey::Pubkey;
use solana_sanitize::Sanitize;
use solana_transaction::Transaction;
use solana_vote::vote_parser;
use thiserror::Error;

use crate::tip::sleep_interruptible;

const VOTELISTENER_DRAINED: &str = "bm_votelistener_drained_total";
const VOTELISTENER_SIGVERIFY_FAILED: &str = "bm_votelistener_sigverify_failed_total";
const VOTELISTENER_PARSE_FAILED: &str = "bm_votelistener_parse_failed_total";
const VOTELISTENER_UNAUTHORIZED: &str = "bm_votelistener_unauthorized_total";
const VOTELISTENER_UNSUPPORTED_EPOCH: &str = "bm_votelistener_unsupported_epoch_total";
const VOTELISTENER_APPLIED: &str = "bm_votelistener_applied_total";
const VOTELISTENER_OUT_OF_WINDOW: &str = "bm_votelistener_out_of_window_total";
const VOTELISTENER_HEARTBEAT: &str = "bm_votelistener_heartbeat_total";
const VOTELISTENER_FORWARD_BLOCKED_NS: &str = "bm_votelistener_forward_blocked_ns_total";
const VOTELISTENER_FORWARD_SATURATED: &str = "bm_votelistener_forward_saturated_total";
const VOTELISTENER_FORWARD_DISCONNECTED: &str = "bm_votelistener_forward_disconnected_total";
const VOTELISTENER_FORWARD_DEPTH: &str = "bm_votelistener_forward_depth";
const VOTELISTENER_FORWARD_CAPACITY: &str = "bm_votelistener_forward_capacity";

/// agave `GOSSIP_SLEEP_MILLIS` (`gossip/src/cluster_info.rs:99`).
const POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoteListenerExit {
    Shutdown,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum VoteListenerError {
    #[error("verified-vote selection receiver disconnected while live")]
    SelectionDisconnected,
}

pub type VoteListenerResult = Result<VoteListenerExit, VoteListenerError>;

pub struct VerifiedVoteListener {
    cluster_info: Arc<ClusterInfo>,
    epoch_stake_catalog: EpochStakeCatalog,
    repair_view: RepairView,
    votes_tx: Sender<VerifiedVoteBatch>,
}

impl VerifiedVoteListener {
    pub fn new(
        cluster_info: Arc<ClusterInfo>,
        epoch_stake_catalog: EpochStakeCatalog,
        repair_view: RepairView,
        votes_tx: Sender<VerifiedVoteBatch>,
    ) -> Self {
        Self {
            cluster_info,
            epoch_stake_catalog,
            repair_view,
            votes_tx,
        }
    }

    pub fn run(self, exit: &AtomicBool) -> VoteListenerResult {
        run(
            self.cluster_info,
            self.epoch_stake_catalog,
            self.repair_view,
            self.votes_tx,
            exit,
        )
    }
}

fn run(
    cluster_info: Arc<ClusterInfo>,
    epoch_stake_catalog: EpochStakeCatalog,
    repair_view: RepairView,
    votes_tx: Sender<VerifiedVoteBatch>,
    exit: &AtomicBool,
) -> VoteListenerResult {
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
        "gossip vote listener started (verified votes -> bounded deferred selection input)",
    );
    gauge!(VOTELISTENER_FORWARD_CAPACITY).set(votes_tx.capacity().unwrap_or(0) as f64);
    gauge!(VOTELISTENER_FORWARD_DEPTH).set(votes_tx.len() as f64);

    while !exit.load(Ordering::Relaxed) {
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
            // held behind crypto work).
            let verified: Vec<(Pubkey, Slot)> = votes
                .iter()
                .filter_map(|tx| match verify_vote(tx, &epoch_stake_catalog) {
                    Ok(vote) => Some(vote),
                    Err(reject) => {
                        stats.count_reject(reject);
                        None
                    }
                })
                .collect();
            let result = forward_votes(&repair_view, &votes_tx, &verified, exit, &mut stats);
            stats.flush();
            result?;
        }
        sleep_interruptible(POLL_INTERVAL, exit);
    }
    Ok(VoteListenerExit::Shutdown)
}

/// Why a drained vote tx was not forwarded to selection.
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
fn verify_vote(
    tx: &Transaction,
    epoch_stake_catalog: &EpochStakeCatalog,
) -> Result<(Pubkey, Slot), VoteReject> {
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
    let slot = vote.last_voted_slot().ok_or(VoteReject::ParseFailed)?;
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
    Ok((vote_pubkey, slot))
}

/// Feed verified votes through the window gate under ONE fork-choice lock per
/// tick. Unstaked voters are ignored inside `add_vote` (they cannot move the
/// heaviest subtree), matching the block-harvest path.
fn forward_votes(
    repair_view: &RepairView,
    votes_tx: &Sender<VerifiedVoteBatch>,
    verified: &[(Pubkey, Slot)],
    exit: &AtomicBool,
    stats: &mut TickStats,
) -> Result<(), VoteListenerError> {
    if verified.is_empty() {
        return Ok(());
    }
    let root = repair_view
        .snapshot()
        .root
        .map(|block| block.slot)
        .unwrap_or(0);
    let hi = root.saturating_add(HARVEST_WINDOW);
    let mut accepted = Vec::new();
    for &(voter, slot) in verified {
        if slot > root && slot <= hi {
            accepted.push(NormalizedVote { voter, slot });
        } else {
            stats.out_of_window += 1;
        }
    }
    for chunk in accepted.chunks(VerifiedVoteBatch::MAX_VOTES) {
        let mut batch = VerifiedVoteBatch::new(chunk.to_vec()).expect("chunk is bounded");
        loop {
            gauge!(VOTELISTENER_FORWARD_DEPTH).set(votes_tx.len() as f64);
            let send_started = Instant::now();
            let result = votes_tx.send_timeout(batch, POLL_INTERVAL);
            stats.blocked_ns = stats.blocked_ns.saturating_add(
                send_started
                    .elapsed()
                    .as_nanos()
                    .try_into()
                    .unwrap_or(u64::MAX),
            );
            match result {
                Ok(()) => {
                    stats.forwarded += chunk.len() as u64;
                    gauge!(VOTELISTENER_FORWARD_DEPTH).set(votes_tx.len() as f64);
                    break;
                }
                Err(SendTimeoutError::Timeout(returned)) if !exit.load(Ordering::Relaxed) => {
                    stats.saturated += 1;
                    batch = returned;
                }
                Err(SendTimeoutError::Timeout(_)) => return Ok(()),
                Err(SendTimeoutError::Disconnected(_)) if exit.load(Ordering::Relaxed) => {
                    return Ok(());
                }
                Err(SendTimeoutError::Disconnected(_)) => {
                    stats.disconnected += 1;
                    return Err(VoteListenerError::SelectionDisconnected);
                }
            }
        }
    }
    Ok(())
}

#[derive(Default)]
struct TickStats {
    drained: u64,
    sigverify_failed: u64,
    parse_failed: u64,
    unauthorized: u64,
    unsupported_epoch: u64,
    forwarded: u64,
    out_of_window: u64,
    saturated: u64,
    disconnected: u64,
    blocked_ns: u64,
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
        counter!(VOTELISTENER_APPLIED).increment(self.forwarded);
        counter!(VOTELISTENER_OUT_OF_WINDOW).increment(self.out_of_window);
        counter!(VOTELISTENER_FORWARD_SATURATED).increment(self.saturated);
        counter!(VOTELISTENER_FORWARD_DISCONNECTED).increment(self.disconnected);
        counter!(VOTELISTENER_FORWARD_BLOCKED_NS).increment(self.blocked_ns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use bm_epoch::{EpochStakeContext, EpochStakeRecord};
    use solana_clock::Epoch;
    use solana_epoch_schedule::EpochSchedule;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_vote::vote_transaction::new_tower_sync_transaction;
    use solana_vote_program::vote_state::TowerSync;

    /// A signed TowerSync vote tx naming `slot`, with the node as fee payer and
    /// `authorized_voter` signing — the shape mainnet gossip votes carry.
    fn vote_tx(
        node: &Keypair,
        vote_account: &Keypair,
        authorized_voter: &Keypair,
        slot: Slot,
    ) -> Transaction {
        new_tower_sync_transaction(
            TowerSync::new_from_slot(slot, Hash::new_unique()),
            Hash::new_unique(), // recent blockhash
            node,
            vote_account,
            authorized_voter,
            None, // no switch proof
        )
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
    fn verified_vote_passes() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        let tx = vote_tx(&node, &vote_account, &voter, slot);
        let catalog = catalog_with_context(&epoch_schedule, epoch, &vote_account, &voter);
        assert_eq!(
            verify_vote(&tx, &catalog),
            Ok((vote_account.pubkey(), slot))
        );
    }

    #[test]
    fn corrupt_signature_is_rejected() {
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let epoch = 3;
        let slot = epoch_schedule.get_first_slot_in_epoch(epoch) + 1;
        let mut tx = vote_tx(&node, &vote_account, &voter, slot);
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
        let tx = vote_tx(&node, &vote_account, &voter, slot);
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

        let next_tx = vote_tx(&node, &vote_account, &epoch_n_plus_one_voter, next_slot);
        assert_eq!(
            verify_vote(&next_tx, &catalog),
            Ok((vote_account.pubkey(), next_slot))
        );

        let stale_tx = vote_tx(&node, &vote_account, &epoch_n_voter, next_slot);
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
        let tx = vote_tx(&node, &vote_account, &voter, far_slot);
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
        let mut tx = vote_tx(&node, &vote_account, &voter, slot);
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
        let mut tx = vote_tx(&node_and_voter, &vote_account, &node_and_voter, slot);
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
        let voters: Vec<Pubkey> = (0..10u8).map(|b| Pubkey::new_from_array([b; 32])).collect();
        let root = 100;
        let root_block = bm_replay::ports::BlockRef {
            slot: root,
            id: bm_replay::ports::BlockId::new(Hash::new_unique()),
        };
        let repair_view = RepairView::with_root(root_block);
        let (tx, rx) = crossbeam_channel::bounded(1);
        let exit = AtomicBool::new(false);

        let mut stats = TickStats::default();
        // 6 votes inside the window, 2 far above it (live-tip votes during
        // catch-up), 1 at/below root (stale).
        let mut votes: Vec<(Pubkey, Slot)> = voters[..6].iter().map(|pk| (*pk, 101)).collect();
        votes.push((voters[6], root + HARVEST_WINDOW + 1));
        votes.push((voters[7], root + 10_000));
        votes.push((voters[8], root));
        forward_votes(&repair_view, &tx, &votes, &exit, &mut stats).unwrap();

        assert_eq!(stats.forwarded, 6);
        assert_eq!(stats.out_of_window, 3);
        let batch = rx.recv().unwrap();
        assert_eq!(batch.votes().len(), 6);
        assert!(batch.votes().iter().all(|vote| vote.slot == 101));
    }

    #[test]
    fn saturated_vote_link_backpressures_until_shutdown() {
        let root = 100;
        let repair_view = RepairView::with_root(bm_replay::ports::BlockRef {
            slot: root,
            id: bm_replay::ports::BlockId::new(Hash::new_unique()),
        });
        let (tx, _rx) = crossbeam_channel::bounded(1);
        tx.send(VerifiedVoteBatch::new(Vec::new()).unwrap())
            .unwrap();
        let exit = Arc::new(AtomicBool::new(false));
        let stop = exit.clone();
        let stopper = std::thread::spawn(move || {
            std::thread::sleep(POLL_INTERVAL + Duration::from_millis(25));
            stop.store(true, Ordering::Release);
        });
        let mut stats = TickStats::default();
        let votes = [(Pubkey::new_unique(), root + 1)];

        assert_eq!(
            forward_votes(&repair_view, &tx, &votes, &exit, &mut stats),
            Ok(())
        );
        stopper.join().unwrap();
        assert!(stats.saturated >= 1);
        assert!(stats.blocked_ns >= POLL_INTERVAL.as_nanos() as u64);
        assert_eq!(stats.disconnected, 0);
    }

    #[test]
    fn vote_receiver_disconnect_is_typed_fatal_while_live() {
        let root = 100;
        let repair_view = RepairView::with_root(bm_replay::ports::BlockRef {
            slot: root,
            id: bm_replay::ports::BlockId::new(Hash::new_unique()),
        });
        let (tx, rx) = crossbeam_channel::bounded(1);
        drop(rx);
        let exit = AtomicBool::new(false);
        let mut stats = TickStats::default();
        let votes = [(Pubkey::new_unique(), root + 1)];

        assert_eq!(
            forward_votes(&repair_view, &tx, &votes, &exit, &mut stats),
            Err(VoteListenerError::SelectionDisconnected)
        );
        assert_eq!(stats.disconnected, 1);
    }
}
