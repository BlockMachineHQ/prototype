//! Gossip vote listener — bm's port of agave `ClusterInfoVoteListener`'s
//! verified-gossip-vote path (`core/src/cluster_info_vote_listener.rs`).
//!
//! Every 100 ms (`GOSSIP_SLEEP_MILLIS`, the cadence agave's `recv_loop` polls
//! `get_votes` at, `cluster_info_vote_listener.rs:492-513`) it drains new vote
//! transactions from the in-process CRDS table, verifies them exactly as agave
//! does — full tx sigverify (`verify_votes`, `:515-528`), then
//! parse + the-epoch's-authorized-voter-must-be-a-signer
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
//! A verified vote is applied only when its slot belongs to fork choice's frozen
//! stake epoch and lies inside `(root, root + HARVEST_WINDOW]`; anything else is
//! DROPPED with a counter, not buffered. The epoch gate is mandatory until
//! fork choice rotates stakes (P0-6): accepting an N+1 vote with N's weights is
//! wrong and could pin latest-vote accounting before the clean boundary halt.
//! `add_vote` is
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

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use ::metrics::counter;
use bm_shred::ForkChoice;
use bm_shred::fork_choice::HARVEST_WINDOW;
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_gossip::cluster_info::ClusterInfo;
use solana_gossip::crds::Cursor;
use solana_pubkey::Pubkey;
use solana_sanitize::Sanitize;
use solana_transaction::Transaction;
use solana_vote::vote_parser;

use crate::metrics::{
    VOTELISTENER_APPLIED, VOTELISTENER_DRAINED, VOTELISTENER_HEARTBEAT, VOTELISTENER_OUT_OF_WINDOW,
    VOTELISTENER_PARSE_FAILED, VOTELISTENER_SIGVERIFY_FAILED, VOTELISTENER_UNAUTHORIZED,
    VOTELISTENER_UNSUPPORTED_EPOCH,
};
use crate::tip::sleep_interruptible;

/// agave `GOSSIP_SLEEP_MILLIS` (`gossip/src/cluster_info.rs:99`).
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// `vote_pubkey → authorized voter` for fork choice's one supported replay
/// epoch, from the manifest's frozen `versioned_epoch_stakes`.
pub type AuthorizedVoters = HashMap<Pubkey, Pubkey>;

pub fn spawn(
    cluster_info: Arc<ClusterInfo>,
    supported_epoch: Epoch,
    authorized_voters: AuthorizedVoters,
    epoch_schedule: EpochSchedule,
    fork_choice: Arc<Mutex<ForkChoice>>,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmVoteListener".into())
        .spawn(move || {
            run(
                cluster_info,
                supported_epoch,
                authorized_voters,
                epoch_schedule,
                fork_choice,
                exit,
            )
        })
        .expect("spawn gossip vote listener")
}

fn run(
    cluster_info: Arc<ClusterInfo>,
    supported_epoch: Epoch,
    authorized_voters: AuthorizedVoters,
    epoch_schedule: EpochSchedule,
    fork_choice: Arc<Mutex<ForkChoice>>,
    exit: Arc<AtomicBool>,
) {
    let mut cursor = Cursor::default();
    tracing::info!(
        poll_ms = POLL_INTERVAL.as_millis() as u64,
        supported_epoch,
        authorized_voters = authorized_voters.len(),
        harvest_window = HARVEST_WINDOW,
        "gossip vote listener started (verified votes → fork choice)",
    );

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
                .filter_map(|tx| {
                    match verify_vote(tx, supported_epoch, &authorized_voters, &epoch_schedule) {
                        Ok(vote) => Some(vote),
                        Err(reject) => {
                            stats.count_reject(reject);
                            None
                        }
                    }
                })
                .collect();
            apply_votes(&fork_choice, &verified, &mut stats);
            stats.flush();
        }
        sleep_interruptible(POLL_INTERVAL, &exit);
    }
}

/// Why a drained vote tx was not fed to fork choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VoteReject {
    /// A transaction signature failed ed25519 verification.
    SigverifyFailed,
    /// Not parseable as a vote transaction, or the vote names no slot.
    ParseFailed,
    /// The vote names a slot outside fork choice's frozen stake epoch. External
    /// stake consumers do not rotate yet (P0-6), so accepting N+1 with N's
    /// weights would be wrong and can pin latest-vote accounting before the
    /// clean boundary halt.
    UnsupportedEpoch,
    /// The epoch's authorized voter for the vote account did not sign — or the
    /// voted slot's epoch has no frozen authorized-voter map in the manifest
    /// (beyond N+1; agave likewise filters votes whose epoch stakes are absent,
    /// `cluster_info_vote_listener.rs:548-551`).
    Unauthorized,
}

/// agave-order verification of one gossip vote tx: full sigverify
/// (`verify_votes`), then parse + authorized-voter-is-signer
/// (`filter_verified_votes`, `cluster_info_vote_listener.rs:530-559`).
fn verify_vote(
    tx: &Transaction,
    supported_epoch: Epoch,
    authorized_voters: &AuthorizedVoters,
    epoch_schedule: &EpochSchedule,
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
    let epoch = epoch_schedule.get_epoch(slot);
    if epoch != supported_epoch {
        return Err(VoteReject::UnsupportedEpoch);
    }
    let authorized = authorized_voters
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
fn apply_votes(
    fork_choice: &Mutex<ForkChoice>,
    verified: &[(Pubkey, Slot)],
    stats: &mut TickStats,
) {
    if verified.is_empty() {
        return;
    }
    let mut fc = fork_choice.lock().unwrap();
    let root = fc.root();
    let hi = root.saturating_add(HARVEST_WINDOW);
    for &(voter, slot) in verified {
        if slot > root && slot <= hi {
            fc.add_vote(voter, slot);
            stats.applied += 1;
        } else {
            stats.out_of_window += 1;
        }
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

    fn authorized_map(vote_account: &Keypair, authorized_voter: &Keypair) -> AuthorizedVoters {
        HashMap::from([(vote_account.pubkey(), authorized_voter.pubkey())])
    }

    #[test]
    fn verified_vote_passes() {
        let epoch_schedule = EpochSchedule::without_warmup();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let slot = 1_000;
        let tx = vote_tx(&node, &vote_account, &voter, slot);
        let epoch = epoch_schedule.get_epoch(slot);
        let authorized = authorized_map(&vote_account, &voter);
        assert_eq!(
            verify_vote(&tx, epoch, &authorized, &epoch_schedule),
            Ok((vote_account.pubkey(), slot))
        );
    }

    #[test]
    fn corrupt_signature_is_rejected() {
        let epoch_schedule = EpochSchedule::without_warmup();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let slot = 1_000;
        let mut tx = vote_tx(&node, &vote_account, &voter, slot);
        // Flip a byte in the first signature: ed25519 verification must fail.
        let mut bytes: [u8; 64] = tx.signatures[0].as_ref().try_into().unwrap();
        bytes[0] ^= 0x01;
        tx.signatures[0] = solana_signature::Signature::from(bytes);
        let epoch = epoch_schedule.get_epoch(slot);
        let authorized = authorized_map(&vote_account, &voter);
        assert_eq!(
            verify_vote(&tx, epoch, &authorized, &epoch_schedule),
            Err(VoteReject::SigverifyFailed)
        );
    }

    #[test]
    fn wrong_authorized_voter_is_rejected() {
        let epoch_schedule = EpochSchedule::without_warmup();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let slot = 1_000;
        let tx = vote_tx(&node, &vote_account, &voter, slot);
        // The epoch map names a DIFFERENT authorized voter: the signer check fails.
        let other = Keypair::new();
        let epoch = epoch_schedule.get_epoch(slot);
        let authorized = authorized_map(&vote_account, &other);
        assert_eq!(
            verify_vote(&tx, epoch, &authorized, &epoch_schedule),
            Err(VoteReject::Unauthorized)
        );
    }

    #[test]
    fn unknown_epoch_is_rejected() {
        let epoch_schedule = EpochSchedule::without_warmup();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        // Vote in an epoch the manifest did not freeze (beyond N+1).
        let far_slot = epoch_schedule.slots_per_epoch * 10;
        let tx = vote_tx(&node, &vote_account, &voter, far_slot);
        let supported_epoch = epoch_schedule.get_epoch(0);
        let authorized = authorized_map(&vote_account, &voter);
        assert_eq!(
            verify_vote(&tx, supported_epoch, &authorized, &epoch_schedule),
            Err(VoteReject::UnsupportedEpoch)
        );
    }

    #[test]
    fn multi_instruction_vote_is_rejected_before_sigverify() {
        let epoch_schedule = EpochSchedule::without_warmup();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let slot = 1_000;
        let mut tx = vote_tx(&node, &vote_account, &voter, slot);
        // A validly signed legacy tx whose first instruction is a vote but which
        // carries a second instruction is NOT an agave simple vote.
        tx.message
            .instructions
            .push(tx.message.instructions[0].clone());
        let blockhash = tx.message.recent_blockhash;
        tx.sign(&[&node, &voter], blockhash);

        let epoch = epoch_schedule.get_epoch(slot);
        let authorized = authorized_map(&vote_account, &voter);
        assert!(tx.verify().is_ok());
        assert_eq!(
            verify_vote(&tx, epoch, &authorized, &epoch_schedule),
            Err(VoteReject::ParseFailed)
        );
    }

    #[test]
    fn extra_valid_signature_is_rejected_before_sigverify() {
        let epoch_schedule = EpochSchedule::without_warmup();
        let (node_and_voter, vote_account) = (Keypair::new(), Keypair::new());
        let slot = 1_000;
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

        let epoch = epoch_schedule.get_epoch(slot);
        let authorized = authorized_map(&vote_account, &node_and_voter);
        assert_eq!(
            verify_vote(&tx, epoch, &authorized, &epoch_schedule),
            Err(VoteReject::ParseFailed)
        );
    }

    #[test]
    fn window_gate_applies_near_votes_and_drops_far_ones() {
        // 10 voters × 10 stake, threshold 52: 6 in-window votes confirm the child.
        let voters: Vec<Pubkey> = (0..10u8).map(|b| Pubkey::new_from_array([b; 32])).collect();
        let stakes: HashMap<Pubkey, u64> = voters.iter().map(|pk| (*pk, 10)).collect();
        let root = 100;
        let fc = Mutex::new(ForkChoice::new(root, stakes, 100));
        fc.lock().unwrap().insert(101, 100);

        let mut stats = TickStats::default();
        // 6 votes inside the window, 2 far above it (live-tip votes during
        // catch-up), 1 at/below root (stale).
        let mut votes: Vec<(Pubkey, Slot)> = voters[..6].iter().map(|pk| (*pk, 101)).collect();
        votes.push((voters[6], root + HARVEST_WINDOW + 1));
        votes.push((voters[7], root + 10_000));
        votes.push((voters[8], root));
        apply_votes(&fc, &votes, &mut stats);

        assert_eq!(stats.applied, 6);
        assert_eq!(stats.out_of_window, 3);
        let fc = fc.lock().unwrap();
        assert_eq!(fc.subtree_stake(101), 60);
        assert!(fc.is_confirmed(101));
        // The far votes were dropped, not parked: no latest-vote poisoning —
        // voters 6/7 can still confirm near-frontier slots via block harvest.
        assert_eq!(fc.subtree_stake(root + 10_000), 0);
    }
}
