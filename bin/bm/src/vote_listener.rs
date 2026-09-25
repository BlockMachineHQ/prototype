//! Gossip vote listener - bm's port of agave `ClusterInfoVoteListener`'s
//! verified-gossip-vote path (`core/src/cluster_info_vote_listener.rs`).
//!
//! Every 100 ms (`GOSSIP_SLEEP_MILLIS`) it drains new CRDS vote transactions,
//! performs full tx sigverify, then parses and checks that the voted epoch's
//! authorized voter signed (`verify_votes` / `filter_verified_votes` in the
//! pinned source), and drops votes whose last-vote slot lies beyond
//! root + 50,000 at intake (`track_new_votes_and_notify`'s future bound).
//! Verified `(voter, slot, bank hash)` evidence reaches the exact-hash
//! commitment tracker and — through the pinned forwarding gate
//! (`process_last_vote_for_optimistic_confirmation` :764-770: new vote,
//! positive stake, exactly once per `(voter, slot, hash)`) — the feed's
//! switch-proof input.
//!
//! Gossip NEVER supplies HSF subtree stake: Agave's
//! `LatestValidatorVotesForFrozenBanks` dirties those weights for replay votes
//! only. It also never supplies the replay oracle, whose source remains
//! sig-verified, successfully executed replay votes. The parsed gossip root is
//! diagnostic only, not selected-bank landed vote-account finalization evidence.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use ::metrics::counter;
use bm_bridge::Bridge;
use bm_replay::commitment::CommitmentTracker;
use bm_replay::shadow::GossipVoteBatch;
use bm_shred::EpochStakeCatalog;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError, TrySendError};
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
    VOTELISTENER_SHADOW_SEND_DROPPED, VOTELISTENER_SIGVERIFY_FAILED, VOTELISTENER_TOO_FAR_AHEAD,
    VOTELISTENER_UNAUTHORIZED, VOTELISTENER_UNSUPPORTED_EPOCH,
};

/// agave `GOSSIP_SLEEP_MILLIS` (`gossip/src/cluster_info.rs:99`).
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// agave `MAX_VOTE_SLOT_DISTANCE_FROM_ROOT`
/// (`core/src/cluster_info_vote_listener.rs:65`): a gossip vote naming a slot
/// beyond root + 50,000 is rejected at intake
/// (`track_new_votes_and_notify` :828-836).
///
/// bm's intake parse retains only the last-vote slot, so the bound is
/// applied to THAT slot. The pin's check covers any named slot; the two
/// coincide only for well-formed votes — legacy `Vote::slots` ascending,
/// `VoteStateUpdate`/`TowerSync` lockouts ordered oldest-first with the
/// newest/highest slot last (`vote_transaction.rs:103-116`) — where the
/// last-vote slot is the maximum named slot. A malformed non-ascending vote
/// naming a farther slot in an earlier position slips this bound (no
/// behavior change: it is still ordinary tracker evidence).
const MAX_VOTE_SLOT_DISTANCE_FROM_ROOT: Slot = 50_000;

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
    let mut gate = ForwardGate::default();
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
            // This tick's tracker snapshots: the supermajority root (the
            // pinned `root_bank.slot()` role) bounds future votes, while the
            // applied floor — the tracker stale gate's admission boundary —
            // prunes the forwarding gate's exactly-once set. Pruning at the
            // floor, not the root, keeps `[applied_floor, supermajority_root)`
            // entries deduped: those slots are still admissible evidence.
            let (root, floor) = {
                let tracker = commitment.lock().unwrap();
                (tracker.supermajority_root(), tracker.applied_floor())
            };
            gate.prune_to_floor(floor);
            // Keep crypto outside the commitment lock and retain exact hashes.
            let verified =
                verify_tick_identified_votes(&votes, &epoch_stake_catalog, root, &mut stats);
            let forwarded = apply_identified_votes(&commitment, &bridge, &verified, &mut gate);
            // The GATED verified stream feeds the shadow selector's
            // switch-proof input (the design's gossip rule: latest-votes
            // evidence only, never subtree weights). The parking structure on
            // the feed side decides what becomes frozen-bank evidence; a
            // closed channel only means the feed stopped first, and a full
            // one drops counted votes rather than stalling the tick loop.
            forward_shadow_batch(&shadow_votes, forwarded, &mut stats);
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
    /// The vote's last-vote slot lies beyond root +
    /// [`MAX_VOTE_SLOT_DISTANCE_FROM_ROOT`] (pinned gossip future bound,
    /// `cluster_info_vote_listener.rs:828-836`).
    TooFarAhead,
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

/// One tick's verification pass: `verify_vote` on every drained vote, then
/// the pinned gossip future bound. bm's parse retains only the last-vote
/// slot (see [`MAX_VOTE_SLOT_DISTANCE_FROM_ROOT`]); the bound runs after
/// the epoch/authorized-voter gates — like the pin, whose sigverify, parse
/// and auth checks all happen inside the CRDS pull — so an over-bound vote
/// in an unpublished epoch counts as unsupported epoch rather than
/// too-far-ahead. It is dropped either way.
#[cfg(test)]
fn verify_tick_votes(
    votes: &[Transaction],
    epoch_stake_catalog: &EpochStakeCatalog,
    root: Slot,
    stats: &mut TickStats,
) -> Vec<(Pubkey, Slot, Hash, Option<Slot>)> {
    verify_tick_votes_with_identity(votes, epoch_stake_catalog, root, stats)
        .into_iter()
        .map(|(vote, root)| (vote.voter, vote.slot, vote.bank_hash, root))
        .collect()
}

/// Retain identity only from the very transaction that passed authentication.
/// Never join an unauthenticated transaction to a verified bank-hash tuple.
fn verify_tick_identified_votes(
    votes: &[Transaction],
    catalog: &EpochStakeCatalog,
    root: Slot,
    stats: &mut TickStats,
) -> Vec<bm_replay::replay_admission::IdentifiedVote> {
    verify_tick_votes_with_identity(votes, catalog, root, stats)
        .into_iter()
        .map(|(vote, _)| vote)
        .collect()
}

fn verify_tick_votes_with_identity(
    votes: &[Transaction],
    catalog: &EpochStakeCatalog,
    root: Slot,
    stats: &mut TickStats,
) -> Vec<(bm_replay::replay_admission::IdentifiedVote, Option<Slot>)> {
    votes
        .iter()
        .filter_map(|tx| {
            let (voter, _, _, diagnostic_root) = match verify_vote(tx, catalog) {
                Ok(vote) => vote,
                Err(error) => {
                    stats.count_reject(error);
                    return None;
                }
            };
            let (_, parsed, _, _) = vote_parser::parse_vote_transaction(tx)?;
            if parsed
                .slots()
                .iter()
                .any(|slot| *slot > root.saturating_add(MAX_VOTE_SLOT_DISTANCE_FROM_ROOT))
            {
                stats.count_reject(VoteReject::TooFarAhead);
                return None;
            }
            bm_replay::replay_admission::IdentifiedVote::from_parsed(voter, &parsed)
                .map(|vote| (vote, diagnostic_root))
        })
        .collect()
}

/// Exactly-once state for the pinned verified-vote forwarding gate
/// (`cluster_info_vote_listener.rs:764-770`): the pin one-shots each
/// `(voter, slot, hash)` in its `VoteTracker` optimistic votes, which live
/// until the root advances past the slot. bm's kernel `counted` flag is
/// one-shot only while the slot's tally lives — a >2/3 crossing drops the
/// tally, so a re-vote re-counts on the fresh tally — so the gate keeps its
/// own set, pruned only when the tracker's applied floor advances strictly
/// past a slot (`slot < applied_floor` is the tracker stale gate's own drop
/// boundary). The supermajority root must NOT prune here: slots in
/// `[applied_floor, supermajority_root)` are still admissible evidence —
/// including confirmed slots whose dropped tally a late vote re-creates —
/// so releasing their dedup entries would re-forward them.
#[derive(Default)]
struct ForwardGate {
    forwarded: HashSet<(Pubkey, Slot, Hash)>,
    floor_watermark: Slot,
}

impl ForwardGate {
    fn prune_to_floor(&mut self, floor: Slot) {
        if floor > self.floor_watermark {
            self.floor_watermark = floor;
            self.forwarded.retain(|&(_, slot, _)| slot >= floor);
        }
    }
}

/// Feed every verified exact hash to the commitment tracker. Its own root,
/// frozen-bank and capacity rules govern admission; no replay-distance gate
/// filters live-tip confirmation evidence during catch-up. Returns the
/// verified votes that pass the pinned forwarding gate
/// (`cluster_info_vote_listener.rs:764-770`: `is_gossip_vote && is_new &&
/// stake > 0`) — kernel-counted, not hash-capped, and exactly-once per
/// `(voter, slot, hash)` (the resolved-stake gate is implied: the tracker
/// never tallies a zero-stake vote).
#[cfg(test)]
fn apply_votes(
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    verified: &[(Pubkey, Slot, Hash, Option<Slot>)],
    gate: &mut ForwardGate,
) -> GossipVoteBatch {
    let votes: Vec<_> = verified
        .iter()
        .map(
            |&(voter, slot, bank_hash, _)| bm_replay::replay_admission::IdentifiedVote {
                voter,
                slot,
                bank_hash,
                block_id: None,
            },
        )
        .collect();
    apply_identified_votes(commitment, bridge, &votes, gate)
}

fn apply_identified_votes(
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    verified: &[bm_replay::replay_admission::IdentifiedVote],
    gate: &mut ForwardGate,
) -> GossipVoteBatch {
    if verified.is_empty() {
        return Vec::new();
    }
    let mut cluster_visible = Vec::new();
    let mut forwarded = Vec::new();
    {
        let mut tracker = commitment.lock().unwrap();
        for &vote in verified {
            let (visible, outcome) = tracker
                .observe_identified_vote(vote, bm_replay::replay_admission::VoteSource::Gossip);
            if let Some(visible) = visible {
                cluster_visible.push(visible);
            }
            if outcome.counted && !outcome.hash_capped && gate.forwarded.insert(vote.bank_vote()) {
                forwarded.push(vote.bank_vote());
            }
        }
    }
    bm_replay::publish_cluster_confirmed(bridge, &cluster_visible, commitment);
    forwarded
}

/// Bounded-channel pressure valve (the channel is tens of MB, see main.rs):
/// a FULL channel drops this batch's counted votes into the drop counter
/// without failing the tick loop; a DISCONNECTED channel only means the
/// feed stopped first — its votes are dropped-counted the same way, never
/// fatal to the tick.
fn forward_shadow_batch(
    shadow_votes: &Sender<GossipVoteBatch>,
    batch: GossipVoteBatch,
    stats: &mut TickStats,
) {
    if batch.is_empty() {
        return;
    }
    let dropped = batch.len() as u64;
    match shadow_votes.try_send(batch) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
            stats.shadow_send_dropped += dropped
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
    too_far_ahead: u64,
    shadow_send_dropped: u64,
}

impl TickStats {
    fn count_reject(&mut self, reject: VoteReject) {
        match reject {
            VoteReject::SigverifyFailed => self.sigverify_failed += 1,
            VoteReject::ParseFailed => self.parse_failed += 1,
            VoteReject::UnsupportedEpoch => self.unsupported_epoch += 1,
            VoteReject::Unauthorized => self.unauthorized += 1,
            VoteReject::TooFarAhead => self.too_far_ahead += 1,
        }
    }

    fn flush(&self) {
        counter!(VOTELISTENER_DRAINED).increment(self.drained);
        counter!(VOTELISTENER_SIGVERIFY_FAILED).increment(self.sigverify_failed);
        counter!(VOTELISTENER_PARSE_FAILED).increment(self.parse_failed);
        counter!(VOTELISTENER_UNAUTHORIZED).increment(self.unauthorized);
        counter!(VOTELISTENER_UNSUPPORTED_EPOCH).increment(self.unsupported_epoch);
        counter!(VOTELISTENER_TOO_FAR_AHEAD).increment(self.too_far_ahead);
        counter!(VOTELISTENER_SHADOW_SEND_DROPPED).increment(self.shadow_send_dropped);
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
    fn identified_gossip_keeps_only_the_authenticated_transactions_block_id() {
        let schedule = test_epoch_schedule();
        let (node, account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let slot = schedule.get_first_slot_in_epoch(3) + 1;
        let catalog = catalog_with_context(&schedule, 3, &account, &voter);
        let id = Hash::new_unique();
        let mut tower = TowerSync::new_from_slot(slot, slot_hash(slot));
        tower.block_id = id;
        let valid = new_tower_sync_transaction(
            tower.clone(),
            Hash::new_unique(),
            &node,
            &account,
            &voter,
            None,
        );
        tower.block_id = Hash::new_unique();
        let mut forged =
            new_tower_sync_transaction(tower, Hash::new_unique(), &node, &account, &voter, None);
        forged.signatures[0] = valid.signatures[0];
        let mut stats = TickStats::default();
        let observations =
            verify_tick_identified_votes(&[forged, valid], &catalog, slot - 1, &mut stats);
        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0].block_id, Some(id));
        assert_eq!(
            observations[0].bank_vote(),
            (account.pubkey(), slot, slot_hash(slot))
        );
        assert_eq!(stats.sigverify_failed, 1);
        let legacy_identity = verify_tick_identified_votes(
            &[vote_tx(&node, &account, &voter, slot, slot_hash(slot))],
            &catalog,
            slot - 1,
            &mut stats,
        );
        assert_eq!(legacy_identity[0].block_id, None);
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
        let mut gate = ForwardGate::default();
        // Model the startup seed (main.rs): the snapshot root is confirmed.
        bridge.view.advance_cluster_confirmed_slot(root);
        let sub = bridge.hub.subscribe_default();
        apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert_eq!(commitment.lock().unwrap().confirmed_hash(101), None);
        assert_eq!(
            commitment.lock().unwrap().confirmed_hash(far_slot),
            Some(far_hash)
        );
        apply_votes(
            &commitment,
            &bridge,
            &[(voters[6], 101, hash_101, Some(99))],
            &mut gate,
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
        apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert_eq!(bridge.view.cluster_confirmed_slot(), frozen_slot);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(frozen_slot, SlotPhase::Confirmed))
        );
        apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
    }

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }

    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }

    /// Ten equally staked voters (stake 10 of 100): duplicate cutoff 52,
    /// supermajority cutoff 66.
    fn catalog_10_voters() -> bm_shred::EpochStakeCatalog {
        let catalog =
            bm_shred::EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    (0..10u8)
                        .map(|b| EpochStakeRecord {
                            vote_pubkey: pk(b),
                            stake: 10,
                            authorized_voter: pk(b),
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        catalog
    }

    #[test]
    fn future_bound_admits_root_plus_50_000_and_drops_root_plus_50_001() {
        // Single infinite epoch (epoch 0 covers every slot), so the bound —
        // not epoch coverage — decides.
        let epoch_schedule = EpochSchedule::custom(Slot::MAX, Slot::MAX, false);
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let catalog = catalog_with_context(&epoch_schedule, 0, &vote_account, &voter);
        let root = 100;
        let admitted = root + MAX_VOTE_SLOT_DISTANCE_FROM_ROOT;
        let dropped = admitted + 1;
        let votes = vec![
            vote_tx(&node, &vote_account, &voter, admitted, slot_hash(admitted)),
            vote_tx(&node, &vote_account, &voter, dropped, slot_hash(dropped)),
        ];
        let mut stats = TickStats::default();
        let verified = verify_tick_votes(&votes, &catalog, root, &mut stats);
        assert_eq!(
            verified,
            vec![(
                vote_account.pubkey(),
                admitted,
                slot_hash(admitted),
                Some(admitted - 31)
            )]
        );
        assert_eq!(stats.too_far_ahead, 1, "root + 50,001 is dropped");
        assert_eq!(stats.drained, 0);
    }

    #[test]
    fn future_bound_drops_before_epoch_coverage_is_consulted_far_out() {
        // The bound check runs after verify_vote's epoch lookup, so this
        // documents the accounting order (unsupported epoch wins for
        // unpublished far-future epochs): both votes are dropped either way.
        let epoch_schedule = test_epoch_schedule();
        let (node, vote_account, voter) = (Keypair::new(), Keypair::new(), Keypair::new());
        let catalog = catalog_with_context(&epoch_schedule, 3, &vote_account, &voter);
        let root = 100;
        let dropped = root + MAX_VOTE_SLOT_DISTANCE_FROM_ROOT + 1;
        let tx = vote_tx(&node, &vote_account, &voter, dropped, slot_hash(dropped));
        let mut stats = TickStats::default();
        let verified = verify_tick_votes(&[tx], &catalog, root, &mut stats);
        assert!(verified.is_empty());
        assert_eq!(stats.unsupported_epoch, 1);
        assert_eq!(stats.too_far_ahead, 0);
    }

    #[test]
    fn forwarding_gate_forwards_counted_votes_exactly_once() {
        let catalog = catalog_10_voters();
        let commitment = Mutex::new(CommitmentTracker::new(100, catalog));
        let bridge = Bridge::new();
        let mut gate = ForwardGate::default();

        // First sight: kernel-counted, stake > 0 → forwarded.
        let forwarded = apply_votes(&commitment, &bridge, &[(pk(0), 101, h(1), None)], &mut gate);
        assert_eq!(forwarded, vec![(pk(0), 101, h(1))]);

        // Same vote repeated on a later tick: a kernel re-vote (not counted)
        // → forwarded exactly once per (voter, slot, hash).
        let forwarded = apply_votes(&commitment, &bridge, &[(pk(0), 101, h(1), None)], &mut gate);
        assert!(forwarded.is_empty());

        // A second distinct hash from the same voter is within the kernel's
        // two-distinct-hash budget → forwarded.
        let forwarded = apply_votes(&commitment, &bridge, &[(pk(0), 101, h(2), None)], &mut gate);
        assert_eq!(forwarded, vec![(pk(0), 101, h(2))]);

        // A third distinct hash is hash-capped by the kernel → never
        // forwarded.
        let forwarded = apply_votes(&commitment, &bridge, &[(pk(0), 101, h(3), None)], &mut gate);
        assert!(forwarded.is_empty());

        // A zero-stake voter (absent from the epoch's stake table) is never
        // tallied → never forwarded.
        let stranger = Pubkey::new_unique();
        let forwarded = apply_votes(
            &commitment,
            &bridge,
            &[(stranger, 101, h(4), None)],
            &mut gate,
        );
        assert!(forwarded.is_empty());
    }

    #[test]
    fn forwarding_gate_survives_supermajority_tally_retirement() {
        // 7 x 10 = 70 stake of 100 crosses the >2/3 cutoff (66): the
        // confirmation latch drops the slot's tally, and a repeated vote
        // re-counts on the fresh tally the next tick. The pinned VoteTracker
        // would still one-shot each (voter, slot, hash) — so must bm's gate.
        let catalog = catalog_10_voters();
        let commitment = Mutex::new(CommitmentTracker::new(100, catalog));
        let bridge = Bridge::new();
        let mut gate = ForwardGate::default();
        let votes: Vec<(Pubkey, Slot, Hash, Option<Slot>)> =
            (0..7u8).map(|b| (pk(b), 101, h(1), None)).collect();
        let forwarded = apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert_eq!(
            forwarded,
            votes
                .iter()
                .map(|&(v, s, h, _)| (v, s, h))
                .collect::<Vec<_>>()
        );
        assert_eq!(commitment.lock().unwrap().confirmed_hash(101), Some(h(1)));
        let forwarded = apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert!(
            forwarded.is_empty(),
            "post-crossing re-votes must not re-forward"
        );
    }

    #[test]
    fn forwarding_gate_prunes_only_below_the_advanced_floor() {
        let mut gate = ForwardGate::default();
        assert!(gate.forwarded.insert((pk(0), 101, h(1))));
        assert!(gate.forwarded.insert((pk(1), 102, h(1))));
        gate.prune_to_floor(102);
        assert!(!gate.forwarded.contains(&(pk(0), 101, h(1))));
        assert!(gate.forwarded.contains(&(pk(1), 102, h(1))));
        // Repeated pruning at the same floor is a no-op.
        gate.prune_to_floor(102);
        assert!(gate.forwarded.contains(&(pk(1), 102, h(1))));
    }

    #[test]
    fn forwarding_gate_holds_the_band_between_applied_floor_and_root() {
        // Root aggregation advanced beyond the applied floor: slots in
        // [applied_floor, supermajority_root) are still admissible tracker
        // evidence (the stale gate drops only `slot < applied_floor`), so
        // their dedup entries must survive — a re-vote there, e.g. a
        // confirmed slot whose dropped tally a late vote re-creates and
        // counts again, must not re-forward.
        let catalog = catalog_10_voters();
        let commitment = Mutex::new(CommitmentTracker::new(100, catalog));
        let bridge = Bridge::new();
        let mut gate = ForwardGate::default();

        // First tick: the tracker's bootstrap floor seeds the watermark.
        gate.prune_to_floor(100);

        // Seven voters cross slot 101 on h(1): forwarded once each, tally
        // dropped at the crossing.
        let votes: Vec<(Pubkey, Slot, Hash, Option<Slot>)> =
            (0..7u8).map(|b| (pk(b), 101, h(1), None)).collect();
        let forwarded = apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert_eq!(forwarded.len(), 7);
        assert_eq!(commitment.lock().unwrap().confirmed_hash(101), Some(h(1)));

        // The root aggregates past 101 while the applied floor stays at 100.
        {
            let mut tracker = commitment.lock().unwrap();
            tracker.note_committed(150);
            assert_eq!(
                tracker.observe_bank_roots((149, h(9)), vec![(140, 70)], 100),
                Some(140)
            );
            assert_eq!(tracker.supermajority_root(), 140);
            assert_eq!(tracker.applied_floor(), 100);
        }

        // Next tick prunes at the tracker's snapshot: the floor (still 100)
        // retains the whole [100, 140) band. Pruning at the ROOT here would
        // release (voter, 101, h(1)) — the bug this test pins.
        gate.prune_to_floor(100);
        assert!(gate.forwarded.contains(&(pk(0), 101, h(1))));

        // The late re-votes (re-counted on the re-created tally for split
        // detection) stay exactly-once.
        let forwarded = apply_votes(&commitment, &bridge, &votes, &mut gate);
        assert!(
            forwarded.is_empty(),
            "band entries must never re-forward after root-only advancement"
        );

        // The root is later applied: the floor advancing strictly past the
        // slot releases the entry — below the floor the tracker's stale gate
        // drops such votes outright. The floor's own slot stays retained.
        assert!(gate.forwarded.insert((pk(1), 102, h(1))));
        gate.prune_to_floor(102);
        assert!(!gate.forwarded.contains(&(pk(0), 101, h(1))));
        assert!(gate.forwarded.contains(&(pk(1), 102, h(1))));
    }

    #[test]
    fn full_shadow_channel_counts_dropped_votes_without_failing() {
        let (tx, _rx) = crossbeam_channel::bounded::<GossipVoteBatch>(1);
        // Pre-fill the single capacity slot: the listener-side send must be
        // Full (nobody receives).
        let pre_filled = vec![(Pubkey::new_unique(), 1, Hash::new_unique())];
        tx.try_send(pre_filled.clone()).unwrap();
        let mut stats = TickStats::default();
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            forward_shadow_batch(&tx, vec![(pk(0), 2, h(1)), (pk(0), 3, h(1))], &mut stats);
            stats.flush();
        });
        assert_eq!(stats.shadow_send_dropped, 2);
        assert!(
            collector
                .render()
                .contains("bm_votelistener_shadow_send_dropped_total 2")
        );
        // The queued batch is untouched; a drop never fails the caller.
        assert_eq!(_rx.try_recv().unwrap(), pre_filled);
        assert!(matches!(_rx.try_recv(), Err(TryRecvError::Empty)));
        // A DISCONNECTED channel (feed stopped first) drops-counted the same
        // way, without failing the tick.
        drop(_rx);
        let mut disconnected_stats = TickStats::default();
        let disconnected_collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&disconnected_collector, || {
            forward_shadow_batch(
                &tx,
                vec![(pk(0), 2, h(1)), (pk(0), 3, h(1))],
                &mut disconnected_stats,
            );
            disconnected_stats.flush();
        });
        assert_eq!(disconnected_stats.shadow_send_dropped, 2);
        assert!(
            disconnected_collector
                .render()
                .contains("bm_votelistener_shadow_send_dropped_total 2")
        );
    }

    #[test]
    fn listener_keeps_ticking_while_the_shadow_channel_is_full() {
        // End-to-end pressure: the bounded channel never drains while seven
        // voters' attestations cross >2/3 at slot 101. Every try_send drops,
        // yet the commitment path is unchanged (the crossing still latches)
        // and the listener keeps ticking without panicking.
        let epoch_schedule = EpochSchedule::custom(Slot::MAX, Slot::MAX, false);
        let node = Arc::new(Keypair::new());
        let mut voters = Vec::new();
        for _ in 0..7 {
            voters.push((Keypair::new(), Keypair::new()));
        }
        let catalog = bm_shred::EpochStakeCatalog::new(epoch_schedule.clone());
        let mut records = Vec::new();
        for (vote_account, voter) in &voters {
            records.push(EpochStakeRecord {
                vote_pubkey: vote_account.pubkey(),
                stake: 10,
                authorized_voter: voter.pubkey(),
            });
        }
        // Three zero-participation fillers bring total stake to 100.
        for b in 0..3u8 {
            records.push(EpochStakeRecord {
                vote_pubkey: Pubkey::new_from_array([0xB0 + b; 32]),
                stake: 10,
                authorized_voter: Pubkey::new_from_array([0xB0 + b; 32]),
            });
        }
        catalog
            .publish(EpochStakeContext::new(0, records).unwrap())
            .unwrap();

        let cluster_info = Arc::new(ClusterInfo::new(
            solana_gossip::contact_info::ContactInfo::new(node.pubkey(), 0, 0),
            node.clone(),
            solana_net_utils::SocketAddrSpace::Unspecified,
        ));
        let slot = 101;
        let hash = slot_hash(slot);
        for (i, (vote_account, voter)) in voters.iter().enumerate() {
            cluster_info.push_vote_at_index(
                vote_tx(&node, vote_account, voter, slot, hash),
                u8::try_from(i).unwrap(),
                &node,
            );
        }
        let root = 100;
        let commitment = Arc::new(Mutex::new(CommitmentTracker::new(root, catalog.clone())));
        let (shadow_tx, shadow_rx) = crossbeam_channel::bounded::<GossipVoteBatch>(1);
        let pre_filled = vec![(Pubkey::new_unique(), 1, Hash::new_unique())];
        shadow_tx.try_send(pre_filled.clone()).unwrap();
        let (_lifetime, stop) = crossbeam_channel::bounded(0);
        let listener = spawn(
            cluster_info,
            catalog,
            commitment.clone(),
            Bridge::new(),
            shadow_tx,
            stop,
        );

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if commitment.lock().unwrap().confirmed_hash(slot) == Some(hash) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "commitment crossing must latch while the channel is full"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        // The listener is still alive and nothing but the pre-filled batch
        // ever entered the channel: every gated batch was dropped.
        assert!(!listener.is_finished());
        assert_eq!(shadow_rx.try_recv().unwrap(), pre_filled);
        assert!(matches!(shadow_rx.try_recv(), Err(TryRecvError::Empty)));
        drop(_lifetime);
        listener.join().unwrap();
    }
}
