//! Verification-only gossip input. NativeFeed exclusively owns commitment,
//! forwarding admission and Bank publication; gossip never reaches the oracle.
use bm_shred::EpochStakeCatalog;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_sanitize::Sanitize;
use solana_transaction::Transaction;
use solana_vote::vote_parser;
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

/// Pinned listener future bound. BM applies this to the parsed last-vote slot;
/// that is the maximum only for well-formed ascending vote/lockout sequences.
/// The existing parser's malformed-sequence behavior is unchanged.
pub const MAX_VOTE_SLOT_DISTANCE_FROM_ROOT: Slot = 50_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoteReject {
    SigverifyFailed,
    ParseFailed,
    UnsupportedEpoch,
    Unauthorized,
    TooFarAhead,
}

/// Shared with the existing application listener. Pinned Agave's sanitized
/// simple-vote signature gate precedes vote parsing and voted-epoch signer auth.
pub fn verify_vote(
    tx: &Transaction,
    epoch_stake_catalog: &EpochStakeCatalog,
) -> Result<(Pubkey, Slot, Hash, Option<Slot>), VoteReject> {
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
    let (vote_pubkey, vote, _, _) =
        vote_parser::parse_vote_transaction(tx).ok_or(VoteReject::ParseFailed)?;
    let (slot, hash) = vote.last_voted_slot_hash().ok_or(VoteReject::ParseFailed)?;
    let root = match &vote {
        solana_vote::vote_transaction::VoteTransaction::TowerSync(v) => v.root,
        solana_vote::vote_transaction::VoteTransaction::VoteStateUpdate(v)
        | solana_vote::vote_transaction::VoteTransaction::CompactVoteStateUpdate(v) => v.root,
        solana_vote::vote_transaction::VoteTransaction::Vote(_) => None,
    };
    let context = epoch_stake_catalog
        .for_slot(slot)
        .ok_or(VoteReject::UnsupportedEpoch)?;
    let authorized = context
        .authorized_voters()
        .get(&vote_pubkey)
        .ok_or(VoteReject::Unauthorized)?;
    if !tx
        .message
        .account_keys
        .iter()
        .enumerate()
        .any(|(i, key)| tx.message.is_signer(i) && key == authorized)
    {
        return Err(VoteReject::Unauthorized);
    }
    Ok((vote_pubkey, slot, hash, root))
}

/// `pull` is the application's CRDS cursor drain. Dropping `stop` ends the
/// listener after feed join, independently of the process stop/root-drain flag.
/// Batches contain at most `batch_limit` votes to bound feed tick work. Full
/// channels drop optional gossip with accounting, never block execution.
pub fn spawn(
    mut pull: impl FnMut() -> Vec<Transaction> + Send + 'static,
    catalog: EpochStakeCatalog,
    root: Arc<AtomicU64>,
    output: Sender<crate::shadow::GossipVoteBatch>,
    stop: Receiver<()>,
    batch_limit: NonZeroUsize,
) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("bmNativeVotes".into())
        .spawn(move || {
            while matches!(stop.try_recv(), Err(TryRecvError::Empty)) {
                metrics::counter!("bm_votelistener_heartbeat_total").increment(1);
                let votes = pull();
                metrics::counter!("bm_votelistener_drained_total").increment(votes.len() as u64);
                let maximum = root
                    .load(Ordering::Acquire)
                    .saturating_add(MAX_VOTE_SLOT_DISTANCE_FROM_ROOT);
                let mut batch = Vec::new();
                for tx in votes {
                    let verified = verify_vote(&tx, &catalog).and_then(|(voter, slot, hash, _)| {
                        if slot > maximum {
                            Err(VoteReject::TooFarAhead)
                        } else {
                            Ok((voter, slot, hash))
                        }
                    });
                    match verified {
                        Ok(vote) => batch.push(vote),
                        Err(reject) => {
                            let metric = match reject {
                                VoteReject::ParseFailed => "bm_votelistener_parse_failed_total",
                                VoteReject::SigverifyFailed => {
                                    "bm_votelistener_sigverify_failed_total"
                                }
                                VoteReject::Unauthorized => "bm_votelistener_unauthorized_total",
                                VoteReject::UnsupportedEpoch => {
                                    "bm_votelistener_unsupported_epoch_total"
                                }
                                VoteReject::TooFarAhead => "bm_votelistener_too_far_ahead_total",
                            };
                            metrics::counter!(metric).increment(1);
                        }
                    }
                    if batch.len() == batch_limit.get() {
                        send(&output, std::mem::take(&mut batch));
                    }
                }
                send(&output, batch);
                if !matches!(
                    stop.recv_timeout(Duration::from_millis(100)),
                    Err(RecvTimeoutError::Timeout)
                ) {
                    break;
                }
            }
        })
}

fn send(output: &Sender<crate::shadow::GossipVoteBatch>, batch: crate::shadow::GossipVoteBatch) {
    if batch.is_empty() {
        return;
    }
    let count = batch.len() as u64;
    if output.try_send(batch).is_err() {
        metrics::counter!("bm_votelistener_shadow_send_dropped_total").increment(count);
    }
}
