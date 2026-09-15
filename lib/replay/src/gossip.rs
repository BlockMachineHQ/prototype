//! Verification-only gossip input. Feed exclusively owns commitment,
//! forwarding admission and Bank publication.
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
    output: Sender<Vec<Transaction>>,
    stop: Receiver<()>,
    batch_limit: NonZeroUsize,
) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("bmReplayVotes".into())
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
                        Ok(_) => batch.push(tx),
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

fn send(output: &Sender<Vec<Transaction>>, batch: Vec<Transaction>) {
    if batch.is_empty() {
        return;
    }
    let count = batch.len() as u64;
    if output.try_send(batch).is_err() {
        metrics::counter!("bm_votelistener_native_send_dropped_total").increment(count);
    }
}

/// Root-authorized production confirmation intake. Notification queues are
/// drained concurrently; their retained output and the native tracker inputs are
/// bounded before mutation. Replay input must come from production VoteBuffer.
pub(crate) struct Gossip {
    tracker: solana_core::cluster_info_vote_listener::VoteTracker,
    confirmation_verifier:
        solana_core::optimistic_confirmation_verifier::OptimisticConfirmationVerifier,
    latest: std::collections::HashMap<Pubkey, Slot>,
    retained: std::collections::BTreeSet<(Slot, Pubkey, Hash)>,
    cap: usize,
}

pub(crate) struct VoteEvents {
    pub gossip: Vec<(Pubkey, Slot, Hash)>,
    pub optimistic: Vec<(Slot, Hash)>,
    pub duplicate: Vec<(Slot, Hash)>,
}

impl Gossip {
    pub(crate) fn new(root: Slot, cap: usize) -> Self {
        Self {
            tracker: Default::default(),
            confirmation_verifier:
                solana_core::optimistic_confirmation_verifier::OptimisticConfirmationVerifier::new(
                    root,
                ),
            latest: Default::default(),
            retained: Default::default(),
            cap,
        }
    }

    #[cfg(test)]
    pub(crate) fn retained_len(&self) -> usize {
        self.retained.len()
    }
    pub(crate) fn root(
        &mut self,
        bank: &solana_runtime::bank::Bank,
        ledger: &solana_ledger::blockstore::Blockstore,
    ) {
        let unrooted = self
            .confirmation_verifier
            .verify_for_unrooted_optimistic_slots(bank, ledger);
        solana_core::optimistic_confirmation_verifier::OptimisticConfirmationVerifier::log_unrooted_optimistic_slots(bank, &self.tracker, &unrooted);
        self.tracker.progress_with_new_root_bank(bank);
        self.retained.retain(|(slot, _, _)| *slot >= bank.slot());
    }
    pub(crate) fn process(
        &mut self,
        replay: &crate::execution::Replay,
        ledger: &solana_ledger::blockstore::Blockstore,
        gossip: Vec<Transaction>,
        votes: Vec<solana_vote::vote_parser::ParsedVote>,
    ) -> Result<VoteEvents, crate::driver::DriverError> {
        use crate::driver::DriverError;
        use solana_core::cluster_info_vote_listener::{
            ClusterInfoVoteListener, ConfirmationNotifiers,
        };
        if gossip.len().saturating_add(votes.len()) > self.cap {
            return Err(DriverError::Capacity);
        }
        let (banks, migration_status) = {
            let forks = replay.bank_forks().read().unwrap();
            (forks.sharable_banks(), forks.migration_status())
        };
        // Exact production gossip signature path, including non-vote rejection
        // and legacy-only decoding. Keep original transaction/packet pairing.
        let mut packets = solana_perf::packet::to_packet_batches(&gossip, 1);
        for batch in &mut packets {
            solana_perf::sigverify::ed25519_verify_serial(batch, true, false);
        }
        let (gossip, _) = ClusterInfoVoteListener::filter_verified_votes(gossip, packets, &banks);
        let root = banks.root();
        let mut additions = std::collections::BTreeSet::new();
        let mut validators = std::collections::HashSet::new();
        for (voter, vote, _, _) in gossip
            .iter()
            .filter_map(vote_parser::parse_vote_transaction)
            .chain(votes.iter().cloned())
        {
            if !vote.is_empty() && !self.latest.contains_key(&voter) {
                validators.insert(voter);
            }
            for slot in vote.slots() {
                if slot >= root.slot() {
                    let key = (slot, voter, vote.hash());
                    if !self.retained.contains(&key) {
                        additions.insert(key);
                    }
                }
            }
        }
        if self.latest.len().saturating_add(validators.len()) > self.cap {
            return Err(DriverError::Capacity);
        }
        // The retained set is a bounded cache of not-yet-frozen vote evidence,
        // not protocol state: at the cap it evicts the highest-slot entries so
        // a restart backlog of far-ahead votes cannot displace matchable ones.
        let mut evicted = 0u64;
        for key in additions {
            while self.retained.len() >= self.cap {
                match self.retained.last() {
                    Some(&last) if last.0 > key.0 => {
                        self.retained.pop_last();
                        evicted += 1;
                    }
                    _ => break,
                }
            }
            if self.retained.len() < self.cap {
                self.retained.insert(key);
            } else {
                evicted += 1;
            }
        }
        metrics::counter!(crate::metrics::PARKED_EVICTED, "set" => "retained").increment(evicted);
        metrics::gauge!(crate::metrics::RETAINED_KEYS).set(self.retained.len() as f64);
        let (gossip_sender, gossip_receiver) = crossbeam_channel::bounded(1);
        let (duplicate_sender, duplicate_receiver) = crossbeam_channel::bounded(1);
        let (slots_sender, slots_receiver) = crossbeam_channel::bounded(1);
        let notifiers = ConfirmationNotifiers {
            gossip_verified_vote_hash_sender: gossip_sender,
            verified_voter_slots_sender: slots_sender,
            rpc_subscriptions: None,
            bank_notification_sender: None,
            duplicate_confirmed_slot_sender: Some(duplicate_sender),
            migration_status,
        };
        std::thread::scope(move |scope| {
            let gossip_task = scope.spawn(move || gossip_receiver.into_iter().collect());
            let duplicate_task =
                scope.spawn(move || duplicate_receiver.into_iter().flatten().collect());
            let slots_task = scope.spawn(move || for _ in slots_receiver {});
            let optimistic = ClusterInfoVoteListener::filter_and_confirm_with_new_votes(
                &self.tracker,
                gossip,
                votes,
                &root,
                &notifiers,
                &mut None,
                &mut self.latest,
            );
            drop(notifiers);
            let gossip = gossip_task.join().map_err(|_| DriverError::Notifications)?;
            let duplicate = duplicate_task
                .join()
                .map_err(|_| DriverError::Notifications)?;
            slots_task.join().map_err(|_| DriverError::Notifications)?;
            self.confirmation_verifier
                .add_new_optimistic_confirmed_slots(optimistic.clone(), ledger);
            Ok(VoteEvents {
                gossip,
                optimistic,
                duplicate,
            })
        })
    }
}
