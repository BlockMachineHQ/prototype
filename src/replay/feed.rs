//! SVM-feed stage (D9 / MS5): consumes [`DecodedFecSet`]s, sanitizes the
//! transactions inside each entry against the in-memory [`AccountStore`]
//! (resolving v0 ALTs along the way), and drives them through
//! [`ReplayDriver`].
//!
//! v0 simplifications:
//!   - vote transactions are skipped before sanitization. They mostly target
//!     vote accounts no v0 consumer cares about and they're the long tail of
//!     mainnet TPS; running them costs CPU + bus traffic for zero observable
//!     gain. Re-enable when MS10 (commitment ladder) needs the vote stream,
//!   - per-FEC-set batching, NOT per-slot. The decode stage emits one event
//!     per completed FEC set; we sanitize + execute each batch as it arrives.
//!     Within-slot ordering across FEC sets is best-effort — the decode stage
//!     emits in the order shreds complete, which is approximately FEC-index
//!     order. Strict ordering (sort by `(slot, fec_set_index)` with a
//!     watermark) is a v0.2 problem,
//!   - `blockhash = entry.hash` for the SVM environment. The processor uses
//!     `blockhash_lamports_per_signature` (constant) for fee math; the
//!     blockhash itself only matters for nonce-account lookups, which v0
//!     doesn't track.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_transaction::sanitized::SanitizedTransaction;
use solana_transaction::versioned::sanitized::SanitizedVersionedTransaction;

use crate::geyser::{SlotUpdate, Update};
use crate::replay::ReplayDriver;
use crate::replay::alt::StoreAddressLoader;
use crate::shred::DecodedFecSet;
use crate::state::AccountStore;

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(10);

pub struct SvmFeed {
    pub thread: JoinHandle<()>,
}

pub fn spawn(
    inbox: Receiver<DecodedFecSet>,
    driver: Arc<ReplayDriver>,
    store: Arc<AccountStore>,
    exit: Arc<AtomicBool>,
) -> SvmFeed {
    let thread = Builder::new()
        .name("solBlockMSvmFeed".into())
        .spawn(move || run(inbox, driver, store, exit))
        .expect("spawn svm feed");
    SvmFeed { thread }
}

#[derive(Default)]
struct FeedStats {
    sets_received: u64,
    entries: u64,
    txs_seen: u64,
    txs_skipped_vote: u64,
    txs_sanitize_err: u64,
    txs_alt_err: u64,
    txs_executed: u64,
    last_slot: Slot,
}

fn run(
    inbox: Receiver<DecodedFecSet>,
    driver: Arc<ReplayDriver>,
    store: Arc<AccountStore>,
    exit: Arc<AtomicBool>,
) {
    let loader = StoreAddressLoader::new(store);
    let mut stats = FeedStats::default();
    let mut last_log = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        let decoded = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(d) => d,
            Err(RecvTimeoutError::Timeout) => {
                if last_log.elapsed() >= LOG_CADENCE {
                    flush_stats(&mut stats, &mut last_log);
                }
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };

        process_set(&decoded, &driver, &loader, &mut stats);

        if last_log.elapsed() >= LOG_CADENCE {
            flush_stats(&mut stats, &mut last_log);
        }
    }
}

fn process_set(
    decoded: &DecodedFecSet,
    driver: &ReplayDriver,
    loader: &StoreAddressLoader,
    stats: &mut FeedStats,
) {
    stats.sets_received = stats.sets_received.saturating_add(1);
    if decoded.slot != stats.last_slot {
        // Slot boundary: emit one Slot update so subscribers tracking slot
        // progression see it. v0 always reports Processed — there's no
        // commitment ladder yet.
        driver.bus.send(Update::Slot(SlotUpdate {
            slot: decoded.slot,
            parent: None,
        }));
        stats.last_slot = decoded.slot;
    }

    // Tag every Update::Account this batch emits with the right slot. The
    // single-fork driver mutates a shared AtomicU64 — concurrent feed threads
    // would race here, but we only run one feed thread.
    driver.set_slot(decoded.slot);

    let mut sanitized: Vec<SanitizedTransaction> = Vec::new();
    let mut last_entry_hash = Hash::default();

    for entry in &decoded.entries {
        stats.entries = stats.entries.saturating_add(1);
        last_entry_hash = entry.hash;
        for tx in &entry.transactions {
            stats.txs_seen = stats.txs_seen.saturating_add(1);
            match sanitize(tx.clone(), loader) {
                SanitizeOutcome::Ok(s) => sanitized.push(s),
                SanitizeOutcome::SkipVote => {
                    stats.txs_skipped_vote = stats.txs_skipped_vote.saturating_add(1)
                }
                SanitizeOutcome::AltErr => {
                    stats.txs_alt_err = stats.txs_alt_err.saturating_add(1)
                }
                SanitizeOutcome::SanitizeErr => {
                    stats.txs_sanitize_err = stats.txs_sanitize_err.saturating_add(1)
                }
            }
        }
    }

    if sanitized.is_empty() {
        return;
    }

    let count = sanitized.len() as u64;
    let _ = driver.execute(&sanitized, last_entry_hash);
    stats.txs_executed = stats.txs_executed.saturating_add(count);
}

enum SanitizeOutcome {
    Ok(SanitizedTransaction),
    SkipVote,
    SanitizeErr,
    AltErr,
}

fn sanitize(
    tx: solana_transaction::versioned::VersionedTransaction,
    loader: &StoreAddressLoader,
) -> SanitizeOutcome {
    let sanitized_versioned = match SanitizedVersionedTransaction::try_new(tx) {
        Ok(s) => s,
        Err(_) => return SanitizeOutcome::SanitizeErr,
    };

    if is_simple_vote(&sanitized_versioned) {
        return SanitizeOutcome::SkipVote;
    }

    let message_hash = sanitized_versioned.get_message().message.hash();
    let reserved = std::collections::HashSet::default();
    match SanitizedTransaction::try_new(
        sanitized_versioned,
        message_hash,
        false,
        loader.clone(),
        &reserved,
    ) {
        Ok(s) => SanitizeOutcome::Ok(s),
        Err(_) => SanitizeOutcome::AltErr,
    }
}

fn is_simple_vote(tx: &SanitizedVersionedTransaction) -> bool {
    use solana_sdk_ids::vote;
    let message = tx.get_message();
    let static_keys = message.message.static_account_keys();
    // Mirrors the heuristic in solana-transaction's
    // `simple_vote_transaction_checker`: exactly one instruction whose
    // program id is the vote program. ALT-resolved keys aren't checked
    // because vote txs don't use ALTs in practice.
    let instructions = message.message.instructions();
    if instructions.len() != 1 {
        return false;
    }
    let program_id_index = instructions[0].program_id_index as usize;
    static_keys
        .get(program_id_index)
        .is_some_and(|key| key == &vote::id())
}

fn flush_stats(stats: &mut FeedStats, last_log: &mut Instant) {
    if stats.sets_received == 0 && stats.txs_seen == 0 {
        *last_log = Instant::now();
        return;
    }
    tracing::info!(
        sets = stats.sets_received,
        last_slot = stats.last_slot,
        entries = stats.entries,
        txs_seen = stats.txs_seen,
        txs_executed = stats.txs_executed,
        txs_skipped_vote = stats.txs_skipped_vote,
        txs_sanitize_err = stats.txs_sanitize_err,
        txs_alt_err = stats.txs_alt_err,
        "svm feed",
    );
    *stats = FeedStats::default();
    *last_log = Instant::now();
}
