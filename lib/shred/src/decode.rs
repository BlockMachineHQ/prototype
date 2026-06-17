//! MS5 decode stage: post-sigverify packets → typed [`Shred`] → FEC set
//! buffering → `shred::recover` → `Shredder::deshred` → bincode decode of
//! `Vec<Entry>`. Emits one [`DecodedFecSet`] per completed FEC set.
//!
//! v0 simplifications:
//!   - we only attempt recovery + deshred when a buffered set contains a
//!     shred carrying [`ShredFlags::DATA_COMPLETE_SHRED`]. Sets that age out
//!     without ever seeing data-complete are dropped silently — they would
//!     mostly be garbage from prior epochs anyway,
//!   - per-FEC-set emission, NOT per-slot. The downstream SVM-feed stage is
//!     responsible for ordering by `fec_set_index` within a slot before
//!     execution. This keeps the decode loop a clean per-set pure function,
//!   - bounded set count via `MAX_BUFFERED_SETS`. Dropping the oldest set
//!     under pressure preserves recent ones; if we drop the slot we needed
//!     the upstream substrate is too slow anyway and we'd want a metric, not
//!     a stall.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use solana_clock::Slot;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_ledger::shred::{ReedSolomonCache, Shred, Shredder, layout};
use solana_streamer::packet::PacketBatch;
use wincode::{Deserialize as _, containers::Vec as WincodeVec};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(5);
/// Bound on in-flight FEC sets across all slots. Each set holds up to a few
/// dozen ~1280-byte shreds, so 4096 sets caps memory at roughly ~150 MiB
/// worst-case. A misbehaving feed (Jito or otherwise) won't run us OOM.
const MAX_BUFFERED_SETS: usize = 4096;

/// Output of the decode stage. One per completed FEC set.
#[derive(Debug, Clone)]
pub struct DecodedFecSet {
    pub slot: Slot,
    pub parent_slot: Slot,
    pub fec_set_index: u32,
    pub first_shred_index: u32,
    pub last_shred_index: u32,
    pub last_in_slot: bool,
    pub entries: Vec<Entry>,
}

pub struct ShredDecode {
    pub downstream: Receiver<DecodedFecSet>,
    pub thread: JoinHandle<()>,
}

pub fn spawn(inbox: Receiver<PacketBatch>, exit: Arc<AtomicBool>) -> ShredDecode {
    let (downstream_tx, downstream) = bounded::<DecodedFecSet>(8192);
    let thread = Builder::new()
        .name("solBlockMShredDec".into())
        .spawn(move || run(inbox, downstream_tx, exit))
        .expect("spawn shred decode");
    ShredDecode { downstream, thread }
}

#[derive(Default)]
struct FecSetBuffer {
    /// Keyed by absolute shred index (NOT relative to fec_set_index).
    shreds: HashMap<u32, Shred>,
    has_data_complete: bool,
    last_seen: Option<Instant>,
}

#[derive(Default)]
struct DecoderStats {
    sets_finalized: u64,
    sets_dropped_aged: u64,
    sets_dropped_capacity: u64,
    recover_errors: u64,
    deshred_errors: u64,
    bincode_errors: u64,
    parse_errors: u64,
    duplicate_shreds: u64,
}

fn run(inbox: Receiver<PacketBatch>, downstream: Sender<DecodedFecSet>, exit: Arc<AtomicBool>) {
    // BTreeMap so aging by oldest slot is a cheap pop_first / range walk.
    let mut sets: BTreeMap<(Slot, u32), FecSetBuffer> = BTreeMap::new();
    let rs_cache = ReedSolomonCache::default();
    let mut stats = DecoderStats::default();
    let mut last_log = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        let batch = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(b) => b,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

        for pkt in batch.iter() {
            if pkt.meta().discard() {
                continue;
            }
            let Some(payload) = layout::get_shred(pkt) else {
                stats.parse_errors += 1;
                continue;
            };
            // `new_from_serialized_shred` consumes the bytes via `Into<Payload>`;
            // a Vec<u8> satisfies the trait bound.
            let payload_vec = payload.to_vec();
            let shred = match Shred::new_from_serialized_shred(payload_vec) {
                Ok(s) => s,
                Err(_) => {
                    stats.parse_errors += 1;
                    continue;
                }
            };

            let key = (shred.slot(), shred.fec_set_index());
            let index = shred.index();
            let is_data_complete = shred.is_data() && shred.data_complete();

            let buf = sets.entry(key).or_default();
            buf.last_seen = Some(Instant::now());
            if is_data_complete {
                buf.has_data_complete = true;
            }
            if buf.shreds.insert(index, shred).is_some() {
                stats.duplicate_shreds += 1;
            }

            if buf.has_data_complete {
                if let Some(decoded) = try_finalize(buf, key, &rs_cache, &mut stats) {
                    let _ = downstream.try_send(decoded);
                    stats.sets_finalized += 1;
                    sets.remove(&key);
                }
            }
        }

        // Drop oldest sets if we blew past the cap. pop_first removes the
        // numerically-smallest (slot, fec_set_index) — which is the oldest by
        // slot. That's not strictly LRU but it's the right heuristic: under
        // load we want to keep the FRESH window, not whatever happened to
        // arrive first.
        while sets.len() > MAX_BUFFERED_SETS {
            sets.pop_first();
            stats.sets_dropped_capacity += 1;
        }

        if last_log.elapsed() >= LOG_CADENCE {
            tracing::info!(
                buffered_sets = sets.len(),
                finalized = stats.sets_finalized,
                aged_dropped = stats.sets_dropped_aged,
                capacity_dropped = stats.sets_dropped_capacity,
                parse_errors = stats.parse_errors,
                recover_errors = stats.recover_errors,
                deshred_errors = stats.deshred_errors,
                bincode_errors = stats.bincode_errors,
                duplicate_shreds = stats.duplicate_shreds,
                "shred decode window"
            );
            stats = DecoderStats::default();
            last_log = Instant::now();
        }
    }
}

/// Run recover → deshred → bincode-decode against a buffered FEC set. Returns
/// `None` (without removing the set from the parent map) if recovery is
/// genuinely premature; returns `Some` and the caller drops the set on
/// success. On non-premature failure we increment a stat and also return
/// `None` — caller will eventually age the set out.
fn try_finalize(
    buf: &FecSetBuffer,
    key: (Slot, u32),
    rs_cache: &ReedSolomonCache,
    stats: &mut DecoderStats,
) -> Option<DecodedFecSet> {
    let shreds: Vec<Shred> = buf.shreds.values().cloned().collect();
    let recovered = match solana_ledger::shred::recover(shreds, rs_cache) {
        Ok(iter) => iter,
        Err(_) => {
            stats.recover_errors += 1;
            return None;
        }
    };

    // `recover` returns ALL shreds for the set (data + code), including the
    // ones we already had. Filter to data, sort by index.
    let mut data_shreds: Vec<Shred> = recovered
        .filter_map(|r| r.ok())
        .filter(|s| s.is_data())
        .collect();
    data_shreds.sort_by_key(|s| s.index());

    // `Shredder::deshred` is generic over `I: IntoIterator<Item = T: AsRef<[u8]>>`.
    // `Shred::payload()` returns `&Payload`, and `Payload: AsRef<[u8]>` —
    // hand it directly to avoid a Vec<&[u8]> indirection that confuses
    // the trait inference.
    let Some(first_data_shred) = data_shreds.first() else {
        stats.deshred_errors += 1;
        return None;
    };
    let Some(last_data_shred) = data_shreds.last() else {
        stats.deshred_errors += 1;
        return None;
    };
    let parent_slot = match first_data_shred.parent() {
        Ok(parent) => parent,
        Err(_) => {
            stats.parse_errors += 1;
            return None;
        }
    };
    let first_shred_index = first_data_shred.index();
    let last_shred_index = last_data_shred.index();
    let last_in_slot = data_shreds.iter().any(Shred::last_in_slot);

    let bytes: Vec<u8> = match Shredder::deshred(data_shreds.iter().map(|s| s.payload())) {
        Ok(b) => b,
        Err(_) => {
            stats.deshred_errors += 1;
            return None;
        }
    };

    let entries: Vec<Entry> = match <WincodeVec<Entry, MaxDataShredsLen>>::deserialize(&bytes) {
        Ok(e) => e,
        Err(_) => {
            stats.bincode_errors += 1;
            return None;
        }
    };

    Some(DecodedFecSet {
        slot: key.0,
        parent_slot,
        fec_set_index: key.1,
        first_shred_index,
        last_shred_index,
        last_in_slot,
        entries,
    })
}
