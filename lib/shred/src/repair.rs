use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
    num::NonZeroUsize,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ::metrics::{counter, gauge};
use bincode::Options as _;
use crossbeam_channel::{Sender, TrySendError};
use lazy_lru::LruCache;
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_gossip::{
    cluster_info::ClusterInfo,
    contact_info::{ContactInfo, Protocol},
    ping_pong::{Ping, Pong},
};
use solana_keypair::{Keypair, signable::Signable};
use solana_ledger::{
    shred::{Nonce, ShredType, layout},
    sigverify_shreds::{LruCache as SigverifyLru, verify_shred_cpu},
};
use solana_packet::{PACKET_DATA_SIZE, Packet, PacketFlags};
use solana_pubkey::Pubkey;
use solana_signature::{SIGNATURE_BYTES, Signature};
use solana_signer::Signer;
use thiserror::Error;

use crate::{
    metrics::{
        REPAIR_CANDIDATE_PEERS, REPAIR_DIRECTED_REQUESTS, REPAIR_HEARTBEAT, REPAIR_IN_FLIGHT,
        REPAIR_INSERT_DEPTH, REPAIR_INSERT_DROPPED, REPAIR_LAST_TARGET_FIRST_SLOT,
        REPAIR_LAST_TARGET_LAST_SLOT, REPAIR_LAST_TARGET_MISSING_SHREDS, REPAIR_LAST_TARGET_SLOTS,
        REPAIR_LAST_TARGET_UNKNOWN_SLOTS, REPAIR_NO_PEERS, REPAIR_NONCE_MISMATCHES,
        REPAIR_NONCE_MISSES, REPAIR_PINGS, REPAIR_PONGS, REPAIR_REQUEST_ERRORS, REPAIR_REQUESTS,
        REPAIR_REQUESTS_EXPIRED, REPAIR_REQUESTS_PER_TICK_BUDGET, REPAIR_REQUESTS_SENT_PER_TICK,
        REPAIR_RESPONSES, REPAIR_SIGVERIFY_FAILED, REPAIR_TARGET_HIGHEST_REQUESTS,
        REPAIR_TARGET_MISSING_SHREDS, REPAIR_TARGET_SLOTS, REPAIR_TARGET_UNKNOWN_SLOTS,
        REPAIR_UNVERIFIED_PEERS, REPAIR_VERIFIED_PEERS,
    },
    selection::RepairView,
    sigverify::SharedSlotPubkeys,
    window::{RepairTarget, ShredWindow},
};

const REPAIR_TICK: Duration = Duration::from_millis(100);
const REPAIR_RECV_TIMEOUT: Duration = Duration::from_millis(20);
// Catch-up throughput is bound by *per-peer* rate-limiting, not our total send
// rate: flooding the small set of pong-verified peers (which we prefer) makes
// them throttle us and responses collapse. So spread the budget over a large
// verified pool (VERIFIED_POOL_TARGET) and keep per-peer rate sustainable.
// Duplicate suppression rides on the cooldown + the window's own missing-index
// tracking, so we do NOT scan in_flight per request.
//
// The per-tick send budget therefore *scales with the verified pool*: each
// verified peer gets PER_PEER_REQUESTS_PER_TICK requests/tick (~6 req/s/peer at
// 100 ms ticks, under the ~10/s throttle onset observed on the host), clamped to
// [MIN, MAX]. A fixed 128/tick capped catch-up at ~1.9 slots/s (≈658 shreds/slot
// ÷ 1280 req/s); scaling to a few thousand verified peers lifts the ceiling into
// the 10–15 slots/s range needed to claw back a multi-10k-slot snapshot gap. The
// MAX bound guards the single repair thread's recv+insert path.
const PER_PEER_REQUESTS_PER_TICK: f64 = 0.6;
const MIN_REQUESTS_PER_TICK: usize = 64;
const MAX_REQUESTS_PER_TICK: usize = 2048;
/// Send each missing DATA shred to this many distinct peers per attempt (first
/// response wins). Slot completion is gated by its slowest "tail" shreds — the
/// last few missing, served by peers that are slow or have pruned an hours-old
/// slot. Repair runs far under its per-tick budget (cooldown/unique-key bound,
/// not budget bound) with thousands of idle verified peers, so spending that
/// headroom on redundant requests cuts tail latency → slots complete sooner →
/// repair builds a lead/buffer ahead of replay instead of completing lock-step.
/// Applied to data only; one discovery probe per slot is enough.
const REQUEST_REDUNDANCY: NonZeroUsize = NonZeroUsize::new(3).unwrap();
/// Default for the repair target-slot cap. Tight on purpose: with vote-driven
/// fork choice steering repair onto the confirmed chain
/// (`window.repair_targets` prioritizes confirmed-chain gaps; it no longer
/// reorders by heaviest fork), a small per-tick budget
/// is spent on the likely-canonical fork rather than chasing dead-fork remnants.
const DEFAULT_MAX_REPAIR_TARGET_SLOTS: usize = 128;
/// Default number of unknown slots above root to proactively probe each tick so
/// repair can bootstrap an empty window and drive forward catch-up. Discovery
/// probes are sent BEFORE data-shred requests (see `send_repair_requests`) so a
/// deep backlog of known-incomplete slots is always available to fill the send
/// budget — a greedy lowest-first loop would otherwise spend the whole budget on
/// the bottom few slots and never discover what lies ahead. See
/// `ShredWindow::repair_targets`.
const DEFAULT_FRONTIER_PROBE_SLOTS: usize = 32;
const MAX_MISSING_PER_SLOT: usize = 128;
/// Keep exploring unverified peers until the verified pool reaches this size, so
/// load spreads thinly (each peer throttles us if hit too hard). More verified
/// peers = higher sustainable total request rate = faster catch-up. Mainnet has
/// thousands of repair-capable peers; the pool plateaus at whatever is reachable.
const VERIFIED_POOL_TARGET: usize = 4096;
const REQUEST_COOLDOWN: Duration = Duration::from_millis(500);
// Bound in_flight (and retry a lost request promptly): at high send rates a 20 s
// expiry let in_flight balloon into the 10⁴–10⁵ range, and the per-tick `retain`
// scan over it became thread overhead. Mainnet repair RTT is sub-second; 4 s
// still tolerates a slow (throttled) peer without prematurely dropping it.
const REQUEST_EXPIRATION: Duration = Duration::from_secs(4);
/// How long a peer stays "verified" after it pongs our handshake. Verified peers
/// serve repair requests directly; unverified ones ping-challenge (and drop) the
/// first request, so we route to verified peers whenever we have any.
const VERIFIED_TTL: Duration = Duration::from_secs(600);
const LOG_CADENCE: Duration = Duration::from_secs(10);
/// Rayon pool for response sigverify. The ed25519 verify in `verify_shred_cpu`
/// is lock-free (only the cache lookup briefly locks), so this parallelizes the
/// crypto. Sized like the turbine sigverify stage; during catch-up turbine is
/// out of window so its pool is idle and these cores are free.
const REPAIR_SIGVERIFY_THREADS: usize = 4;
/// Cap on responses drained + sigverified per loop iteration before yielding to
/// the send tick — keeps tick cadence tight under a response flood while still
/// amortizing the rayon dispatch over a worthwhile batch.
const MAX_VERIFY_BATCH: usize = 256;
const REPAIR_PING_TOKEN_SIZE: usize = 32;
const REPAIR_RESPONSE_SERIALIZED_PING_BYTES: usize = 4 + 32 + REPAIR_PING_TOKEN_SIZE + 64;
const SIGVERIFY_CACHE_CAPACITY: usize = 8 * 1024;

#[derive(Clone, Debug)]
pub struct RepairConfig {
    pub port: u16,
    pub validators: Vec<Pubkey>,
    /// How many unknown slots above root the frontier probe may discover per tick
    /// ([`DEFAULT_FRONTIER_PROBE_SLOTS`]).
    pub frontier_probe_slots: usize,
    /// Cap on repair target slots returned per tick (`window.repair_targets`).
    pub max_target_slots: usize,
}

impl RepairConfig {
    /// Steady-state repair (post-hand-off / reuse path): the tuned catch-up
    /// defaults from the throughput work.
    pub fn steady_state(port: u16, validators: Vec<Pubkey>) -> Self {
        Self {
            port,
            validators,
            frontier_probe_slots: DEFAULT_FRONTIER_PROBE_SLOTS,
            max_target_slots: DEFAULT_MAX_REPAIR_TARGET_SLOTS,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairExit {
    Shutdown,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RepairError {
    #[error("repair-to-decode receiver disconnected while live")]
    DecodeDisconnected,
}

pub struct RepairService {
    socket: UdpSocket,
    config: RepairConfig,
    cluster_info: Arc<ClusterInfo>,
    identity: Arc<Keypair>,
    window: ShredWindow,
    slot_pubkeys: SharedSlotPubkeys,
    insert_tx: Sender<Vec<u8>>,
    repair_view: RepairView,
    cache: RwLock<LruCache<(Signature, Pubkey, solana_hash::Hash), ()>>,
}

impl RepairService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: RepairConfig,
        cluster_info: Arc<ClusterInfo>,
        identity: Arc<Keypair>,
        window: ShredWindow,
        slot_pubkeys: SharedSlotPubkeys,
        insert_tx: Sender<Vec<u8>>,
        repair_view: RepairView,
    ) -> std::io::Result<Self> {
        let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), config.port);
        let socket = UdpSocket::bind(bind_addr)?;
        socket.set_read_timeout(Some(REPAIR_RECV_TIMEOUT))?;
        let local_addr = socket.local_addr()?;
        tracing::info!(%local_addr, "repair socket bound");

        Ok(Self {
            socket,
            config,
            cluster_info,
            identity,
            window,
            slot_pubkeys,
            insert_tx,
            repair_view,
            cache: RwLock::new(SigverifyLru::new(SIGVERIFY_CACHE_CAPACITY)),
        })
    }

    pub fn run(self, exit: &AtomicBool) -> Result<RepairExit, RepairError> {
        let Self {
            socket,
            config,
            cluster_info,
            identity,
            window,
            slot_pubkeys,
            insert_tx,
            repair_view,
            cache,
        } = self;
        run_loop(
            socket,
            config,
            cluster_info,
            identity,
            window,
            slot_pubkeys,
            insert_tx,
            repair_view,
            cache,
            exit,
        )
    }
}

// Mirrors agave's `RepairProtocol`. bincode encodes the variant discriminant by
// position, so every variant — including the `Legacy*` ones bm never sends —
// must stay in order for the discriminants of the variants we do send (Pong,
// WindowIndex, HighestWindowIndex) to match the cluster wire format.
#[derive(Debug, Deserialize, Serialize)]
#[allow(dead_code)]
enum RepairProtocol {
    LegacyWindowIndex,
    LegacyHighestWindowIndex,
    LegacyOrphan,
    LegacyWindowIndexWithNonce,
    LegacyHighestWindowIndexWithNonce,
    LegacyOrphanWithNonce,
    LegacyAncestorHashes,
    Pong(Pong),
    WindowIndex {
        header: RepairRequestHeader,
        slot: Slot,
        shred_index: u64,
    },
    HighestWindowIndex {
        header: RepairRequestHeader,
        slot: Slot,
        shred_index: u64,
    },
    Orphan {
        header: RepairRequestHeader,
        slot: Slot,
    },
    AncestorHashes {
        header: RepairRequestHeader,
        slot: Slot,
    },
    ParentAndFecSetCount {
        header: RepairRequestHeader,
        slot: Slot,
        block_id: solana_hash::Hash,
    },
    FecSetRoot {
        header: RepairRequestHeader,
        slot: Slot,
        block_id: solana_hash::Hash,
        fec_set_index: u32,
    },
    WindowIndexForBlockId {
        header: RepairRequestHeader,
        slot: Slot,
        shred_index: u32,
        fec_set_merkle_root: solana_hash::Hash,
        block_id: solana_hash::Hash,
    },
}

#[derive(Debug, Deserialize, Serialize)]
struct RepairRequestHeader {
    signature: Signature,
    sender: Pubkey,
    recipient: Pubkey,
    timestamp: u64,
    nonce: Nonce,
}

#[derive(Debug, Deserialize, Serialize)]
enum RepairResponse {
    Ping(Ping<REPAIR_PING_TOKEN_SIZE>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum RequestKind {
    Window,
    Highest,
    Directed {
        fec_set_root: solana_hash::Hash,
        block_id: solana_hash::Hash,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct RequestKey {
    kind: RequestKind,
    slot: Slot,
    index: u64,
}

struct InflightRequest {
    key: RequestKey,
    peer: SocketAddr,
    expires: Instant,
}

#[derive(Default)]
struct RepairStats {
    requests_sent: u64,
    request_errors: u64,
    no_peers: u64,
    pings: u64,
    pongs: u64,
    responses: u64,
    nonce_misses: u64,
    nonce_mismatches: u64,
    sigverify_failed: u64,
    forwarded: u64,
    insert_dropped: u64,
    target_slots: u64,
    target_unknown_slots: u64,
    target_missing_shreds: u64,
    target_highest_requests: u64,
    last_target_slots: u64,
    last_target_unknown_slots: u64,
    last_target_missing_shreds: u64,
    last_target_first_slot: Slot,
    last_target_last_slot: Slot,
    requests_expired: u64,
    last_requests_budget: u64,
    last_requests_sent: u64,
    last_unverified_peers: u64,
    last_candidate_peers: u64,
    directed_requests: u64,
}

#[allow(clippy::too_many_arguments)]
fn run_loop(
    socket: UdpSocket,
    config: RepairConfig,
    cluster_info: Arc<ClusterInfo>,
    identity: Arc<Keypair>,
    window: ShredWindow,
    slot_pubkeys: SharedSlotPubkeys,
    insert_tx: Sender<Vec<u8>>,
    repair_view: RepairView,
    cache: RwLock<LruCache<(Signature, Pubkey, solana_hash::Hash), ()>>,
    exit: &AtomicBool,
) -> Result<RepairExit, RepairError> {
    let mut in_flight = HashMap::<Nonce, InflightRequest>::new();
    let mut cooldowns = HashMap::<RequestKey, Instant>::new();
    let mut verified = HashMap::<SocketAddr, Instant>::new();
    let mut peer_cursor = 0usize;
    let mut last_tick = Instant::now();
    let mut last_log = Instant::now();
    let mut stats = RepairStats::default();
    let expected_shred_version = cluster_info.my_shred_version();
    let mut buf = [0u8; PACKET_DATA_SIZE];
    let pool = ThreadPoolBuilder::new()
        .num_threads(REPAIR_SIGVERIFY_THREADS)
        .thread_name(|i| format!("bmRepairSv{i:02}"))
        .build()
        .expect("build repair sigverify thread pool");

    while !exit.load(Ordering::Relaxed) {
        counter!(REPAIR_HEARTBEAT).increment(1);
        // Drain the socket into a batch, nonce-matching each response inline
        // (in_flight is single-threaded), then sigverify the whole batch in
        // parallel. The ed25519 verify was the serial cost on this thread;
        // batching it onto the rayon pool keeps response processing from
        // bottlenecking the higher request rates the per-tick peer caching
        // unlocked.
        let mut pending: Vec<Packet> = Vec::new();
        loop {
            match socket.recv_from(&mut buf) {
                Ok((size, from_addr)) => {
                    if let Some(packet) = prepare_response(
                        &socket,
                        &identity,
                        &mut in_flight,
                        &mut cooldowns,
                        &mut verified,
                        &mut stats,
                        &buf[..size],
                        from_addr,
                        expected_shred_version,
                    ) {
                        pending.push(packet);
                    }
                    if pending.len() >= MAX_VERIFY_BATCH {
                        break;
                    }
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    break;
                }
                Err(e) => {
                    tracing::debug!(%e, "repair recv failed");
                    break;
                }
            }
        }

        verify_and_forward_batch(
            pending,
            &pool,
            &slot_pubkeys,
            &cache,
            &insert_tx,
            &mut stats,
        )?;

        let now = Instant::now();
        if now.duration_since(last_tick) >= REPAIR_TICK {
            expire_requests(&mut in_flight, &mut stats, now);
            // GC expired cooldowns per tick, not per log cadence: at full tilt
            // (2048 req/tick) the map otherwise accumulates ~200k stale entries
            // between 10 s sweeps, inflating every try_send_request probe.
            cooldowns.retain(|_, last| last.elapsed() < REQUEST_COOLDOWN);
            send_repair_requests(
                &socket,
                &config,
                &cluster_info,
                &identity,
                &window,
                &repair_view,
                &mut in_flight,
                &mut cooldowns,
                &verified,
                &mut peer_cursor,
                &mut stats,
                now,
            );
            last_tick = now;
        }

        if last_log.elapsed() >= LOG_CADENCE {
            verified.retain(|_, since| since.elapsed() < VERIFIED_TTL);
            counter!(REPAIR_REQUESTS).increment(stats.requests_sent);
            counter!(REPAIR_REQUEST_ERRORS).increment(stats.request_errors);
            counter!(REPAIR_NO_PEERS).increment(stats.no_peers);
            counter!(REPAIR_PINGS).increment(stats.pings);
            counter!(REPAIR_PONGS).increment(stats.pongs);
            counter!(REPAIR_RESPONSES).increment(stats.responses);
            counter!(REPAIR_NONCE_MISSES).increment(stats.nonce_misses);
            counter!(REPAIR_NONCE_MISMATCHES).increment(stats.nonce_mismatches);
            counter!(REPAIR_SIGVERIFY_FAILED).increment(stats.sigverify_failed);
            counter!(REPAIR_INSERT_DROPPED).increment(stats.insert_dropped);
            gauge!(REPAIR_INSERT_DEPTH).set(insert_tx.len() as f64);
            counter!(REPAIR_TARGET_SLOTS).increment(stats.target_slots);
            counter!(REPAIR_TARGET_UNKNOWN_SLOTS).increment(stats.target_unknown_slots);
            counter!(REPAIR_TARGET_MISSING_SHREDS).increment(stats.target_missing_shreds);
            counter!(REPAIR_TARGET_HIGHEST_REQUESTS).increment(stats.target_highest_requests);
            counter!(REPAIR_DIRECTED_REQUESTS).increment(stats.directed_requests);
            gauge!(REPAIR_IN_FLIGHT).set(in_flight.len() as f64);
            gauge!(REPAIR_VERIFIED_PEERS).set(verified.len() as f64);
            gauge!(REPAIR_LAST_TARGET_SLOTS).set(stats.last_target_slots as f64);
            gauge!(REPAIR_LAST_TARGET_UNKNOWN_SLOTS).set(stats.last_target_unknown_slots as f64);
            gauge!(REPAIR_LAST_TARGET_MISSING_SHREDS).set(stats.last_target_missing_shreds as f64);
            gauge!(REPAIR_LAST_TARGET_FIRST_SLOT).set(stats.last_target_first_slot as f64);
            gauge!(REPAIR_LAST_TARGET_LAST_SLOT).set(stats.last_target_last_slot as f64);
            counter!(REPAIR_REQUESTS_EXPIRED).increment(stats.requests_expired);
            gauge!(REPAIR_REQUESTS_PER_TICK_BUDGET).set(stats.last_requests_budget as f64);
            gauge!(REPAIR_REQUESTS_SENT_PER_TICK).set(stats.last_requests_sent as f64);
            gauge!(REPAIR_UNVERIFIED_PEERS).set(stats.last_unverified_peers as f64);
            gauge!(REPAIR_CANDIDATE_PEERS).set(stats.last_candidate_peers as f64);
            tracing::info!(
                requests_sent = stats.requests_sent,
                request_errors = stats.request_errors,
                no_peers = stats.no_peers,
                pings = stats.pings,
                pongs = stats.pongs,
                responses = stats.responses,
                nonce_misses = stats.nonce_misses,
                nonce_mismatches = stats.nonce_mismatches,
                sigverify_failed = stats.sigverify_failed,
                forwarded = stats.forwarded,
                insert_dropped = stats.insert_dropped,
                insert_channel_depth = insert_tx.len(),
                in_flight = in_flight.len(),
                verified_peers = verified.len(),
                target_slots = stats.target_slots,
                target_unknown_slots = stats.target_unknown_slots,
                target_missing_shreds = stats.target_missing_shreds,
                target_highest_requests = stats.target_highest_requests,
                last_target_slots = stats.last_target_slots,
                last_target_unknown_slots = stats.last_target_unknown_slots,
                last_target_missing_shreds = stats.last_target_missing_shreds,
                last_target_first_slot = stats.last_target_first_slot,
                last_target_last_slot = stats.last_target_last_slot,
                requests_expired = stats.requests_expired,
                requests_budget = stats.last_requests_budget,
                requests_sent_tick = stats.last_requests_sent,
                unverified_peers = stats.last_unverified_peers,
                candidate_peers = stats.last_candidate_peers,
                "repair window"
            );
            stats = RepairStats::default();
            last_log = Instant::now();
        }
    }
    Ok(RepairExit::Shutdown)
}

/// Cheap, single-threaded handling of one received datagram: answer a ping
/// challenge (and re-queue that peer's in-flight requests), or nonce-match a
/// shred response against `in_flight`. Returns the packet to sigverify when it's
/// a matched shred response; `None` otherwise. The expensive ed25519 verify is
/// deferred to [`verify_and_insert_batch`] so it can run off this thread.
#[allow(clippy::too_many_arguments)]
fn prepare_response(
    socket: &UdpSocket,
    identity: &Keypair,
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    cooldowns: &mut HashMap<RequestKey, Instant>,
    verified: &mut HashMap<SocketAddr, Instant>,
    stats: &mut RepairStats,
    bytes: &[u8],
    from_addr: SocketAddr,
    expected_shred_version: u16,
) -> Option<Packet> {
    if bytes.len() == REPAIR_RESPONSE_SERIALIZED_PING_BYTES
        && let Ok(RepairResponse::Ping(ping)) = bincode::options()
            .with_limit(bytes.len() as u64)
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize::<RepairResponse>(bytes)
        && ping.verify()
    {
        stats.pings += 1;
        let pong = RepairProtocol::Pong(Pong::new(&ping, identity));
        match bincode::serialize(&pong) {
            Ok(pong) => match socket.send_to(&pong, from_addr) {
                Ok(_) => stats.pongs += 1,
                Err(e) => tracing::debug!(%e, %from_addr, "repair pong send failed"),
            },
            Err(e) => tracing::debug!(%e, "repair pong serialize failed"),
        }
        // The peer dropped the request that triggered this ping. Mark it
        // verified (future requests are served directly) and re-queue the
        // in-flight requests we sent it so the next tick re-sends them —
        // now preferentially to a verified peer.
        verified.insert(from_addr, Instant::now());
        let stale: Vec<Nonce> = in_flight
            .iter()
            .filter(|(_, request)| request.peer == from_addr)
            .map(|(&nonce, _)| nonce)
            .collect();
        for nonce in stale {
            if let Some(request) = in_flight.remove(&nonce) {
                cooldowns.remove(&request.key);
            }
        }
        return None;
    }

    let mut packet = Packet::default();
    if bytes.len() > packet.buffer_mut().len() {
        return None;
    }
    packet.buffer_mut()[..bytes.len()].copy_from_slice(bytes);
    packet.meta_mut().size = bytes.len();
    packet.meta_mut().set_socket_addr(&from_addr);
    packet.meta_mut().flags |= PacketFlags::REPAIR;

    let Some((shred, Some(nonce))) = layout::get_shred_and_repair_nonce((&packet).into()) else {
        return None;
    };
    if !has_expected_shred_version(shred, expected_shred_version) {
        stats.nonce_mismatches += 1;
        return None;
    }
    let shred_slot = layout::get_slot(shred)?;
    let shred_index = layout::get_index(shred).map(u64::from)?;

    let Some(inflight) = in_flight.remove(&nonce) else {
        stats.nonce_misses += 1;
        return None;
    };
    if !inflight.matches(shred, shred_slot, shred_index) {
        stats.nonce_mismatches += 1;
        return None;
    }
    Some(packet)
}

fn has_expected_shred_version(shred: &[u8], expected: u16) -> bool {
    shred
        .get(77..79)
        .map(|bytes| u16::from_le_bytes([bytes[0], bytes[1]]))
        == Some(expected)
}

/// Sigverify a drained batch of nonce-matched responses in parallel, then
/// FORWARD the verified shreds to the decode thread — the single window
/// inserter — over the bounded hand-off channel. Repair no longer touches the
/// window mutex per shred, so a response flood contends a channel (which sheds:
/// a dropped shred is re-requested after the cooldown) instead of the critical
/// section the feed's take_slot needs. Completion signals now come from decode.
fn verify_and_forward_batch(
    pending: Vec<Packet>,
    pool: &ThreadPool,
    slot_pubkeys: &SharedSlotPubkeys,
    cache: &RwLock<LruCache<(Signature, Pubkey, solana_hash::Hash), ()>>,
    insert_tx: &Sender<Vec<u8>>,
    stats: &mut RepairStats,
) -> Result<(), RepairError> {
    if pending.is_empty() {
        return Ok(());
    }
    let leaders = slot_pubkeys.snapshot();
    let verdicts: Vec<bool> = pool.install(|| {
        pending
            .par_iter()
            .map(|packet| verify_shred_cpu(packet.into(), &leaders, cache))
            .collect()
    });

    for (packet, ok) in pending.iter().zip(verdicts) {
        if !ok {
            stats.sigverify_failed += 1;
            continue;
        }
        let Some(shred) = layout::get_shred(packet) else {
            continue;
        };
        stats.responses += 1;
        // Ownership moves with the message (the payload borrows the packet).
        forward_verified_shred(insert_tx, shred.to_vec(), stats)?;
    }
    Ok(())
}

fn forward_verified_shred(
    insert_tx: &Sender<Vec<u8>>,
    shred: Vec<u8>,
    stats: &mut RepairStats,
) -> Result<(), RepairError> {
    match insert_tx.try_send(shred) {
        Ok(()) => stats.forwarded += 1,
        // Full is lossy drop-new: the window remains authoritative and
        // missing-index repair retries after cooldown. Disconnect means the
        // required decode service is gone and cannot be recovered by retry.
        Err(TrySendError::Full(_)) => stats.insert_dropped += 1,
        Err(TrySendError::Disconnected(_)) => {
            counter!(
                crate::metrics::REPAIR_DECODE_DISCONNECTED,
                "side" => "producer",
                "outcome" => "live"
            )
            .increment(1);
            return Err(RepairError::DecodeDisconnected);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn send_repair_requests(
    socket: &UdpSocket,
    config: &RepairConfig,
    cluster_info: &ClusterInfo,
    identity: &Keypair,
    window: &ShredWindow,
    repair_view: &RepairView,
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    cooldowns: &mut HashMap<RequestKey, Instant>,
    verified: &HashMap<SocketAddr, Instant>,
    peer_cursor: &mut usize,
    stats: &mut RepairStats,
    now: Instant,
) {
    // Snapshot the confirmed canonical chain (lock fork choice briefly, clone a
    // small Vec, release) so `repair_targets` can skip cluster-skipped gaps and
    // anchor forward probing above the confirmed tip — instead of re-probing every
    // skipped slot number forever. The two locks never nest: we drop fork choice
    // before `repair_targets` takes the window lock.
    // (The old heaviest_chain_from_root() walk here was dead weight: its result
    // was ignored by repair_targets, and the walk is O(lag-depth) tree hops under
    // the mutex the feed contends — removed by the 2026-07-09 audit.)
    let confirmed_chain: Vec<Slot> = repair_view
        .snapshot()
        .duplicate_confirmed_chain
        .iter()
        .map(|block| block.slot)
        .collect();
    let targets = window.repair_targets(
        config.max_target_slots,
        MAX_MISSING_PER_SLOT,
        config.frontier_probe_slots,
        &confirmed_chain,
    );
    let directed = window
        .identity_repair_targets(config.max_target_slots.saturating_mul(MAX_MISSING_PER_SLOT));
    record_repair_targets(&targets, stats);
    let first_slot = targets
        .first()
        .map(|target| target.slot)
        .into_iter()
        .chain(directed.first().map(|target| target.slot))
        .min();
    let Some(first_slot) = first_slot else {
        return;
    };

    // Build the peer pools ONCE per tick. `repair_peers` takes a CRDS read-lock
    // and clones every matching contact-info; doing that per request (up to
    // REQUESTS_PER_TICK times) was the single-thread send ceiling. Its only
    // slot-dependence is `lowest_slot <= slot`, which is monotonic — so peers
    // returned for the *lowest* target slot also serve every higher target slot,
    // making one query for `first.slot` conservatively correct for the whole tick.
    let pools = build_peer_pools(cluster_info, &config.validators, first_slot, verified);
    if pools.is_empty() {
        stats.no_peers += 1;
        return;
    }

    // Scale the per-tick send budget with the verified pool so per-peer load
    // stays under the throttle onset regardless of pool size. While the pool is
    // still small (bootstrap), MIN keeps exploration flowing to grow it.
    let requests_per_tick = ((pools.verified.len() as f64 * PER_PEER_REQUESTS_PER_TICK) as usize)
        .clamp(MIN_REQUESTS_PER_TICK, MAX_REQUESTS_PER_TICK);

    let mut sent = 0usize;
    let directed_slots: HashSet<Slot> = directed.iter().map(|target| target.slot).collect();

    // Exact BlockId/FEC-root requests are the only repair requests that cannot
    // return a sibling version. Pinned Agave serves these as protocol variant 14.
    for target in &directed {
        if sent >= requests_per_tick {
            break;
        }
        let key = RequestKey {
            kind: RequestKind::Directed {
                fec_set_root: target.fec_set_root,
                block_id: target.block_id.hash(),
            },
            slot: target.slot,
            index: u64::from(target.index),
        };
        let directed_sent = try_send_request(
            socket,
            identity,
            in_flight,
            cooldowns,
            &pools,
            peer_cursor,
            stats,
            now,
            key,
            REQUEST_REDUNDANCY,
        );
        sent += directed_sent;
        stats.directed_requests = stats.directed_requests.saturating_add(directed_sent as u64);
    }

    // Pass 1 — discovery probes FIRST. A `HighestWindowIndex` probe is one cheap
    // request that reveals a slot's `last_index`, promoting it from "unknown" to
    // "known-incomplete" so its data shreds become requestable next tick. Sending
    // these before the (greedy, lowest-first) data requests guarantees the
    // known-incomplete backlog keeps growing deep enough to saturate the budget;
    // otherwise the budget drains on the bottom few slots and discovery stalls.
    for target in &targets {
        if sent >= requests_per_tick {
            break;
        }
        if directed_slots.contains(&target.slot) {
            continue;
        }
        if let Some(index) = target.highest_request_index {
            let key = RequestKey {
                kind: RequestKind::Highest,
                slot: target.slot,
                index,
            };
            sent += try_send_request(
                socket,
                identity,
                in_flight,
                cooldowns,
                &pools,
                peer_cursor,
                stats,
                now,
                key,
                NonZeroUsize::MIN,
            );
        }
    }

    // Pass 2 — missing data shreds, lowest-slot-first (targets are ascending), so
    // the remaining budget concentrates on completing the slots closest to the
    // replay frontier and root advances as fast as possible. Each shred goes to
    // REQUEST_REDUNDANCY peers to beat tail-shred latency (we have idle budget).
    'data: for target in &targets {
        if directed_slots.contains(&target.slot) {
            continue;
        }
        for &index in &target.missing {
            if sent >= requests_per_tick {
                break 'data;
            }
            let key = RequestKey {
                kind: RequestKind::Window,
                slot: target.slot,
                index: u64::from(index),
            };
            sent += try_send_request(
                socket,
                identity,
                in_flight,
                cooldowns,
                &pools,
                peer_cursor,
                stats,
                now,
                key,
                REQUEST_REDUNDANCY,
            );
        }
    }

    // Per-tick budget/effort + peer-pool composition, so the dashboard can tell
    // whether gap-fill is budget-, peer-, or cooldown-bound.
    stats.last_requests_budget = requests_per_tick as u64;
    stats.last_requests_sent = sent as u64;
    stats.last_unverified_peers = pools.unverified.len() as u64;
    stats.last_candidate_peers = (pools.verified.len() + pools.unverified.len()) as u64;
}

/// Send `key` to up to `redundancy` distinct peers (round-robined), each with a
/// fresh nonce so every response nonce-matches. Returns the number of datagrams
/// actually sent. The first response to land inserts the shred; later duplicates
/// are dropped cheaply by the window. Cooldown is stamped once for the key (so it
/// is not re-fanned-out for REQUEST_COOLDOWN), independent of how many peers we
/// reached this attempt.
#[allow(clippy::too_many_arguments)]
fn try_send_request(
    socket: &UdpSocket,
    identity: &Keypair,
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    cooldowns: &mut HashMap<RequestKey, Instant>,
    pools: &PeerPools,
    peer_cursor: &mut usize,
    stats: &mut RepairStats,
    now: Instant,
    key: RequestKey,
    redundancy: NonZeroUsize,
) -> usize {
    if cooldowns
        .get(&key)
        .is_some_and(|last| now.duration_since(*last) < REQUEST_COOLDOWN)
    {
        return 0;
    }

    let mut sent = 0usize;
    for _ in 0..redundancy.get() {
        let Some((peer_id, addr)) = select_from_pools(pools, peer_cursor) else {
            if sent == 0 {
                stats.no_peers += 1;
            }
            break;
        };
        let nonce = fresh_nonce(in_flight, rand::random);
        let request = repair_request(key, identity, peer_id, nonce);
        let bytes = match repair_proto_to_bytes(&request, identity) {
            Ok(bytes) => bytes,
            Err(e) => {
                stats.request_errors += 1;
                tracing::debug!(%e, "repair request serialize failed");
                continue;
            }
        };
        match socket.send_to(&bytes, addr) {
            Ok(_) => {
                in_flight.insert(
                    nonce,
                    InflightRequest {
                        key,
                        peer: addr,
                        expires: now + REQUEST_EXPIRATION,
                    },
                );
                stats.requests_sent += 1;
                sent += 1;
            }
            Err(e) => {
                stats.request_errors += 1;
                tracing::debug!(%e, %addr, "repair request send failed");
            }
        }
    }
    if sent > 0 {
        cooldowns.insert(key, now);
    }
    sent
}

fn record_repair_targets(targets: &[RepairTarget], stats: &mut RepairStats) {
    let target_slots = targets.len() as u64;
    let target_unknown_slots = targets
        .iter()
        .filter(|target| target.highest_request_index == Some(0) && target.missing.is_empty())
        .count() as u64;
    let target_missing_shreds = targets
        .iter()
        .map(|target| target.missing.len() as u64)
        .sum::<u64>();
    let target_highest_requests = targets
        .iter()
        .filter(|target| target.highest_request_index.is_some())
        .count() as u64;

    stats.target_slots = stats.target_slots.saturating_add(target_slots);
    stats.target_unknown_slots = stats
        .target_unknown_slots
        .saturating_add(target_unknown_slots);
    stats.target_missing_shreds = stats
        .target_missing_shreds
        .saturating_add(target_missing_shreds);
    stats.target_highest_requests = stats
        .target_highest_requests
        .saturating_add(target_highest_requests);
    stats.last_target_slots = target_slots;
    stats.last_target_unknown_slots = target_unknown_slots;
    stats.last_target_missing_shreds = target_missing_shreds;
    stats.last_target_first_slot = targets.first().map(|target| target.slot).unwrap_or(0);
    stats.last_target_last_slot = targets.last().map(|target| target.slot).unwrap_or(0);
}

/// Per-tick snapshot of the repair peer set, partitioned by pong-verification so
/// peer selection over the tick's many requests is a cheap index, not a repeated
/// gossip-CRDS scan + clone.
struct PeerPools {
    verified: Vec<(Pubkey, SocketAddr)>,
    unverified: Vec<(Pubkey, SocketAddr)>,
}

impl PeerPools {
    fn is_empty(&self) -> bool {
        self.verified.is_empty() && self.unverified.is_empty()
    }
}

/// Scan gossip for repair-capable peers once and split them into verified /
/// unverified. The expensive part (`repair_peers` locks + clones the CRDS table)
/// happens here, once per tick — see `send_repair_requests`.
fn build_peer_pools(
    cluster_info: &ClusterInfo,
    validators: &[Pubkey],
    slot: Slot,
    verified: &HashMap<SocketAddr, Instant>,
) -> PeerPools {
    let mut peers = contact_info_to_repair_addrs(cluster_info.repair_peers(slot));
    if !validators.is_empty() {
        peers.retain(|(pubkey, _)| validators.contains(pubkey));
        if peers.is_empty() {
            let validators: std::collections::HashSet<_> = validators.iter().copied().collect();
            peers = contact_info_to_repair_addrs(
                cluster_info
                    .all_peers()
                    .into_iter()
                    .map(|(contact_info, _)| contact_info)
                    .filter(|contact_info| validators.contains(contact_info.pubkey()))
                    .collect(),
            );
        }
    }
    let is_verified = |addr: &SocketAddr| {
        verified
            .get(addr)
            .is_some_and(|since| since.elapsed() < VERIFIED_TTL)
    };
    let (verified, unverified) = peers.into_iter().partition(|(_, addr)| is_verified(addr));
    PeerPools {
        verified,
        unverified,
    }
}

/// Round-robin a peer out of the pre-built pools. Prefer pong-verified peers —
/// unverified ones drop the first request and answer with a ping challenge
/// instead of the shred. But keep *growing* the verified pool: until it reaches
/// the target, spend ~1/4 of picks probing unverified peers (each triggers a
/// ping/pong that verifies them). A bigger verified pool lets us spread a higher
/// total request rate thinly enough that no single peer throttles us.
fn select_from_pools(pools: &PeerPools, cursor: &mut usize) -> Option<(Pubkey, SocketAddr)> {
    let explore = pools.verified.is_empty()
        || (pools.verified.len() < VERIFIED_POOL_TARGET && (*cursor).is_multiple_of(4));
    if explore && !pools.unverified.is_empty() {
        let peer = pools.unverified[*cursor % pools.unverified.len()];
        *cursor = cursor.saturating_add(1);
        return Some(peer);
    }

    let pool = if pools.verified.is_empty() {
        &pools.unverified
    } else {
        &pools.verified
    };
    if pool.is_empty() {
        return None;
    }
    let peer = pool[*cursor % pool.len()];
    *cursor = cursor.saturating_add(1);
    Some(peer)
}

fn contact_info_to_repair_addrs(peers: Vec<ContactInfo>) -> Vec<(Pubkey, SocketAddr)> {
    peers
        .into_iter()
        .filter_map(|contact_info| {
            contact_info
                .serve_repair(Protocol::UDP)
                .map(|addr| (*contact_info.pubkey(), addr))
        })
        .collect()
}

fn repair_request(
    key: RequestKey,
    identity: &Keypair,
    recipient: Pubkey,
    nonce: Nonce,
) -> RepairProtocol {
    let header = RepairRequestHeader {
        signature: Signature::default(),
        sender: identity.pubkey(),
        recipient,
        timestamp: unix_timestamp_ms(),
        nonce,
    };
    match key.kind {
        RequestKind::Window => RepairProtocol::WindowIndex {
            header,
            slot: key.slot,
            shred_index: key.index,
        },
        RequestKind::Highest => RepairProtocol::HighestWindowIndex {
            header,
            slot: key.slot,
            shred_index: key.index,
        },
        RequestKind::Directed {
            fec_set_root,
            block_id,
        } => RepairProtocol::WindowIndexForBlockId {
            header,
            slot: key.slot,
            shred_index: key.index.try_into().expect("directed shred index is u32"),
            fec_set_merkle_root: fec_set_root,
            block_id,
        },
    }
}

fn repair_proto_to_bytes(request: &RepairProtocol, keypair: &Keypair) -> bincode::Result<Vec<u8>> {
    let mut payload = bincode::serialize(request)?;
    let signable_data = [&payload[..4], &payload[4 + SIGNATURE_BYTES..]].concat();
    let signature = keypair.sign_message(&signable_data);
    payload[4..4 + SIGNATURE_BYTES].copy_from_slice(signature.as_ref());
    Ok(payload)
}

fn fresh_nonce(
    in_flight: &HashMap<Nonce, InflightRequest>,
    mut next_nonce: impl FnMut() -> Nonce,
) -> Nonce {
    loop {
        let nonce = next_nonce();
        if !in_flight.contains_key(&nonce) {
            return nonce;
        }
    }
}

fn expire_requests(
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    stats: &mut RepairStats,
    now: Instant,
) {
    let before = in_flight.len();
    in_flight.retain(|_, request| now < request.expires);
    stats.requests_expired = stats
        .requests_expired
        .saturating_add((before - in_flight.len()) as u64);
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time before unix epoch")
        .as_millis() as u64
}

impl InflightRequest {
    fn matches(&self, shred: &[u8], slot: Slot, index: u64) -> bool {
        match self.key.kind {
            RequestKind::Window => self.key.slot == slot && self.key.index == index,
            RequestKind::Highest => self.key.slot == slot && index >= self.key.index,
            RequestKind::Directed { fec_set_root, .. } => {
                self.key.slot == slot
                    && self.key.index == index
                    && matches!(layout::get_shred_type(shred), Ok(ShredType::Data))
                    && layout::get_merkle_root(shred) == Some(fec_set_root)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use solana_entry::entry::Entry;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    use solana_net_utils::SocketAddrSpace;
    use solana_signature::Signature;

    use super::*;

    #[test]
    fn repair_service_runs_on_caller_and_observes_shutdown() {
        let identity = Arc::new(Keypair::new());
        let contact_info =
            ClusterInfo::gossip_contact_info(identity.pubkey(), "127.0.0.1:0".parse().unwrap(), 5);
        let cluster_info = Arc::new(ClusterInfo::new(
            contact_info,
            identity.clone(),
            SocketAddrSpace::Global,
        ));
        let dir = std::env::temp_dir().join(format!("bm-repair-service-{}", Pubkey::new_unique()));
        let window = ShredWindow::open(
            &dir,
            crate::WindowConfig {
                ram_slots: 0,
                ram_bytes: 1024,
                identity_disk_bytes: 1024,
            },
            0,
        )
        .unwrap();
        let (insert_tx, _insert_rx) = crossbeam_channel::bounded(1);
        let service = RepairService::new(
            RepairConfig::steady_state(0, Vec::new()),
            cluster_info,
            identity,
            window,
            SharedSlotPubkeys::default(),
            insert_tx,
            RepairView::default(),
        )
        .unwrap();

        assert_eq!(
            service.run(&AtomicBool::new(true)),
            Ok(RepairExit::Shutdown)
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn request_redundancy_is_nonzero() {
        assert_eq!(REQUEST_REDUNDANCY.get(), 3);
    }

    #[test]
    fn repair_decode_full_drops_for_retry_but_disconnect_is_fatal() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            let (tx, rx) = crossbeam_channel::bounded(1);
            tx.send(vec![1]).unwrap();
            let mut stats = RepairStats::default();
            assert_eq!(forward_verified_shred(&tx, vec![2], &mut stats), Ok(()));
            assert_eq!(stats.insert_dropped, 1);

            drop(rx);
            assert_eq!(
                forward_verified_shred(&tx, vec![3], &mut stats),
                Err(RepairError::DecodeDisconnected)
            );
            assert_eq!(stats.insert_dropped, 1);
        });
        let rendered = collector.render();
        assert!(
            rendered.contains(
                "bm_repair_decode_disconnected_total{side=\"producer\",outcome=\"live\"} 1"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn directed_request_uses_agave_variant_fourteen_and_exact_roots() {
        let fec_set_root = Hash::new_unique();
        let block_id = Hash::new_unique();
        let keypair = Keypair::new();
        let request = repair_request(
            RequestKey {
                kind: RequestKind::Directed {
                    fec_set_root,
                    block_id,
                },
                slot: 10,
                index: 3,
            },
            &keypair,
            Pubkey::new_unique(),
            7,
        );
        let bytes = repair_proto_to_bytes(&request, &keypair).unwrap();
        assert_eq!(u32::from_le_bytes(bytes[..4].try_into().unwrap()), 14);
        assert!(matches!(
            request,
            RepairProtocol::WindowIndexForBlockId {
                slot: 10,
                shred_index: 3,
                fec_set_merkle_root: requested_root,
                block_id: requested_block,
                ..
            } if requested_root == fec_set_root && requested_block == block_id
        ));
    }

    #[test]
    fn directed_response_requires_expected_fec_root_and_shred_version() {
        let shredder = Shredder::new(10, 9, 0, 5).unwrap();
        let entries = vec![Entry::new(&Hash::new_unique(), 1, Vec::new())];
        let data = shredder
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new(),
                &entries,
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .0;
        let shred = &data[0];
        let request = InflightRequest {
            key: RequestKey {
                kind: RequestKind::Directed {
                    fec_set_root: shred.merkle_root().unwrap(),
                    block_id: data.last().unwrap().merkle_root().unwrap(),
                },
                slot: 10,
                index: u64::from(shred.index()),
            },
            peer: "127.0.0.1:1".parse().unwrap(),
            expires: Instant::now(),
        };
        assert!(has_expected_shred_version(shred.payload(), 5));
        assert!(!has_expected_shred_version(shred.payload(), 6));
        assert!(request.matches(shred.payload(), 10, u64::from(shred.index())));
        let wrong = InflightRequest {
            key: RequestKey {
                kind: RequestKind::Directed {
                    fec_set_root: Hash::new_unique(),
                    block_id: Hash::new_unique(),
                },
                ..request.key
            },
            ..request
        };
        assert!(!wrong.matches(shred.payload(), 10, u64::from(shred.index())));
    }

    #[test]
    fn fresh_nonce_retries_until_unused() {
        let used = 7;
        let unused = 9;
        let mut in_flight = HashMap::new();
        in_flight.insert(
            used,
            InflightRequest {
                key: RequestKey {
                    kind: RequestKind::Window,
                    slot: 1,
                    index: 0,
                },
                peer: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                expires: Instant::now(),
            },
        );
        let mut attempts = 0;

        let nonce = fresh_nonce(&in_flight, || {
            attempts += 1;
            if attempts <= 9 { used } else { unused }
        });

        assert_eq!(nonce, unused);
        assert_eq!(attempts, 10);
    }

    #[test]
    fn repair_request_signature_offsets_match_agave() {
        let keypair = Keypair::new();
        let recipient = Pubkey::new_unique();
        let request = repair_request(
            RequestKey {
                kind: RequestKind::Window,
                slot: 42,
                index: 7,
            },
            &keypair,
            recipient,
            9,
        );
        let bytes = repair_proto_to_bytes(&request, &keypair).unwrap();
        assert_eq!(bytes.len(), 160);
        assert_eq!(u32::from_le_bytes(bytes[0..4].try_into().unwrap()), 8);

        let signature = Signature::from(<[u8; SIGNATURE_BYTES]>::try_from(&bytes[4..68]).unwrap());
        let signed_data = [&bytes[..4], &bytes[68..]].concat();
        assert!(signature.verify(keypair.pubkey().as_ref(), &signed_data));
        assert_eq!(Pubkey::try_from(&bytes[68..100]).unwrap(), keypair.pubkey());
        assert_eq!(Pubkey::try_from(&bytes[100..132]).unwrap(), recipient);
        assert_eq!(u32::from_le_bytes(bytes[140..144].try_into().unwrap()), 9);
        assert_eq!(u64::from_le_bytes(bytes[144..152].try_into().unwrap()), 42);
        assert_eq!(u64::from_le_bytes(bytes[152..160].try_into().unwrap()), 7);
    }

    #[test]
    fn highest_request_uses_discriminant_nine() {
        let keypair = Keypair::new();
        let request = repair_request(
            RequestKey {
                kind: RequestKind::Highest,
                slot: 42,
                index: 7,
            },
            &keypair,
            Pubkey::new_unique(),
            9,
        );
        let bytes = repair_proto_to_bytes(&request, &keypair).unwrap();
        assert_eq!(bytes.len(), 160);
        assert_eq!(u32::from_le_bytes(bytes[0..4].try_into().unwrap()), 9);
    }

    #[test]
    fn pong_discriminant_is_seven() {
        let keypair = Keypair::new();
        let ping = Ping::<REPAIR_PING_TOKEN_SIZE>::new([1; REPAIR_PING_TOKEN_SIZE], &keypair);
        let pong = RepairProtocol::Pong(Pong::new(&ping, &keypair));
        let bytes = bincode::serialize(&pong).unwrap();
        assert_eq!(u32::from_le_bytes(bytes[0..4].try_into().unwrap()), 7);
    }

    #[test]
    fn inflight_highest_accepts_at_or_above_requested_index() {
        let request = InflightRequest {
            key: RequestKey {
                kind: RequestKind::Highest,
                slot: 10,
                index: 4,
            },
            peer: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            expires: Instant::now(),
        };
        assert!(request.matches(&[], 10, 4));
        assert!(request.matches(&[], 10, 9));
        assert!(!request.matches(&[], 10, 3));
        assert!(!request.matches(&[], 11, 9));
    }
}
