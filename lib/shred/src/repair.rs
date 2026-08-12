use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ::metrics::{counter, gauge};
use bincode::Options as _;
use crossbeam_channel::Sender;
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
    shred::{Nonce, layout},
    sigverify_shreds::{LruCache as SigverifyLru, verify_shred_cpu},
};
use solana_packet::{PACKET_DATA_SIZE, Packet, PacketFlags};
use solana_pubkey::Pubkey;
use solana_signature::{SIGNATURE_BYTES, Signature};
use solana_signer::Signer;

use crate::{
    RepairInsert,
    fork_choice::ForkChoice,
    metrics::{
        REPAIR_CANDIDATE_PEERS, REPAIR_DISCOVERY_CURSOR, REPAIR_HEARTBEAT, REPAIR_IN_FLIGHT,
        REPAIR_INSERT_DEPTH, REPAIR_INSERT_DROPPED, REPAIR_INVALIDATED,
        REPAIR_LAST_TARGET_FIRST_SLOT, REPAIR_LAST_TARGET_LAST_SLOT,
        REPAIR_LAST_TARGET_MISSING_SHREDS, REPAIR_LAST_TARGET_SLOTS,
        REPAIR_LAST_TARGET_UNKNOWN_SLOTS, REPAIR_NO_PEERS, REPAIR_NONCE_MISMATCHES,
        REPAIR_NONCE_MISSES, REPAIR_PINGS, REPAIR_PONGS, REPAIR_REQUEST_ERRORS, REPAIR_REQUESTS,
        REPAIR_REQUESTS_EXPIRED, REPAIR_REQUESTS_PER_TICK_BUDGET, REPAIR_REQUESTS_SENT_PER_TICK,
        REPAIR_RESPONSES, REPAIR_SIGVERIFY_FAILED, REPAIR_TARGET_HIGHEST_REQUESTS,
        REPAIR_TARGET_MISSING_SHREDS, REPAIR_TARGET_SLOTS, REPAIR_TARGET_UNKNOWN_SLOTS,
        REPAIR_UNVERIFIED_PEERS, REPAIR_VERIFIED_PEERS,
    },
    sigverify::SharedSlotPubkeys,
    window::{Eviction, RepairTargets, ShredWindow, WindowError},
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
const DISCOVERY_BUDGET_DIVISOR: usize = 8;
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

#[allow(clippy::too_many_arguments)]
pub fn spawn(
    config: RepairConfig,
    cluster_info: Arc<ClusterInfo>,
    identity: Arc<Keypair>,
    window: ShredWindow,
    slot_pubkeys: SharedSlotPubkeys,
    insert_tx: Sender<RepairInsert>,
    fork_choice: Arc<Mutex<ForkChoice>>,
    exit: Arc<AtomicBool>,
) -> std::io::Result<JoinHandle<()>> {
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), config.port);
    let socket = UdpSocket::bind(bind_addr)?;
    socket.set_read_timeout(Some(REPAIR_RECV_TIMEOUT))?;
    let local_addr = socket.local_addr()?;
    tracing::info!(%local_addr, "repair socket bound");

    let cache = RwLock::new(SigverifyLru::new(SIGVERIFY_CACHE_CAPACITY));

    Builder::new()
        .name("bmRepair".into())
        .spawn(move || {
            run(
                socket,
                config,
                cluster_info,
                identity,
                window,
                slot_pubkeys,
                insert_tx,
                fork_choice,
                cache,
                exit,
            )
        })
        .map_err(|e| std::io::Error::other(format!("spawn repair: {e}")))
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct RequestKey {
    kind: RequestKind,
    slot: Slot,
    index: u64,
    generation: u64,
}

struct InflightRequest {
    key: RequestKey,
    peer: SocketAddr,
    expires: Instant,
}

struct PendingResponse {
    packet: Packet,
    expected_generation: u64,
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
    invalidated_eviction: u64,
    invalidated_overrun: u64,
}

#[allow(clippy::too_many_arguments)]
fn run(
    socket: UdpSocket,
    config: RepairConfig,
    cluster_info: Arc<ClusterInfo>,
    identity: Arc<Keypair>,
    window: ShredWindow,
    slot_pubkeys: SharedSlotPubkeys,
    insert_tx: Sender<RepairInsert>,
    fork_choice: Arc<Mutex<ForkChoice>>,
    cache: RwLock<LruCache<(Signature, Pubkey, solana_hash::Hash), ()>>,
    exit: Arc<AtomicBool>,
) {
    let mut in_flight = HashMap::<Nonce, InflightRequest>::new();
    let mut cooldowns = HashMap::<RequestKey, Instant>::new();
    let mut verified = HashMap::<SocketAddr, Instant>::new();
    let mut peer_cursor = 0usize;
    let mut eviction_cursor = window.eviction_revision();
    let mut discovery_cursor = window.root().saturating_add(1);
    let mut last_tick = Instant::now();
    let mut last_log = Instant::now();
    let mut stats = RepairStats::default();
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
        drain_evictions(
            &window,
            &mut eviction_cursor,
            &mut in_flight,
            &mut cooldowns,
            &mut stats,
        );
        let mut pending: Vec<PendingResponse> = Vec::new();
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
        );

        let now = Instant::now();
        if now.duration_since(last_tick) >= REPAIR_TICK {
            // Decode may have admitted a response and evicted a generation while
            // this thread drained/sigverified the socket batch. Reconcile again
            // immediately before deriving authoritative targets.
            drain_evictions(
                &window,
                &mut eviction_cursor,
                &mut in_flight,
                &mut cooldowns,
                &mut stats,
            );
            expire_requests(&mut in_flight, &mut stats, now);
            // GC expired cooldowns per tick, not per log cadence: at full tilt
            // (2048 req/tick) the map otherwise accumulates ~200k stale entries
            // between 10 s sweeps, inflating every try_send_request probe.
            cooldowns.retain(|_, last| last.elapsed() < REQUEST_COOLDOWN);
            let response_headroom = response_headroom(
                insert_tx
                    .capacity()
                    .expect("repair insert channel is bounded"),
                insert_tx.len(),
                in_flight.len(),
            );
            send_repair_requests(
                &socket,
                &config,
                &cluster_info,
                &identity,
                &window,
                &fork_choice,
                &mut in_flight,
                &mut cooldowns,
                &verified,
                &mut peer_cursor,
                &mut discovery_cursor,
                &mut stats,
                now,
                response_headroom,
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
            counter!(REPAIR_INVALIDATED, "cause" => "eviction")
                .increment(stats.invalidated_eviction);
            counter!(REPAIR_INVALIDATED, "cause" => "journal_overrun")
                .increment(stats.invalidated_overrun);
            gauge!(REPAIR_DISCOVERY_CURSOR).set(discovery_cursor as f64);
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
                invalidated_eviction = stats.invalidated_eviction,
                invalidated_overrun = stats.invalidated_overrun,
                discovery_cursor,
                "repair window"
            );
            stats = RepairStats::default();
            last_log = Instant::now();
        }
    }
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
) -> Option<PendingResponse> {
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
    let shred_slot = layout::get_slot(shred)?;
    let shred_index = layout::get_index(shred).map(u64::from)?;

    let Some(inflight) = in_flight.remove(&nonce) else {
        stats.nonce_misses += 1;
        return None;
    };
    if !inflight.matches(shred_slot, shred_index) {
        stats.nonce_mismatches += 1;
        return None;
    }
    Some(PendingResponse {
        packet,
        expected_generation: inflight.key.generation,
    })
}

/// Sigverify a drained batch of nonce-matched responses in parallel, then
/// FORWARD the verified shreds to the decode thread — the single window
/// inserter — over the bounded hand-off channel. Repair no longer touches the
/// window mutex per shred, so a response flood contends a channel (which sheds:
/// a dropped shred is re-requested after the cooldown) instead of the critical
/// section the feed's take_slot needs. Completion signals now come from decode.
fn verify_and_forward_batch(
    pending: Vec<PendingResponse>,
    pool: &ThreadPool,
    slot_pubkeys: &SharedSlotPubkeys,
    cache: &RwLock<LruCache<(Signature, Pubkey, solana_hash::Hash), ()>>,
    insert_tx: &Sender<RepairInsert>,
    stats: &mut RepairStats,
) {
    if pending.is_empty() {
        return;
    }
    let leaders = slot_pubkeys.snapshot();
    let verdicts: Vec<bool> = pool.install(|| {
        pending
            .par_iter()
            .map(|response| verify_shred_cpu((&response.packet).into(), &leaders, cache))
            .collect()
    });

    for (response, ok) in pending.iter().zip(verdicts) {
        if !ok {
            stats.sigverify_failed += 1;
            continue;
        }
        let Some(shred) = layout::get_shred(&response.packet) else {
            continue;
        };
        stats.responses += 1;
        // Ownership moves with the message (the payload borrows the packet).
        match insert_tx.try_send(RepairInsert {
            payload: shred.to_vec(),
            expected_generation: Some(response.expected_generation),
        }) {
            Ok(()) => stats.forwarded += 1,
            // Full or disconnected: shed. Best-effort transport by design —
            // the window's missing-index tracking re-requests after cooldown.
            Err(_) => stats.insert_dropped += 1,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn send_repair_requests(
    socket: &UdpSocket,
    config: &RepairConfig,
    cluster_info: &ClusterInfo,
    identity: &Keypair,
    window: &ShredWindow,
    fork_choice: &Mutex<ForkChoice>,
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    cooldowns: &mut HashMap<RequestKey, Instant>,
    verified: &HashMap<SocketAddr, Instant>,
    peer_cursor: &mut usize,
    discovery_cursor: &mut Slot,
    stats: &mut RepairStats,
    now: Instant,
    response_headroom: usize,
) {
    // Snapshot the confirmed canonical chain (lock fork choice briefly, clone a
    // small Vec, release) so `repair_targets` can skip cluster-skipped gaps and
    // anchor forward probing above the confirmed tip — instead of re-probing every
    // skipped slot number forever. The two locks never nest: we drop fork choice
    // before `repair_targets` takes the window lock.
    // (The old heaviest_chain_from_root() walk here was dead weight: its result
    // was ignored by repair_targets, and the walk is O(lag-depth) tree hops under
    // the mutex the feed contends — removed by the 2026-07-09 audit.)
    let confirmed_chain = fork_choice.lock().unwrap().confirmed_chain_from_root();
    let targets = window.repair_targets(
        config.max_target_slots,
        MAX_MISSING_PER_SLOT,
        config.frontier_probe_slots,
        *discovery_cursor,
        &confirmed_chain,
    );
    *discovery_cursor = targets.next_discovery_cursor;
    record_repair_targets(&targets, stats);
    let Some(first) = targets.urgent.first().or_else(|| targets.discovery.first()) else {
        return;
    };

    // Build the peer pools ONCE per tick. `repair_peers` takes a CRDS read-lock
    // and clones every matching contact-info; doing that per request (up to
    // REQUESTS_PER_TICK times) was the single-thread send ceiling. Its only
    // slot-dependence is `lowest_slot <= slot`, which is monotonic — so peers
    // returned for the *lowest* target slot also serve every higher target slot,
    // making one query for `first.slot` conservatively correct for the whole tick.
    let pools = build_peer_pools(cluster_info, &config.validators, first.slot, verified);
    if pools.is_empty() {
        stats.no_peers += 1;
        return;
    }

    // Scale the per-tick send budget with the verified pool so per-peer load
    // stays under the throttle onset regardless of pool size. While the pool is
    // still small (bootstrap), MIN keeps exploration flowing to grow it.
    let requests_per_tick = ((pools.verified.len() as f64 * PER_PEER_REQUESTS_PER_TICK) as usize)
        .clamp(MIN_REQUESTS_PER_TICK, MAX_REQUESTS_PER_TICK)
        .min(response_headroom);
    stats.last_requests_budget = requests_per_tick as u64;
    stats.last_unverified_peers = pools.unverified.len() as u64;
    stats.last_candidate_peers = (pools.verified.len() + pools.unverified.len()) as u64;
    if requests_per_tick == 0 {
        stats.last_requests_sent = 0;
        return;
    }

    let (urgent_budget, discovery_budget) = split_request_budget(
        requests_per_tick,
        !targets.urgent.is_empty(),
        !targets.discovery.is_empty(),
    );
    let mut discovery_sent = 0usize;

    // Pass 1 — discovery probes FIRST. A `HighestWindowIndex` probe is one cheap
    // request that reveals a slot's `last_index`, promoting it from "unknown" to
    // "known-incomplete" so its data shreds become requestable next tick. Sending
    // these before the (greedy, lowest-first) data requests guarantees the
    // known-incomplete backlog keeps growing deep enough to saturate the budget;
    // otherwise the budget drains on the bottom few slots and discovery stalls.
    for target in &targets.discovery {
        if discovery_sent >= discovery_budget {
            break;
        }
        if let Some(index) = target.highest_request_index {
            let key = RequestKey {
                kind: RequestKind::Highest,
                slot: target.slot,
                index,
                generation: target.generation,
            };
            discovery_sent += try_send_request(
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
    let mut urgent_sent = 0usize;
    for target in &targets.urgent {
        if urgent_sent >= urgent_budget {
            break;
        }
        if let Some(index) = target.highest_request_index {
            let key = RequestKey {
                kind: RequestKind::Highest,
                slot: target.slot,
                index,
                generation: target.generation,
            };
            urgent_sent += try_send_request(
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
    'data: for target in &targets.urgent {
        for &index in &target.missing {
            if urgent_sent >= urgent_budget {
                break 'data;
            }
            let key = RequestKey {
                kind: RequestKind::Window,
                slot: target.slot,
                index: u64::from(index),
                generation: target.generation,
            };
            urgent_sent += try_send_request(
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
    stats.last_requests_sent = (urgent_sent + discovery_sent) as u64;
}

fn response_headroom(channel_capacity: usize, queued: usize, in_flight: usize) -> usize {
    channel_capacity.saturating_sub(queued.saturating_add(in_flight))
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

fn record_repair_targets(targets: &RepairTargets, stats: &mut RepairStats) {
    let all = targets.urgent.iter().chain(&targets.discovery);
    let collected: Vec<_> = all.collect();
    let target_slots = collected.len() as u64;
    let target_unknown_slots = collected
        .iter()
        .filter(|target| target.highest_request_index == Some(0) && target.missing.is_empty())
        .count() as u64;
    let target_missing_shreds = collected
        .iter()
        .map(|target| target.missing.len() as u64)
        .sum::<u64>();
    let target_highest_requests = collected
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
    stats.last_target_first_slot = collected
        .iter()
        .map(|target| target.slot)
        .min()
        .unwrap_or(0);
    stats.last_target_last_slot = collected
        .iter()
        .map(|target| target.slot)
        .max()
        .unwrap_or(0);
}

fn split_request_budget(total: usize, urgent: bool, discovery: bool) -> (usize, usize) {
    match (urgent, discovery) {
        (true, true) => {
            let discovery = (total / DISCOVERY_BUDGET_DIVISOR).max(1);
            (total - discovery, discovery)
        }
        (true, false) => (total, 0),
        (false, true) => (0, total),
        (false, false) => (0, 0),
    }
}

fn drain_evictions(
    window: &ShredWindow,
    cursor: &mut u64,
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    cooldowns: &mut HashMap<RequestKey, Instant>,
    stats: &mut RepairStats,
) {
    match window.evictions_since(*cursor) {
        Ok(batch) => {
            for eviction in &batch.evictions {
                invalidate_eviction(*eviction, in_flight, cooldowns, stats);
            }
            *cursor = batch.revision;
        }
        Err(WindowError::EvictionCursorOverrun { .. }) => {
            stats.invalidated_overrun = stats
                .invalidated_overrun
                .saturating_add((in_flight.len() + cooldowns.len()).max(1) as u64);
            in_flight.clear();
            cooldowns.clear();
            *cursor = window.eviction_revision();
        }
        Err(error) => tracing::error!(%error, "repair eviction journal read failed"),
    }
}

fn invalidate_eviction(
    eviction: Eviction,
    in_flight: &mut HashMap<Nonce, InflightRequest>,
    cooldowns: &mut HashMap<RequestKey, Instant>,
    stats: &mut RepairStats,
) {
    let matches =
        |key: &RequestKey| key.slot == eviction.slot && key.generation == eviction.generation;
    let before = in_flight.len() + cooldowns.len();
    in_flight.retain(|_, request| !matches(&request.key));
    cooldowns.retain(|key, _| !matches(key));
    stats.invalidated_eviction = stats
        .invalidated_eviction
        .saturating_add((before - in_flight.len() - cooldowns.len()) as u64);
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
    fn matches(&self, slot: Slot, index: u64) -> bool {
        match self.key.kind {
            RequestKind::Window => self.key.slot == slot && self.key.index == index,
            RequestKind::Highest => self.key.slot == slot && index >= self.key.index,
        }
    }
}

#[cfg(test)]
mod tests {
    use solana_signature::Signature;

    use super::*;

    #[test]
    fn request_redundancy_is_nonzero() {
        assert_eq!(REQUEST_REDUNDANCY.get(), 3);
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
                    generation: 1,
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
                generation: 9,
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
                generation: 9,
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
                generation: 3,
            },
            peer: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            expires: Instant::now(),
        };
        assert!(request.matches(10, 4));
        assert!(request.matches(10, 9));
        assert!(!request.matches(10, 3));
        assert!(!request.matches(11, 9));
    }

    #[test]
    fn quotas_reserve_progress_for_urgent_and_discovery() {
        assert_eq!(split_request_budget(64, true, true), (56, 8));
        assert_eq!(split_request_budget(64, true, false), (64, 0));
        assert_eq!(split_request_budget(64, false, true), (0, 64));
    }

    #[test]
    fn response_debt_caps_new_requests_to_decode_headroom() {
        assert_eq!(response_headroom(32_768, 4_096, 8_192), 20_480);
        assert_eq!(response_headroom(32_768, 16_384, 16_384), 0);
        assert_eq!(response_headroom(32_768, 30_000, 10_000), 0);
    }

    #[test]
    fn eviction_invalidates_matching_generation_only() {
        let now = Instant::now();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
        let old = RequestKey {
            kind: RequestKind::Window,
            slot: 42,
            index: 7,
            generation: 3,
        };
        let current = RequestKey {
            generation: 4,
            ..old
        };
        let mut in_flight = HashMap::from([
            (
                1,
                InflightRequest {
                    key: old,
                    peer: addr,
                    expires: now,
                },
            ),
            (
                2,
                InflightRequest {
                    key: current,
                    peer: addr,
                    expires: now,
                },
            ),
        ]);
        let mut cooldowns = HashMap::from([(old, now), (current, now)]);
        let mut stats = RepairStats::default();
        invalidate_eviction(
            Eviction {
                slot: 42,
                fec_set_index: None,
                generation: 3,
                cause: crate::window::EvictionCause::Memory,
                revision: 1,
            },
            &mut in_flight,
            &mut cooldowns,
            &mut stats,
        );
        assert_eq!(in_flight.len(), 1);
        assert_eq!(cooldowns.len(), 1);
        assert_eq!(in_flight[&2].key.generation, 4);
        assert_eq!(stats.invalidated_eviction, 2);
    }

    #[test]
    fn journal_overrun_clears_all_local_belief() {
        let config = crate::window::WindowConfig {
            memory_bytes: 512 * 1024 * 1024,
            max_slots: 1,
            max_fec_sets: 8,
            max_shreds: 64,
            max_conflicts: 1,
            repair_channel_shreds: 1,
        };
        let window = ShredWindow::new(config, 0).unwrap();
        // Directly seed a stale cursor older than the journal. The window test
        // covers generation of the overrun; this test pins repair's reset action.
        let mut cursor = 0;
        let key = RequestKey {
            kind: RequestKind::Window,
            slot: 1,
            index: 0,
            generation: 0,
        };
        let now = Instant::now();
        let mut in_flight = HashMap::from([(
            1,
            InflightRequest {
                key,
                peer: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
                expires: now,
            },
        )]);
        let mut cooldowns = HashMap::from([(key, now)]);
        let mut stats = RepairStats::default();
        window.force_eviction_journal_overrun();
        drain_evictions(
            &window,
            &mut cursor,
            &mut in_flight,
            &mut cooldowns,
            &mut stats,
        );
        assert!(in_flight.is_empty());
        assert!(cooldowns.is_empty());
        assert_eq!(cursor, 100);
        assert_eq!(stats.invalidated_overrun, 2);
    }
}
