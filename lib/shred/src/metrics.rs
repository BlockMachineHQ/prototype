//! TVU-substrate metric names + descriptions for the shred pipeline (receiver
//! channel, prefilter, sigverify, decode, RAM window, repair). The backend +
//! `/metrics` server live in `bm-metrics`; emission happens via the `metrics`
//! facade at each stage's existing periodic-log cadence.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

// ---- receiver -> prefilter channel ----
pub const RECV_CHANNEL_DEPTH: &str = "bm_shred_recv_channel_depth";
/// Packets the receiver evicted under channel-full backpressure (bridged from
/// solana_streamer's StreamerReceiveStats; previously InfluxDB-only).
pub const RECEIVE_DROPPED: &str = "bm_shred_receive_dropped_total";

// ---- prefilter ----
pub const PREFILTER_PACKETS: &str = "bm_prefilter_packets_total";
pub const PREFILTER_DISCARDED: &str = "bm_prefilter_discarded_total";
pub const PREFILTER_FORWARD_DROPPED: &str = "bm_prefilter_forward_dropped_total";
pub const PREFILTER_DOWNSTREAM_DEPTH: &str = "bm_prefilter_downstream_depth";
pub const PREFILTER_HEARTBEAT: &str = "bm_prefilter_heartbeat_total";
/// Highest shred slot the prefilter has SEEN (pre-window-clamp). Under Jito
/// ingress this is the true live mainnet tip; lag = this - replay frontier.
/// (Since continuous-spool-to-tip the feed keeps the forward window open to
/// `tip + margin`, so live shreds spool at any lag — the old "consumption
/// begins under 1024 slots of lag" behavior is gone.)
pub const INGEST_LIVE_TIP_SLOT: &str = "bm_ingest_live_tip_slot";
/// Shreds discarded for being ABOVE the prefilter window (slot > max_slot).
/// With the forward window tracking `tip + margin`
/// (docs/design/continuous-spool-to-tip.md) this is the far-future spam guard;
/// a sustained nonzero rate means the forward window is NOT tracking the tip.
pub const PREFILTER_SLOT_ABOVE_WINDOW: &str = "bm_prefilter_slot_above_window_total";

// ---- sigverify ----
pub const SIGVERIFY_PACKETS: &str = "bm_sigverify_packets_total";
pub const SIGVERIFY_FAILED: &str = "bm_sigverify_failed_total";
pub const SIGVERIFY_NO_LEADER: &str = "bm_sigverify_no_leader_total";
pub const SIGVERIFY_ALREADY_DISCARDED: &str = "bm_sigverify_already_discarded_total";
pub const SIGVERIFY_FORWARD_DROPPED: &str = "bm_sigverify_forward_dropped_total";
pub const SIGVERIFY_DOWNSTREAM_DEPTH: &str = "bm_sigverify_downstream_depth";
pub const SIGVERIFY_SLOT_PUBKEYS: &str = "bm_sigverify_slot_pubkeys";
pub const SIGVERIFY_HEARTBEAT: &str = "bm_sigverify_heartbeat_total";

// ---- decode ----
pub const DECODE_INSERTED: &str = "bm_decode_inserted_total";
pub const DECODE_COMPLETED: &str = "bm_decode_completed_total";
pub const DECODE_IGNORED: &str = "bm_decode_ignored_total";
pub const DECODE_PARSE_ERRORS: &str = "bm_decode_parse_errors_total";
pub const DECODE_DUPLICATE: &str = "bm_decode_duplicate_total";
pub const DECODE_HEARTBEAT: &str = "bm_decode_heartbeat_total";
pub const WINDOW_WAKEUP_COALESCED: &str = "bm_shred_wakeup_coalesced_total";
pub const WINDOW_STALE_TOKEN: &str = "bm_shred_stale_token_total";
pub const WINDOW_READY_CANDIDATES: &str = "bm_shred_ready_candidates";
pub const WINDOW_READINESS_REVISION: &str = "bm_shred_readiness_revision";

// ---- shred window (emitted from decode's log cadence via accessors) ----
pub const WINDOW_RECOVERED: &str = "bm_shred_window_recovered_total";
pub const WINDOW_INCOMPLETE_SLOTS: &str = "bm_shred_window_incomplete_slots";
pub const WINDOW_COMPLETE_SLOTS: &str = "bm_shred_window_complete_slots";
pub const WINDOW_SPAN_SLOTS: &str = "bm_shred_window_span_slots";
pub const WINDOW_MEMORY_BYTES: &str = "bm_shred_memory_bytes";
pub const WINDOW_MEMORY_LIMIT_BYTES: &str = "bm_shred_memory_limit_bytes";
pub const WINDOW_PAYLOAD_BYTES: &str = "bm_shred_payload_bytes";
pub const WINDOW_FEC_BYTES: &str = "bm_shred_fec_bytes";
pub const WINDOW_METADATA_BYTES: &str = "bm_shred_metadata_bytes_estimate";
pub const WINDOW_RECOVERY_RESERVED_BYTES: &str = "bm_shred_recovery_reserved_bytes";
pub const WINDOW_DECODE_WORKSPACE_RESERVED_BYTES: &str = "bm_shred_decode_workspace_reserved_bytes";
pub const WINDOW_SLOTS: &str = "bm_shred_slots";
pub const WINDOW_FEC_SETS: &str = "bm_shred_fec_sets";
pub const WINDOW_SHREDS: &str = "bm_shred_shreds";
pub const WINDOW_CONFLICTED_SLOTS: &str = "bm_shred_conflicted_slots";
pub const WINDOW_EVICTED: &str = "bm_shred_evicted_total";
pub const WINDOW_CAPACITY_DROPPED: &str = "bm_shred_capacity_dropped_total";
pub const WINDOW_CONFLICTS: &str = "bm_shred_conflicts_total";
pub const WINDOW_STRUCTURAL_REJECTED: &str = "bm_shred_structural_rejected_total";

// ---- repair ----
pub const REPAIR_REQUESTS: &str = "bm_repair_requests_total";
pub const REPAIR_REQUEST_ERRORS: &str = "bm_repair_request_errors_total";
pub const REPAIR_NO_PEERS: &str = "bm_repair_no_peers_total";
pub const REPAIR_PINGS: &str = "bm_repair_pings_total";
pub const REPAIR_PONGS: &str = "bm_repair_pongs_total";
pub const REPAIR_RESPONSES: &str = "bm_repair_responses_total";
pub const REPAIR_NONCE_MISSES: &str = "bm_repair_nonce_misses_total";
pub const REPAIR_NONCE_MISMATCHES: &str = "bm_repair_nonce_mismatches_total";
pub const REPAIR_SIGVERIFY_FAILED: &str = "bm_repair_sigverify_failed_total";
pub const REPAIR_INSERTED: &str = "bm_repair_inserted_total";
pub const REPAIR_COMPLETED: &str = "bm_repair_completed_total";
pub const REPAIR_WINDOW_ERRORS: &str = "bm_repair_window_errors_total";
/// Verified repair shreds dropped at the repair->decode hand-off channel
/// (bounded; full = shed — the shred is re-requested after the cooldown).
pub const REPAIR_INSERT_DROPPED: &str = "bm_repair_insert_dropped_total";
pub const REPAIR_INSERT_DEPTH: &str = "bm_repair_insert_channel_depth";
pub const REPAIR_IN_FLIGHT: &str = "bm_repair_in_flight";
pub const REPAIR_VERIFIED_PEERS: &str = "bm_repair_verified_peers";
pub const REPAIR_HEARTBEAT: &str = "bm_repair_heartbeat_total";
pub const REPAIR_TARGET_SLOTS: &str = "bm_repair_target_slots_total";
pub const REPAIR_TARGET_UNKNOWN_SLOTS: &str = "bm_repair_target_unknown_slots_total";
pub const REPAIR_TARGET_MISSING_SHREDS: &str = "bm_repair_target_missing_shreds_total";
pub const REPAIR_TARGET_HIGHEST_REQUESTS: &str = "bm_repair_target_highest_requests_total";
pub const REPAIR_LAST_TARGET_SLOTS: &str = "bm_repair_last_target_slots";
pub const REPAIR_LAST_TARGET_UNKNOWN_SLOTS: &str = "bm_repair_last_target_unknown_slots";
pub const REPAIR_LAST_TARGET_MISSING_SHREDS: &str = "bm_repair_last_target_missing_shreds";
pub const REPAIR_LAST_TARGET_FIRST_SLOT: &str = "bm_repair_last_target_first_slot";
pub const REPAIR_LAST_TARGET_LAST_SLOT: &str = "bm_repair_last_target_last_slot";
/// In-flight repair requests that timed out unanswered (4s nonce expiry) — a
/// direct repair-effectiveness loss, distinct from nonce_misses (answered late).
pub const REPAIR_REQUESTS_EXPIRED: &str = "bm_repair_requests_expired_total";
/// Per-tick send budget vs requests actually sent. budget≈sent ⇒ budget-bound;
/// sent≪budget ⇒ peer/cooldown-bound (the diagnosis for slow gap-fill).
pub const REPAIR_REQUESTS_PER_TICK_BUDGET: &str = "bm_repair_requests_per_tick_budget";
pub const REPAIR_REQUESTS_SENT_PER_TICK: &str = "bm_repair_requests_sent_per_tick";
/// Per-tick repair peer pool composition (verified count is `bm_repair_verified_peers`).
pub const REPAIR_UNVERIFIED_PEERS: &str = "bm_repair_unverified_peers";
pub const REPAIR_CANDIDATE_PEERS: &str = "bm_repair_candidate_peers";
pub const REPAIR_INVALIDATED: &str = "bm_repair_invalidated_total";
pub const REPAIR_DISCOVERY_CURSOR: &str = "bm_repair_discovery_cursor_slot";

/// Register HELP/TYPE metadata for every shred metric. Call once, after the
/// global recorder is installed.
pub fn describe() {
    describe_gauge!(
        RECV_CHANNEL_DEPTH,
        "Pending PacketBatches in the receiver->prefilter channel"
    );
    describe_counter!(
        RECEIVE_DROPPED,
        "Packets the receiver evicted under channel-full backpressure"
    );

    describe_counter!(PREFILTER_PACKETS, "Packets the prefilter inspected");
    describe_counter!(PREFILTER_DISCARDED, "Packets the prefilter marked discard");
    describe_counter!(
        PREFILTER_FORWARD_DROPPED,
        "Batches dropped forwarding prefilter->sigverify (channel full)"
    );
    describe_gauge!(
        PREFILTER_DOWNSTREAM_DEPTH,
        "Pending batches in the prefilter->sigverify channel"
    );
    describe_counter!(PREFILTER_HEARTBEAT, "Prefilter loop iterations (liveness)");
    describe_gauge!(
        INGEST_LIVE_TIP_SLOT,
        "Highest shred slot the prefilter has seen (true live mainnet tip under Jito ingress); lag = this - replay frontier"
    );
    describe_counter!(
        PREFILTER_SLOT_ABOVE_WINDOW,
        "Shreds discarded for being above the prefilter window (wasted live-tip ingest during catch-up)"
    );

    describe_counter!(SIGVERIFY_PACKETS, "Packets sigverify inspected");
    describe_counter!(SIGVERIFY_FAILED, "Packets that failed shred sigverify");
    describe_counter!(
        SIGVERIFY_NO_LEADER,
        "Packets discarded because the leader map was empty"
    );
    describe_counter!(
        SIGVERIFY_ALREADY_DISCARDED,
        "Packets already discarded upstream"
    );
    describe_counter!(
        SIGVERIFY_FORWARD_DROPPED,
        "Batches dropped forwarding sigverify->decode (channel full)"
    );
    describe_gauge!(
        SIGVERIFY_DOWNSTREAM_DEPTH,
        "Pending batches in the sigverify->decode channel"
    );
    describe_gauge!(SIGVERIFY_SLOT_PUBKEYS, "Size of the live slot->leader map");
    describe_counter!(SIGVERIFY_HEARTBEAT, "Sigverify loop iterations (liveness)");

    describe_counter!(
        DECODE_INSERTED,
        "Shreds inserted into the RAM-only frontier cache via turbine decode"
    );
    describe_counter!(DECODE_COMPLETED, "Slots completed via turbine decode");
    describe_counter!(
        DECODE_IGNORED,
        "Shreds ignored by decode (below root, or coding shred for an already-resolved FEC set)"
    );
    describe_counter!(DECODE_PARSE_ERRORS, "Decode parse/window-insert errors");
    describe_counter!(DECODE_DUPLICATE, "Duplicate shreds seen by decode");
    describe_counter!(DECODE_HEARTBEAT, "Decode loop iterations (liveness)");
    describe_counter!(
        WINDOW_WAKEUP_COALESCED,
        "Readiness revisions coalesced into an already-pending bounded window wake"
    );
    describe_counter!(
        WINDOW_STALE_TOKEN,
        "Candidate tokens rejected after generation or readiness changed"
    );
    describe_gauge!(
        WINDOW_READY_CANDIDATES,
        "Candidates currently present in authoritative ready state"
    );
    describe_gauge!(
        WINDOW_READINESS_REVISION,
        "Monotone revision of the authoritative candidate readiness set"
    );

    describe_counter!(
        WINDOW_RECOVERED,
        "Data shreds reconstructed by FEC recovery"
    );
    describe_gauge!(
        WINDOW_INCOMPLETE_SLOTS,
        "Incomplete slots above root (repair backlog)"
    );
    describe_gauge!(
        WINDOW_COMPLETE_SLOTS,
        "Complete slots above root (replay-ready backlog; bootstrap gap-closure signal)"
    );
    describe_gauge!(
        WINDOW_SPAN_SLOTS,
        "Highest tracked slot minus root (window span)"
    );
    describe_gauge!(
        WINDOW_MEMORY_BYTES,
        "Total logically charged shred-cache bytes"
    );
    describe_gauge!(
        WINDOW_MEMORY_LIMIT_BYTES,
        "Configured hard shred-cache byte limit"
    );
    describe_gauge!(WINDOW_PAYLOAD_BYTES, "Primary data payload capacities");
    describe_gauge!(WINDOW_FEC_BYTES, "Retained coding-shred payload capacities");
    describe_gauge!(
        WINDOW_METADATA_BYTES,
        "Conservative tracked metadata estimate"
    );
    describe_gauge!(
        WINDOW_RECOVERY_RESERVED_BYTES,
        "Fixed recovery workspace reservation"
    );
    describe_gauge!(
        WINDOW_DECODE_WORKSPACE_RESERVED_BYTES,
        "Fixed selected plus harvest deshred/entry-decode workspace reservation"
    );
    describe_gauge!(WINDOW_SLOTS, "Tracked shred-cache slots");
    describe_gauge!(WINDOW_FEC_SETS, "Tracked shred-cache FEC sets");
    describe_gauge!(WINDOW_SHREDS, "Retained shred records");
    describe_gauge!(
        WINDOW_CONFLICTED_SLOTS,
        "Retained ambiguous slot tombstones"
    );
    describe_counter!(
        WINDOW_EVICTED,
        "Whole slots evicted under hard capacity pressure"
    );
    describe_counter!(
        WINDOW_CAPACITY_DROPPED,
        "Incoming shreds dropped because no less valuable victim was available"
    );
    describe_counter!(WINDOW_CONFLICTS, "Coherent-candidate conflicts detected");
    describe_counter!(
        WINDOW_STRUCTURAL_REJECTED,
        "Structurally invalid shreds rejected before mutation"
    );

    describe_counter!(REPAIR_REQUESTS, "Repair requests sent");
    describe_counter!(
        REPAIR_REQUEST_ERRORS,
        "Repair request send/serialize errors"
    );
    describe_counter!(REPAIR_NO_PEERS, "Repair ticks with no usable peer");
    describe_counter!(REPAIR_PINGS, "Repair ping challenges received");
    describe_counter!(REPAIR_PONGS, "Repair pongs sent");
    describe_counter!(REPAIR_RESPONSES, "Verified repair shred responses");
    describe_counter!(
        REPAIR_NONCE_MISSES,
        "Repair responses with no matching in-flight nonce"
    );
    describe_counter!(
        REPAIR_NONCE_MISMATCHES,
        "Repair responses whose shred did not match the nonce"
    );
    describe_counter!(
        REPAIR_SIGVERIFY_FAILED,
        "Repair responses that failed sigverify"
    );
    describe_counter!(
        REPAIR_INSERTED,
        "Repair-sourced shreds inserted into the window (by decode — the single window inserter)"
    );
    describe_counter!(
        REPAIR_COMPLETED,
        "Slots completed via repair-sourced shreds"
    );
    describe_counter!(
        REPAIR_WINDOW_ERRORS,
        "Window insert errors for repair-sourced shreds"
    );
    describe_counter!(
        REPAIR_INSERT_DROPPED,
        "Verified repair shreds dropped at the bounded repair->decode channel (shed under flood; re-requested after cooldown)"
    );
    describe_gauge!(
        REPAIR_INSERT_DEPTH,
        "Pending verified shreds in the repair->decode channel"
    );
    describe_gauge!(REPAIR_IN_FLIGHT, "In-flight repair requests");
    describe_gauge!(REPAIR_VERIFIED_PEERS, "Pong-verified repair peers");
    describe_counter!(
        REPAIR_INVALIDATED,
        "Repair request/cooldown state invalidated by eviction, journal overrun, or stale response"
    );
    describe_gauge!(
        REPAIR_DISCOVERY_CURSOR,
        "Persistent widening repair discovery cursor"
    );
    describe_counter!(REPAIR_HEARTBEAT, "Repair loop iterations (liveness)");
    describe_counter!(
        REPAIR_TARGET_SLOTS,
        "Repair target slots selected across repair ticks"
    );
    describe_counter!(
        REPAIR_TARGET_UNKNOWN_SLOTS,
        "Unknown frontier-probe slots selected as repair targets"
    );
    describe_counter!(
        REPAIR_TARGET_MISSING_SHREDS,
        "Missing WindowIndex shreds selected as repair targets"
    );
    describe_counter!(
        REPAIR_TARGET_HIGHEST_REQUESTS,
        "HighestWindowIndex repair requests selected from targets"
    );
    describe_gauge!(
        REPAIR_LAST_TARGET_SLOTS,
        "Repair target slot count on the latest repair tick"
    );
    describe_gauge!(
        REPAIR_LAST_TARGET_UNKNOWN_SLOTS,
        "Unknown frontier-probe slot count on the latest repair tick"
    );
    describe_gauge!(
        REPAIR_LAST_TARGET_MISSING_SHREDS,
        "Missing WindowIndex shred count on the latest repair tick"
    );
    describe_gauge!(
        REPAIR_LAST_TARGET_FIRST_SLOT,
        "Lowest repair target slot on the latest repair tick"
    );
    describe_gauge!(
        REPAIR_LAST_TARGET_LAST_SLOT,
        "Highest repair target slot on the latest repair tick"
    );
    describe_counter!(
        REPAIR_REQUESTS_EXPIRED,
        "In-flight repair requests that timed out unanswered (nonce expiry)"
    );
    describe_gauge!(
        REPAIR_REQUESTS_PER_TICK_BUDGET,
        "Per-tick repair send budget (pool-scaled); vs sent shows if repair is budget-bound"
    );
    describe_gauge!(
        REPAIR_REQUESTS_SENT_PER_TICK,
        "Repair requests actually sent on the latest tick"
    );
    describe_gauge!(
        REPAIR_UNVERIFIED_PEERS,
        "Unverified repair peers in the latest tick's pool"
    );
    describe_gauge!(
        REPAIR_CANDIDATE_PEERS,
        "Total repair-capable peers (verified + unverified) in the latest tick's pool"
    );
}
