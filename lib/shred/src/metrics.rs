//! TVU-substrate metric names + descriptions for the shred pipeline (receiver
//! channel, prefilter, sigverify, decode, disk window, repair). The backend +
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
pub const DECODE_COMPLETION_DROPPED: &str = "bm_decode_completion_dropped_total";
pub const DECODE_COMPLETION_DISCONNECTED: &str = "bm_decode_completion_disconnected_total";
pub const DECODE_COMPLETION_DEPTH: &str = "bm_decode_completion_depth";
pub const DECODE_HEARTBEAT: &str = "bm_decode_heartbeat_total";

// ---- shred window (emitted from decode's log cadence via accessors) ----
/// On-disk (spilled Zone C prefetch-overflow) bytes.
pub const WINDOW_BYTES: &str = "bm_shred_window_bytes";
pub const WINDOW_RECOVERED: &str = "bm_shred_window_recovered_total";
pub const WINDOW_INCOMPLETE_SLOTS: &str = "bm_shred_window_incomplete_slots";
pub const WINDOW_COMPLETE_SLOTS: &str = "bm_shred_window_complete_slots";
pub const WINDOW_SPAN_SLOTS: &str = "bm_shred_window_span_slots";
// ---- frontier-anchored resident ring (Zone H / Zone C) ----
/// RAM-resident payload bytes (Zone H working set + un-spilled Zone C headroom).
pub const WINDOW_RESIDENT_BYTES: &str = "bm_shred_resident_bytes";
/// Count of RAM-resident slots.
pub const WINDOW_RESIDENT_SLOTS: &str = "bm_shred_zone_h_resident_slots";
/// Zone C → Zone H promotions (disk→RAM prefetch as the frontier advances).
pub const WINDOW_PROMOTIONS: &str = "bm_shred_promotions_total";
/// `take_slot` reads that faulted to disk for a not-yet-promoted Zone-H slot
/// (a promotion race). Nonzero ⇒ `--shred-ram-slots` too small for the lag.
pub const WINDOW_PREFETCH_FAULTS: &str = "bm_shred_prefetch_faults_total";
pub const SELECTION_GOSSIP_DEFERRED: &str = "bm_selection_gossip_deferred_total";
pub const SELECTION_GOSSIP_EXPIRED: &str = "bm_selection_gossip_expired_total";
pub const SELECTION_GOSSIP_EVICTED: &str = "bm_selection_gossip_evicted_total";
pub const SELECTION_GOSSIP_PENDING: &str = "bm_selection_gossip_pending";
pub const SELECTION_PERMIT_PRESSURE: &str = "bm_selection_permit_pressure_total";
pub const SELECTION_PERMIT_USED_BYTES: &str = "bm_selection_permit_used_bytes";
pub const SELECTION_PERMIT_LIMIT_BYTES: &str = "bm_selection_permit_limit_bytes";
pub const SELECTION_SELECTED_DEPTH_ITEMS: &str = "bm_selection_selected_depth_items";
pub const SELECTION_SELECTED_RETAINED_BYTES: &str = "bm_selection_selected_retained_bytes";
pub const SELECTION_SELECTED_HIGH_WATER_ITEMS: &str = "bm_selection_selected_high_water_items";
pub const SELECTION_SELECTED_BLOCKED_SEND_NS: &str = "bm_selection_selected_blocked_send_ns_total";
pub const SELECTION_SELECTED_OLDEST_AGE_SECONDS: &str =
    "bm_selection_selected_oldest_outstanding_age_seconds";
pub const SELECTION_SELECTED_DISCONNECTED: &str = "bm_selection_selected_disconnected_total";
pub const SELECTION_ACK_DEPTH_ITEMS: &str = "bm_selection_ack_depth_items";
pub const SELECTION_ACK_DISCONNECTED: &str = "bm_selection_ack_disconnected_total";
pub const IDENTITY_RESIDENT_BYTES: &str = "bm_identity_resident_bytes";
pub const IDENTITY_SPILLED_BYTES: &str = "bm_identity_spilled_bytes";
pub const FORKCHOICE_CONFIRMED_TIP: &str = "bm_forkchoice_confirmed_tip";
pub const FORKCHOICE_TRACKED_SLOTS: &str = "bm_forkchoice_tracked_slots";
pub const FORKCHOICE_HEAVIEST_TIP: &str = "bm_forkchoice_heaviest_tip";
pub const FORKCHOICE_THRESHOLD_STAKE: &str = "bm_forkchoice_threshold_stake";
pub const FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE: &str =
    "bm_forkchoice_heaviest_child_subtree_stake";
pub const FORKCHOICE_UNKNOWN_EPOCH_VOTES: &str = "bm_forkchoice_unknown_epoch_votes_total";
pub const REPLAY_HARVEST_VOTES_NS: &str = "bm_replay_harvest_votes_ns_total";
pub const REPLAY_BUFFERED_SLOTS: &str = "bm_replay_buffered_slots";
pub const REPLAY_PARENT_STALL: &str = "bm_replay_parent_stall";
pub const REPLAY_GATE_WAITING: &str = "bm_replay_gate_waiting";
pub const REPLAY_HARVEST_WINDOW_BUFFERED: &str = "bm_replay_harvest_window_buffered";
pub const REPLAY_FIRST_GAP_ABOVE_FRONTIER: &str = "bm_replay_first_gap_above_frontier";
pub const REPLAY_FRONTIER_STALL_SECONDS: &str = "bm_replay_frontier_stall_seconds";
pub const REPLAY_TAKE_SLOT_NS: &str = "bm_replay_take_slot_ns_total";
pub const REPLAY_HOUSEKEEPING_NS: &str = "bm_replay_housekeeping_ns_total";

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
pub const REPAIR_COMPLETION_DROPPED: &str = "bm_repair_completion_dropped_total";
pub const REPAIR_COMPLETION_DISCONNECTED: &str = "bm_repair_completion_disconnected_total";
pub const REPAIR_DECODE_DISCONNECTED: &str = "bm_repair_decode_disconnected_total";
/// Verified repair shreds dropped at the repair->decode hand-off channel
/// (bounded; full = shed — the shred is re-requested after the cooldown).
pub const REPAIR_INSERT_DROPPED: &str = "bm_repair_insert_dropped_total";
pub const REPAIR_INSERT_DEPTH: &str = "bm_repair_insert_channel_depth";
/// Zone-H crossings queued by the feed's prune, awaiting the decode thread's
/// disk->RAM promotion (spill-regime backlog; 0 in the soaked steady state).
pub const WINDOW_PENDING_PROMOTIONS: &str = "bm_shred_pending_promotions";
pub const REPAIR_IN_FLIGHT: &str = "bm_repair_in_flight";
pub const REPAIR_VERIFIED_PEERS: &str = "bm_repair_verified_peers";
pub const REPAIR_HEARTBEAT: &str = "bm_repair_heartbeat_total";
pub const REPAIR_TARGET_SLOTS: &str = "bm_repair_target_slots_total";
pub const REPAIR_TARGET_UNKNOWN_SLOTS: &str = "bm_repair_target_unknown_slots_total";
pub const REPAIR_TARGET_MISSING_SHREDS: &str = "bm_repair_target_missing_shreds_total";
pub const REPAIR_TARGET_HIGHEST_REQUESTS: &str = "bm_repair_target_highest_requests_total";
pub const REPAIR_DIRECTED_REQUESTS: &str = "bm_repair_directed_requests_total";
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
        "Shreds inserted into the disk window via turbine decode"
    );
    describe_counter!(DECODE_COMPLETED, "Slots completed via turbine decode");
    describe_counter!(
        DECODE_IGNORED,
        "Shreds ignored by decode (below root, or coding shred for an already-resolved FEC set)"
    );
    describe_counter!(DECODE_PARSE_ERRORS, "Decode parse/window-insert errors");
    describe_counter!(DECODE_DUPLICATE, "Duplicate shreds seen by decode");
    describe_counter!(
        DECODE_COMPLETION_DROPPED,
        "Turbine completion readiness notifications coalesced because the capacity-one wakeup was already pending"
    );
    describe_counter!(
        DECODE_COMPLETION_DISCONNECTED,
        "Turbine completion readiness sends that found the selection receiver disconnected, by outcome"
    );
    describe_gauge!(
        DECODE_COMPLETION_DEPTH,
        "Pending wakeups in the capacity-one decode->selection readiness channel; ShredWindow rescan is authoritative"
    );
    describe_counter!(DECODE_HEARTBEAT, "Decode loop iterations (liveness)");

    describe_gauge!(
        WINDOW_BYTES,
        "On-disk spilled (Zone C prefetch-overflow) shred window size in bytes"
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
        WINDOW_RESIDENT_BYTES,
        "RAM-resident shred payload bytes (Zone H + un-spilled Zone C headroom)"
    );
    describe_gauge!(
        WINDOW_RESIDENT_SLOTS,
        "RAM-resident slot count (frontier working set)"
    );
    describe_counter!(
        WINDOW_PROMOTIONS,
        "Zone C -> Zone H promotions (disk->RAM prefetch as the frontier advances)"
    );
    describe_counter!(
        WINDOW_PREFETCH_FAULTS,
        "take_slot disk faults for a not-yet-promoted Zone-H slot (should stay ~0)"
    );
    describe_counter!(
        SELECTION_GOSSIP_DEFERRED,
        "Verified gossip votes retained but not mapped to a Tower block version"
    );
    describe_counter!(
        SELECTION_GOSSIP_EXPIRED,
        "Deferred gossip votes expired outside the selection window"
    );
    describe_counter!(
        SELECTION_GOSSIP_EVICTED,
        "Oldest deferred gossip votes evicted at the bounded queue limit"
    );
    describe_gauge!(
        SELECTION_GOSSIP_PENDING,
        "Verified gossip votes awaiting an exact block-version mapping"
    );
    describe_counter!(
        SELECTION_PERMIT_PRESSURE,
        "Selected or harvested block leases delayed by the byte-permit limit"
    );
    describe_gauge!(
        SELECTION_PERMIT_USED_BYTES,
        "Bytes owned by outstanding replay/harvest permits"
    );
    describe_gauge!(
        SELECTION_PERMIT_LIMIT_BYTES,
        "Configured selected-block byte-permit limit"
    );
    describe_gauge!(
        SELECTION_SELECTED_DEPTH_ITEMS,
        "ReplayBlock items queued on the capacity-one selection->coordinator link"
    );
    describe_gauge!(
        SELECTION_SELECTED_RETAINED_BYTES,
        "Bytes retained by the selected block outstanding until exact acknowledgement"
    );
    describe_gauge!(
        SELECTION_SELECTED_HIGH_WATER_ITEMS,
        "Maximum observed ReplayBlock item depth on the selection->coordinator link"
    );
    describe_counter!(
        SELECTION_SELECTED_BLOCKED_SEND_NS,
        "Nanoseconds selection spent blocked sending ReplayBlock items"
    );
    describe_gauge!(
        SELECTION_SELECTED_OLDEST_AGE_SECONDS,
        "Age in seconds of the outstanding selected block awaiting exact acknowledgement"
    );
    describe_counter!(
        SELECTION_SELECTED_DISCONNECTED,
        "Selection->coordinator disconnects by observing side and live or shutdown outcome"
    );
    describe_gauge!(
        SELECTION_ACK_DEPTH_ITEMS,
        "ReplayApplied items queued on the capacity-one coordinator->selection link"
    );
    describe_counter!(
        SELECTION_ACK_DISCONNECTED,
        "Coordinator->selection disconnects by observing side and live or shutdown outcome"
    );
    describe_gauge!(
        IDENTITY_RESIDENT_BYTES,
        "Identity-qualified shred payload bytes retained in RAM"
    );
    describe_gauge!(
        IDENTITY_SPILLED_BYTES,
        "Live identity-qualified shred payload bytes in bounded overflow storage"
    );
    describe_gauge!(
        FORKCHOICE_CONFIRMED_TIP,
        "Highest slot the cluster has duplicate-confirmed (52% stake) on the canonical chain from the replay frontier"
    );
    describe_gauge!(
        FORKCHOICE_TRACKED_SLOTS,
        "Slots tracked in the fork-choice tree (completed blocks above the frontier)"
    );
    describe_gauge!(
        FORKCHOICE_HEAVIEST_TIP,
        "Highest slot on the heaviest (most-voted) chain from root; heaviest_tip - confirmed_tip is the confirmation lead"
    );
    describe_gauge!(
        FORKCHOICE_THRESHOLD_STAKE,
        "Confirmation cutoff stake (total_active_stake * 0.52); a child confirms once its subtree stake exceeds this"
    );
    describe_gauge!(
        FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE,
        "Subtree-voted stake of the frontier's heaviest child; vs threshold_stake shows how close the gate is to releasing"
    );
    describe_counter!(
        FORKCHOICE_UNKNOWN_EPOCH_VOTES,
        "Votes credited zero stake because the voted slot's epoch has no stake context (agave unknown-epoch parity; raw harvested votes can name arbitrary slots)"
    );
    describe_counter!(
        REPLAY_HARVEST_VOTES_NS,
        "Nanoseconds harvesting confirming votes from buffered descendant blocks (second deshred + vote parse); worker time with inline fallback when the worker is unavailable"
    );
    describe_gauge!(
        REPLAY_BUFFERED_SLOTS,
        "Distinct completed slots retained by selection above the replay frontier"
    );
    describe_gauge!(
        REPLAY_PARENT_STALL,
        "1 when completed blocks are buffered but none has ancestry connected to the replay frontier for a full metrics interval"
    );
    describe_gauge!(
        REPLAY_GATE_WAITING,
        "1 when completed blocks are buffered but no child of the replay frontier has duplicate-confirmed yet"
    );
    describe_gauge!(
        REPLAY_HARVEST_WINDOW_BUFFERED,
        "Distinct completed slots buffered in (frontier, frontier+HARVEST_WINDOW] for confirming-vote harvest"
    );
    describe_gauge!(
        REPLAY_FIRST_GAP_ABOVE_FRONTIER,
        "First slot without a completed block above the frontier within the harvest window; 0 = no gap"
    );
    describe_gauge!(
        REPLAY_FRONTIER_STALL_SECONDS,
        "Seconds since selection last advanced the acknowledged replay frontier"
    );
    describe_counter!(
        REPLAY_TAKE_SLOT_NS,
        "Nanoseconds selection spent leasing and decoding duplicate-confirmed blocks for replay"
    );
    describe_counter!(
        REPLAY_HOUSEKEEPING_NS,
        "Nanoseconds selection spent acknowledging a replayed block, pruning window and fork state, and publishing the new repair root"
    );
    describe_gauge!(
        WINDOW_PENDING_PROMOTIONS,
        "Zone-H crossings queued for the decode thread's disk->RAM promotion (spill-regime backlog)"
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
        REPAIR_COMPLETION_DROPPED,
        "Repair completion readiness notifications coalesced because the capacity-one wakeup was already pending"
    );
    describe_counter!(
        REPAIR_COMPLETION_DISCONNECTED,
        "Repair completion readiness sends that found the selection receiver disconnected, by outcome"
    );
    describe_counter!(
        REPAIR_DECODE_DISCONNECTED,
        "Repair->decode disconnects by observing side and live or shutdown outcome"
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
    describe_counter!(
        REPAIR_DIRECTED_REQUESTS,
        "Agave WindowIndexForBlockId requests sent with exact block and FEC roots"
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
