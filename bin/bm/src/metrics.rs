//! bm-binary-level metric names + the coarse bootstrap-phase gauge. The
//! per-stage families live in their own crates' `metrics` modules; this covers
//! only what `main` owns (phase markers, the landed bank slot, the harvested
//! spool seed, and the gossip-derived cluster-tip proxy). Backend + `/metrics`
//! server live in `bm-metrics`.

use ::metrics::{describe_counter, describe_gauge, gauge};

// The coarse bootstrap-stage gauge + its `Phase` enum live in `bm-metrics` so
// the snapshot pipeline can advance the middle stages (base-index, store-open)
// on the same gauge `main` drives at the ends. Re-exported for callers here.
pub use bm_metrics::{Phase, init_stages, set_phase, set_stage, stage};

/// Slot the snapshot store landed at — replay's starting point.
pub const BANK_SLOT: &str = "bm_bank_slot";
/// Slots the spool pre-collected during the snapshot download.
pub const SEED_SLOTS: &str = "bm_spool_seed_slots";
/// Stake-weighted gossip-vote proxy for the live cluster tip.
pub const TIP_SLOT: &str = "bm_tip_slot";
/// Recent distinct vote accounts observed in the gossip vote stream.
pub const TIP_RECENT_VOTERS: &str = "bm_tip_recent_voters";
/// Distinct recent voters whose cumulative support selected [`TIP_SLOT`].
pub const TIP_SUPPORT_VOTERS: &str = "bm_tip_support_voters";
/// Fraction of frozen epoch stake backing the selected gossip-vote tip.
pub const TIP_SUPPORT_STAKE_FRACTION: &str = "bm_tip_support_stake_fraction";
/// Vote transactions drained by the verified gossip vote listener.
pub const VOTELISTENER_DRAINED: &str = "bm_votelistener_drained_total";
/// Drained vote transactions whose ed25519 signatures did not verify.
pub const VOTELISTENER_SIGVERIFY_FAILED: &str = "bm_votelistener_sigverify_failed_total";
/// Transactions rejected by sanitization/simple-vote shape or vote parsing.
pub const VOTELISTENER_PARSE_FAILED: &str = "bm_votelistener_parse_failed_total";
/// Verified votes rejected by the epoch-authorized-voter signer check.
pub const VOTELISTENER_UNAUTHORIZED: &str = "bm_votelistener_unauthorized_total";
/// Votes whose frozen epoch stake context is unavailable.
pub const VOTELISTENER_UNSUPPORTED_EPOCH: &str = "bm_votelistener_unsupported_epoch_total";
/// Verified gossip votes dropped by the pinned future bound: the LAST-VOTE
/// slot exceeds root + 50,000 (`MAX_VOTE_SLOT_DISTANCE_FROM_ROOT`). The pin
/// checks any named slot; the two coincide for well-formed ascending votes,
/// where the last-vote slot is the maximum named slot.
pub const VOTELISTENER_TOO_FAR_AHEAD: &str = "bm_votelistener_too_far_ahead_total";
/// Verified gossip votes dropped because the bounded shadow-vote channel was
/// full or disconnected (`try_send` pressure valve; the tick loop continues).
pub const VOTELISTENER_SHADOW_SEND_DROPPED: &str = "bm_votelistener_shadow_send_dropped_total";
/// Verified gossip vote listener loop heartbeat (100 ms nominal cadence).
pub const VOTELISTENER_HEARTBEAT: &str = "bm_votelistener_heartbeat_total";

pub fn set_bank_slot(slot: u64) {
    gauge!(BANK_SLOT).set(slot as f64);
}

pub fn set_seed_slots(slots: u64) {
    gauge!(SEED_SLOTS).set(slots as f64);
}

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed, together with each instrumented crate's `describe()`.
pub fn describe() {
    bm_metrics::describe_phase();
    bm_metrics::describe_stages();
    describe_gauge!(
        BANK_SLOT,
        "Slot the snapshot store landed at (replay start)"
    );
    describe_gauge!(
        SEED_SLOTS,
        "Slots the spool pre-collected during the download"
    );
    describe_gauge!(
        TIP_SLOT,
        "Stake-weighted live cluster-tip proxy from gossip votes; trails the leader frontier by validator vote latency"
    );
    describe_gauge!(
        TIP_RECENT_VOTERS,
        "Recent distinct vote accounts observed in the gossip vote stream"
    );
    describe_gauge!(
        TIP_SUPPORT_VOTERS,
        "Distinct recent voters whose cumulative support selected bm_tip_slot"
    );
    describe_gauge!(
        TIP_SUPPORT_STAKE_FRACTION,
        "Fraction of frozen epoch stake backing the selected gossip-vote tip"
    );
    describe_counter!(
        VOTELISTENER_DRAINED,
        "Vote transactions drained from the in-process CRDS table"
    );
    describe_counter!(
        VOTELISTENER_SIGVERIFY_FAILED,
        "Gossip vote transactions rejected by full signature verification"
    );
    describe_counter!(
        VOTELISTENER_PARSE_FAILED,
        "Gossip transactions rejected by sanitization/simple-vote shape or vote parsing"
    );
    describe_counter!(
        VOTELISTENER_UNAUTHORIZED,
        "Signature-verified votes rejected because the supported epoch's authorized voter did not sign or the vote account is absent from that map"
    );
    describe_counter!(
        VOTELISTENER_UNSUPPORTED_EPOCH,
        "Gossip votes rejected because their voted slot has no frozen epoch stake context"
    );
    describe_counter!(
        VOTELISTENER_TOO_FAR_AHEAD,
        "Verified gossip votes dropped because the last-vote slot exceeds the cluster root by MAX_VOTE_SLOT_DISTANCE_FROM_ROOT (50,000); the pinned check covers any named slot and coincides for well-formed ascending votes"
    );
    describe_counter!(
        VOTELISTENER_SHADOW_SEND_DROPPED,
        "Verified gossip votes dropped because the bounded shadow-vote forwarding channel was full or disconnected"
    );
    describe_counter!(
        VOTELISTENER_HEARTBEAT,
        "Verified gossip vote listener loop heartbeat (100 ms nominal cadence)"
    );
}
