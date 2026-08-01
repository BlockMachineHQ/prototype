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
/// Votes for an epoch other than fork choice's frozen stake epoch.
pub const VOTELISTENER_UNSUPPORTED_EPOCH: &str = "bm_votelistener_unsupported_epoch_total";
/// Legacy metric name: verified votes forwarded to selection's deferred queue.
pub const VOTELISTENER_APPLIED: &str = "bm_votelistener_applied_total";
/// Verified votes dropped outside `(root, root + HARVEST_WINDOW]`.
pub const VOTELISTENER_OUT_OF_WINDOW: &str = "bm_votelistener_out_of_window_total";
/// Verified gossip vote listener loop heartbeat (100 ms nominal cadence).
pub const VOTELISTENER_HEARTBEAT: &str = "bm_votelistener_heartbeat_total";
/// Time the reliable verified-vote producer spent inside bounded sends.
pub const VOTELISTENER_FORWARD_BLOCKED_NS: &str = "bm_votelistener_forward_blocked_ns_total";
/// Send timeouts caused by a saturated verified-vote link.
pub const VOTELISTENER_FORWARD_SATURATED: &str = "bm_votelistener_forward_saturated_total";
/// Live producer failures caused by selection dropping its receiver.
pub const VOTELISTENER_FORWARD_DISCONNECTED: &str = "bm_votelistener_forward_disconnected_total";
/// Current verified-vote batches queued for selection.
pub const VOTELISTENER_FORWARD_DEPTH: &str = "bm_votelistener_forward_depth";
/// Configured verified-vote link capacity in batches.
pub const VOTELISTENER_FORWARD_CAPACITY: &str = "bm_votelistener_forward_capacity";
/// Aggregate CLI RAM envelope shared by legacy and identity shred storage.
pub const SHRED_RAM_BUDGET_BYTES: &str = "bm_shred_ram_budget_bytes";
pub const SHRED_WINDOW_RAM_BUDGET_BYTES: &str = "bm_shred_window_ram_budget_bytes";
pub const IDENTITY_RAM_BUDGET_BYTES: &str = "bm_identity_ram_budget_bytes";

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
        "Gossip votes rejected because their voted slot is outside fork choice's frozen stake epoch"
    );
    describe_counter!(
        VOTELISTENER_APPLIED,
        "Legacy name: verified authorized in-window gossip votes forwarded to selection; these do not weight a block version"
    );
    describe_counter!(
        VOTELISTENER_OUT_OF_WINDOW,
        "Verified gossip votes dropped outside the fork-choice harvest window (catch-up safety)"
    );
    describe_counter!(
        VOTELISTENER_HEARTBEAT,
        "Verified gossip vote listener loop heartbeat (100 ms nominal cadence)"
    );
    describe_counter!(
        VOTELISTENER_FORWARD_BLOCKED_NS,
        "Nanoseconds the verified-vote producer spent in reliable bounded sends"
    );
    describe_counter!(
        VOTELISTENER_FORWARD_SATURATED,
        "Verified-vote sends that timed out because the selection link was saturated"
    );
    describe_counter!(
        VOTELISTENER_FORWARD_DISCONNECTED,
        "Verified-vote producer failures because selection disconnected while live"
    );
    describe_gauge!(
        VOTELISTENER_FORWARD_DEPTH,
        "Verified-vote batches currently queued for selection"
    );
    describe_gauge!(
        VOTELISTENER_FORWARD_CAPACITY,
        "Configured verified-vote link capacity in batches"
    );
    describe_gauge!(
        SHRED_RAM_BUDGET_BYTES,
        "Aggregate resident shred RAM budget configured by --shred-ram-bytes"
    );
    describe_gauge!(
        SHRED_WINDOW_RAM_BUDGET_BYTES,
        "Resident RAM budget assigned to the legacy shred window"
    );
    describe_gauge!(
        IDENTITY_RAM_BUDGET_BYTES,
        "Resident RAM budget assigned to the identity-qualified shred index"
    );
}
