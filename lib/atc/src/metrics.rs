//! ATC-owned process-composition metrics.

use ::metrics::{describe_counter, describe_gauge, gauge};

pub(crate) use bm_metrics::{Phase, init_stages, set_phase, set_stage, stage};

pub(crate) const BANK_SLOT: &str = "bm_bank_slot";
pub(crate) const SEED_SLOTS: &str = "bm_spool_seed_slots";
pub(crate) const TIP_SLOT: &str = "bm_tip_slot";
pub(crate) const TIP_RECENT_VOTERS: &str = "bm_tip_recent_voters";
pub(crate) const TIP_SUPPORT_VOTERS: &str = "bm_tip_support_voters";
pub(crate) const TIP_SUPPORT_STAKE_FRACTION: &str = "bm_tip_support_stake_fraction";
pub(crate) const VOTELISTENER_DRAINED: &str = "bm_votelistener_drained_total";
pub(crate) const VOTELISTENER_SIGVERIFY_FAILED: &str = "bm_votelistener_sigverify_failed_total";
pub(crate) const VOTELISTENER_PARSE_FAILED: &str = "bm_votelistener_parse_failed_total";
pub(crate) const VOTELISTENER_UNAUTHORIZED: &str = "bm_votelistener_unauthorized_total";
pub(crate) const VOTELISTENER_UNSUPPORTED_EPOCH: &str = "bm_votelistener_unsupported_epoch_total";
pub(crate) const VOTELISTENER_APPLIED: &str = "bm_votelistener_applied_total";
pub(crate) const VOTELISTENER_OUT_OF_WINDOW: &str = "bm_votelistener_out_of_window_total";
pub(crate) const VOTELISTENER_HEARTBEAT: &str = "bm_votelistener_heartbeat_total";
pub(crate) const VOTELISTENER_FORWARD_BLOCKED_NS: &str = "bm_votelistener_forward_blocked_ns_total";
pub(crate) const VOTELISTENER_FORWARD_SATURATED: &str = "bm_votelistener_forward_saturated_total";
pub(crate) const VOTELISTENER_FORWARD_DISCONNECTED: &str =
    "bm_votelistener_forward_disconnected_total";
pub(crate) const VOTELISTENER_FORWARD_DEPTH: &str = "bm_votelistener_forward_depth";
pub(crate) const VOTELISTENER_FORWARD_CAPACITY: &str = "bm_votelistener_forward_capacity";
pub(crate) const SHRED_RAM_BUDGET_BYTES: &str = "bm_shred_ram_budget_bytes";
pub(crate) const SHRED_WINDOW_RAM_BUDGET_BYTES: &str = "bm_shred_window_ram_budget_bytes";
pub(crate) const IDENTITY_RAM_BUDGET_BYTES: &str = "bm_identity_ram_budget_bytes";

pub(crate) fn set_bank_slot(slot: u64) {
    gauge!(BANK_SLOT).set(slot as f64);
}

pub(crate) fn set_seed_slots(slots: u64) {
    gauge!(SEED_SLOTS).set(slots as f64);
}

pub(crate) fn describe() {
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
