//! bm-binary-level metric names + the coarse bootstrap-phase gauge. The
//! per-stage families live in their own crates' `metrics` modules; this covers
//! only what `main` owns (phase markers, the landed bank slot, the harvested
//! spool seed, and the gossip-derived cluster-tip proxy). Backend + `/metrics`
//! server live in `bm-metrics`.

use ::metrics::{describe_gauge, gauge};

/// Coarse bootstrap stage (see [`Phase`]).
pub const PHASE: &str = "bm_phase";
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

/// Coarse bootstrap stage, exported via [`PHASE`]. Mirrors the phase markers in
/// `main.rs`. After hand-off the value pins at [`Phase::Replay`].
#[derive(Clone, Copy, Debug)]
#[repr(u8)]
pub enum Phase {
    Idle = 0,
    DiscoverSpool = 1,
    Download = 2,
    Unpack = 3,
    InitReplay = 4,
    Handoff = 5,
    Replay = 6,
}

pub fn set_phase(phase: Phase) {
    gauge!(PHASE).set(phase as u8 as f64);
}

pub fn set_bank_slot(slot: u64) {
    gauge!(BANK_SLOT).set(slot as f64);
}

pub fn set_seed_slots(slots: u64) {
    gauge!(SEED_SLOTS).set(slots as f64);
}

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed, together with each instrumented crate's `describe()`.
pub fn describe() {
    describe_gauge!(
        PHASE,
        "Bootstrap stage: 0 idle, 1 discover/spool, 2 download, 3 unpack, 4 init-replay, 5 handoff, 6 replay"
    );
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
}
