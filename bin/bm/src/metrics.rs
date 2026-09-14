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
pub const SNAPSHOT_ACQUISITION: &str = "bm_snapshot_acquisition";

#[derive(Clone, Copy)]
pub enum SnapshotAcquisition {
    Network,
    LocalArchive,
    Reuse,
}

/// A one-hot startup disposition; skipped downloads have no progress series.
pub fn set_snapshot_acquisition(selected: SnapshotAcquisition) {
    let selected = selected as usize;
    for (index, mode) in ["network", "local_archive", "reuse"]
        .into_iter()
        .enumerate()
    {
        gauge!(SNAPSHOT_ACQUISITION, "mode" => mode).set(if index == selected { 1.0 } else { 0.0 });
    }
}
/// Slots the spool pre-collected during the snapshot download.
pub const SEED_SLOTS: &str = "bm_spool_seed_slots";
/// Stake-weighted gossip-vote proxy for the live cluster tip.
pub const TIP_SLOT: &str = "bm_tip_slot";
/// Recent distinct vote accounts observed in the gossip vote stream.
pub const TIP_RECENT_VOTERS: &str = "bm_tip_recent_voters";
/// Distinct recent voters supporting the unclamped candidate for [`TIP_SLOT`].
pub const TIP_SUPPORT_VOTERS: &str = "bm_tip_support_voters";
/// Fraction of frozen epoch stake backing the unclamped gossip-vote candidate.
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
/// Verified gossip votes dropped because the bounded native-vote channel was
/// full or disconnected, or native gossip intake rejected a batch at capacity.
pub const VOTELISTENER_NATIVE_SEND_DROPPED: &str = "bm_votelistener_native_send_dropped_total";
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
        SNAPSHOT_ACQUISITION,
        "Startup snapshot acquisition disposition (one-hot mode: network, local_archive, reuse); local_archive and reuse skip network download, whose progress is absent"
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
        "Monotone gossip-vote cluster-tip proxy; candidate requires at least 2 recent voters and max(1, floor(2% of frozen epoch stake)) support within a 30s voter TTL. Forward movement is capped per sample at max(1, floor(10 * elapsed seconds)) slots; previous=0 bypasses the cap. Without a supported sample, the last publication is unchanged; trails leader frontier by vote latency"
    );
    describe_gauge!(
        TIP_RECENT_VOTERS,
        "Recent distinct vote accounts observed in the gossip vote stream"
    );
    describe_gauge!(
        TIP_SUPPORT_VOTERS,
        "Distinct recent voters supporting the unclamped gossip-tip candidate; zero without a supported sample, not necessarily support for the monotone published bm_tip_slot"
    );
    describe_gauge!(
        TIP_SUPPORT_STAKE_FRACTION,
        "Fraction of frozen epoch stake backing the unclamped gossip-tip candidate; zero without a supported sample, not necessarily support for the monotone published bm_tip_slot"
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
        VOTELISTENER_NATIVE_SEND_DROPPED,
        "Verified gossip votes dropped because the bounded native-vote forwarding channel was full or disconnected, or native gossip intake rejected a batch at capacity"
    );
    describe_counter!(
        VOTELISTENER_HEARTBEAT,
        "Verified gossip vote listener loop heartbeat (100 ms nominal cadence)"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skipped_acquisition_has_explicit_mode_and_no_download_progress() {
        for (mode, label) in [
            (SnapshotAcquisition::Reuse, "reuse"),
            (SnapshotAcquisition::LocalArchive, "local_archive"),
            (SnapshotAcquisition::Network, "network"),
        ] {
            let collector = bm_metrics::Collector::default();
            ::metrics::with_local_recorder(&collector, || {
                set_snapshot_acquisition(mode);
                set_bank_slot(123);
                set_phase(Phase::InitReplay);
            });
            let text = collector.render();
            assert!(text.contains(&format!("bm_snapshot_acquisition{{mode=\"{label}\"}} 1")));
            assert!(
                !text.contains("bm_download_pct"),
                "mode selection must not invent network progress"
            );
            assert!(text.contains("bm_bank_slot 123"));
        }
    }

    #[test]
    fn network_progress_survives_common_store_ready_publication() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            set_snapshot_acquisition(SnapshotAcquisition::Network);
            gauge!(bm_snapshot::metrics::DOWNLOAD_PCT, "kind" => "full").set(37.0);
            set_bank_slot(123);
            set_phase(Phase::InitReplay);
        });
        let text = collector.render();
        assert!(text.contains("bm_download_pct{kind=\"full\"} 37"));
        assert!(!text.contains("kind=\"incremental\""));
    }
}
