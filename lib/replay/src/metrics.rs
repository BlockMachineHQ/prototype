//! Replay-pipeline metric names + descriptions (feed frontier, vote oracle,
//! overlay write path). The backend + `/metrics` server live in `bm-metrics`;
//! emission happens via the `metrics` facade at the feed's existing log cadence
//! and the flush worker's commit path.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

// ---- feed (replay frontier) ----
pub const REPLAY_CURRENT_SLOT: &str = "bm_replay_current_slot";
pub const REPLAY_BUFFERED_SLOTS: &str = "bm_replay_buffered_slots";
pub const REPLAY_PARENT_STALL: &str = "bm_replay_parent_stall";
pub const REPLAY_LAG_SLOTS: &str = "bm_replay_lag_slots";
pub const REPLAY_SLOTS_PER_SEC: &str = "bm_replay_slots_per_sec";
pub const TIP_SLOTS_PER_SEC: &str = "bm_tip_slots_per_sec";
pub const CATCHUP_ETA_SECONDS: &str = "bm_catchup_eta_seconds";
pub const CATCHUP_PROGRESS_RATIO: &str = "bm_catchup_progress_ratio";
pub const CATCHUP_SECONDS: &str = "bm_catchup_seconds";
pub const REPLAY_SLOTS: &str = "bm_replay_slots_total";
pub const REPLAY_ENTRIES: &str = "bm_replay_entries_total";
pub const REPLAY_TRANSACTIONS: &str = "bm_replay_transactions_total";
pub const REPLAY_COMPLETED_SEEN: &str = "bm_replay_completed_seen_total";
pub const REPLAY_STALE_SETS: &str = "bm_replay_stale_sets_total";
pub const REPLAY_BUFFERED_DROPPED: &str = "bm_replay_buffered_dropped_total";
pub const REPLAY_HEARTBEAT: &str = "bm_replay_heartbeat_total";

// ---- vote oracle (bank-hash reconciliation) ----
pub const BANKHASH_MATCHED: &str = "bm_bankhash_matched_total";
pub const BANKHASH_MISMATCHED: &str = "bm_bankhash_mismatched_total";
pub const BANKHASH_CLUSTER_ONLY: &str = "bm_bankhash_cluster_only_total";
pub const BANKHASH_DISAGREEMENTS: &str = "bm_bankhash_cluster_disagreements_total";
pub const BANKHASH_PENDING: &str = "bm_bankhash_pending";

// ---- overlay (write buffer + flush worker) ----
pub const OVERLAY_HOT_ACCOUNTS: &str = "bm_overlay_hot_accounts";
pub const OVERLAY_FLUSH_BACKLOG: &str = "bm_overlay_flush_backlog";
pub const OVERLAY_FLUSH_ERROR: &str = "bm_overlay_flush_error";
pub const OVERLAY_SLOTS_COMMITTED: &str = "bm_overlay_slots_committed_total";
pub const OVERLAY_ACCOUNTS_WRITTEN: &str = "bm_overlay_accounts_written_total";

/// Register HELP/TYPE metadata for every replay metric. Call once, after the
/// global recorder is installed.
pub fn describe() {
    describe_gauge!(
        REPLAY_CURRENT_SLOT,
        "Replay frontier — the slot bm has replayed up to"
    );
    describe_gauge!(
        REPLAY_BUFFERED_SLOTS,
        "Slots received but waiting for parent-contiguous replay"
    );
    describe_gauge!(
        REPLAY_PARENT_STALL,
        "1 if replay made no forward progress over the last interval while buffered slots wait on a missing parent (a real repair-gated wedge, not normal catch-up)"
    );
    describe_gauge!(
        REPLAY_LAG_SLOTS,
        "Slots between bm's replay frontier and the gossip-vote tip proxy"
    );
    describe_gauge!(
        REPLAY_SLOTS_PER_SEC,
        "Smoothed replay throughput in slots/second, computed in-process at the replay log cadence"
    );
    describe_gauge!(
        TIP_SLOTS_PER_SEC,
        "Smoothed gossip-vote tip advance rate in slots/second"
    );
    describe_gauge!(
        CATCHUP_ETA_SECONDS,
        "Estimated seconds until replay catches the gossip-vote tip proxy; +Inf when replay is not gaining"
    );
    describe_gauge!(
        CATCHUP_PROGRESS_RATIO,
        "Replay progress from snapshot slot to gossip-vote tip proxy, clamped to [0, 1]"
    );
    describe_gauge!(
        CATCHUP_SECONDS,
        "Wall-clock seconds from replay-feed start until first reaching the caught-up lag threshold"
    );
    describe_counter!(REPLAY_SLOTS, "Slots replayed");
    describe_counter!(REPLAY_ENTRIES, "Entries replayed");
    describe_counter!(REPLAY_TRANSACTIONS, "Transactions replayed");
    describe_counter!(
        REPLAY_COMPLETED_SEEN,
        "SlotComplete signals the feed observed (ingest rate)"
    );
    describe_counter!(REPLAY_STALE_SETS, "Completions for already-replayed slots");
    describe_counter!(
        REPLAY_BUFFERED_DROPPED,
        "Buffered reorder hints dropped past the cap (replay permanently behind)"
    );
    describe_counter!(REPLAY_HEARTBEAT, "Replay feed loop iterations (liveness)");

    describe_counter!(
        BANKHASH_MATCHED,
        "Bank hashes reconciled against cluster votes"
    );
    describe_counter!(
        BANKHASH_MISMATCHED,
        "Bank-hash mismatches (must stay 0; fatal)"
    );
    describe_counter!(
        BANKHASH_CLUSTER_ONLY,
        "Slots the cluster attested but bm never computed"
    );
    describe_counter!(
        BANKHASH_DISAGREEMENTS,
        "Slots that accrued votes for more than one hash (diagnostic)"
    );
    describe_gauge!(
        BANKHASH_PENDING,
        "Slots awaiting their computed/cluster counterpart"
    );

    describe_gauge!(
        OVERLAY_HOT_ACCOUNTS,
        "Accounts in the overlay hot write buffer"
    );
    describe_gauge!(
        OVERLAY_FLUSH_BACKLOG,
        "Pending slot commits in the flush queue (replay outrunning rocksdb)"
    );
    describe_gauge!(
        OVERLAY_FLUSH_ERROR,
        "1 if the flush worker has failed (replay halts)"
    );
    describe_counter!(
        OVERLAY_SLOTS_COMMITTED,
        "Slots committed to the rocksdb base"
    );
    describe_counter!(
        OVERLAY_ACCOUNTS_WRITTEN,
        "Account writes committed to the rocksdb base"
    );
}
