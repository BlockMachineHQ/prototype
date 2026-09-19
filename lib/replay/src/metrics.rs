//! Small BM-owned native boundary observations; no Bank retention or policy state.

pub(crate) const EXECUTED_SLOTS: &str = "bm_replay_executed_slots_total";
pub(crate) const APPLIED_ROOT_SLOT: &str = "bm_replay_applied_root_slot";
const PUBLISHED_SLOT: &str = "bm_replay_published_slot";
pub(crate) const CHECKPOINT_SUCCESS: &str = "bm_replay_checkpoint_success";
pub(crate) const PIPELINE_DROPPED: &str = "bm_replay_pipeline_dropped_total";
pub(crate) const PIPELINE_IN_FLIGHT: &str = "bm_replay_pipeline_in_flight_slots";
pub(crate) const PENDING_HINTS: &str = "bm_replay_pending_hints";
pub(crate) const SCAN_HINTS: &str = "bm_replay_scan_hints_per_tick";
pub(crate) const READY_HINTS: &str = "bm_replay_ready_hints_per_tick";
pub(crate) const PARKED_EVICTED: &str = "bm_votelistener_parked_evicted_total";
pub(crate) const RETAINED_KEYS: &str = "bm_votelistener_retained_keys";
pub(crate) const PENDING_GOSSIP_KEYS: &str = "bm_votelistener_pending_gossip_keys";

pub fn describe() {
    metrics::describe_counter!(
        EXECUTED_SLOTS,
        "Native slot executions completing execution, verification, identity and notification fences; counts branch/replacement work, not vote selection, reset or served advancement"
    );
    metrics::describe_gauge!(
        APPLIED_ROOT_SLOT,
        "Latest successful native storage and BankForks root application; absent before first application, not a root proposal, supermajority finality or clean checkpoint receipt"
    );
    metrics::describe_gauge!(
        PUBLISHED_SLOT,
        "Latest successful bridge Bank publication by commitment (processed, confirmed, finalized), including bootstrap; processed can regress, processed/confirmed stop updating when serving stops; not an oracle or contiguous coverage claim"
    );
    metrics::describe_gauge!(
        CHECKPOINT_SUCCESS,
        "Last consuming native checkpoint persistence result: 1 only after backend clean commit succeeds, 0 on returned preflight/backend error; absent before a result, panics and process termination may leave no sample"
    );
    metrics::describe_counter!(
        PIPELINE_DROPPED,
        "Admitted replay attempts dropped without publication because a root application pruned their Bank off the rooted lineage while they executed"
    );
    metrics::describe_gauge!(
        PIPELINE_IN_FLIGHT,
        "Admitted replay attempts currently executing or awaiting coordinator settlement"
    );
    metrics::describe_gauge!(
        PENDING_HINTS,
        "Completion hints queued for the live runner after the latest tick"
    );
    metrics::describe_gauge!(
        SCAN_HINTS,
        "Pending hints the live runner examined in the latest tick while searching for parent-ready candidates"
    );
    metrics::describe_gauge!(
        READY_HINTS,
        "Parent-ready hints the live runner found in the latest tick scan"
    );
    metrics::describe_counter!(
        PARKED_EVICTED,
        "Bounded parked-vote evidence dropped at the cap: highest-slot entries evicted for nearer evidence (set=retained) or unadmittable additions dropped (set=pending); optional evidence only, never a protocol failure"
    );
    metrics::describe_gauge!(
        RETAINED_KEYS,
        "Bounded native gossip retained-evidence key count after the latest batch; evicts highest-slot keys at the vote-transaction cap"
    );
    metrics::describe_gauge!(
        PENDING_GOSSIP_KEYS,
        "Verified gossip keys parked waiting for their exact frozen hash; evicts highest-slot keys at the vote-transaction cap"
    );
}

/// Call only after publish_bank succeeds. A shutdown drain can still update
/// internal pointers, but processed/confirmed are no longer available to readers.
pub(crate) fn published(level: bm_bridge::Commitment, slot: u64, serving_stopped: bool) {
    use bm_bridge::Commitment::{Confirmed, Finalized, Processed};
    if serving_stopped && level != Finalized {
        return;
    }
    let label = match level {
        Processed => "processed",
        Confirmed => "confirmed",
        Finalized => "finalized",
    };
    metrics::gauge!(PUBLISHED_SLOT, "commitment" => label).set(slot as f64);
}
