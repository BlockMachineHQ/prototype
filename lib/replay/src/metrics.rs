//! Small BM-owned native boundary observations; no Bank retention or policy state.
//! Four families / six series. Registration describes but never seeds samples.

pub(crate) const EXECUTED_SLOTS: &str = "bm_replay_executed_slots_total";
pub(crate) const APPLIED_ROOT_SLOT: &str = "bm_replay_applied_root_slot";
const PUBLISHED_SLOT: &str = "bm_replay_published_slot";
pub(crate) const CHECKPOINT_SUCCESS: &str = "bm_replay_checkpoint_success";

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
