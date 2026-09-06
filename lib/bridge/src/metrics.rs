//! Bridge-hub metric names + descriptions. The backend + `/metrics` server
//! live in `bm-metrics`; emission happens in [`crate::hub`] at publish
//! cadence (slot-event cadence, ≈ log cadence — the registry-Mutex invariant
//! in `lib/metrics/src/lib.rs` is respected; no per-account emit happens
//! here).
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

/// Live subscribers per hub, labeled `hub` (`slots` / `accounts`).
pub const HUB_SUBSCRIBERS: &str = "bm_bridge_hub_subscribers";
/// Events (slots hub) or account batches (accounts hub) published.
pub const HUB_PUBLISHES: &str = "bm_bridge_hub_publishes_total";
/// Subscribers evicted at publish time, labeled `hub` and `reason`:
/// `backlog` = the subscriber's bounded channel was full (slow consumer),
/// `gone` = the receiver was already dropped.
pub const HUB_EVICTIONS: &str = "bm_bridge_hub_evictions_total";

/// `hub` label values for the bridge metric families.
pub mod hub {
    /// The slot-lifecycle event hub (`Bridge::hub`).
    pub const SLOTS: &str = "slots";
    /// The committed-account batch hub (`Bridge::accounts_hub`).
    pub const ACCOUNTS: &str = "accounts";
    /// A `BridgeHub` constructed without an explicit label (tests, `Default`).
    /// Production hubs are always labeled via [`Bridge::new`].
    pub const UNLABELED: &str = "unlabeled";
}

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed, together with each instrumented crate's `describe()`.
pub fn describe() {
    describe_gauge!(
        HUB_SUBSCRIBERS,
        "Live bridge subscribers by hub (slot events / account batches)"
    );
    describe_counter!(
        HUB_PUBLISHES,
        "Slot-lifecycle events or account batches published per bridge hub"
    );
    describe_counter!(
        HUB_EVICTIONS,
        "Subscribers evicted at publish: backlog (bounded channel full — slow consumer) or gone (receiver dropped)"
    );
}
