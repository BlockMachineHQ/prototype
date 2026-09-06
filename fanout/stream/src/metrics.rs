//! Stream-plugin (`geyser.Geyser`) metric names + descriptions. The backend
//! + `/metrics` server live in `bm-metrics`.
//!
//! Hot-path discipline (`lib/metrics/src/lib.rs` registry invariant): the
//! forwarder threads hoist their handles once at thread entry via
//! [`SlotForwarderMetrics::enter`] / [`AccountForwarderMetrics::enter`] and
//! increment per event on pure atomics — the per-emit registry Mutex is
//! never taken in a per-account loop. `Drop` on the handle set decrements
//! the live-subscription gauge so every forwarder exit path (client gone,
//! evicted, shutdown) stays symmetric.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{Counter, Gauge, describe_counter, describe_gauge};

/// Live stream subscriptions, labeled `kind` (`slots` / `accounts`).
pub const SUBSCRIPTIONS: &str = "bm_stream_subscriptions";
/// Subscribe attempts, labeled `outcome` (`accepted` / `refused`).
pub const SUBSCRIBE_REQUESTS: &str = "bm_stream_subscribe_requests_total";
/// Slot updates delivered to client streams.
pub const SLOT_UPDATES: &str = "bm_stream_slot_updates_total";
/// Account updates (matched filters) delivered to client streams.
pub const ACCOUNT_UPDATES: &str = "bm_stream_account_updates_total";
/// Account batches received by account forwarders (pre-filter).
pub const ACCOUNT_BATCHES: &str = "bm_stream_account_batches_total";
/// Deliveries abandoned because the client stream went away, labeled `kind`.
pub const CLIENT_GONE: &str = "bm_stream_client_gone_total";
/// Subscriptions terminated by bridge eviction (slow consumer), labeled `hub`
/// (`slots` / `accounts`).
pub const EVICTED_SUBSCRIPTIONS: &str = "bm_stream_evicted_subscriptions_total";
/// Unary requests served, labeled `method`.
pub const UNARY_REQUESTS: &str = "bm_stream_unary_requests_total";

/// `kind` / `hub` label values shared by the subscription families.
pub mod kind {
    /// Slot-event forwarder / slot-lifecycle hub.
    pub const SLOTS: &str = "slots";
    /// Account-batch forwarder / accounts hub.
    pub const ACCOUNTS: &str = "accounts";
}

/// `method` label values for [`UNARY_REQUESTS`].
pub mod method {
    pub const GET_SLOT: &str = "get_slot";
    pub const GET_BLOCK_HEIGHT: &str = "get_block_height";
    pub const GET_LATEST_BLOCKHASH: &str = "get_latest_blockhash";
    pub const IS_BLOCKHASH_VALID: &str = "is_blockhash_valid";
    pub const PING: &str = "ping";
    pub const GET_VERSION: &str = "get_version";
}

/// Count a Subscribe attempt outcome.
pub(crate) fn subscribe_outcome(outcome: &'static str) {
    ::metrics::counter!(SUBSCRIBE_REQUESTS, "outcome" => outcome).increment(1);
}

/// Count one unary request by `method` (values from [`method`]).
pub(crate) fn unary(method: &'static str) {
    ::metrics::counter!(UNARY_REQUESTS, "method" => method).increment(1);
}

/// Hoisted handle set for one slot-events forwarder thread. `enter`
/// increments the live-subscription gauge; `Drop` decrements it, keeping the
/// gauge correct on every exit path.
pub(crate) struct SlotForwarderMetrics {
    subscriptions: Gauge,
    delivered: Counter,
    client_gone: Counter,
    evicted: Counter,
}

impl SlotForwarderMetrics {
    /// Hoist handles and mark the subscription live. Call once at forwarder
    /// thread entry (after the global recorder is installed in production).
    pub(crate) fn enter() -> Self {
        let subscriptions = ::metrics::gauge!(SUBSCRIPTIONS, "kind" => kind::SLOTS);
        subscriptions.increment(1.0);
        Self {
            subscriptions,
            delivered: ::metrics::counter!(SLOT_UPDATES),
            client_gone: ::metrics::counter!(CLIENT_GONE, "kind" => kind::SLOTS),
            evicted: ::metrics::counter!(EVICTED_SUBSCRIPTIONS, "hub" => kind::SLOTS),
        }
    }

    pub(crate) fn delivered(&self) {
        self.delivered.increment(1);
    }

    pub(crate) fn client_gone(&self) {
        self.client_gone.increment(1);
    }

    pub(crate) fn evicted(&self) {
        self.evicted.increment(1);
    }
}

impl Drop for SlotForwarderMetrics {
    fn drop(&mut self) {
        self.subscriptions.decrement(1.0);
    }
}

/// Hoisted handle set for one account-batches forwarder thread (same
/// lifetime contract as [`SlotForwarderMetrics`]).
pub(crate) struct AccountForwarderMetrics {
    subscriptions: Gauge,
    batches: Counter,
    delivered: Counter,
    client_gone: Counter,
    evicted: Counter,
}

impl AccountForwarderMetrics {
    pub(crate) fn enter() -> Self {
        let subscriptions = ::metrics::gauge!(SUBSCRIPTIONS, "kind" => kind::ACCOUNTS);
        subscriptions.increment(1.0);
        Self {
            subscriptions,
            batches: ::metrics::counter!(ACCOUNT_BATCHES),
            delivered: ::metrics::counter!(ACCOUNT_UPDATES),
            client_gone: ::metrics::counter!(CLIENT_GONE, "kind" => kind::ACCOUNTS),
            evicted: ::metrics::counter!(EVICTED_SUBSCRIPTIONS, "hub" => kind::ACCOUNTS),
        }
    }

    pub(crate) fn batch(&self) {
        self.batches.increment(1);
    }

    pub(crate) fn delivered(&self) {
        self.delivered.increment(1);
    }

    pub(crate) fn client_gone(&self) {
        self.client_gone.increment(1);
    }

    pub(crate) fn evicted(&self) {
        self.evicted.increment(1);
    }
}

impl Drop for AccountForwarderMetrics {
    fn drop(&mut self) {
        self.subscriptions.decrement(1.0);
    }
}

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed, together with each instrumented crate's `describe()`.
pub fn describe() {
    describe_gauge!(
        SUBSCRIPTIONS,
        "Live geyser.Geyser subscriptions by kind (slots / accounts forwarder threads)"
    );
    describe_counter!(
        SUBSCRIBE_REQUESTS,
        "Subscribe attempts by outcome (accepted / refused: unsupported filter or empty plan)"
    );
    describe_counter!(
        SLOT_UPDATES,
        "Slot-status updates delivered to client streams"
    );
    describe_counter!(
        ACCOUNT_UPDATES,
        "Filter-matched account updates delivered to client streams"
    );
    describe_counter!(
        ACCOUNT_BATCHES,
        "Committed-account batches received by account forwarders (pre-filter)"
    );
    describe_counter!(
        CLIENT_GONE,
        "Forwarder deliveries abandoned because the client stream went away, by kind"
    );
    describe_counter!(
        EVICTED_SUBSCRIPTIONS,
        "Subscriptions terminated by bridge eviction (slow consumer backlog), by hub"
    );
    describe_counter!(
        UNARY_REQUESTS,
        "Unary geyser.Geyser requests served, by method"
    );
}
