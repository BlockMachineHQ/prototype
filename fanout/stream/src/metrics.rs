//! Stream-plugin (`geyser.Geyser`) metric names + descriptions. The backend
//! + `/metrics` server live in `bm-metrics`.
//!
//! Hot-path discipline (`lib/metrics/src/lib.rs` registry invariant): the
//! mux shard threads hoist their handle set once at thread entry via
//! [`ShardMetrics::enter`] and increment per event on pure atomics — the
//! per-emit registry Mutex is never taken in a per-account loop. The live
//! subscription gauge is incremented at registration and decremented on
//! every unregistration path (client gone, evicted, pool teardown).
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{Counter, Gauge, describe_counter, describe_gauge, gauge};

/// Live stream subscriptions, labeled `kind` (`slots` / `accounts`).
pub const SUBSCRIPTIONS: &str = "bm_stream_subscriptions";
/// Subscribe attempts, labeled `outcome` (`accepted` / `refused`).
pub const SUBSCRIBE_REQUESTS: &str = "bm_stream_subscribe_requests_total";
/// Slot updates delivered to client streams.
pub const SLOT_UPDATES: &str = "bm_stream_slot_updates_total";
/// Account updates (matched filters) delivered to client streams.
pub const ACCOUNT_UPDATES: &str = "bm_stream_account_updates_total";
/// Account batches fully expanded by account shards.
pub const ACCOUNT_BATCHES: &str = "bm_stream_account_batches_total";
/// Deliveries abandoned because the client stream went away, labeled `kind`.
pub const CLIENT_GONE: &str = "bm_stream_client_gone_total";
/// Subscriptions terminated for backlog overflow, labeled `hub`
/// (`slots` / `accounts`).
pub const EVICTED_SUBSCRIPTIONS: &str = "bm_stream_evicted_subscriptions_total";
/// Unary requests served, labeled `method`.
pub const UNARY_REQUESTS: &str = "bm_stream_unary_requests_total";

/// `kind` / `hub` label values shared by the subscription families.
pub mod kind {
    /// Slot-event shard pool / slot-lifecycle hub.
    pub const SLOTS: &str = "slots";
    /// Account-batch shard pool / accounts hub.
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

/// Hoisted handle set for one mux shard thread (`kind` = `slots` or
/// `accounts` from [`kind`]). The delivered counter resolves to
/// [`SLOT_UPDATES`] or [`ACCOUNT_UPDATES`] by kind; the batches counter is
/// accounts-only. Construct once per shard thread after the global recorder
/// is installed; the subscription gauge is managed per registration.
pub(crate) struct ShardMetrics {
    subscriptions: Gauge,
    delivered: Counter,
    batches: Option<Counter>,
    client_gone: Counter,
    evicted: Counter,
}

impl ShardMetrics {
    pub(crate) fn enter(kind: &'static str) -> Self {
        let (delivered, batches) = if kind == kind::ACCOUNTS {
            (
                ::metrics::counter!(ACCOUNT_UPDATES),
                Some(::metrics::counter!(ACCOUNT_BATCHES)),
            )
        } else {
            (::metrics::counter!(SLOT_UPDATES), None)
        };
        Self {
            subscriptions: gauge!(SUBSCRIPTIONS, "kind" => kind),
            delivered,
            batches,
            client_gone: ::metrics::counter!(CLIENT_GONE, "kind" => kind),
            evicted: ::metrics::counter!(EVICTED_SUBSCRIPTIONS, "hub" => kind),
        }
    }

    pub(crate) fn subscribed(&self) {
        self.subscriptions.increment(1.0);
    }

    pub(crate) fn unsubscribed(&self) {
        self.subscriptions.decrement(1.0);
    }

    pub(crate) fn delivered(&self) {
        self.delivered.increment(1);
    }

    pub(crate) fn batch(&self) {
        if let Some(batches) = &self.batches {
            batches.increment(1);
        }
    }

    pub(crate) fn client_gone(&self) {
        self.client_gone.increment(1);
    }

    pub(crate) fn evicted(&self) {
        self.evicted.increment(1);
    }
}

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed, together with each instrumented crate's `describe()`.
pub fn describe() {
    describe_gauge!(
        SUBSCRIPTIONS,
        "Live geyser.Geyser subscriptions by kind (slots / accounts mux registrations)"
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
        "Committed-account batches fully expanded by account shards"
    );
    describe_counter!(
        CLIENT_GONE,
        "Deliveries abandoned because the client stream went away, by kind"
    );
    describe_counter!(
        EVICTED_SUBSCRIPTIONS,
        "Subscriptions terminated for backlog overflow (slow consumer), by hub"
    );
    describe_counter!(
        UNARY_REQUESTS,
        "Unary geyser.Geyser requests served, by method"
    );
}
