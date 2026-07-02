//! Egress metric names + descriptions. Emission happens on the `bmStreamPump`
//! thread once per sealed slot (~2.5/s) — never per record and never on a replay
//! thread, so observability adds no hot-path cost. The backend + `/metrics`
//! server live in `bm-metrics`.
//!
//! NB: `crate::metrics` collides with the `metrics` facade crate; the pump
//! imports the macros as `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

/// Slots the feed dropped at the tap because the pump was behind (bounded
/// channel full). Must stay ~0; growth means the pump/customers can't keep up —
/// but replay is never affected (drop-on-full).
pub const TAP_DROPPED: &str = "bm_stream_tap_dropped_total";

/// Current depth of the feed→pump channel (slots waiting to be fanned out).
pub const PUMP_DEPTH: &str = "bm_stream_pump_depth";

/// Per-subscriber updates dropped because a customer's own queue was full.
/// Surfaces to that customer as a `Lag` gap marker; other subscribers and
/// replay are unaffected.
pub const SUBSCRIBER_LAGGED: &str = "bm_stream_subscriber_lagged_total";

/// Currently connected subscribers.
pub const SUBSCRIBERS: &str = "bm_stream_subscribers";

pub fn describe() {
    describe_counter!(TAP_DROPPED, "Slots dropped at the feed tap (pump behind)");
    describe_gauge!(PUMP_DEPTH, "Feed->pump channel depth, in slots");
    describe_counter!(
        SUBSCRIBER_LAGGED,
        "Updates dropped to a slow subscriber (reported to it as Lag)"
    );
    describe_gauge!(SUBSCRIBERS, "Connected gRPC subscribers");
}
