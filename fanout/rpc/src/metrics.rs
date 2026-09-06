//! JSON-RPC plugin metric names + descriptions. The backend + `/metrics`
//! server live in `bm-metrics`; emission happens at [`crate::methods`]'s
//! single dispatch choke point (per-request cadence — the registry-Mutex
//! invariant in `lib/metrics/src/lib.rs` is respected).
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::counter` (leading `::`).

use ::metrics::describe_counter;

/// JSON-RPC requests dispatched, labeled `method` (the known method names,
/// or `other` for anything unrecognized — the label set is closed so clients
/// cannot inflate registry cardinality with arbitrary method strings).
pub const REQUESTS: &str = "bm_rpc_requests_total";
/// Dispatched requests that answered with a JSON-RPC error object, labeled
/// `method` (same closed label set as [`REQUESTS`]).
pub const ERRORS: &str = "bm_rpc_errors_total";

/// Resolve a wire method string to its metric label: one of the served
/// method names, or `other` for anything bm does not serve.
pub(crate) fn method_label(method: &str) -> &'static str {
    match method {
        "getHealth" => "getHealth",
        "getVersion" => "getVersion",
        "getSlot" => "getSlot",
        "getBlockHeight" => "getBlockHeight",
        "getLatestBlockhash" => "getLatestBlockhash",
        "isBlockhashValid" => "isBlockhashValid",
        "getAccountInfo" => "getAccountInfo",
        "getBalance" => "getBalance",
        _ => "other",
    }
}

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed, together with each instrumented crate's `describe()`.
pub fn describe() {
    describe_counter!(
        REQUESTS,
        "JSON-RPC requests dispatched by method (served methods; unknown methods are `other`)"
    );
    describe_counter!(
        ERRORS,
        "Dispatched JSON-RPC requests that answered with an error object, by method"
    );
}
