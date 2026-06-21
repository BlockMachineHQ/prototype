//! Snapshot-pipeline metric names + descriptions. The backend (atomic
//! registry + `/metrics` server) lives in `bm-metrics`; emission happens via
//! the `metrics` facade at the modules' existing log cadences.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::describe_gauge;

/// Per-archive download progress percent (0..100), labeled by `kind`
/// (`"full"` / `"incremental"`).
pub const DOWNLOAD_PCT: &str = "bm_download_pct";

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed (descriptions emitted before install are dropped).
pub fn describe() {
    describe_gauge!(
        DOWNLOAD_PCT,
        "Snapshot archive download progress percent (0-100), by kind"
    );
}
