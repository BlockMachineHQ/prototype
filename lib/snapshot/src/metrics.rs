//! Snapshot-pipeline metric names + descriptions. The backend (atomic
//! registry + `/metrics` server) lives in `bm-metrics`; emission happens via
//! the `metrics` facade at the modules' existing log cadences.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

/// Per-archive network download progress percent (0..100), labeled by `kind`
/// (`"full"` / `"incremental"`). Absent for local archives and clean store reuse;
/// the selected startup path is reported separately by `bm_snapshot_acquisition`.
pub const DOWNLOAD_PCT: &str = "bm_download_pct";

/// Decompressed bytes extracted from the snapshot tar stream (cumulative).
/// `rate()` of this is the live decode throughput — compare against the
/// download rate to confirm extract is overlapping the download.
pub const EXTRACT_BYTES: &str = "bm_extract_bytes_total";
/// Append-vec files extracted from the snapshot tar stream (cumulative).
pub const EXTRACT_FILES: &str = "bm_extract_appendvecs_total";
/// Accounts landed + scattered during phase A (cumulative, pre-dedup).
pub const EXTRACT_ACCOUNTS: &str = "bm_extract_accounts_total";

/// Register HELP/TYPE metadata. Call once, after the global recorder is
/// installed (descriptions emitted before install are dropped).
pub fn describe() {
    describe_gauge!(
        DOWNLOAD_PCT,
        "Snapshot archive network download progress percent (0-100), by kind; absent for local archives and clean store reuse (see bm_snapshot_acquisition)"
    );
    describe_counter!(
        EXTRACT_BYTES,
        "Decompressed bytes extracted from the snapshot tar (rate = decode throughput)"
    );
    describe_counter!(
        EXTRACT_FILES,
        "Append-vec files extracted from the snapshot tar"
    );
    describe_counter!(
        EXTRACT_ACCOUNTS,
        "Accounts landed + scattered in phase A (pre-dedup)"
    );
}
