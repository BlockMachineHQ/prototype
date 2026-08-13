pub const PEERS: &str = "bm_snap_inventory_peers";
pub const MATCHES: &str = "bm_snap_inventory_matches";
pub const ACTIVE_FULL_SLOT: &str = "bm_snap_active_full_slot";
pub const ACTIVE_INCREMENTAL_SLOT: &str = "bm_snap_active_incremental_slot";
pub const WAITING_FAST: &str = "bm_snap_waiting_for_fast_source";
pub const DOWNLOAD_ACTIVE: &str = "bm_snap_download_active";
pub const DOWNLOAD_FAILURES: &str = "bm_snap_download_failures_total";
pub const PUBLICATIONS: &str = "bm_snap_publications_total";
pub const DISK_AVAILABLE: &str = "bm_snap_disk_available_bytes";

pub fn describe() {
    ::metrics::describe_gauge!(
        PEERS,
        "Snapshot peers retained in the refreshable inventory"
    );
    ::metrics::describe_gauge!(
        MATCHES,
        "Peers advertising a compatible full/incremental pair"
    );
    ::metrics::describe_gauge!(ACTIVE_FULL_SLOT, "Published full snapshot slot");
    ::metrics::describe_gauge!(
        ACTIVE_INCREMENTAL_SLOT,
        "Published incremental snapshot slot"
    );
    ::metrics::describe_gauge!(
        WAITING_FAST,
        "1 while no source satisfies the projected download limit"
    );
    ::metrics::describe_gauge!(DOWNLOAD_ACTIVE, "Active archive transfer by kind");
    ::metrics::describe_counter!(DOWNLOAD_FAILURES, "Failed archive transfers by kind");
    ::metrics::describe_counter!(PUBLICATIONS, "Successfully published snapshot generations");
    ::metrics::describe_gauge!(
        DISK_AVAILABLE,
        "Available bytes on the inactive generation mount"
    );
}

pub fn init() {
    for name in [
        PEERS,
        MATCHES,
        ACTIVE_FULL_SLOT,
        ACTIVE_INCREMENTAL_SLOT,
        WAITING_FAST,
        DISK_AVAILABLE,
    ] {
        ::metrics::gauge!(name).set(0.0);
    }
    for kind in ["full", "incremental"] {
        ::metrics::gauge!(DOWNLOAD_ACTIVE, "kind" => kind).set(0.0);
        ::metrics::counter!(DOWNLOAD_FAILURES, "kind" => kind).absolute(0);
    }
    ::metrics::counter!(PUBLICATIONS).absolute(0);
}
