mod cli;
mod observer;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bm_gossip::GossipTable;
use bm_shred::{SharedSlotPubkeys, ShredFilterState, ShredWindow, SlotComplete};
use clap::Parser;

use crate::observer::Shared;

/// Per-request RPC timeout. getSlotLeaders for a ~1k-slot window is small;
/// 10 s tolerates a slow peer without parking the tip tracker.
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const REPAIR_WINDOW_RAM_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Keep at most this many reachable RPC endpoints after the startup probe.
const RPC_REACHABLE_KEEP: usize = 16;
/// Parallel workers for the reachability probe (mirrors discover.rs's pool).
const RPC_PROBE_WORKERS: usize = 16;
/// Default full-RPC endpoint when --rpc-peers is not given. Must serve
/// getSlotLeaders (full RPC API) — gossip-discovered validators do not.
const DEFAULT_RPC: &str = "https://api.mainnet-beta.solana.com";

// Plain sync entry — threads only, no tokio (solana-net-utils sync helpers
// panic inside a runtime). Snapshot-free: gossip → RPC bootstrap → TVU chain
// (receiver → prefilter → sigverify → observer), with the window bracketing
// the live tip.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let cli::CliArgs {
        entrypoints,
        gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
        rpc_peers,
        rpc_quorum,
        leader_window_behind,
        leader_window_ahead,
        leader_refresh_interval,
        enable_repair,
        repair_port,
        duration,
        report_interval,
        tip_poll_interval,
    } = cli::CliArgs::parse();

    let exit = Arc::new(AtomicBool::new(false));

    // ---- Phase 1: gossip. Needed to advertise TVU + learn the cluster
    // shred_version, and (absent --rpc-peers) to discover RPC peers.
    tracing::info!(?entrypoints, "joining gossip");
    let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    // ---- Phase 2: RPC bootstrap. Build a leader map bracketing the live tip.
    // Gossip-discovered validators serve only the minimal RPC API (getSlot but
    // NOT getSlotLeaders → -32601), so the leader bootstrap needs a full-RPC
    // endpoint. Default to the public one; --rpc-peers overrides.
    let mut rpc = if rpc_peers.is_empty() {
        tracing::warn!(
            default = DEFAULT_RPC,
            "no --rpc-peers given; using the default public full-RPC for the leader \
             bootstrap (gossip RPC peers serve only minimal API — no getSlotLeaders)",
        );
        bm_rpc::Rpc::new(vec![DEFAULT_RPC.to_string()], RPC_TIMEOUT)
    } else {
        bm_rpc::Rpc::new(rpc_peers, RPC_TIMEOUT)
    };
    // Drop unreachable endpoints up front so the tip poll + leader refresh don't
    // stall on timeouts (matters when --rpc-peers is a long gossip-derived list).
    rpc.retain_reachable(RPC_REACHABLE_KEEP, RPC_PROBE_WORKERS);
    if rpc.endpoints().is_empty() {
        return Err("no reachable RPC endpoints (all getSlot probes timed out)".into());
    }
    tracing::info!(
        endpoints = rpc.endpoints().len(),
        quorum = rpc_quorum,
        "rpc endpoints ready"
    );

    let tip = rpc.get_slot()?;
    let root = tip.saturating_sub(leader_window_behind);
    let max_slot = tip.saturating_add(leader_window_ahead);
    let len = max_slot.saturating_sub(root).saturating_add(1);
    let (initial_map, agreement) = rpc.build_slot_pubkeys(root, len, rpc_quorum)?;
    tracing::info!(
        tip,
        root,
        max_slot,
        slots = agreement.slots,
        endpoints_queried = agreement.endpoints_queried,
        endpoints_ok = agreement.endpoints_ok,
        disagreements = agreement.slots_with_disagreement,
        "initial leader map (TentativeRpc — never confirmed against a snapshot)",
    );

    // ---- Phase 3: wire the TVU chain manually (mirrors bm_shred::spawn but
    // stops before decode — the observer consumes the verified stream).
    let bound = bm_shred::socket::bind(
        &gossip_table,
        bm_shred::TvuIngress::Turbine {
            port_range: tvu_port_range,
            num_sockets: tvu_num_sockets,
        },
        tvu_recv_buffer_bytes,
    )?;
    tracing::info!(
        advertised = %bound.advertised,
        sockets = bound.sockets.len(),
        "TVU sockets bound + advertised",
    );

    let recv = bm_shred::receiver::spawn(&bound.sockets, exit.clone());
    let filter = ShredFilterState::new(gossip_table.my_shred_version());
    filter.set_root(root);
    filter.set_max_slot(max_slot);
    let pre = bm_shred::prefilter::spawn(recv.batches, recv.stats.clone(), filter.clone(), exit.clone());
    let slot_pubkeys = SharedSlotPubkeys::new(initial_map);
    let sv = bm_shred::sigverify::spawn(pre.downstream, slot_pubkeys.clone(), exit.clone());

    let shared = Shared::default();
    shared.tip.store(tip, Ordering::Relaxed);

    let mut handles: Vec<JoinHandle<()>> = Vec::new();
    handles.extend(recv.threads);
    handles.push(pre.thread);
    handles.push(sv.thread);
    handles.push(observer::spawn(
        sv.downstream,
        recv.stats.clone(),
        shared.clone(),
        report_interval,
        exit.clone(),
    ));
    handles.push(bm_rpc::tip_tracker::spawn(
        rpc,
        filter.clone(),
        slot_pubkeys.clone(),
        shared.tip.clone(),
        bm_rpc::tip_tracker::Params {
            behind: leader_window_behind,
            ahead: leader_window_ahead,
            quorum: rpc_quorum,
            poll_interval: tip_poll_interval,
            refresh_interval: leader_refresh_interval,
            initial_covered: (root, max_slot.saturating_add(1)),
            // Observe-only probe: keep the legacy tip-centered band (no backfill
            // below the live window).
            floor: None,
        },
        exit.clone(),
    ));

    // ---- Phase 4 (optional, H5): pull-based repair against a dedicated
    // window, bootstrapped purely by the frontier probe (no turbine feed), so
    // it measures repair reception in isolation for an unstaked node.
    if enable_repair {
        let window_dir = std::env::temp_dir().join("shred-probe-repair-window");
        let window = ShredWindow::open(
            &window_dir,
            bm_shred::WindowConfig {
                ram_slots: 8192,
                ram_bytes: REPAIR_WINDOW_RAM_BYTES,
            },
            root,
        )?;
        let (complete_tx, complete_rx) = crossbeam_channel::unbounded::<SlotComplete>();
        // Repair forwards verified shreds over a bounded hand-off to a single
        // window inserter (in bm that's the decode thread; the probe has no
        // decode stage, so a tiny dedicated inserter fills the role).
        let (insert_tx, insert_rx) = crossbeam_channel::bounded::<Vec<u8>>(64 * 1024);
        {
            let window = window.clone();
            let exit = exit.clone();
            handles.push(
                std::thread::Builder::new()
                    .name("probeRepairIns".into())
                    .spawn(move || {
                        while !exit.load(Ordering::Relaxed) {
                            match insert_rx.recv_timeout(Duration::from_millis(500)) {
                                Ok(payload) => {
                                    match window.insert_payload(&payload) {
                                        Ok(bm_shred::window::InsertResult::Completed(c)) => {
                                            let _ = complete_tx.send(c);
                                        }
                                        Ok(_) => {}
                                        Err(e) => {
                                            tracing::debug!(%e, "probe repair insert failed")
                                        }
                                    }
                                }
                                Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
                                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                            }
                        }
                    })
                    .expect("spawn probe repair inserter"),
            );
        }
        let cluster_info = Arc::clone(&*gossip_table);
        let repair_handle = bm_shred::repair::spawn(
            bm_shred::repair::RepairConfig::steady_state(repair_port, Vec::new()),
            cluster_info,
            identity.clone(),
            window.clone(),
            slot_pubkeys.clone(),
            insert_tx,
            // Observe-only probe: no replay, no fork choice — blind frontier probe.
            None,
            exit.clone(),
        )?;
        handles.push(repair_handle);
        handles.push(spawn_repair_observer(
            complete_rx,
            window,
            shared.clone(),
            leader_window_behind,
            exit.clone(),
        ));
        tracing::info!(dir = %window_dir.display(), "repair (H5) enabled — pull-only window");
    }

    tracing::info!(
        ?duration,
        report_interval_s = report_interval.as_secs(),
        "shred-probe running; ctrl-c to stop",
    );

    // ---- Block until ctrl-c or --duration (default: 24h watchdog).
    let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>();
    ctrlc::set_handler(move || {
        let _ = shutdown_tx.send(());
    })
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
        format!("install ctrl-c handler: {e}").into()
    })?;
    let watchdog = duration.unwrap_or(Duration::from_secs(60 * 60 * 24));
    match shutdown_rx.recv_timeout(watchdog) {
        Ok(()) => tracing::info!("ctrl-c received, shutting down"),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            tracing::info!("duration elapsed, shutting down")
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            tracing::warn!("shutdown channel disconnected, shutting down")
        }
    }

    exit.store(true, Ordering::Relaxed);
    for handle in handles {
        if let Err(e) = handle.join() {
            tracing::warn!(?e, "thread join failed");
        }
    }
    gossip_table.shutdown();

    Ok(())
}

/// Counts repair-completed slots and slides the repair window's root forward to
/// keep the frontier probe near the tip (nothing replays this window).
fn spawn_repair_observer(
    complete_rx: crossbeam_channel::Receiver<SlotComplete>,
    window: ShredWindow,
    shared: Shared,
    behind: u64,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("shredProbeRepObs".into())
        .spawn(move || {
            let mut completed: u64 = 0;
            let mut last_log = Instant::now();
            let mut last_slide = Instant::now();
            while !exit.load(Ordering::Relaxed) {
                match complete_rx.recv_timeout(Duration::from_millis(500)) {
                    Ok(_) => completed += 1,
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                }
                if last_slide.elapsed() >= Duration::from_secs(2) {
                    let tip = shared.tip.load(Ordering::Relaxed);
                    let _ = window.prune_below(tip.saturating_sub(behind));
                    last_slide = Instant::now();
                }
                if last_log.elapsed() >= Duration::from_secs(5) {
                    tracing::info!(
                        repaired_slots_completed = completed,
                        window_root = window.root(),
                        "probe report :: repair (H5, pull-only)",
                    );
                    last_log = Instant::now();
                }
            }
        })
        .expect("spawn repair observer")
}
