mod cli;
mod tracker;
mod votes;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_shred::{ForkChoice, SharedSlotPubkeys, ShredFilterState, ShredWindow, TvuIngress};
use clap::Parser;

/// Per-request RPC timeout (getSlot / getSlotLeaders / getVoteAccounts).
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const RPC_REACHABLE_KEEP: usize = 16;
const RPC_PROBE_WORKERS: usize = 16;
/// Default full-RPC endpoint when --rpc-peers is unset. Must serve getSlotLeaders
/// + getVoteAccounts (full RPC API) — gossip-discovered validators do not.
const DEFAULT_RPC: &str = "https://api.mainnet-beta.solana.com";

// Plain sync entry — threads only, no tokio. Snapshot-free, replay-free:
// gossip → RPC bootstrap (leaders + vote stakes) → TVU chain
// (receiver → prefilter → sigverify → decode → window) → fork tracker.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let cli::CliArgs {
        entrypoints,
        gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
        ingress,
        jito_bind,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
        shreds_dir,
        shred_ram_bytes,
        rpc_peers,
        rpc_quorum,
        leader_window_behind,
        leader_window_ahead,
        leader_refresh_interval,
        duration,
        report_interval,
        tip_poll_interval,
    } = cli::CliArgs::parse();

    let exit = Arc::new(AtomicBool::new(false));

    let tvu_ingress = match ingress {
        cli::Ingress::Turbine => TvuIngress::Turbine {
            port_range: tvu_port_range,
            num_sockets: tvu_num_sockets,
        },
        cli::Ingress::Jito => TvuIngress::Jito {
            bind_addr: jito_bind,
            num_sockets: tvu_num_sockets,
        },
    };

    // ---- Phase 1: gossip (shred_version always; TVU advertise only in turbine).
    tracing::info!(?entrypoints, ?ingress, "joining gossip");
    let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    // ---- Phase 2: RPC bootstrap. Leader map bracketing the live tip + the
    // per-vote-account stakes fork choice weights the 52% threshold by.
    let mut rpc = if rpc_peers.is_empty() {
        tracing::warn!(
            default = DEFAULT_RPC,
            "no --rpc-peers; using the default public full-RPC (gossip RPC peers serve only \
             minimal API — no getSlotLeaders/getVoteAccounts)",
        );
        bm_rpc::Rpc::new(vec![DEFAULT_RPC.to_string()], RPC_TIMEOUT)
    } else {
        bm_rpc::Rpc::new(rpc_peers, RPC_TIMEOUT)
    };
    rpc.retain_reachable(RPC_REACHABLE_KEEP, RPC_PROBE_WORKERS);
    if rpc.endpoints().is_empty() {
        return Err("no reachable RPC endpoints (all getSlot probes timed out)".into());
    }

    let (stakes, total_stake) = rpc.get_vote_accounts()?;
    if stakes.is_empty() || total_stake == 0 {
        tracing::warn!(
            "getVoteAccounts returned no stake — fork choice cannot confirm; the tree + fork \
             detection still work, but confirmed_tip will not advance",
        );
    } else {
        tracing::info!(
            vote_accounts = stakes.len(),
            total_stake,
            "loaded live vote stakes for fork-choice weighting",
        );
    }

    let tip = rpc.get_slot()?;
    let root = tip.saturating_sub(leader_window_behind);
    let max_slot = tip.saturating_add(leader_window_ahead);
    let len = max_slot.saturating_sub(root).saturating_add(1);
    let (initial_map, agreement) = rpc.build_slot_pubkeys(root, len, rpc_quorum)?;
    tracing::info!(
        tip,
        root,
        max_slot,
        endpoints_ok = agreement.endpoints_ok,
        disagreements = agreement.slots_with_disagreement,
        "initial leader map ready (RPC, snapshot-free)",
    );

    // ---- Phase 3: TVU chain → window (receiver → prefilter → sigverify → decode).
    let window = ShredWindow::open(
        &shreds_dir,
        bm_shred::WindowConfig {
            ram_slots: 8192,
            ram_bytes: shred_ram_bytes,
        },
        root,
    )?;
    let bound = bm_shred::socket::bind(&gossip_table, tvu_ingress, tvu_recv_buffer_bytes)?;
    tracing::info!(bound = %bound.advertised, sockets = bound.sockets.len(), ?ingress, "TVU bound");

    let recv = bm_shred::receiver::spawn(&bound.sockets, exit.clone());
    let filter = ShredFilterState::new(gossip_table.my_shred_version());
    filter.set_root(root);
    filter.set_max_slot(max_slot);
    let pre = bm_shred::prefilter::spawn(recv.batches, recv.stats.clone(), filter.clone(), exit.clone());
    let slot_pubkeys = SharedSlotPubkeys::new(initial_map);
    let sv = bm_shred::sigverify::spawn(pre.downstream, slot_pubkeys.clone(), exit.clone());
    let dec = bm_shred::decode::spawn(sv.downstream, window.clone(), exit.clone());

    // ---- Fork choice (the same module bm replays through), shared with nothing
    // else here — the tracker thread owns it via the Arc.
    let fork_choice = Arc::new(Mutex::new(ForkChoice::new(root, stakes, total_stake)));

    // ---- Tip tracker: slide the prefilter window + refresh the RPC leader map as
    // the live tip advances (and expose the live tip to the report's lag metric).
    let live_tip = Arc::new(AtomicU64::new(tip));

    let mut handles: Vec<JoinHandle<()>> = Vec::new();
    handles.extend(recv.threads);
    handles.push(pre.thread);
    handles.push(sv.thread);
    handles.push(dec.thread);
    handles.push(bm_rpc::tip_tracker::spawn(
        rpc,
        filter.clone(),
        slot_pubkeys.clone(),
        live_tip.clone(),
        bm_rpc::tip_tracker::Params {
            behind: leader_window_behind,
            ahead: leader_window_ahead,
            quorum: rpc_quorum,
            poll_interval: tip_poll_interval,
            refresh_interval: leader_refresh_interval,
            initial_covered: (root, max_slot.saturating_add(1)),
            floor: None,
        },
        exit.clone(),
    ));
    handles.push(tracker::spawn(
        dec.downstream,
        window,
        fork_choice,
        live_tip,
        report_interval,
        exit.clone(),
    ));

    tracing::info!(
        ?duration,
        report_interval_s = report_interval.as_secs(),
        "fork-probe running; ctrl-c to stop",
    );

    // ---- Block until ctrl-c or --duration (default 24h watchdog).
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
        Err(mpsc::RecvTimeoutError::Timeout) => tracing::info!("duration elapsed, shutting down"),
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
