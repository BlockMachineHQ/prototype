use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use clap::Parser;
use cli::CliArgs;

use agave_snapshots::snapshot_archive_info::SnapshotArchiveInfoGetter;

use crate::geyser::UpdateBus;
use crate::gossip::{Spy, print_peers};
use crate::state::AccountStore;

pub mod cli;
pub mod geyser;
pub mod gossip;
pub mod query;
pub mod replay;
pub mod shred;
pub mod snapshot;
pub mod state;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let CliArgs {
        entrypoints,
        gossip_host,
        identity,
        wait,
        snapshot_archives_dir,
        ledger_dir,
        skip_snapshot,
        tvu_port_range,
        tvu_sockets,
        tvu_recv_buffer_bytes,
        query_account,
        query_program,
        demo_transfer,
    } = CliArgs::parse();

    if demo_transfer {
        let outcome = tokio::task::spawn_blocking(replay::demo::run_system_transfer_demo)
            .await?
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        tracing::info!(
            fee_payer = %outcome.fee_payer,
            recipient = %outcome.recipient,
            fee_payer_before = outcome.fee_payer_lamports_before,
            fee_payer_after = outcome.fee_payer_lamports_after,
            recipient_before = outcome.recipient_lamports_before,
            recipient_after = outcome.recipient_lamports_after,
            bus_account_updates = outcome.bus_account_updates,
            "MS4 demo: system transfer executed",
        );
        return Ok(());
    }

    tracing::info!(?entrypoints, "joining gossip");
    // Spy::start calls solana_net_utils::get_cluster_shred_version, which
    // spins up its own tokio runtime via block_on — illegal from inside
    // #[tokio::main]. Hop to a blocking thread.
    let spy = tokio::task::spawn_blocking({
        let entrypoints = entrypoints.clone();
        move || Spy::start(identity, &entrypoints, gossip_host)
    })
    .await??;

    spy.wait_for_peers(500, wait).await;
    print_peers(&spy.cluster_info);

    // Bind TVU sockets and advertise BEFORE snapshot fetch — that way leaders
    // start sending us shreds while the (slow) snapshot download runs, and
    // by the time the bank is loaded our shred buffers already have data.
    let shred_exit = Arc::new(AtomicBool::new(false));
    let shred_stage = shred::spawn(
        &spy.cluster_info,
        tvu_port_range,
        tvu_sockets,
        Some(tvu_recv_buffer_bytes),
        shred_exit.clone(),
    )?;

    let bus = UpdateBus::default();
    let store = AccountStore::new();

    if !skip_snapshot {
        // Snapshot peers take longer to appear in CRDS than ContactInfo.
        // Retry with backoff up to ~60s; if nothing appears, bail with a hint.
        let peers = wait_for_snapshot_peers(&spy, Duration::from_secs(60)).await?;
        tracing::info!(
            candidates = peers.len(),
            head_slot = peers[0].slot,
            head_hash = %peers[0].hash.0,
            head_rpc = %peers[0].rpc_addr,
            "selected snapshot peers",
        );
        let archives_dir = snapshot_archives_dir.clone();
        let served_by = tokio::task::spawn_blocking({
            let dir = archives_dir.clone();
            move || snapshot::fetch::fetch_full_snapshot(peers, &dir)
        })
        .await??;
        tracing::info!(
            peer = %served_by.pubkey,
            rpc = %served_by.rpc_addr,
            slot = served_by.slot,
            incremental_tip = ?served_by.incremental.map(|(s, _)| s),
            dir = %archives_dir.display(),
            "full snapshot downloaded",
        );

        // SVM-direct loader (D9 / MS2): extract the .tar.zst and parse the
        // append-vec accounts into our in-memory store. Skips Bank/AccountsDb.
        // We pull the actual archive path from agave-snapshots's path helper
        // rather than reconstructing the filename — the on-disk format
        // (.tar.zst vs .tar.bz2, hash encoding) is agave's choice, not ours.
        let archive_info = agave_snapshots::paths::get_highest_full_snapshot_archive_info(
            &archives_dir,
        )
        .ok_or("no full snapshot archive found after fetch")?;
        let archive_path = archive_info.path().to_path_buf();
        let extract_dir = ledger_dir.join("extracted");
        let snapshot_meta = tokio::task::spawn_blocking({
            let store = store.clone();
            move || {
                state::snapshot_loader::load_full_snapshot(&archive_path, &extract_dir, &store)
            }
        })
        .await??;
        tracing::info!(
            bank_slot = snapshot_meta.slot,
            accounts_loaded = snapshot_meta.accounts_loaded,
            "snapshot loaded into in-memory store",
        );

        // MS3 sanity: prove the bincode roundtrip on Clock. If this is None
        // after a successful load, either the sysvar account is missing
        // (snapshot corruption) or Clock's wire format drifted from
        // solana-clock 3.0.1 (agave version mismatch).
        match state::sysvars::read_clock(&store) {
            Some(clock) => tracing::info!(
                clock_slot = clock.slot,
                clock_epoch = clock.epoch,
                unix_ts = clock.unix_timestamp,
                "clock sysvar read",
            ),
            None => tracing::warn!("clock sysvar missing or undecodable"),
        }

        if !query_account.is_empty() || !query_program.is_empty() {
            let store = store.clone();
            let snapshot_slot = snapshot_meta.slot;
            tokio::task::spawn_blocking(move || {
                query::run(&store, snapshot_slot, &query_account, &query_program);
            })
            .await?;
        }

        // Teach the shred prefilter the snapshot slot. `should_discard_shred`
        // uses this to drop ancient repair-loops; without it we'd accept
        // everything until MS3+MS4 wire replay.
        shred_stage.filter.set_root(snapshot_meta.slot);
        shred_stage
            .filter
            .set_max_slot(snapshot_meta.slot.saturating_add(1024));

        let _ = bus;
        let _ = store;
    } else {
        if !query_account.is_empty() || !query_program.is_empty() {
            tracing::warn!("--query-* ignored because --skip-snapshot is set");
        }
        let _ = (bus, store);
    }

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("ctrl-c received, shutting down");
        }
        _ = tokio::time::sleep(Duration::from_secs(60 * 60 * 24)) => {
            tracing::info!("daily watchdog elapsed, shutting down");
        }
    }

    shred_exit.store(true, std::sync::atomic::Ordering::Relaxed);
    shred_stage.join();
    spy.shutdown();
    Ok(())
}

async fn wait_for_snapshot_peers(
    spy: &Spy,
    timeout: Duration,
) -> Result<Vec<snapshot::fetch::SnapshotPeer>, Box<dyn std::error::Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let peers = snapshot::fetch::pick_snapshot_peers(&spy.cluster_info)?;
        if !peers.is_empty() {
            return Ok(peers);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "no peer in CRDS advertised a full snapshot within {}s — try a longer --wait",
                timeout.as_secs()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
