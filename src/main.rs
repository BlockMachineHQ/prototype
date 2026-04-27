use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use clap::Parser;
use cli::CliArgs;

use crate::geyser::{AccountsUpdateNotifierShim, UpdateBus};
use crate::gossip::{Spy, print_peers};
use crate::snapshot::load::LedgerLayout;

pub mod cli;
pub mod geyser;
pub mod gossip;
pub mod query;
pub mod snapshot;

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
        query_account,
        query_program,
    } = CliArgs::try_parse()?;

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

    let bus = UpdateBus::default();
    let notifier = AccountsUpdateNotifierShim::new(bus.clone());

    if !skip_snapshot {
        // Snapshot peers take longer to appear in CRDS than ContactInfo.
        // Retry with backoff up to ~60s; if nothing appears, bail with a hint.
        let peer = wait_for_snapshot_peer(&spy, Duration::from_secs(60)).await?;
        tracing::info!(
            slot = peer.slot,
            hash = %peer.hash.0,
            rpc = %peer.rpc_addr,
            "selected snapshot peer",
        );
        let rpc_addr = peer.rpc_addr;
        let archives_dir = snapshot_archives_dir.clone();
        tokio::task::spawn_blocking({
            let dir = archives_dir.clone();
            move || snapshot::fetch::fetch_full_snapshot(&peer, &dir)
        })
        .await??;
        tracing::info!(dir = %archives_dir.display(), "snapshot downloaded");

        let layout = LedgerLayout::new(&ledger_dir);
        let genesis = tokio::task::spawn_blocking({
            let layout_root = layout.root.clone();
            move || snapshot::load::prepare_genesis(&rpc_addr, &layout_root)
        })
        .await??;
        tracing::info!(hash = %genesis.hash(), "genesis loaded");

        let load_exit = Arc::new(AtomicBool::new(false));
        let (bank_forks, hashes) = tokio::task::spawn_blocking({
            let archives_dir = archives_dir.clone();
            let notifier = notifier.clone();
            let load_exit = load_exit.clone();
            move || snapshot::load::load_bank_forks(&genesis, &archives_dir, &layout, notifier, load_exit)
        })
        .await??;
        tracing::info!(
            full_slot = hashes.full.0.0,
            full_hash = %hashes.full.0.1.0,
            "bank forks ready",
        );

        if !query_account.is_empty() || !query_program.is_empty() {
            let bank = bank_forks.read().unwrap().root_bank();
            tokio::task::spawn_blocking(move || {
                query::run(&bank, &query_account, &query_program);
            })
            .await?;
        }

        // Hold bank_forks for the lifetime of the process — AccountsDb's
        // background threads expect it. Subsequent milestones will move this
        // into a shared service struct.
        let _bank_forks = bank_forks;
        let _ = (bus, load_exit);
    } else {
        if !query_account.is_empty() || !query_program.is_empty() {
            tracing::warn!("--query-* ignored because --skip-snapshot is set");
        }
        let _ = (bus, notifier);
    }

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("ctrl-c received, shutting down");
        }
        _ = tokio::time::sleep(Duration::from_secs(60 * 60 * 24)) => {
            tracing::info!("daily watchdog elapsed, shutting down");
        }
    }

    spy.shutdown();
    Ok(())
}

async fn wait_for_snapshot_peer(
    spy: &Spy,
    timeout: Duration,
) -> Result<snapshot::fetch::SnapshotPeer, Box<dyn std::error::Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(peer) = snapshot::fetch::pick_snapshot_peer(&spy.cluster_info)? {
            return Ok(peer);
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
