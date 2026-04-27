use std::time::Duration;

use clap::Parser;
use cli::CliArgs;

use crate::gossip::{Spy, print_peers};

pub mod cli;
pub mod geyser;
pub mod gossip;
pub mod snapshot;
pub mod workers;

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
        skip_snapshot,
    } = CliArgs::try_parse()?;

    tracing::info!(?entrypoints, "joining gossip");
    let spy = Spy::start(identity, &entrypoints, gossip_host)?;

    spy.wait_for_peers(500, wait).await;
    print_peers(&spy.cluster_info);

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
        let archive_path = tokio::task::spawn_blocking({
            let dir = snapshot_archives_dir.clone();
            move || snapshot::fetch::fetch_full_snapshot(&peer, &dir)
        })
        .await??;
        tracing::info!(path = %archive_path.display(), "snapshot downloaded");
        // Next: snapshot::load::load_bank_forks(...) — M1 wip.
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
