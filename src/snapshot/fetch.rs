//! Single-source HTTP snapshot download with peer ranking.
//!
//! Mainnet RPC peers (agave 3.1.x) don't honor HTTP Range — confirmed via
//! curl: every peer returns 200 with the full Content-Length regardless of
//! the Range header, and `Accept-Ranges` is absent. So multi-source / chunked
//! downloads aren't possible against the gossip-discovered population.
//!
//! Strategy: probe each peer for ~3s of real download throughput, sort by
//! observed kbps, drop any below the floor, then stream the whole file from
//! the fastest. On stall (watchdog) or transport failure: truncate the
//! partial and restart from byte 0 against the next-fastest peer. We can't
//! resume across peers because different peers serve different files at the
//! same path (we observed two peers reporting different Content-Length for
//! the same filename), so a Range-style resume would silently corrupt.

use std::{
    net::SocketAddr,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use solana_pubkey::Pubkey;
use tokio::{
    fs::OpenOptions,
    io::AsyncWriteExt,
    sync::Semaphore,
    task::JoinSet,
};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const PROBE_DURATION: Duration = Duration::from_secs(3);
const PROBE_BYTES_CAP: u64 = 16 * 1024 * 1024;
const PROBE_PARALLELISM: usize = 4;
const SPEED_CHECK_INTERVAL: Duration = Duration::from_secs(5);

pub(super) async fn run(
    client: &reqwest::Client,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
    dest: &Path,
    min_kbps: u64,
) -> Result<(), BoxError> {
    let total = head_content_length(client, peers, filename).await?;
    tracing::info!(bytes = total, "snapshot size");

    let ranked = probe_peers(client, peers, filename, min_kbps).await;
    if ranked.is_empty() {
        return Err(format!(
            "no peers passed {min_kbps} KB/s probe floor (out of {})",
            peers.len()
        )
        .into());
    }
    tracing::info!(
        kept = ranked.len(),
        total = peers.len(),
        "peers ranked by throughput",
    );

    let tmp = dest.with_extension("partial");
    let mut last_err: Option<BoxError> = None;

    for (i, (pubkey, addr, kbps)) in ranked.iter().enumerate() {
        tracing::info!(
            peer = %pubkey,
            %addr,
            probed_kbps = kbps,
            attempt = i + 1,
            of = ranked.len(),
            "starting download",
        );
        let url = format!("http://{}/{}", addr, filename);
        match download_full(client, &url, &tmp, total, min_kbps).await {
            Ok(()) => {
                tokio::fs::rename(&tmp, dest).await?;
                return Ok(());
            }
            Err(e) => {
                tracing::warn!(peer = %pubkey, error = %e, "download failed; trying next peer");
                let _ = tokio::fs::remove_file(&tmp).await;
                last_err = Some(e);
            }
        }
    }

    Err(last_err.unwrap_or_else(|| "all ranked peers exhausted".into()))
}

async fn head_content_length(
    client: &reqwest::Client,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
) -> Result<u64, BoxError> {
    for (pubkey, rpc_addr) in peers {
        let url = format!("http://{}/{}", rpc_addr, filename);
        match client.head(&url).send().await {
            Ok(resp) if resp.status().is_success() => {
                let cl = resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok());
                tracing::info!(
                    peer = %pubkey,
                    url = %url,
                    status = %resp.status(),
                    content_length = ?cl,
                    "HEAD response",
                );
                if let Some(len) = cl {
                    return Ok(len);
                }
            }
            Ok(resp) => {
                tracing::warn!(peer = %pubkey, url = %url, status = %resp.status(), "HEAD: non-success");
            }
            Err(e) => {
                tracing::warn!(peer = %pubkey, url = %url, error = %e, "HEAD: connection failed");
            }
        }
    }
    Err("no peer returned a valid Content-Length".into())
}

// Probe phase: open one GET per peer, read for up to PROBE_DURATION (or
// PROBE_BYTES_CAP), measure kbps, drop below floor, sort descending.
//
// PROBE_PARALLELISM caps concurrent probes so we don't drown the local
// downlink. Under contention each probe under-reports absolute throughput,
// but the relative ranking is preserved as long as contention is symmetric,
// which is what we need for picking the fastest peer.
async fn probe_peers(
    client: &reqwest::Client,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
    min_kbps: u64,
) -> Vec<(Pubkey, SocketAddr, u64)> {
    let sem = Arc::new(Semaphore::new(PROBE_PARALLELISM));
    let mut tasks = JoinSet::new();

    for (pubkey, addr) in peers {
        let pubkey = *pubkey;
        let addr = *addr;
        let url = format!("http://{}/{}", addr, filename);
        let client = client.clone();
        let sem = sem.clone();
        tasks.spawn(async move {
            let _permit = sem.acquire_owned().await.ok()?;
            let kbps = probe_one(&client, &url).await?;
            Some((pubkey, addr, kbps))
        });
    }

    let mut results: Vec<(Pubkey, SocketAddr, u64)> = Vec::new();
    while let Some(res) = tasks.join_next().await {
        if let Ok(Some((pubkey, addr, kbps))) = res {
            tracing::info!(peer = %pubkey, %addr, kbps, "probe ok");
            if kbps >= min_kbps {
                results.push((pubkey, addr, kbps));
            } else {
                tracing::info!(peer = %pubkey, %addr, kbps, floor = min_kbps, "probe below floor, dropping");
            }
        }
    }

    results.sort_by(|a, b| b.2.cmp(&a.2));
    results
}

async fn probe_one(client: &reqwest::Client, url: &str) -> Option<u64> {
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let started = Instant::now();
    let mut bytes: u64 = 0;
    let mut stream = resp.bytes_stream();

    while bytes < PROBE_BYTES_CAP {
        let remaining = PROBE_DURATION.checked_sub(started.elapsed())?;
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(chunk))) => bytes += chunk.len() as u64,
            _ => break,
        }
    }

    let secs = started.elapsed().as_secs_f64();
    if secs <= 0.05 || bytes == 0 {
        return None;
    }
    Some((bytes as f64 / secs / 1024.0) as u64)
}

async fn download_full(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    expected: u64,
    min_kbps: u64,
) -> Result<(), BoxError> {
    let resp = client.get(url).send().await?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {} from {url}", resp.status()).into());
    }

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dest)
        .await?;

    let started = Instant::now();
    let mut last_log = started;
    let mut last_check = started;
    let mut bytes_at_last_check: u64 = 0;
    let mut written: u64 = 0;

    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        file.write_all(&chunk).await?;
        written += chunk.len() as u64;

        if last_check.elapsed() >= SPEED_CHECK_INTERVAL {
            let delta = written - bytes_at_last_check;
            let kbps = (delta as f64 / last_check.elapsed().as_secs_f64() / 1024.0) as u64;
            if kbps < min_kbps {
                return Err(format!("watchdog: {kbps} KB/s below floor {min_kbps}").into());
            }
            last_check = Instant::now();
            bytes_at_last_check = written;
        }

        if last_log.elapsed() >= Duration::from_secs(2) {
            let pct = (written as f64 / expected as f64) * 100.0;
            let mbps = (written as f64) / started.elapsed().as_secs_f64() / 1_000_000.0;
            tracing::info!(
                pct = format!("{pct:.1}%"),
                mbps = format!("{mbps:.2}"),
                written,
                "progress",
            );
            last_log = Instant::now();
        }
    }
    file.flush().await?;

    if written != expected {
        return Err(format!("short read: got {written} of {expected} bytes").into());
    }
    Ok(())
}
