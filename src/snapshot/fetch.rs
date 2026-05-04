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
//!
//! Sync on purpose. The earlier ~22 MB/s plateau on `reqwest::blocking` came
//! from its hidden tokio runtime bridge (every read hops a channel from the
//! runtime thread), not from a lack of read/write overlap. With ureq doing
//! true blocking I/O on the TCP socket, sequential `read → write_all` keeps
//! the link saturated: the kernel's TCP receive buffer absorbs bytes while
//! the write syscall hits the page cache, which returns in microseconds.

use std::{
    fs::OpenOptions,
    io::{Read, Write},
    net::SocketAddr,
    path::Path,
    thread,
    time::{Duration, Instant},
};

use solana_pubkey::Pubkey;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const PROBE_DURATION: Duration = Duration::from_secs(3);
const PROBE_BYTES_CAP: u64 = 16 * 1024 * 1024;
const PROBE_PARALLELISM: usize = 4;
const SPEED_CHECK_INTERVAL: Duration = Duration::from_secs(5);
const READ_BUF: usize = 1024 * 1024;

pub(super) fn run(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
    dest: &Path,
    min_kbps: u64,
) -> Result<(), BoxError> {
    let total = head_content_length(agent, peers, filename)?;
    tracing::info!(bytes = total, "snapshot size");

    let ranked = probe_peers(agent, peers, filename, min_kbps);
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
        match download_full(agent, &url, &tmp, total, min_kbps) {
            Ok(()) => {
                std::fs::rename(&tmp, dest)?;
                return Ok(());
            }
            Err(e) => {
                tracing::warn!(peer = %pubkey, error = %e, "download failed; trying next peer");
                let _ = std::fs::remove_file(&tmp);
                last_err = Some(e);
            }
        }
    }

    Err(last_err.unwrap_or_else(|| "all ranked peers exhausted".into()))
}

// Used only as a "size estimate" for progress display. The download_full
// function trusts each download peer's own Content-Length for completeness
// validation — peers serve files of slightly different sizes at the same
// path (we observed ~100 MB deltas), so cross-peer size comparison is not a
// safe correctness signal.
fn head_content_length(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
) -> Result<u64, BoxError> {
    for (pubkey, rpc_addr) in peers {
        let url = format!("http://{}/{}", rpc_addr, filename);
        match agent.head(&url).call() {
            Ok(resp) if resp.status() == 200 => {
                let cl = resp.header("content-length").and_then(|s| s.parse::<u64>().ok());
                tracing::info!(
                    peer = %pubkey,
                    url = %url,
                    status = resp.status(),
                    content_length = ?cl,
                    "HEAD response",
                );
                if let Some(len) = cl {
                    return Ok(len);
                }
            }
            Ok(resp) => {
                tracing::warn!(peer = %pubkey, url = %url, status = resp.status(), "HEAD: non-success");
            }
            Err(e) => {
                tracing::warn!(peer = %pubkey, url = %url, error = %e, "HEAD: connection failed");
            }
        }
    }
    Err("no peer returned a valid Content-Length".into())
}

// PROBE_PARALLELISM caps concurrent probes so we don't drown the local
// downlink. Under contention each probe under-reports absolute throughput,
// but the relative ranking is preserved as long as contention is symmetric,
// which is what we need for picking the fastest peer.
fn probe_peers(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
    min_kbps: u64,
) -> Vec<(Pubkey, SocketAddr, u64)> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr, String)>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr, u64)>();

    let mut results: Vec<(Pubkey, SocketAddr, u64)> = thread::scope(|s| {
        for _ in 0..PROBE_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            s.spawn(move || {
                while let Ok((pubkey, addr, url)) = job_rx.recv() {
                    if let Some(kbps) = probe_one(agent, &url) {
                        tracing::info!(peer = %pubkey, %addr, kbps, "probe ok");
                        let _ = res_tx.send((pubkey, addr, kbps));
                    } else {
                        tracing::warn!(peer = %pubkey, %addr, "probe failed");
                    }
                }
            });
        }
        drop(res_tx);

        for (pubkey, addr) in peers {
            let url = format!("http://{}/{}", addr, filename);
            let _ = job_tx.send((*pubkey, *addr, url));
        }
        drop(job_tx);

        res_rx.iter().collect()
    });

    results.retain(|&(pubkey, addr, kbps)| {
        if kbps < min_kbps {
            tracing::info!(peer = %pubkey, %addr, kbps, floor = min_kbps, "below floor, dropping");
            false
        } else {
            true
        }
    });
    results.sort_by_key(|&(_, _, kbps)| std::cmp::Reverse(kbps));
    results
}

fn probe_one(agent: &ureq::Agent, url: &str) -> Option<u64> {
    let resp = agent.get(url).call().ok()?;
    if resp.status() != 200 {
        return None;
    }
    let mut reader = resp.into_reader();
    let started = Instant::now();
    let mut bytes: u64 = 0;
    let mut buf = vec![0u8; READ_BUF];

    while bytes < PROBE_BYTES_CAP && started.elapsed() < PROBE_DURATION {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => bytes += n as u64,
            Err(_) => break,
        }
    }

    let secs = started.elapsed().as_secs_f64();
    if secs <= 0.05 || bytes == 0 {
        return None;
    }
    Some((bytes as f64 / secs / 1024.0) as u64)
}

fn download_full(
    agent: &ureq::Agent,
    url: &str,
    dest: &Path,
    expected_for_progress: u64,
    min_kbps: u64,
) -> Result<(), BoxError> {
    let resp = agent.get(url).call()?;
    if resp.status() != 200 {
        return Err(format!("HTTP {} from {url}", resp.status()).into());
    }

    // Each peer serves its own snapshot file, sometimes with a slightly
    // different size than another peer's at the same path (we observed
    // ~100 MB deltas in practice). Trust THIS response's Content-Length for
    // completeness, not the size we got from some unrelated peer's HEAD.
    let peer_len = resp
        .header("content-length")
        .and_then(|s| s.parse::<u64>().ok());
    if let Some(len) = peer_len {
        if len != expected_for_progress {
            tracing::info!(
                peer_len = len,
                head_len = expected_for_progress,
                delta = len as i64 - expected_for_progress as i64,
                "peer content-length differs from HEAD-probed size; trusting peer",
            );
        }
    }

    let mut reader = resp.into_reader();
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dest)?;

    let started = Instant::now();
    let mut last_log = started;
    let mut last_check = started;
    let mut bytes_at_last_check: u64 = 0;
    let mut written: u64 = 0;
    let mut buf = vec![0u8; READ_BUF];

    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        file.write_all(&buf[..n])?;
        written += n as u64;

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
            let pct = (written as f64 / expected_for_progress as f64) * 100.0;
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
    file.flush()?;

    // Validate against the ACTUAL response's declared length, if any. Without
    // a Content-Length the body just terminates at EOF and we trust that.
    if let Some(len) = peer_len {
        if written != len {
            return Err(format!(
                "short read from peer: got {written} of {len} bytes (peer's own Content-Length)"
            )
            .into());
        }
    }
    Ok(())
}
