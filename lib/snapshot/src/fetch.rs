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

// `::metrics` is the facade crate; `crate::metrics` is our own names module.
use crate::metrics::DOWNLOAD_PCT;
use ::metrics::gauge;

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
    kind: &str,
) -> anyhow::Result<()> {
    let ranked = probe_peers(agent, peers, filename, min_kbps, kind);
    if ranked.is_empty() {
        anyhow::bail!(
            "no peers passed {min_kbps} KB/s probe floor for {kind} snapshot (out of {})",
            peers.len()
        );
    }

    tracing::info!(
        kind,
        kept = ranked.len(),
        total = peers.len(),
        "peers ranked by throughput",
    );

    let tmp = dest.with_extension("partial");
    let mut last_err: Option<anyhow::Error> = None;

    for (i, (pubkey, addr, kbps)) in ranked.iter().enumerate() {
        tracing::info!(
            kind,
            peer = %pubkey,
            %addr,
            probed_KBps = kbps,
            attempt = i + 1,
            of = ranked.len(),
            "starting download",
        );
        let url = format!("http://{}/{}", addr, filename);
        match download_full(agent, &url, &tmp, min_kbps, kind) {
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

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("all ranked peers exhausted")))
}

pub(super) fn run_pair(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    full_filename: &str,
    full_dest: &Path,
    incremental_filename: &str,
    incremental_dest: &Path,
    min_kbps: u64,
) -> anyhow::Result<()> {
    let full_tmp = full_dest.with_extension("partial");
    let incremental_tmp = incremental_dest.with_extension("partial");

    let full_agent = agent.clone();
    let incremental_agent = agent.clone();

    let (full_res, incremental_res) = thread::scope(|s| {
        let full = thread::Builder::new()
            .name("bm-snap-fetch-full".into())
            .spawn_scoped(s, || {
                run(
                    &full_agent,
                    peers,
                    full_filename,
                    full_dest,
                    min_kbps,
                    "full",
                )
            })
            .expect("spawn full snapshot fetch worker");
        let incremental = thread::Builder::new()
            .name("bm-snap-fetch-incremental".into())
            .spawn_scoped(s, || {
                run(
                    &incremental_agent,
                    peers,
                    incremental_filename,
                    incremental_dest,
                    min_kbps,
                    "incremental",
                )
            })
            .expect("spawn incremental snapshot fetch worker");

        let full_res = full
            .join()
            .map_err(|_| anyhow::anyhow!("full snapshot fetch worker panicked"))
            .and_then(|r| r);
        let incremental_res = incremental
            .join()
            .map_err(|_| anyhow::anyhow!("incremental snapshot fetch worker panicked"))
            .and_then(|r| r);

        (full_res, incremental_res)
    });

    if full_res.is_err() || incremental_res.is_err() {
        let _ = std::fs::remove_file(&full_tmp);
        let _ = std::fs::remove_file(&incremental_tmp);
    }

    full_res.map_err(|e| anyhow::anyhow!("full snapshot download failed: {e:#}"))?;
    incremental_res.map_err(|e| anyhow::anyhow!("incremental snapshot download failed: {e:#}"))?;
    Ok(())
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
    kind: &str,
) -> Vec<(Pubkey, SocketAddr, u64)> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr, String)>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr, u64)>();

    let mut results: Vec<(Pubkey, SocketAddr, u64)> = thread::scope(|s| {
        for i in 0..PROBE_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            thread::Builder::new()
                .name(format!("bm-snap-thru-{i}"))
                .spawn_scoped(s, move || {
                    while let Ok((pubkey, addr, url)) = job_rx.recv() {
                        if let Some(kbps) = probe_one(agent, &url) {
                            tracing::info!(kind, peer = %pubkey, %addr, KBps = kbps, "probe ok");
                            let _ = res_tx.send((pubkey, addr, kbps));
                        } else {
                            tracing::warn!(kind, peer = %pubkey, %addr, "probe failed");
                        }
                    }
                })
                .expect("spawn snap throughput probe");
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
            tracing::info!(kind, peer = %pubkey, %addr, KBps = kbps, floor_KBps = min_kbps, "below floor, dropping");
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
    min_kbps: u64,
    kind: &str,
) -> anyhow::Result<()> {
    let resp = agent.get(url).call()?;
    if resp.status() != 200 {
        anyhow::bail!("HTTP {} from {url}", resp.status());
    }

    // Each peer serves its own snapshot file, sometimes with a slightly
    // different size than another peer's at the same path — observed deltas
    // range from ~100 MB to ~2.5 GB. So we read the Content-Length off THIS
    // GET response and use it for both progress display and completeness
    // validation; cross-peer comparison was never a correctness signal.
    let peer_len = resp
        .header("content-length")
        .and_then(|s| s.parse::<u64>().ok());
    tracing::info!(kind, content_length = ?peer_len, "download started");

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
                anyhow::bail!("watchdog: {kbps} KB/s below floor {min_kbps}");
            }
            last_check = Instant::now();
            bytes_at_last_check = written;
        }

        if last_log.elapsed() >= Duration::from_secs(2) {
            let mb_per_s = (written as f64) / started.elapsed().as_secs_f64() / 1_000_000.0;
            let pct_val = peer_len.map(|len| (written as f64 / len as f64) * 100.0);
            if let Some(p) = pct_val {
                gauge!(DOWNLOAD_PCT, "kind" => kind.to_string()).set(p);
            }
            let pct = pct_val.map(|p| format!("{p:.1}%"));
            tracing::info!(
                kind,
                pct = ?pct,
                MBps = format!("{mb_per_s:.2}"),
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
            anyhow::bail!(
                "short read from peer: got {written} of {len} bytes (peer's own Content-Length)"
            );
        }
    }

    // The periodic progress emit fires on a 2s tick, so the terminal sample
    // lands wherever the last tick happened (e.g. 90.9%) and the gauge freezes
    // below 100. Pin it to 100 now that the download is complete and validated.
    gauge!(DOWNLOAD_PCT, "kind" => kind.to_string()).set(100.0);

    Ok(())
}
