//! Single-source HTTP snapshot download with peer ranking, streamed straight
//! into the extract pipeline ([`crate::fetch_and_unpack`]) — the compressed
//! archive never lands on disk, so decode/land/scatter overlap the download.
//!
//! Mainnet RPC peers (agave 3.1.x) don't honor HTTP Range — confirmed via
//! curl: every peer returns 200 with the full Content-Length regardless of
//! the Range header, and `Accept-Ranges` is absent. So multi-source / chunked
//! downloads aren't possible against the gossip-discovered population.
//!
//! Strategy: probe each peer for ~3s of real download throughput
//! ([`rank_peers`]), sort by observed kbps, drop any below the floor, then
//! [`open_stream`] the fastest and feed its body to the zstd decoder. On stall
//! ([`WatchdogReader`]) or transport/decode failure the caller wipes the
//! partial extract and retries the next-fastest peer from byte 0. We can't
//! resume across peers because different peers serve different files at the
//! same path (we observed two peers reporting different Content-Length for
//! the same filename), so a Range-style resume would silently corrupt — and
//! with no archive on disk there is nothing to resume from anyway.
//!
//! Sync on purpose. The earlier ~22 MB/s plateau on `reqwest::blocking` came
//! from its hidden tokio runtime bridge (every read hops a channel from the
//! runtime thread), not from a lack of read/write overlap. With ureq doing
//! true blocking I/O on the TCP socket, the decoder's reads keep the link
//! saturated: the kernel's TCP receive buffer absorbs bytes between reads.

use std::{
    io::{self, Read},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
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

/// Publish terminal progress as soon as an archive has been consumed
/// successfully. The periodic reader update can miss 100% when a small stream
/// finishes between its two-second samples.
pub(super) fn mark_download_complete(kind: &'static str) {
    gauge!(DOWNLOAD_PCT, "kind" => kind).set(100.0);
}

// PROBE_PARALLELISM caps concurrent probes so we don't drown the local
// downlink. Under contention each probe under-reports absolute throughput,
// but the relative ranking is preserved as long as contention is symmetric,
// which is what we need for picking the fastest peer.
/// Probe + rank the peers for `filename`, dropping any below `min_kbps`.
/// Fastest first. The streaming download path then opens a live body per peer
/// via [`open_stream`] instead of writing to disk.
pub(super) fn rank_peers(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
    min_kbps: u64,
    kind: &str,
    cancelled: &Arc<AtomicBool>,
) -> Vec<(Pubkey, SocketAddr, u64)> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr, String)>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr, u64)>();

    let mut results: Vec<(Pubkey, SocketAddr, u64)> = thread::scope(|s| {
        for i in 0..PROBE_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            let cancelled = cancelled.clone();
            thread::Builder::new()
                .name(format!("bm-snap-thru-{i}"))
                .spawn_scoped(s, move || {
                    while let Ok((pubkey, addr, url)) = job_rx.recv() {
                        if cancelled.load(Ordering::Acquire) {
                            break;
                        }
                        if let Some(kbps) = probe_one(agent, &url, &cancelled) {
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
            if cancelled.load(Ordering::Acquire) {
                break;
            }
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

/// Open the response body for `filename` at `addr` and wrap it in a
/// throughput watchdog that enforces `min_kbps` mid-stream and publishes the
/// download-progress gauge. The returned reader feeds the zstd decoder
/// directly (streaming extract — the compressed archive never lands).
///
/// A stall surfaces as an [`io::Error`] from `read`, which the decoder/tar
/// walk propagates so the caller can fail over to the next-ranked peer.
pub(super) fn open_stream(
    agent: &ureq::Agent,
    addr: SocketAddr,
    filename: &str,
    min_kbps: u64,
    kind: &str,
    cancelled: Arc<AtomicBool>,
) -> anyhow::Result<WatchdogReader> {
    if cancelled.load(Ordering::Acquire) {
        return Err(
            io::Error::new(io::ErrorKind::Interrupted, "snapshot bootstrap cancelled").into(),
        );
    }
    let url = format!("http://{addr}/{filename}");
    let resp = agent.get(&url).call()?;
    if resp.status() != 200 {
        anyhow::bail!("HTTP {} from {url}", resp.status());
    }
    let content_len = resp
        .header("content-length")
        .and_then(|s| s.parse::<u64>().ok());
    tracing::info!(kind, %addr, content_length = ?content_len, "streaming download started");

    Ok(WatchdogReader {
        inner: resp.into_reader(),
        min_kbps,
        kind: kind.to_string(),
        content_len,
        started: Instant::now(),
        last_log: Instant::now(),
        last_check: Instant::now(),
        bytes_at_last_check: 0,
        read_total: 0,
        cancelled,
    })
}

/// A `Read` wrapper over an HTTP body that enforces the `min_kbps` floor every
/// `SPEED_CHECK_INTERVAL`, and emits the periodic progress gauge/log. On a
/// sub-floor interval it returns an `io::Error` so the streaming decoder aborts
/// and the caller fails over to the next peer. (The old disk-download path and
/// its `download_full` watchdog were retired by the streaming extract.)
pub(super) struct WatchdogReader {
    inner: Box<dyn Read + Send + Sync>,
    min_kbps: u64,
    kind: String,
    content_len: Option<u64>,
    started: Instant,
    last_log: Instant,
    last_check: Instant,
    bytes_at_last_check: u64,
    read_total: u64,
    cancelled: Arc<AtomicBool>,
}

impl Read for WatchdogReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "snapshot bootstrap cancelled",
            ));
        }
        let n = self.inner.read(buf)?;
        if self.cancelled.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "snapshot bootstrap cancelled",
            ));
        }
        if n == 0 {
            return Ok(0);
        }
        self.read_total += n as u64;

        if self.last_check.elapsed() >= SPEED_CHECK_INTERVAL {
            let delta = self.read_total - self.bytes_at_last_check;
            let kbps = (delta as f64 / self.last_check.elapsed().as_secs_f64() / 1024.0) as u64;
            if kbps < self.min_kbps {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("watchdog: {kbps} KB/s below floor {}", self.min_kbps),
                ));
            }
            self.last_check = Instant::now();
            self.bytes_at_last_check = self.read_total;
        }

        if self.last_log.elapsed() >= Duration::from_secs(2) {
            let mb_per_s =
                (self.read_total as f64) / self.started.elapsed().as_secs_f64() / 1_000_000.0;
            let pct_val = self
                .content_len
                .map(|len| (self.read_total as f64 / len as f64) * 100.0);
            if let Some(p) = pct_val {
                gauge!(DOWNLOAD_PCT, "kind" => self.kind.clone()).set(p);
            }
            let pct = pct_val.map(|p| format!("{p:.1}%"));
            tracing::info!(
                kind = self.kind,
                pct = ?pct,
                MBps = format!("{mb_per_s:.2}"),
                read = self.read_total,
                "streaming progress",
            );
            self.last_log = Instant::now();
        }

        Ok(n)
    }
}

fn probe_one(agent: &ureq::Agent, url: &str, cancelled: &AtomicBool) -> Option<u64> {
    let resp = agent.get(url).call().ok()?;
    if resp.status() != 200 {
        return None;
    }
    let mut reader = resp.into_reader();
    let started = Instant::now();
    let mut bytes: u64 = 0;
    let mut buf = vec![0u8; READ_BUF];

    while bytes < PROBE_BYTES_CAP
        && started.elapsed() < PROBE_DURATION
        && !cancelled.load(Ordering::Acquire)
    {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_download_is_reported_at_100_percent() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || mark_download_complete("incremental"));

        assert!(
            collector
                .render()
                .contains("bm_download_pct{kind=\"incremental\"} 100\n")
        );
    }

    #[test]
    fn watchdog_reader_observes_caller_cancellation() {
        let cancelled = Arc::new(AtomicBool::new(true));
        let mut reader = WatchdogReader {
            inner: Box::new(std::io::Cursor::new(vec![1, 2, 3])),
            min_kbps: 0,
            kind: "test".to_string(),
            content_len: Some(3),
            started: Instant::now(),
            last_log: Instant::now(),
            last_check: Instant::now(),
            bytes_at_last_check: 0,
            read_total: 0,
            cancelled,
        };

        let error = reader.read(&mut [0; 3]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(error.to_string(), "snapshot bootstrap cancelled");
    }
}
