//! Multi-source HTTP range download with reactive slow-peer eviction.
//!
//! No pre-ranking phase. We start chunks against the first N peers and let
//! per-chunk throughput watchdogs evict slow peers as we go. A peer is
//! evicted permanently for any of: ignoring Range headers, falling below
//! the throughput floor, or accumulating too many transient failures.

use std::{
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use solana_pubkey::Pubkey;
use tokio::{
    fs::OpenOptions,
    io::{AsyncSeekExt, AsyncWriteExt, SeekFrom},
    sync::Semaphore,
    task::JoinSet,
};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Transient failures (network errors, partial reads) before we give up on
/// a peer. Slow and range-unsupported peers are evicted in one strike.
const MAX_PEER_TRANSIENT_FAILURES: usize = 3;

/// How often we sample throughput for the watchdog. Doubles as the grace
/// period — the first check can't fire before this much wall time has
/// elapsed, which gives TCP slow-start room to ramp up before we judge.
const SPEED_CHECK_INTERVAL: Duration = Duration::from_secs(3);

/// Drive the multi-source download. Writes to `<dest>.partial` and renames
/// to `dest` on success — a crash mid-download won't leave a half-written
/// file masquerading as cached.
pub(super) async fn run(
    client: &reqwest::Client,
    peers: &[(Pubkey, SocketAddr)],
    filename: &str,
    dest: &Path,
    connections_per_peer: usize,
    min_chunk_size: u64,
    // Throughput floor per chunk. If a chunk averages below this over a
    // SPEED_CHECK_INTERVAL window, the chunk aborts and the peer is evicted.
    min_chunk_kbps: u64,
) -> Result<(), BoxError> {
    let total = head_content_length(client, peers, filename).await?;
    tracing::info!(bytes = total, "snapshot size");

    let max_chunks = peers.len() * connections_per_peer;
    let chunks = build_chunks(total, min_chunk_size, max_chunks);
    tracing::info!(
        chunks = chunks.len(),
        peers = peers.len(),
        conns_per_peer = connections_per_peer,
        min_kbps = min_chunk_kbps,
        "scheduling chunks",
    );

    let tmp = dest.with_extension("partial");
    {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .await?;
        file.set_len(total).await?;
    }

    // Per-peer state shared across chunk tasks. The failure counter is
    // atomic so a chunk discovering a peer is dead can fast-skip it for
    // every other in-flight chunk.
    let peers: Arc<Vec<(Pubkey, SocketAddr)>> = Arc::new(peers.to_vec());
    let semaphores: Arc<Vec<Arc<Semaphore>>> = Arc::new(
        (0..peers.len())
            .map(|_| Arc::new(Semaphore::new(connections_per_peer)))
            .collect(),
    );
    let failure_counts: Arc<Vec<AtomicUsize>> =
        Arc::new((0..peers.len()).map(|_| AtomicUsize::new(0)).collect());

    let mut tasks = JoinSet::new();
    for (i, range) in chunks.iter().copied().enumerate() {
        let primary_idx = i % peers.len();
        let client = client.clone();
        let tmp_path = tmp.clone();
        let filename = filename.to_string();
        let peers = peers.clone();
        let semaphores = semaphores.clone();
        let failure_counts = failure_counts.clone();
        let min_kbps = min_chunk_kbps;
        tasks.spawn(async move {
            chunk_with_failover(
                &client,
                &peers,
                &semaphores,
                &failure_counts,
                primary_idx,
                &filename,
                range,
                &tmp_path,
                min_kbps,
            )
            .await
        });
    }

    let mut bytes_done: u64 = 0;
    let started = Instant::now();
    let mut last_log = started;
    while let Some(res) = tasks.join_next().await {
        match res {
            Ok(Ok(n)) => {
                bytes_done += n;
                if last_log.elapsed() >= Duration::from_secs(2) {
                    let pct = (bytes_done as f64 / total as f64) * 100.0;
                    let mbps = (bytes_done as f64) / started.elapsed().as_secs_f64() / 1_000_000.0;
                    tracing::info!(
                        pct = format!("{pct:.1}%"),
                        mbps = format!("{mbps:.2}"),
                        "progress",
                    );
                    last_log = Instant::now();
                }
            }
            Ok(Err(e)) => {
                tasks.shutdown().await;
                let _ = tokio::fs::remove_file(&tmp).await;
                return Err(e);
            }
            Err(e) => {
                tasks.shutdown().await;
                let _ = tokio::fs::remove_file(&tmp).await;
                return Err(e.into());
            }
        }
    }

    tokio::fs::rename(&tmp, dest).await?;
    Ok(())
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
                if let Some(len) = resp.content_length() {
                    return Ok(len);
                }
                tracing::warn!(peer = %pubkey, status = %resp.status(), "HEAD: no Content-Length");
            }
            Ok(resp) => {
                tracing::warn!(peer = %pubkey, status = %resp.status(), "HEAD: non-success");
            }
            Err(e) => {
                tracing::warn!(peer = %pubkey, error = %e, "HEAD: connection failed");
            }
        }
    }
    Err("no peer returned a valid Content-Length".into())
}

// ---------- chunk download with failover ----------

enum ChunkError {
    /// Peer returned 200 instead of 206 — doesn't honor Range. Evict.
    RangeUnsupported,
    /// Throughput stayed below floor. Evict.
    TooSlow { observed_kbps: u64 },
    /// Network error, short read, non-2xx other than 200. Retryable.
    Transient(BoxError),
}

impl ChunkError {
    fn into_box(self) -> BoxError {
        match self {
            ChunkError::RangeUnsupported => "peer does not honor Range requests".into(),
            ChunkError::TooSlow { observed_kbps } => {
                format!("peer too slow ({observed_kbps} KB/s)").into()
            }
            ChunkError::Transient(e) => e,
        }
    }
}

/// Try each non-evicted peer starting at `primary_idx`, rotating round-robin
/// on failure. Returns the chunk's byte count on success so the caller can
/// update progress.
#[allow(clippy::too_many_arguments)]
async fn chunk_with_failover(
    client: &reqwest::Client,
    peers: &[(Pubkey, SocketAddr)],
    semaphores: &[Arc<Semaphore>],
    failure_counts: &[AtomicUsize],
    primary_idx: usize,
    filename: &str,
    range: (u64, u64),
    dest: &Path,
    min_kbps: u64,
) -> Result<u64, BoxError> {
    let n = peers.len();
    let chunk_bytes = range.1 - range.0 + 1;
    let mut last_err: Option<BoxError> = None;

    for offset in 0..n {
        let idx = (primary_idx + offset) % n;

        // Skip evicted peers without acquiring a permit slot.
        if failure_counts[idx].load(Ordering::Relaxed) >= MAX_PEER_TRANSIENT_FAILURES {
            continue;
        }

        // Acquire the *target* peer's permit. Earlier drafts held the
        // primary's permit while talking to a fallback, which over-
        // subscribed fallback peers during failover storms.
        let _permit = match semaphores[idx].clone().acquire_owned().await {
            Ok(p) => p,
            Err(_) => continue,
        };

        let url = format!("http://{}/{}", peers[idx].1, filename);
        match try_chunk(client, &url, range, dest, min_kbps).await {
            Ok(()) => return Ok(chunk_bytes),
            Err(ChunkError::RangeUnsupported) => {
                failure_counts[idx].store(MAX_PEER_TRANSIENT_FAILURES, Ordering::Relaxed);
                tracing::warn!(peer = %peers[idx].0, "peer ignored Range header, evicting");
                last_err = Some(ChunkError::RangeUnsupported.into_box());
            }
            Err(ChunkError::TooSlow { observed_kbps }) => {
                failure_counts[idx].store(MAX_PEER_TRANSIENT_FAILURES, Ordering::Relaxed);
                tracing::warn!(
                    peer = %peers[idx].0,
                    kbps = observed_kbps,
                    floor = min_kbps,
                    "peer too slow, evicting",
                );
                last_err = Some(ChunkError::TooSlow { observed_kbps }.into_box());
            }
            Err(ChunkError::Transient(e)) => {
                let count = failure_counts[idx].fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(
                    peer = %peers[idx].0,
                    failures = count,
                    error = %e,
                    "chunk attempt failed, trying next peer",
                );
                last_err = Some(e);
            }
        }
    }

    Err(last_err
        .unwrap_or_else(|| format!("all {} peers exhausted for chunk {:?}", n, range).into()))
}

/// Single chunk attempt against a single peer with throughput watchdog.
/// Pure I/O — failover policy lives in the caller.
async fn try_chunk(
    client: &reqwest::Client,
    url: &str,
    range: (u64, u64),
    dest: &Path,
    min_kbps: u64,
) -> Result<(), ChunkError> {
    let (start, end) = range;
    let resp = client
        .get(url)
        .header("Range", format!("bytes={}-{}", start, end))
        .send()
        .await
        .map_err(|e| ChunkError::Transient(e.into()))?;

    match resp.status().as_u16() {
        206 => {} // happy path
        200 => return Err(ChunkError::RangeUnsupported),
        s => return Err(ChunkError::Transient(format!("HTTP {s} from {url}").into())),
    }

    // Each task gets its own file handle; offsets are non-overlapping by
    // construction (see build_chunks) so parallel writes are safe.
    let mut file = OpenOptions::new()
        .write(true)
        .open(dest)
        .await
        .map_err(|e| ChunkError::Transient(e.into()))?;
    file.seek(SeekFrom::Start(start))
        .await
        .map_err(|e| ChunkError::Transient(e.into()))?;

    let expected = end - start + 1;
    let mut written: u64 = 0;

    // Watchdog state: track bytes since the last check window. The first
    // check can't fire until SPEED_CHECK_INTERVAL has elapsed, which
    // doubles as the grace period for TCP slow-start.
    let mut last_check = Instant::now();
    let mut bytes_at_last_check: u64 = 0;

    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| ChunkError::Transient(e.into()))?;
        file.write_all(&chunk)
            .await
            .map_err(|e| ChunkError::Transient(e.into()))?;
        written += chunk.len() as u64;

        let elapsed = last_check.elapsed();
        if elapsed >= SPEED_CHECK_INTERVAL {
            let delta = written - bytes_at_last_check;
            let kbps = (delta as f64 / elapsed.as_secs_f64() / 1024.0) as u64;
            if kbps < min_kbps {
                return Err(ChunkError::TooSlow {
                    observed_kbps: kbps,
                });
            }
            last_check = Instant::now();
            bytes_at_last_check = written;
        }
    }

    file.flush()
        .await
        .map_err(|e| ChunkError::Transient(e.into()))?;

    // Short read = peer closed the connection mid-chunk. Transient so the
    // failover loop tries another peer for this range.
    if written != expected {
        return Err(ChunkError::Transient(
            format!("short read: got {written} of {expected} bytes").into(),
        ));
    }

    Ok(())
}

/// Split [0, total) into ranges of roughly `min_chunk` bytes, capped at
/// `max_chunks` total. Inclusive on both ends to match HTTP `Range:
/// bytes=a-b` semantics.
fn build_chunks(total: u64, min_chunk: u64, max_chunks: usize) -> Vec<(u64, u64)> {
    if total == 0 {
        return Vec::new();
    }
    let by_size = total.div_ceil(min_chunk).max(1) as usize;
    let n = by_size.min(max_chunks).max(1);

    let chunk_size = total / (n as u64);
    let mut chunks = Vec::with_capacity(n);
    let mut start = 0u64;
    for i in 0..n {
        let end = if i == n - 1 {
            total - 1
        } else {
            start + chunk_size - 1
        };
        chunks.push((start, end));
        start = end + 1;
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_cover_full_range() {
        let chunks = build_chunks(1000, 100, 100);
        assert_eq!(chunks.first().unwrap().0, 0);
        assert_eq!(chunks.last().unwrap().1, 999);
        for w in chunks.windows(2) {
            assert_eq!(w[0].1 + 1, w[1].0);
        }
    }

    #[test]
    fn chunks_capped_by_max() {
        let chunks = build_chunks(10_000_000, 1, 8);
        assert_eq!(chunks.len(), 8);
        assert_eq!(chunks.last().unwrap().1, 9_999_999);
    }

    #[test]
    fn empty_total_yields_no_chunks() {
        assert!(build_chunks(0, 100, 10).is_empty());
    }
}
