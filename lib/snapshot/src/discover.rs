use bm_gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

// 16 concurrent discovery probes: enough to sweep the peer list quickly
// without drowning the downlink (same sizing rationale as PROBE_PARALLELISM
// in fetch.rs — symmetric contention preserves the relative ranking).
const DISCOVERY_PARALLELISM: usize = 16;

/// A resolved incremental file plus the peers serving that exact `(slot, hash)`.
pub(super) type IncrementalBucket = (IncrementalSnapshotName, Vec<(Pubkey, SocketAddr)>);

pub(super) fn run(
    gossip_table: &GossipTable,
    agent: &ureq::Agent,
) -> anyhow::Result<super::SnapshotPair> {
    let candidates: Vec<(Pubkey, SocketAddr)> = gossip_table
        .all_peers()
        .iter()
        .filter_map(|(peer, _)| peer.rpc().map(|addr| (*peer.pubkey(), addr)))
        .collect();
    probe_candidates(candidates, agent)
}

/// Probe exactly the operator-pinned peers (`--snapshot-peer`) instead of the
/// CRDS sweep. Same probe + selection semantics; the candidate list is the
/// pinned set, so the returned pair's peers are only pinned peers.
pub(super) fn run_pinned(
    peers: &[(Pubkey, SocketAddr)],
    agent: &ureq::Agent,
) -> anyhow::Result<super::SnapshotPair> {
    probe_candidates(peers.to_vec(), agent)
}

fn probe_candidates(
    candidates: Vec<(Pubkey, SocketAddr)>,
    agent: &ureq::Agent,
) -> anyhow::Result<super::SnapshotPair> {
    let total = candidates.len();

    tracing::info!(candidates = total, "probing rpc peers for snapshot");

    // Fixed worker pool over a job queue. Mainnet CRDS yields ~2-3k RPC
    // candidates; spawning one OS thread per candidate (then gating their
    // I/O) reserves several GB of stack VA for threads that spend their
    // entire lives blocked on a permit. The pool size IS the concurrency
    // limit — no semaphore needed.
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr)>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<ProbeResult>();

    let completed = AtomicUsize::new(0);
    let matched = AtomicUsize::new(0);
    let in_flight = AtomicUsize::new(0);

    let results: Vec<ProbeResult> = thread::scope(|s| {
        for i in 0..DISCOVERY_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            let completed = &completed;
            let matched = &matched;
            let in_flight = &in_flight;
            thread::Builder::new()
                .name(format!("bm-snap-probe-{i:02}"))
                .spawn_scoped(s, move || {
                    while let Ok((pubkey, rpc_addr)) = job_rx.recv() {
                        in_flight.fetch_add(1, Ordering::Relaxed);
                        if let Some(pr) = probe_peer(agent, pubkey, rpc_addr) {
                            let _ = res_tx.send(pr);
                            matched.fetch_add(1, Ordering::Relaxed);
                        }
                        in_flight.fetch_sub(1, Ordering::Relaxed);
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                })
                .expect("spawn snap discover probe");
        }
        drop(res_tx);

        for cand in candidates {
            let _ = job_tx.send(cand);
        }
        drop(job_tx);

        // Heartbeat. Per-probe HEAD timeout is up to probe_timeout (~8s) and
        // there are thousands of candidates against 16 workers, so the phase
        // is otherwise silent for minutes — only successful probes log.
        // in_flight surfaces stuck-worker situations (e.g. all but one done,
        // one straggler running out the deadline).
        thread::Builder::new()
            .name("bm-snap-probe-tick".into())
            .spawn_scoped(s, || {
                loop {
                    thread::sleep(Duration::from_secs(3));
                    let done = completed.load(Ordering::Relaxed);
                    if done >= total {
                        break;
                    }
                    tracing::info!(
                        probed = done,
                        of = total,
                        in_flight = in_flight.load(Ordering::Relaxed),
                        matches = matched.load(Ordering::Relaxed),
                        "snapshot discovery progress",
                    );
                }
            })
            .expect("spawn snap discover heartbeat");

        res_rx.iter().collect()
    });

    select_pair(results)
}

/// After the full snapshot is extracted, re-resolve the FRESHEST incremental
/// whose `base_slot` matches `full_slot` across `peers`. The incremental is a
/// moving target — validators roll it every few minutes and keep only the
/// latest — so the file named at discovery is typically gone ~17 min later;
/// re-resolving at download time both avoids that 404 AND starts replay ~2500
/// slots closer to the tip (those slots arrive baked into the account state
/// instead of being replay-executed). Returns `(name, peers)` buckets sorted
/// by slot DESCENDING (freshest first); empty iff the base rolled (no peer
/// serves a compatible incremental).
pub(super) fn resolve_latest_incremental(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    full_slot: Slot,
) -> Vec<IncrementalBucket> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr)>();
    let (res_tx, res_rx) =
        crossbeam_channel::unbounded::<(IncrementalSnapshotName, Pubkey, SocketAddr)>();

    let results: Vec<(IncrementalSnapshotName, Pubkey, SocketAddr)> = thread::scope(|s| {
        for i in 0..DISCOVERY_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            thread::Builder::new()
                .name(format!("bm-snap-reincr-{i:02}"))
                .spawn_scoped(s, move || {
                    while let Ok((pubkey, rpc_addr)) = job_rx.recv() {
                        let name =
                            resolve_snapshot_name(agent, rpc_addr, "incremental-snapshot.tar.bz2")
                                .as_deref()
                                .and_then(parse_incremental_snapshot_name);
                        if let Some(name) = name {
                            // Only the same base; a different base_slot means the
                            // peer rolled to a new full and can't extend ours.
                            if name.base_slot == full_slot {
                                let _ = res_tx.send((name, pubkey, rpc_addr));
                            }
                        }
                    }
                })
                .expect("spawn snap re-incremental probe");
        }
        drop(res_tx);

        for cand in peers {
            let _ = job_tx.send(*cand);
        }
        drop(job_tx);

        res_rx.iter().collect()
    });

    // Bucket by exact (slot, hash) so peers serving the identical file are
    // grouped for failover, then order freshest-first.
    let mut buckets: HashMap<(Slot, Hash), IncrementalBucket> = HashMap::new();
    for (name, pubkey, addr) in results {
        buckets
            .entry((name.slot, name.hash))
            .or_insert_with(|| (name, Vec::new()))
            .1
            .push((pubkey, addr));
    }
    let mut out: Vec<IncrementalBucket> = buckets.into_values().collect();
    out.sort_by_key(|b| std::cmp::Reverse(b.0.slot));
    out
}

fn select_pair(results: Vec<ProbeResult>) -> anyhow::Result<super::SnapshotPair> {
    let mut buckets: HashMap<PairKey, Vec<(Pubkey, SocketAddr)>> = HashMap::new();
    for pr in results {
        if pr.incremental.base_slot != pr.full.slot {
            continue;
        }

        tracing::info!(
            peer = %pr.pubkey,
            addr = %pr.rpc_addr,
            full_name = %pr.full_name,
            incremental_name = %pr.incremental_name,
            full_slot = pr.full.slot,
            incremental_slot = pr.incremental.slot,
            "snapshot probe ok",
        );
        buckets
            .entry(PairKey {
                full_slot: pr.full.slot,
                full_hash: pr.full.hash,
                incremental_slot: pr.incremental.slot,
                incremental_hash: pr.incremental.hash,
            })
            .or_default()
            .push((pr.pubkey, pr.rpc_addr));
    }

    if buckets.is_empty() {
        anyhow::bail!(
            "no reachable peers found with a compatible full + incremental snapshot pair"
        );
    }

    let (pair, peers) = buckets
        .into_iter()
        .max_by(|(pair_a, peers_a), (pair_b, peers_b)| {
            pair_a
                .incremental_slot
                .cmp(&pair_b.incremental_slot)
                .then_with(|| peers_a.len().cmp(&peers_b.len()))
                .then_with(|| pair_a.full_slot.cmp(&pair_b.full_slot))
        })
        .expect("non-empty by check above");

    Ok(super::SnapshotPair {
        full_slot: pair.full_slot,
        full_hash: pair.full_hash,
        incremental_slot: pair.incremental_slot,
        incremental_hash: pair.incremental_hash,
        peers,
    })
}

struct ProbeResult {
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
    full_name: String,
    incremental_name: String,
    full: FullSnapshotName,
    incremental: IncrementalSnapshotName,
}

fn probe_peer(agent: &ureq::Agent, pubkey: Pubkey, rpc_addr: SocketAddr) -> Option<ProbeResult> {
    let full_name = resolve_snapshot_name(agent, rpc_addr, "snapshot.tar.bz2")?;
    let incremental_name = resolve_snapshot_name(agent, rpc_addr, "incremental-snapshot.tar.bz2")?;
    let full = parse_full_snapshot_name(&full_name)?;
    let incremental = parse_incremental_snapshot_name(&incremental_name)?;

    if incremental.base_slot != full.slot {
        return None;
    }

    Some(ProbeResult {
        pubkey,
        rpc_addr,
        full_name,
        incremental_name,
        full,
        incremental,
    })
}

fn resolve_snapshot_name(
    agent: &ureq::Agent,
    rpc_addr: SocketAddr,
    endpoint: &str,
) -> Option<String> {
    let probe_url = format!("http://{}/{}", rpc_addr, endpoint);
    let resp = agent.head(&probe_url).call().ok()?;
    if resp.status() != 200 {
        return None;
    }
    let final_url = resp.get_url();
    final_url.rsplit('/').next().map(str::to_string)
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PairKey {
    full_slot: Slot,
    full_hash: Hash,
    incremental_slot: Slot,
    incremental_hash: Hash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FullSnapshotName {
    pub slot: Slot,
    pub hash: Hash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct IncrementalSnapshotName {
    pub base_slot: Slot,
    pub slot: Slot,
    pub hash: Hash,
}

pub(super) fn parse_full_snapshot_name(name: &str) -> Option<FullSnapshotName> {
    let name = name.strip_suffix(".tar.zst")?;
    let name = name.strip_prefix("snapshot-")?;
    let (slot_str, hash_str) = name.split_once('-')?;
    let slot: Slot = slot_str.parse().ok()?;
    let hash = parse_hash(hash_str)?;
    Some(FullSnapshotName { slot, hash })
}

pub(super) fn parse_incremental_snapshot_name(name: &str) -> Option<IncrementalSnapshotName> {
    let name = name.strip_suffix(".tar.zst")?;
    let name = name.strip_prefix("incremental-snapshot-")?;
    let (base_slot_str, rest) = name.split_once('-')?;
    let (slot_str, hash_str) = rest.split_once('-')?;
    let base_slot: Slot = base_slot_str.parse().ok()?;
    let slot: Slot = slot_str.parse().ok()?;
    let hash = parse_hash(hash_str)?;
    Some(IncrementalSnapshotName {
        base_slot,
        slot,
        hash,
    })
}

fn parse_hash(hash_str: &str) -> Option<Hash> {
    let hash_bytes = bs58::decode(hash_str).into_vec().ok()?;
    let bytes: [u8; 32] = hash_bytes.try_into().ok()?;
    Some(Hash::from(bytes))
}

/// Loopback HTTP file server for streaming-bootstrap fixtures (extends
/// `redirect_server` with real bodies): HEAD/GET on `snapshot.tar.bz2` /
/// `incremental-snapshot.tar.bz2` answers a 302 to the matching served name;
/// HEAD/GET on a served name answers 200, and GET additionally sleeps
/// `body_delay` before writing the body — `fetch::rank_peers` drops probes
/// that finish within 50 ms and zstd fixture bodies are tiny, so an
/// artificial time-to-first-byte keeps probes rankable (a larger delay also
/// deterministically ranks below a smaller one). Returns the bound address,
/// a per-filename GET-body counter, and a stop flag. `Connection: close`
/// keeps the accept loop stateless.
#[cfg(test)]
pub(super) type BodyHits =
    std::sync::Arc<std::collections::HashMap<String, std::sync::Arc<AtomicUsize>>>;

#[cfg(test)]
pub(super) fn serving_server(
    files: Vec<(String, Vec<u8>)>,
    body_delay: Duration,
) -> (
    SocketAddr,
    BodyHits,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let hits: std::sync::Arc<std::collections::HashMap<_, _>> = std::sync::Arc::new(
        files
            .iter()
            .map(|(name, _)| (name.clone(), std::sync::Arc::new(AtomicUsize::new(0))))
            .collect(),
    );
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flag = stop.clone();
    let thread_hits = hits.clone();
    std::thread::spawn(move || {
        let mut buf = [0u8; 2048];
        'accept: while !stop_flag.load(Ordering::Relaxed) {
            let Ok((mut conn, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            // TCP reads need not contain a complete request, even on loopback.
            // Bound both total header bytes and elapsed time; bad clients only
            // lose their connection, never the fixture's accept loop.
            // Accepted sockets can inherit the listener's nonblocking mode.
            if conn.set_nonblocking(false).is_err() {
                continue;
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut n = 0;
            let header_end = loop {
                if let Some(end) = buf[..n].windows(4).position(|w| w == b"\r\n\r\n") {
                    break end;
                }
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if n == buf.len()
                    || remaining.is_zero()
                    || conn.set_read_timeout(Some(remaining)).is_err()
                {
                    continue 'accept;
                }
                match conn.read(&mut buf[n..]) {
                    Ok(0) => continue 'accept,
                    Ok(read) => n += read,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => continue 'accept,
                }
            };
            let Ok(head) = std::str::from_utf8(&buf[..header_end]) else {
                continue;
            };
            let mut parts = head.split("\r\n").next().unwrap_or_default().split(' ');
            let (Some(method), Some(path), Some(version)) =
                (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if !matches!(method, "HEAD" | "GET")
                || !path.starts_with('/')
                || path.bytes().any(|b| b.is_ascii_control())
                || !matches!(version, "HTTP/1.0" | "HTTP/1.1")
                || parts.next().is_some()
            {
                continue;
            }

            let redirect_target = |probe: &str| {
                files
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .find(|name| name.starts_with(probe))
            };

            let response: Vec<u8> = if let Some(name) = path
                .trim_start_matches('/')
                .strip_suffix(".tar.bz2")
                .and_then(redirect_target)
            {
                let location = format!("/{name}");
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .into_bytes()
            } else if let Some((name, body)) =
                files.iter().find(|(name, _)| path == format!("/{name}"))
            {
                thread_hits[name].fetch_add((method != "HEAD") as usize, Ordering::Relaxed);
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = conn.write_all(header.as_bytes());
                let _ = conn.flush();
                if method != "HEAD" {
                    // Delay the BODY, not the headers: fetch's throughput
                    // probe starts its clock when the response head arrives,
                    // so only body latency counts toward the 50 ms floor.
                    std::thread::sleep(body_delay);
                    let _ = conn.write_all(body);
                }
                continue;
            } else {
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string()
                    .into_bytes()
            };
            let _ = conn.write_all(&response);
            let _ = conn.flush();
        }
    });
    (addr, hits, stop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn serving_server_waits_for_fragmented_requests() {
        let name = "snapshot-2-fixture.tar.zst";
        let (addr, hits, stop) =
            serving_server(vec![(name.into(), b"body".to_vec())], Duration::ZERO);
        for (method, path, status) in [
            ("GET", name, "200 OK"),
            ("HEAD", name, "200 OK"),
            ("HEAD", "snapshot.tar.bz2", "302 Found"),
        ] {
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            conn.set_read_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            conn.write_all(format!("{method} /snap").as_bytes())
                .unwrap();
            // Hold the partial path until a read times out: routing now would
            // emit a spurious 404 instead of waiting for the remaining bytes.
            let error = conn.read(&mut [0u8; 1]).unwrap_err();
            assert!(matches!(
                error.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ));
            conn.write_all(format!("{} HTTP/1.1\r\nHost: localhost\r\n", &path[4..]).as_bytes())
                .unwrap();
            // A complete request line alone still must not route before the
            // terminating empty header line arrives.
            let error = conn.read(&mut [0u8; 1]).unwrap_err();
            assert!(matches!(
                error.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ));
            conn.write_all(b"\r\n").unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut response = String::new();
            conn.read_to_string(&mut response).unwrap();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}\r\n")),
                "{response}"
            );
            if method == "GET" {
                assert!(response.ends_with("\r\n\r\nbody"));
            } else {
                assert!(response.ends_with("\r\n\r\n"));
            }
        }
        assert_eq!(hits[name].load(Ordering::Relaxed), 1);
        stop.store(true, Ordering::Relaxed);
    }

    #[test]
    fn serving_server_rejects_bad_requests_and_keeps_serving() {
        let (addr, _, stop) = serving_server(
            vec![("snapshot-2-fixture.tar.zst".into(), b"body".to_vec())],
            Duration::ZERO,
        );
        for (request, eof) in [
            (vec![b'x'; 2048], false),          // Exhausted header budget, without EOF.
            (b"GET /snapshot".to_vec(), true),  // EOF before complete headers.
            (b"GET\r\n\r\n".to_vec(), true),    // Malformed request line.
            (b"GET /snapshot".to_vec(), false), // Stalled request times out.
        ] {
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            conn.write_all(&request).unwrap();
            if eof {
                conn.shutdown(std::net::Shutdown::Write).unwrap();
            }
            assert_eq!(conn.read(&mut [0u8; 1]).unwrap(), 0);
            let response = ureq::head(&format!("http://{addr}/snapshot-2-fixture.tar.zst"))
                .timeout(Duration::from_secs(3))
                .call()
                .unwrap();
            assert_eq!(response.status(), 200);
        }
        stop.store(true, Ordering::Relaxed);
    }

    /// Minimal loopback HTTP responder mimicking an agave RPC snapshot
    /// endpoint: HEAD on a probe path redirects (302) to the served archive
    /// name; HEAD on that name answers 200 with an empty body. `Connection:
    /// close` keeps every hop on its own connection so the accept loop stays
    /// stateless.
    fn redirect_server(full_name: &str, incremental_name: &str) -> (SocketAddr, Arc<AtomicBool>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let full = full_name.to_string();
        let incremental = incremental_name.to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 2048];
            while !stop_flag.load(Ordering::Relaxed) {
                let Ok((mut conn, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                };
                let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
                let n = conn.read(&mut buf).unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]);
                let path = head.split(' ').nth(1).unwrap_or_default().to_string();
                let response: &str = if path.ends_with(&full) || path.ends_with(&incremental) {
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                } else if path.ends_with("incremental-snapshot.tar.bz2") {
                    &format!(
                        "HTTP/1.1 302 Found\r\nLocation: /{incremental}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                } else if path.ends_with("snapshot.tar.bz2") {
                    &format!(
                        "HTTP/1.1 302 Found\r\nLocation: /{full}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                };
                let _ = conn.write_all(response.as_bytes());
            }
        });
        (addr, stop)
    }

    #[test]
    fn pinned_discovery_resolves_exactly_the_named_peer() {
        let full_hash = Hash::new_unique();
        let incremental_hash = Hash::new_unique();
        let full_name = format!("snapshot-100-{full_hash}.tar.zst");
        let incremental_name = format!("incremental-snapshot-100-200-{incremental_hash}.tar.zst");
        let (addr, stop) = redirect_server(&full_name, &incremental_name);

        let pubkey = Pubkey::new_unique();
        let pair = crate::discover_pinned(&[(pubkey, addr)], Duration::from_secs(5)).unwrap();

        assert_eq!(pair.full_slot, 100);
        assert_eq!(pair.full_hash, full_hash);
        assert_eq!(pair.incremental_slot, 200);
        assert_eq!(pair.incremental_hash, incremental_hash);
        assert_eq!(pair.peers, vec![(pubkey, addr)]);

        stop.store(true, Ordering::Relaxed);
    }

    #[test]
    fn pinned_discovery_fails_closed_on_an_unserving_peer() {
        // Bind + drop to pick a loopback port nothing listens on.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let error = crate::discover_pinned(&[(Pubkey::new_unique(), addr)], Duration::from_secs(3))
            .unwrap_err();
        assert!(error.to_string().contains("served no compatible"));
    }
}
