//! Shared two-stage HTTP qualification and exact transfer primitives.

use crate::{QualifiedSource, SnapshotPeer, SnapshotPolicy};
use ::metrics::gauge;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::metrics::DOWNLOAD_PCT;

const SHORT_PROBE_BYTES_CAP: u64 = 16 * 1024 * 1024;
const PROBE_PARALLELISM: usize = 4;
const RATE_WINDOW: Duration = Duration::from_secs(5);
const READ_BUF: usize = 1024 * 1024;
const WATCHDOG_TOLERANCE_NUMERATOR: u32 = 7;
const WATCHDOG_TOLERANCE_DENOMINATOR: u32 = 6;
const WATCHDOG_SLOW_WINDOWS: u8 = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferReceipt {
    pub bytes: u64,
    pub blake3: [u8; 32],
}

#[derive(Clone, Debug)]
pub struct ShortProbe {
    pub peer: SnapshotPeer,
    pub filename: String,
    pub content_length: u64,
    pub kbps: u64,
    pub projected_duration: Duration,
}

pub(super) fn mark_download_complete(kind: &'static str) {
    gauge!(DOWNLOAD_PCT, "kind" => kind).set(100.0);
}

/// Run bounded parallel short probes. Results are measurements, not qualified
/// sources; callers shortlist them before uncontended sustained qualification.
pub fn short_probe_sources(
    peers: &[SnapshotPeer],
    filename: &str,
    policy: &SnapshotPolicy,
) -> Vec<ShortProbe> {
    short_probe_sources_inner(peers, filename, policy, None)
}

pub fn short_probe_sources_interruptible(
    peers: &[SnapshotPeer],
    filename: &str,
    policy: &SnapshotPolicy,
    exit: &AtomicBool,
) -> Vec<ShortProbe> {
    short_probe_sources_inner(peers, filename, policy, Some(exit))
}

fn short_probe_sources_inner(
    peers: &[SnapshotPeer],
    filename: &str,
    policy: &SnapshotPolicy,
    exit: Option<&AtomicBool>,
) -> Vec<ShortProbe> {
    let agent = policy.probe_agent();
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<SnapshotPeer>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<ShortProbe>();
    let mut results = thread::scope(|scope| {
        for i in 0..PROBE_PARALLELISM {
            let agent = &agent;
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            thread::Builder::new()
                .name(format!("bm-snap-short-{i}"))
                .spawn_scoped(scope, move || {
                    while let Ok(peer) = job_rx.recv() {
                        if exit.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                            break;
                        }
                        match short_probe(agent, &peer, filename, policy, exit) {
                            Ok(probe) => {
                                let _ = res_tx.send(probe);
                            }
                            Err(error) => {
                                tracing::info!(source = %peer, %error, "short snapshot probe failed");
                            }
                        }
                    }
                })
                .expect("spawn short snapshot probe");
        }
        drop(res_tx);
        for peer in peers {
            if exit.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                break;
            }
            let _ = job_tx.send(peer.clone());
        }
        drop(job_tx);
        res_rx.iter().collect::<Vec<_>>()
    });
    results.sort_by_key(|probe| std::cmp::Reverse(probe.kbps));
    results
}

fn short_probe(
    agent: &ureq::Agent,
    peer: &SnapshotPeer,
    filename: &str,
    policy: &SnapshotPolicy,
    exit: Option<&AtomicBool>,
) -> anyhow::Result<ShortProbe> {
    let (mut reader, content_length) = open_probe(agent, peer, filename)?;
    let (bytes, elapsed) = read_for(
        &mut reader,
        policy.short_probe_duration,
        Some(SHORT_PROBE_BYTES_CAP),
        exit,
    )?;
    let rate = measured_rate(bytes, elapsed)
        .ok_or_else(|| anyhow::anyhow!("short probe returned no useful sample"))?;
    Ok(ShortProbe {
        peer: peer.clone(),
        filename: filename.to_owned(),
        content_length,
        kbps: (rate / 1024.0) as u64,
        projected_duration: projected_duration(content_length, rate),
    })
}

/// Qualify one finalist in isolation. Warmup bytes are discarded, then complete
/// five-second windows are measured and the slowest window is used. This makes
/// acceptance conservative and avoids parallel-probe downlink contention.
pub fn sustain_qualify(
    finalist: &ShortProbe,
    policy: &SnapshotPolicy,
) -> anyhow::Result<QualifiedSource> {
    sustain_qualify_inner(finalist, policy, None)
}

pub fn sustain_qualify_interruptible(
    finalist: &ShortProbe,
    policy: &SnapshotPolicy,
    exit: &AtomicBool,
) -> anyhow::Result<QualifiedSource> {
    sustain_qualify_inner(finalist, policy, Some(exit))
}

fn sustain_qualify_inner(
    finalist: &ShortProbe,
    policy: &SnapshotPolicy,
    exit: Option<&AtomicBool>,
) -> anyhow::Result<QualifiedSource> {
    anyhow::ensure!(
        !policy.max_download_duration.is_zero(),
        "maximum snapshot download duration must be greater than zero"
    );
    anyhow::ensure!(
        policy.sustained_probe_duration > policy.sustained_probe_warmup,
        "sustained probe duration must exceed warmup"
    );
    let agent = policy.probe_agent();
    let (mut reader, content_length) = open_probe(&agent, &finalist.peer, &finalist.filename)?;
    anyhow::ensure!(
        content_length == finalist.content_length,
        "archive size changed after short probe: expected {}, got {}",
        finalist.content_length,
        content_length
    );

    let started = Instant::now();
    let mut buffer = vec![0u8; READ_BUF];
    let mut windows = Vec::new();
    let mut window_started = Instant::now();
    let mut window_bytes = 0u64;
    while started.elapsed() < policy.sustained_probe_duration {
        anyhow::ensure!(
            !exit.is_some_and(|flag| flag.load(Ordering::Relaxed)),
            "snapshot qualification interrupted"
        );
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        if started.elapsed() >= policy.sustained_probe_warmup {
            window_bytes += read as u64;
            if window_started.elapsed() >= RATE_WINDOW {
                windows.push((window_bytes, window_started.elapsed()));
                window_started = Instant::now();
                window_bytes = 0;
            }
        } else {
            window_started = Instant::now();
        }
    }
    let conservative_rate = conservative_window_rate(&windows)
        .ok_or_else(|| anyhow::anyhow!("sustained probe produced no complete rate window"))?;
    let projected = projected_duration(content_length, conservative_rate);
    anyhow::ensure!(
        projected <= policy.max_download_duration,
        "projected download {:?} exceeds limit {:?}",
        projected,
        policy.max_download_duration
    );
    tracing::info!(
        source = %finalist.peer,
        filename = finalist.filename,
        content_length,
        kbps = (conservative_rate / 1024.0) as u64,
        projected_secs = projected.as_secs(),
        "sustained snapshot finalist qualified"
    );
    Ok(QualifiedSource {
        peer: finalist.peer.clone(),
        filename: finalist.filename.clone(),
        content_length,
        kbps: (conservative_rate / 1024.0) as u64,
        projected_duration: projected,
    })
}

fn open_probe(
    agent: &ureq::Agent,
    peer: &SnapshotPeer,
    filename: &str,
) -> anyhow::Result<(Box<dyn Read + Send + Sync>, u64)> {
    let url = peer.url(filename);
    let response = agent.get(&url).call()?;
    anyhow::ensure!(
        response.status() == 200,
        "HTTP {} from {url}",
        response.status()
    );
    let content_length = response
        .header("content-length")
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| anyhow::anyhow!("{url} has no valid Content-Length"))?;
    Ok((response.into_reader(), content_length))
}

fn read_for(
    reader: &mut dyn Read,
    duration: Duration,
    byte_cap: Option<u64>,
    exit: Option<&AtomicBool>,
) -> io::Result<(u64, Duration)> {
    let started = Instant::now();
    let mut bytes = 0u64;
    let mut buffer = vec![0u8; READ_BUF];
    while started.elapsed() < duration && byte_cap.is_none_or(|cap| bytes < cap) {
        if exit.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "snapshot qualification interrupted",
            ));
        }
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        bytes += read as u64;
    }
    Ok((bytes, started.elapsed()))
}

fn measured_rate(bytes: u64, elapsed: Duration) -> Option<f64> {
    if bytes == 0 || elapsed.is_zero() {
        None
    } else {
        Some(bytes as f64 / elapsed.as_secs_f64())
    }
}

fn conservative_window_rate(windows: &[(u64, Duration)]) -> Option<f64> {
    windows
        .iter()
        .filter_map(|&(bytes, elapsed)| measured_rate(bytes, elapsed))
        .reduce(f64::min)
}

fn projected_duration(content_length: u64, bytes_per_second: f64) -> Duration {
    Duration::from_secs_f64(content_length as f64 / bytes_per_second)
}

pub fn qualified_stream(
    source: &QualifiedSource,
    policy: &SnapshotPolicy,
    kind: &str,
) -> anyhow::Result<WatchdogReader> {
    open_with_agent(&policy.transfer_agent(), source, policy, kind)
}

pub(super) fn open_with_agent(
    agent: &ureq::Agent,
    source: &QualifiedSource,
    policy: &SnapshotPolicy,
    kind: &str,
) -> anyhow::Result<WatchdogReader> {
    let (reader, content_length) = open_probe(agent, &source.peer, &source.filename)?;
    anyhow::ensure!(
        content_length == source.content_length,
        "archive size changed after qualification: expected {}, got {}",
        source.content_length,
        content_length
    );
    Ok(WatchdogReader {
        inner: reader,
        max_download_duration: policy.max_download_duration,
        kind: kind.to_owned(),
        content_length,
        started: Instant::now(),
        last_log: Instant::now(),
        last_check: Instant::now(),
        bytes_at_last_check: 0,
        read_total: 0,
        slow_windows: 0,
    })
}

/// Download one qualified archive exactly, verify Content-Length, and fsync the
/// destination. Callers own temporary naming and atomic promotion policy.
pub fn transfer_to_file(
    source: &QualifiedSource,
    destination: &Path,
    policy: &SnapshotPolicy,
) -> anyhow::Result<u64> {
    Ok(transfer_to_file_receipt(source, destination, policy)?.bytes)
}

/// Download once while computing a BLAKE3 receipt over the bytes written.
pub fn transfer_to_file_receipt(
    source: &QualifiedSource,
    destination: &Path,
    policy: &SnapshotPolicy,
) -> anyhow::Result<TransferReceipt> {
    transfer_to_file_inner(source, destination, policy, None)
}

/// Cancellation-aware form of [`transfer_to_file`]. The destination is still
/// fsynced only after an exact complete transfer; callers own partial cleanup.
pub fn transfer_to_file_interruptible(
    source: &QualifiedSource,
    destination: &Path,
    policy: &SnapshotPolicy,
    exit: &AtomicBool,
) -> anyhow::Result<u64> {
    Ok(transfer_to_file_interruptible_receipt(source, destination, policy, exit)?.bytes)
}

/// Cancellation-aware transfer with an inline BLAKE3 receipt.
pub fn transfer_to_file_interruptible_receipt(
    source: &QualifiedSource,
    destination: &Path,
    policy: &SnapshotPolicy,
    exit: &AtomicBool,
) -> anyhow::Result<TransferReceipt> {
    transfer_to_file_inner(source, destination, policy, Some(exit))
}

fn transfer_to_file_inner(
    source: &QualifiedSource,
    destination: &Path,
    policy: &SnapshotPolicy,
    exit: Option<&AtomicBool>,
) -> anyhow::Result<TransferReceipt> {
    let mut reader = qualified_stream(source, policy, "raw")?;
    let mut file = File::create(destination)?;
    let mut copied = 0u64;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; READ_BUF];
    loop {
        if exit.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(
                io::Error::new(io::ErrorKind::Interrupted, "snapshot transfer cancelled").into(),
            );
        }
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        file.write_all(&buffer[..read])?;
        hasher.update(&buffer[..read]);
        copied += read as u64;
    }
    anyhow::ensure!(
        copied == source.content_length,
        "short transfer: expected {} bytes, copied {}",
        source.content_length,
        copied
    );
    file.sync_all()?;
    Ok(TransferReceipt {
        bytes: copied,
        blake3: *hasher.finalize().as_bytes(),
    })
}

pub struct WatchdogReader {
    inner: Box<dyn Read + Send + Sync>,
    max_download_duration: Duration,
    kind: String,
    content_length: u64,
    started: Instant,
    last_log: Instant,
    last_check: Instant,
    bytes_at_last_check: u64,
    read_total: u64,
    slow_windows: u8,
}

impl Read for WatchdogReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if transfer_elapsed_exceeds_tolerance(self.started.elapsed(), self.max_download_duration) {
            return Err(elapsed_timeout(self.max_download_duration));
        }
        let read = self.inner.read(buffer)?;
        if transfer_elapsed_exceeds_tolerance(self.started.elapsed(), self.max_download_duration) {
            return Err(elapsed_timeout(self.max_download_duration));
        }
        if read == 0 {
            return Ok(0);
        }
        self.read_total += read as u64;
        if self.last_check.elapsed() >= RATE_WINDOW {
            let elapsed = self.last_check.elapsed().as_secs_f64();
            let rate = (self.read_total - self.bytes_at_last_check) as f64 / elapsed;
            let remaining = self.content_length.saturating_sub(self.read_total);
            if projected_remaining_exceeds_tolerance(remaining, rate, self.max_download_duration) {
                self.slow_windows = self.slow_windows.saturating_add(1);
            } else {
                self.slow_windows = 0;
            }
            if self.slow_windows >= WATCHDOG_SLOW_WINDOWS {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "watchdog: projected remaining transfer exceeds {:?} after {} slow windows",
                        tolerated_duration(self.max_download_duration),
                        self.slow_windows,
                    ),
                ));
            }
            self.last_check = Instant::now();
            self.bytes_at_last_check = self.read_total;
        }
        if self.last_log.elapsed() >= Duration::from_secs(2) {
            let percent = self.read_total as f64 / self.content_length as f64 * 100.0;
            gauge!(DOWNLOAD_PCT, "kind" => self.kind.clone()).set(percent);
            tracing::info!(
                kind = self.kind,
                pct = format!("{percent:.1}%"),
                read = self.read_total,
                "streaming progress"
            );
            self.last_log = Instant::now();
        }
        Ok(read)
    }
}

fn tolerated_duration(max: Duration) -> Duration {
    max.mul_f64(WATCHDOG_TOLERANCE_NUMERATOR as f64 / WATCHDOG_TOLERANCE_DENOMINATOR as f64)
}

fn transfer_elapsed_exceeds_tolerance(elapsed: Duration, max: Duration) -> bool {
    elapsed >= tolerated_duration(max)
}

fn elapsed_timeout(max: Duration) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!(
            "watchdog: total transfer elapsed time reached {:?}",
            tolerated_duration(max)
        ),
    )
}

fn projected_remaining_exceeds_tolerance(
    remaining_bytes: u64,
    bytes_per_second: f64,
    max: Duration,
) -> bool {
    bytes_per_second <= 0.0
        || projected_duration(remaining_bytes, bytes_per_second) > tolerated_duration(max)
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
    fn sustained_rate_uses_slowest_complete_window() {
        let windows = [
            (20 * 1024 * 1024, Duration::from_secs(5)),
            (10 * 1024 * 1024, Duration::from_secs(5)),
            (30 * 1024 * 1024, Duration::from_secs(5)),
        ];
        assert_eq!(
            conservative_window_rate(&windows).unwrap() as u64,
            2 * 1024 * 1024
        );
    }

    #[test]
    fn projected_duration_enforces_boundary() {
        let size = 90 * 1024 * 1024u64;
        assert_eq!(
            projected_duration(size, size as f64 / 1800.0),
            Duration::from_secs(1800)
        );
        assert!(projected_duration(size, size as f64 / 1801.0) > Duration::from_secs(1800));
    }

    #[test]
    fn watchdog_uses_remaining_time_with_seven_sixths_tolerance() {
        let max = Duration::from_secs(30 * 60);
        let bytes = 2_100u64;
        assert!(!projected_remaining_exceeds_tolerance(bytes, 1.0, max));
        assert!(projected_remaining_exceeds_tolerance(bytes + 1, 1.0, max));
    }

    #[test]
    fn watchdog_total_elapsed_deadline_is_35_minutes_by_default() {
        let max = Duration::from_secs(30 * 60);
        let tolerated = Duration::from_secs(35 * 60);
        assert_eq!(tolerated_duration(max), tolerated);
        assert!(!transfer_elapsed_exceeds_tolerance(
            tolerated - Duration::from_nanos(1),
            max
        ));
        assert!(transfer_elapsed_exceeds_tolerance(tolerated, max));
    }

    #[test]
    fn watchdog_requires_two_consecutive_slow_windows() {
        let mut slow_windows = 0u8;
        for slow in [true, false, true, true] {
            slow_windows = if slow {
                slow_windows.saturating_add(1)
            } else {
                0
            };
            if slow_windows >= WATCHDOG_SLOW_WINDOWS {
                break;
            }
        }
        assert_eq!(slow_windows, 2);
    }
}
