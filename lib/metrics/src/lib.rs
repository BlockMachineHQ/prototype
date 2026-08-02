//! Hand-rolled metrics backend for the `metrics` facade: an atomic-registry
//! [`Recorder`] plus a blocking, std-only Prometheus pull endpoint. No
//! hyper, no tokio — instrumentation is standard (`counter!`/`gauge!`), only
//! collection and serving are ours, so this links into the threads-only
//! substrate without dragging in an async runtime.
//!
//! [`install_recorder`] installs the global recorder. HTTP service construction
//! is separate: [`MetricsServer::bind`] acquires the listener without starting
//! work, and the composition owner hosts [`MetricsServer::run`] and joins its
//! execution resource explicitly.
//!
//! Histograms are rendered as a Prometheus summary (`_count` + `_sum`); the
//! bm pipeline only emits counters and gauges today, but the facade
//! requires the registration path to exist.

mod server;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};

pub use server::{MetricsServer, MetricsServerError, MetricsServerExit};

/// The coarse bootstrap-stage gauge name.
pub const PHASE: &str = "bm_phase";

/// Coarse end-to-end bootstrap stage, exported via [`PHASE`]. Centralized here
/// (rather than in `bin/bm`) because the snapshot pipeline owns the middle
/// stages ([`Phase::BaseIndex`], [`Phase::StoreOpen`]) while `main` owns the
/// ends — one gauge, one numbering, set from both crates.
///
/// The sequence is monotonic on a network cold start. On the reuse path the
/// store mmap ([`Phase::StoreOpen`]) happens during the existence probe before
/// the build stages, so a fresh start may briefly show `StoreOpen` then step
/// back to [`Phase::Gossip`] — an honest reflection of the empty-store probe.
#[derive(Clone, Copy, Debug)]
#[repr(u8)]
pub enum Phase {
    Idle = 0,
    /// Joining gossip + waiting for the peer-discovery target.
    Gossip = 1,
    /// Probing RPC peers for the consensus snapshot pair.
    Discover = 2,
    /// Spawning the live-shred spool. (No bootstrap-phase repair: the
    /// `[snapshot, tip]` interior is un-repairable during the download —
    /// docs/design/continuous-spool-to-tip.md.)
    Spool = 3,
    /// Streaming the snapshot straight into extract (download + zstd decode +
    /// land/scatter, all overlapped); also the local-archive unpack.
    Extract = 4,
    /// Sort/dedup-merging the 256 row shards into the base index.
    BaseIndex = 5,
    /// mmap'ing the base append-vecs + opening the store.
    StoreOpen = 6,
    /// Leader schedule + replay driver + sysvar cache init.
    InitReplay = 7,
    /// Retiring the spool, harvesting the seed, handing off gossip + shreds.
    Handoff = 8,
    /// Steady-state replay + repair (pinned here after hand-off).
    Replay = 9,
}

/// Set the coarse [`PHASE`] gauge.
pub fn set_phase(phase: Phase) {
    metrics::gauge!(PHASE).set(phase as u8 as f64);
}

/// Register HELP/TYPE for [`PHASE`]. Call once after [`install_recorder`].
pub fn describe_phase() {
    metrics::describe_gauge!(
        PHASE,
        "Bootstrap stage: 0 idle, 1 gossip, 2 discover, 3 spool, 4 extract, 5 base-index, \
         6 store-open, 7 init-replay, 8 handoff, 9 replay"
    );
}

/// Per-stage active flag (1 = running, 0 = idle/done), labeled by `stage`.
/// Unlike the single scalar [`PHASE`], this captures **concurrent** stages —
/// during bootstrap the spool + gossip run *while* extract → base-index →
/// store-open proceed, so on the dashboard each stage is its own lane and the
/// overlap is visible instead of being linearized into one value.
pub const STAGE_ACTIVE: &str = "bm_stage_active";

/// The stage label values for [`STAGE_ACTIVE`]. Listed in roughly the order
/// they begin; `Spool` and `Gossip` stay active across the build + init lanes.
pub mod stage {
    pub const GOSSIP: &str = "gossip";
    pub const DISCOVER: &str = "discover";
    pub const SPOOL: &str = "spool";
    pub const EXTRACT: &str = "extract";
    pub const BASE_INDEX: &str = "base_index";
    pub const STORE_OPEN: &str = "store_open";
    pub const INIT_REPLAY: &str = "init_replay";
    pub const HANDOFF: &str = "handoff";
    pub const REPLAY: &str = "replay";

    /// All stages, for zero-initialization so every lane exists from t0.
    pub const ALL: [&str; 9] = [
        GOSSIP,
        DISCOVER,
        SPOOL,
        EXTRACT,
        BASE_INDEX,
        STORE_OPEN,
        INIT_REPLAY,
        HANDOFF,
        REPLAY,
    ];
}

/// Mark `stage` active (1.0) or done (0.0) on [`STAGE_ACTIVE`].
pub fn set_stage(stage: &'static str, active: bool) {
    metrics::gauge!(STAGE_ACTIVE, "stage" => stage).set(if active { 1.0 } else { 0.0 });
}

/// Zero-initialize every stage lane so the dashboard shows all lanes from the
/// start (a never-set series would otherwise be absent until first toggled).
pub fn init_stages() {
    for s in stage::ALL {
        set_stage(s, false);
    }
}

/// Register HELP/TYPE for [`STAGE_ACTIVE`]. Call once after [`install_recorder`].
pub fn describe_stages() {
    metrics::describe_gauge!(
        STAGE_ACTIVE,
        "Per-stage active flag (1 running, 0 idle/done) by `stage`; captures concurrent \
         bootstrap stages (spool/gossip overlap extract/base-index/store-open)"
    );
}

/// Install and return the process-global metrics collector.
///
/// This registers a process-global callback but does not bind a listener or
/// start long-lived work. Call [`MetricsServer::bind`] separately when an HTTP
/// endpoint is wanted.
pub fn install_recorder() -> Result<Collector, RecorderInstallError> {
    let collector = Collector::default();
    metrics::set_global_recorder(collector.clone()).map_err(|_| RecorderInstallError)?;
    Ok(collector)
}

/// The process already has a global metrics recorder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecorderInstallError;

impl std::fmt::Display for RecorderInstallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a global metrics recorder is already installed")
    }
}

impl std::error::Error for RecorderInstallError {}

/// The atomic-registry `Recorder`. Public so other bm crates' TESTS can drive
/// the real facade path deterministically (`metrics::with_local_recorder` +
/// [`Collector::render`]) — e.g. asserting a fatal-path counter is scrapeable
/// (Backlog #5). Production use is normally via [`install_recorder`].
#[derive(Clone, Default)]
pub struct Collector {
    registry: Arc<Registry>,
}

impl Collector {
    /// Render the Prometheus exposition text for the current registry state.
    pub fn render(&self) -> String {
        self.registry.render()
    }
}

#[derive(Default)]
struct Registry {
    counters: Mutex<HashMap<Key, Arc<AtomicU64>>>,
    gauges: Mutex<HashMap<Key, Arc<AtomicU64>>>, // value stored as f64 bits
    histograms: Mutex<HashMap<Key, Arc<HistogramSlot>>>,
    // Metric name -> HELP text from describe_*.
    descriptions: Mutex<HashMap<String, SharedString>>,
}

impl Recorder for Collector {
    fn describe_counter(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        self.registry
            .descriptions
            .lock()
            .unwrap()
            .insert(key.as_str().to_owned(), description);
    }

    fn describe_gauge(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        self.registry
            .descriptions
            .lock()
            .unwrap()
            .insert(key.as_str().to_owned(), description);
    }

    fn describe_histogram(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        self.registry
            .descriptions
            .lock()
            .unwrap()
            .insert(key.as_str().to_owned(), description);
    }

    // NOTE: the `metrics` 0.24 macros call register_* on EVERY counter!/gauge!
    // emit, so registration is the per-emit path. The get-first fast path avoids
    // the owned `key.clone()` that `entry()` forces on the (steady-state) hit.
    // INVARIANT: emits stay at log cadence — never put a non-hoisted emit in a
    // per-shred/per-account loop, or this Mutex becomes a global hot lock.
    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        let mut map = self.registry.counters.lock().unwrap();
        let arc = match map.get(key) {
            Some(arc) => arc.clone(),
            None => map.entry(key.clone()).or_default().clone(),
        };
        Counter::from_arc(Arc::new(CounterSlot(arc)))
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        let mut map = self.registry.gauges.lock().unwrap();
        let arc = match map.get(key) {
            Some(arc) => arc.clone(),
            None => map.entry(key.clone()).or_default().clone(),
        };
        Gauge::from_arc(Arc::new(GaugeSlot(arc)))
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        let mut map = self.registry.histograms.lock().unwrap();
        let arc = match map.get(key) {
            Some(arc) => arc.clone(),
            None => map.entry(key.clone()).or_default().clone(),
        };
        Histogram::from_arc(arc)
    }
}

struct CounterSlot(Arc<AtomicU64>);

impl CounterFn for CounterSlot {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }
    fn absolute(&self, value: u64) {
        // Sampled cumulative value; keep it monotonic under concurrent writers.
        self.0.fetch_max(value, Ordering::Relaxed);
    }
}

struct GaugeSlot(Arc<AtomicU64>); // f64 bits

impl GaugeFn for GaugeSlot {
    fn set(&self, value: f64) {
        self.0.store(value.to_bits(), Ordering::Relaxed);
    }
    fn increment(&self, value: f64) {
        add_f64(&self.0, value);
    }
    fn decrement(&self, value: f64) {
        add_f64(&self.0, -value);
    }
}

#[derive(Default)]
struct HistogramSlot {
    count: AtomicU64,
    sum: AtomicU64, // f64 bits
}

impl HistogramFn for HistogramSlot {
    fn record(&self, value: f64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        add_f64(&self.sum, value);
    }
}

fn add_f64(bits: &AtomicU64, delta: f64) {
    let mut cur = bits.load(Ordering::Relaxed);
    loop {
        let next = (f64::from_bits(cur) + delta).to_bits();
        match bits.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

impl Registry {
    fn render(&self) -> String {
        // Snapshot each family under its lock (key clones + relaxed value
        // loads), then drop the guard BEFORE formatting — string formatting
        // must not block concurrent register_*/emit calls.
        let descriptions = self.descriptions.lock().unwrap().clone();
        let counters: Vec<(Key, u64)> = {
            let map = self.counters.lock().unwrap();
            map.iter()
                .map(|(k, v)| (k.clone(), v.load(Ordering::Relaxed)))
                .collect()
        };
        let gauges: Vec<(Key, f64)> = {
            let map = self.gauges.lock().unwrap();
            map.iter()
                .map(|(k, v)| (k.clone(), f64::from_bits(v.load(Ordering::Relaxed))))
                .collect()
        };
        let histograms: Vec<(Key, u64, f64)> = {
            let map = self.histograms.lock().unwrap();
            map.iter()
                .map(|(k, h)| {
                    (
                        k.clone(),
                        h.count.load(Ordering::Relaxed),
                        f64::from_bits(h.sum.load(Ordering::Relaxed)),
                    )
                })
                .collect()
        };

        let mut out = String::new();

        // Group samples by metric-family name so each family's HELP/TYPE
        // header and its samples stay contiguous, as the exposition format
        // requires. BTreeMap gives a stable, sorted output for diffing.
        {
            let mut by_name: BTreeMap<&str, Vec<(&Key, u64)>> = BTreeMap::new();
            for (k, v) in &counters {
                by_name.entry(k.name()).or_default().push((k, *v));
            }
            for (name, samples) in by_name {
                write_header(&mut out, name, "counter", &descriptions);
                for (key, value) in samples {
                    write_sample(&mut out, name, key, &value.to_string());
                }
            }
        }

        {
            let mut by_name: BTreeMap<&str, Vec<(&Key, f64)>> = BTreeMap::new();
            for (k, v) in &gauges {
                by_name.entry(k.name()).or_default().push((k, *v));
            }
            for (name, samples) in by_name {
                write_header(&mut out, name, "gauge", &descriptions);
                for (key, value) in samples {
                    write_sample(&mut out, name, key, &fmt_f64(value));
                }
            }
        }

        {
            let mut by_name: BTreeMap<&str, Vec<(&Key, u64, f64)>> = BTreeMap::new();
            for (k, count, sum) in &histograms {
                by_name.entry(k.name()).or_default().push((k, *count, *sum));
            }
            for (name, samples) in by_name {
                write_header(&mut out, name, "summary", &descriptions);
                for (key, count, sum) in samples {
                    write_sample(&mut out, &format!("{name}_sum"), key, &fmt_f64(sum));
                    write_sample(&mut out, &format!("{name}_count"), key, &count.to_string());
                }
            }
        }

        out
    }
}

fn write_header(
    out: &mut String,
    name: &str,
    kind: &str,
    descriptions: &HashMap<String, SharedString>,
) {
    if let Some(help) = descriptions.get(name) {
        let _ = writeln!(out, "# HELP {name} {}", escape_help(help));
    }
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn write_sample(out: &mut String, name: &str, key: &Key, value: &str) {
    let labels: Vec<String> = key
        .labels()
        .map(|l| format!("{}=\"{}\"", l.key(), escape_label(l.value())))
        .collect();
    if labels.is_empty() {
        let _ = writeln!(out, "{name} {value}");
    } else {
        let _ = writeln!(out, "{name}{{{}}} {value}", labels.join(","));
    }
}

fn fmt_f64(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v == f64::INFINITY {
        "+Inf".to_owned()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        v.to_string()
    }
}

fn escape_help(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\n', "\\n")
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::atomic::AtomicBool;
    use std::thread;

    // `with_local_recorder` drives the real facade path (counter!/gauge!)
    // against our Collector without touching the process-global recorder, so
    // tests stay independent of install order.
    #[test]
    fn render_round_trip() {
        let collector = Collector::default();
        metrics::with_local_recorder(&collector, || {
            metrics::describe_counter!("bm_test_total", "a test counter");
            metrics::counter!("bm_test_total").increment(3);
            metrics::counter!("bm_test_total").increment(4);
            metrics::gauge!("bm_test_gauge").set(1.5);
            metrics::counter!("bm_labeled_total", "shard" => "7").increment(2);
        });

        let out = collector.render();
        assert!(out.contains("# HELP bm_test_total a test counter"), "{out}");
        assert!(out.contains("# TYPE bm_test_total counter"), "{out}");
        assert!(out.contains("\nbm_test_total 7\n"), "{out}");
        assert!(out.contains("# TYPE bm_test_gauge gauge"), "{out}");
        assert!(out.contains("\nbm_test_gauge 1.5\n"), "{out}");
        assert!(out.contains("bm_labeled_total{shard=\"7\"} 2"), "{out}");
    }

    #[test]
    fn serves_over_http() {
        let collector = Collector::default();
        metrics::with_local_recorder(&collector, || {
            metrics::counter!("bm_http_total").increment(7);
        });

        let server = MetricsServer::bind("127.0.0.1:0".parse().unwrap(), collector).unwrap();
        let addr = server.local_addr();
        let shutdown = Arc::new(AtomicBool::new(false));
        let run_shutdown = shutdown.clone();
        let handle = thread::spawn(move || server.run(&run_shutdown));

        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).unwrap();

        assert!(resp.contains("200 OK"), "{resp}");
        assert!(resp.contains("Content-Type: text/plain"), "{resp}");
        assert!(resp.contains("\nbm_http_total 7\n"), "{resp}");

        shutdown.store(true, Ordering::Relaxed);
        assert_eq!(handle.join().unwrap().unwrap(), MetricsServerExit::Shutdown);
    }
}
