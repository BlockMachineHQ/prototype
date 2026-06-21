//! Hand-rolled metrics backend for the `metrics` facade: an atomic-registry
//! [`Recorder`] plus a blocking, std-only Prometheus pull endpoint. No
//! hyper, no tokio — instrumentation is standard (`counter!`/`gauge!`), only
//! collection and serving are ours, so this links into the threads-only
//! substrate without dragging in an async runtime.
//!
//! [`install`] sets the global recorder and spawns the `/metrics` HTTP
//! server, returning a [`MetricsServer`] handle whose shutdown flag the
//! caller folds into its own ctrl-c path.
//!
//! Histograms are rendered as a Prometheus summary (`_count` + `_sum`); the
//! bm pipeline only emits counters and gauges today, but the facade
//! requires the registration path to exist.

mod server;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};

pub use server::MetricsServer;

/// Install the global recorder and spawn the `/metrics` pull server bound to
/// `addr`. Errors if a recorder is already installed or the bind fails.
pub fn install(addr: SocketAddr) -> std::io::Result<MetricsServer> {
    let collector = Collector::default();
    metrics::set_global_recorder(collector.clone()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "a global metrics recorder is already installed",
        )
    })?;
    MetricsServer::spawn(addr, collector)
}

#[derive(Clone, Default)]
pub(crate) struct Collector {
    registry: Arc<Registry>,
}

impl Collector {
    pub(crate) fn render(&self) -> String {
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

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        let arc = self
            .registry
            .counters
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
        Counter::from_arc(Arc::new(CounterSlot(arc)))
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        let arc = self
            .registry
            .gauges
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
        Gauge::from_arc(Arc::new(GaugeSlot(arc)))
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        let arc = self
            .registry
            .histograms
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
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
        let descriptions = self.descriptions.lock().unwrap();
        let mut out = String::new();

        // Group samples by metric-family name so each family's HELP/TYPE
        // header and its samples stay contiguous, as the exposition format
        // requires. BTreeMap gives a stable, sorted output for diffing.
        {
            let map = self.counters.lock().unwrap();
            let mut by_name: BTreeMap<&str, Vec<(&Key, u64)>> = BTreeMap::new();
            for (k, v) in map.iter() {
                by_name
                    .entry(k.name())
                    .or_default()
                    .push((k, v.load(Ordering::Relaxed)));
            }
            for (name, samples) in by_name {
                write_header(&mut out, name, "counter", &descriptions);
                for (key, value) in samples {
                    write_sample(&mut out, name, key, &value.to_string());
                }
            }
        }

        {
            let map = self.gauges.lock().unwrap();
            let mut by_name: BTreeMap<&str, Vec<(&Key, f64)>> = BTreeMap::new();
            for (k, v) in map.iter() {
                by_name
                    .entry(k.name())
                    .or_default()
                    .push((k, f64::from_bits(v.load(Ordering::Relaxed))));
            }
            for (name, samples) in by_name {
                write_header(&mut out, name, "gauge", &descriptions);
                for (key, value) in samples {
                    write_sample(&mut out, name, key, &fmt_f64(value));
                }
            }
        }

        {
            let map = self.histograms.lock().unwrap();
            let mut by_name: BTreeMap<&str, Vec<(&Key, u64, f64)>> = BTreeMap::new();
            for (k, h) in map.iter() {
                by_name.entry(k.name()).or_default().push((
                    k,
                    h.count.load(Ordering::Relaxed),
                    f64::from_bits(h.sum.load(Ordering::Relaxed)),
                ));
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

        let server = MetricsServer::spawn("127.0.0.1:0".parse().unwrap(), collector).unwrap();
        let addr = server.local_addr();

        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).unwrap();

        assert!(resp.contains("200 OK"), "{resp}");
        assert!(resp.contains("Content-Type: text/plain"), "{resp}");
        assert!(resp.contains("\nbm_http_total 7\n"), "{resp}");
    }
}
