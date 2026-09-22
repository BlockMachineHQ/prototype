//! Always-on account demand telemetry, not a cache/RSS or coalescing eligibility model.
//! Collection requires no environment variable or runtime flag. SVM and ALT
//! results include all view tiers; root writes are pre-commit attempts. Payload
//! is account data only. Encoded live writes are 64 + data.len(), matching
//! store/encode.rs; deletes encode no record (store/store.rs). No checkpoint,
//! slab, index, allocator or filesystem bytes are included.
//!
//! Schema 2: process-keyed Bernoulli selection is shared across scopes/windows.
//! Unsampled events update only sharded cumulative atomics, never a window lock
//! or queue. Selected events carry monotonic timestamps into a bounded try_send
//! channel. Feed polling drains/sorts them; there is no telemetry worker thread.
//! Three fixed 16384-slot tables hold at most 8192 selected identities each.
//! The channel and consumer staging buffer each hold at most 16384 events. The
//! test enforces a 16 MiB storage budget including conservative channel overhead;
//! metrics-recorder allocations are external. Raw keys never enter output.
//!
//! A poll captures a cutoff BEFORE draining. It advances windows only after
//! observing pending producers == 0 followed by an empty channel. Every producer
//! registers before timestamping, so no event at/before that cutoff can still
//! arrive. Future events stay staged for the next poll. A full staging buffer
//! without this safe boundary is discarded and explicitly counted as loss.
//! Loss invalidates all windows overlapping the interval since the preceding
//! safe drain. Table overflow invalidates its window. Unexpected late timestamps
//! invalidate the entire session rather than retroactively certify prior output.
//!
//! Windows are process-relative event-time tumbling intervals, not I/O latency
//! intervals. Equal timestamps use a sampled-event sequence tie break. Neither
//! ordering nor read-after-write proves a storage happens-before relationship.
//! Skipped intervals are counted, not emitted individually or assumed idle.
//! Poll cadence follows feed iterations; a blocked feed can overflow the queue.
//! Feed exit stops collection and makes one bounded drain attempt. If producers
//! are still pending it emits invalid/incomplete tails, never waits for them.
//! Subsequent shutdown/checkpoint activity is outside this telemetry session.
//! First-use OnceLock initialization can block concurrent first callers. Normal
//! producers never take the consumer mutex. Hashing and atomic/queue overhead
//! still require measurement; bounded is not cost-free.
//! Crossbeam try_send/try_recv are nonblocking APIs, not wait-free guarantees:
//! internal atomic retries/backoff and host preemption have no hard latency bound.

use solana_account::{AccountSharedData, ReadableAccount};
use solana_pubkey::Pubkey;
use std::{
    collections::hash_map::RandomState,
    hash::BuildHasher,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

const CAP: usize = 8192;
const SLOTS: usize = CAP * 2;
const SCALE: u64 = 64;
const QUEUE_CAP: usize = 16384;
const COUNTER_SHARDS: usize = 16;
const LABELS: [&str; 3] = ["1s", "10s", "60s"];
const WIDTHS: [u64; 3] = [1_000_000_000, 10_000_000_000, 60_000_000_000];
const SCOPES: [&str; 3] = ["svm", "alt", "root_attempt"];
const ESTIMATE_FIELDS: [&str; 5] = [
    "estimated_distinct_keys",
    "estimated_latest_payload_bytes",
    "estimated_max_payload_bytes",
    "estimated_latest_encoded_bytes",
    "estimated_coalescible_encoded_bytes",
];
static TELEMETRY: OnceLock<Telemetry> = OnceLock::new();

#[derive(Clone, Copy, Default)]
struct Value {
    seen: bool,
    live: bool,
    latest: u64,
    max: u64,
}
#[derive(Clone, Copy)]
struct Key {
    key: Pubkey,
    values: [Value; 3],
    last_read: Option<u64>,
}
#[derive(Clone, Copy, Debug)]
struct Counts {
    sampled_ops: u64,
    sampled_payload_bytes: u64,
    sampled_absent_ops: u64,
    sampled_encoded_bytes: u64,
    distinct_keys: u64,
    latest_payload_bytes: u64,
    max_payload_bytes: u64,
    latest_live_keys: u64,
    latest_encoded_bytes: u64,
    reused_read_ops: u64,
    read_after_write_ops: u64,
    reuse_ns_log2: [u64; 64],
}
impl Default for Counts {
    fn default() -> Self {
        Self {
            sampled_ops: 0,
            sampled_payload_bytes: 0,
            sampled_absent_ops: 0,
            sampled_encoded_bytes: 0,
            distinct_keys: 0,
            latest_payload_bytes: 0,
            max_payload_bytes: 0,
            latest_live_keys: 0,
            latest_encoded_bytes: 0,
            reused_read_ops: 0,
            read_after_write_ops: 0,
            reuse_ns_log2: [0; 64],
        }
    }
}
struct Window {
    seq: u64,
    drops: u64,
    skipped: u64,
    keys: Box<[Option<Key>]>,
    selected: usize,
    overflow: u64,
    pending_at_close: u64,
    late_events: u64,
    counts: [Counts; 3],
}
impl Window {
    fn new() -> Self {
        Self {
            seq: 0,
            drops: 0,
            skipped: 0,
            keys: vec![None; SLOTS].into_boxed_slice(),
            selected: 0,
            overflow: 0,
            pending_at_close: 0,
            late_events: 0,
            counts: [Counts::default(); 3],
        }
    }
    fn record(&mut self, key: Pubkey, hash: u64, scope: usize, bytes: Option<u64>, now: u64) {
        if !hash.is_multiple_of(SCALE) {
            return;
        }
        let c = &mut self.counts[scope];
        let encoded = if scope == 2 {
            bytes.map_or(0, |n| 64 + n)
        } else {
            0
        };
        c.sampled_ops += 1;
        c.sampled_payload_bytes += bytes.unwrap_or(0);
        c.sampled_absent_ops += u64::from(bytes.is_none());
        c.sampled_encoded_bytes += encoded;
        let mut index = (hash / SCALE) as usize % SLOTS;
        loop {
            match self.keys[index] {
                Some(k) if k.key == key => break,
                None => {
                    if self.selected == CAP {
                        self.overflow += 1;
                        return;
                    }
                    self.selected += 1;
                    self.keys[index] = Some(Key {
                        key,
                        values: [Value::default(); 3],
                        last_read: None,
                    });
                    break;
                }
                _ => index = (index + 1) % SLOTS,
            }
        }
        let k = self.keys[index].as_mut().unwrap();
        if scope < 2 {
            c.read_after_write_ops += u64::from(k.values[2].seen);
            if let Some(last) = k.last_read {
                c.reused_read_ops += 1;
                let dt = now.saturating_sub(last);
                let bucket = if dt == 0 {
                    0
                } else {
                    (64 - dt.leading_zeros()) as usize
                };
                c.reuse_ns_log2[bucket.min(63)] += 1;
            }
            k.last_read = Some(now);
        }
        let v = &mut k.values[scope];
        v.seen = true;
        v.live = bytes.is_some();
        v.latest = bytes.unwrap_or(0);
        v.max = v.max.max(v.latest);
    }
    fn summarize(&mut self) {
        for k in self.keys.iter().flatten() {
            for (scope, v) in k.values.iter().enumerate().filter(|(_, v)| v.seen) {
                let c = &mut self.counts[scope];
                c.distinct_keys += 1;
                c.latest_payload_bytes += v.latest;
                c.max_payload_bytes += v.max;
                c.latest_live_keys += u64::from(v.live);
                if scope == 2 && v.live {
                    c.latest_encoded_bytes += 64 + v.latest;
                }
            }
        }
    }
    fn clear(&mut self) {
        self.keys.fill(None);
        self.selected = 0;
        self.overflow = 0;
        self.pending_at_close = 0;
        self.drops = 0;
        self.late_events = 0;
        self.skipped = 0;
        self.counts = [Counts::default(); 3];
    }
}

#[derive(Clone, Copy)]
struct Event {
    key: Pubkey,
    hash: u64,
    ns: u64,
    order: u64,
    scope: usize,
    bytes: Option<u64>,
}
// Cache-line-separated shards reduce full-population counter contention. These
// snapshots are cumulative and individually exact, not transactional across fields.
#[repr(align(64))]
#[derive(Default)]
struct Observed([AtomicU64; 5]);
const OBSERVED_FIELDS: [&str; 5] = [
    "observed_ops",
    "observed_payload_bytes",
    "observed_absent_ops",
    "observed_zero_live_ops",
    "observed_encoded_bytes",
];
impl Observed {
    fn record(&self, scope: usize, bytes: Option<u64>) {
        let values = [
            1,
            bytes.unwrap_or(0),
            u64::from(bytes.is_none()),
            u64::from(bytes == Some(0)),
            if scope == 2 {
                bytes.map_or(0, |n| 64 + n)
            } else {
                0
            },
        ];
        for (counter, value) in self.0.iter().zip(values) {
            if value != 0 {
                counter.fetch_add(value, Ordering::Relaxed);
            }
        }
    }
}

struct Consumer {
    windows: [Window; 3],
    staged: Vec<Event>,
    cutoff: u64,
    loss: u64,
    late_events: u64,
    deferred: bool,
    #[cfg(test)]
    completed: [u64; 3],
    #[cfg(test)]
    valid: [u64; 3],
}
impl Consumer {
    fn new() -> Self {
        Self {
            windows: std::array::from_fn(|_| Window::new()),
            staged: Vec::with_capacity(QUEUE_CAP),
            cutoff: 0,
            loss: 0,
            late_events: 0,
            deferred: false,
            #[cfg(test)]
            completed: [0; 3],
            #[cfg(test)]
            valid: [0; 3],
        }
    }
    fn advance(&mut self, i: usize, ns: u64, batch_loss: u64, loss: u64) {
        let seq = ns / WIDTHS[i];
        let w = &mut self.windows[i];
        if seq <= w.seq {
            return;
        }
        w.summarize();
        w.late_events = self.late_events;
        #[cfg(test)]
        {
            self.completed[i] += 1;
            self.valid[i] += u64::from(is_valid(w, true));
        }
        emit(w, i, WIDTHS[i], true, loss);
        let skipped = seq - w.seq - 1;
        w.clear();
        w.seq = seq;
        w.skipped = skipped;
        w.drops = batch_loss;
        w.late_events = self.late_events;
    }
    // Called only with a proven safe cutoff; staged events after it stay bounded
    // in the same allocation. Sorting avoids producer enqueue-order inversions.
    fn consume(&mut self, cutoff: u64, loss: u64) {
        let batch_loss = loss.saturating_sub(self.loss);
        for w in &mut self.windows {
            w.drops += batch_loss;
        }
        self.staged.sort_unstable_by_key(|e| (e.ns, e.order));
        let count = self.staged.partition_point(|e| e.ns <= cutoff);
        // Validate BEFORE closing any windows in this batch. This catches a
        // violated safe-cutoff contract and leaves all future estimates invalid.
        self.late_events += self.staged[..count]
            .iter()
            .filter(|e| e.ns <= self.cutoff && self.cutoff != 0)
            .count() as u64;
        for w in &mut self.windows {
            w.late_events = self.late_events;
        }
        for n in 0..count {
            let e = self.staged[n];
            if e.ns <= self.cutoff && self.cutoff != 0 {
                continue;
            }
            for i in 0..3 {
                self.advance(i, e.ns, batch_loss, loss);
                self.windows[i].record(e.key, e.hash, e.scope, e.bytes, e.ns);
            }
        }
        self.staged.drain(..count);
        for i in 0..3 {
            self.advance(i, cutoff, batch_loss, loss);
        }
        self.cutoff = cutoff;
        self.loss = loss;
    }
}

struct Telemetry<H = RandomState> {
    start: Instant,
    hash: H,
    lost: AtomicU64,
    pending: AtomicU64,
    stopped: AtomicBool,
    order: AtomicU64,
    observed: [[Observed; COUNTER_SHARDS]; 3],
    tx: crossbeam_channel::Sender<Event>,
    rx: crossbeam_channel::Receiver<Event>,
    consumer: Mutex<Consumer>,
}
impl Telemetry {
    fn new() -> Self {
        Self::with_hasher(RandomState::new())
    }
}
impl<H: BuildHasher> Telemetry<H> {
    fn with_hasher(hash: H) -> Self {
        let (tx, rx) = crossbeam_channel::bounded(QUEUE_CAP);
        Self {
            start: Instant::now(),
            hash,
            lost: AtomicU64::new(0),
            pending: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            order: AtomicU64::new(0),
            observed: std::array::from_fn(|_| std::array::from_fn(|_| Observed::default())),
            tx,
            rx,
            consumer: Mutex::new(Consumer::new()),
        }
    }
    fn record(&self, key: &Pubkey, scope: usize, bytes: Option<u64>) {
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        let hash = self.hash.hash_one(key);
        self.observed[scope][(hash >> 6) as usize % COUNTER_SHARDS].record(scope, bytes);
        if !hash.is_multiple_of(SCALE) {
            return;
        }
        self.selected(key, hash, scope, bytes);
    }
    fn selected(&self, key: &Pubkey, hash: u64, scope: usize, bytes: Option<u64>) {
        // Registration precedes timestamping. Unselected events never touch this
        // counter or queue, including during feed publication/scanning/clearing.
        struct Pending<'a>(&'a AtomicU64);
        impl Drop for Pending<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.pending.fetch_add(1, Ordering::SeqCst);
        let _pending = Pending(&self.pending);
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        let e = Event {
            key: *key,
            hash,
            ns: self.now(),
            order: self.order.fetch_add(1, Ordering::Relaxed),
            scope,
            bytes,
        };
        if self.tx.try_send(e).is_err() {
            self.lost.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
    fn poll(&self, finish: bool) {
        self.poll_at(finish, self.now());
    }
    fn poll_at(&self, finish: bool, cutoff: u64) {
        let Ok(mut c) = self.consumer.try_lock() else {
            return;
        };
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        if finish {
            self.stopped.store(true, Ordering::SeqCst);
        }
        while c.staged.len() < QUEUE_CAP {
            let Ok(e) = self.rx.try_recv() else {
                break;
            };
            c.staged.push(e);
        }
        // Load pending FIRST, then inspect channel emptiness. Reversing them
        // could miss a producer that enqueued and deregistered between checks.
        let pending = self.pending.load(Ordering::SeqCst);
        let safe = pending == 0 && self.rx.is_empty();
        c.deferred = !safe;
        if safe {
            c.consume(cutoff, self.lost.load(Ordering::SeqCst));
        } else if c.staged.len() == QUEUE_CAP || finish {
            self.lost.fetch_add(c.staged.len() as u64, Ordering::SeqCst);
            c.staged.clear();
        }
        if finish {
            // Future staged or queued events are outside the bounded final drain.
            let abandoned = c.staged.len() + self.rx.len();
            self.lost.fetch_add(abandoned as u64, Ordering::SeqCst);
            c.staged.clear();
            let loss = self.lost.load(Ordering::SeqCst);
            let late = c.late_events;
            let delta = loss.saturating_sub(c.loss);
            for (i, w) in c.windows.iter_mut().enumerate() {
                w.drops += delta;
                w.pending_at_close = pending;
                w.late_events = late;
                w.summarize();
                emit(w, i, cutoff.saturating_sub(w.seq * WIDTHS[i]), false, loss);
            }
        }
        self.emit_collection(&c, pending);
    }
    fn observed_totals(&self, scope: usize) -> [u64; 5] {
        std::array::from_fn(|field| {
            self.observed[scope]
                .iter()
                .map(|s| s.0[field].load(Ordering::Relaxed))
                .sum()
        })
    }
    fn emit_collection(&self, c: &Consumer, pending: u64) {
        // A late event contradicts a previously certified cutoff. Make every
        // duration's last published estimate unusable immediately, including
        // durations which would otherwise wait another minute for publication.
        if c.late_events != 0 {
            for window in LABELS {
                metrics::gauge!("bm_store_access_window", "window" => window, "field" => "valid")
                    .set(0.0);
                for scope in SCOPES {
                    for field in ESTIMATE_FIELDS {
                        metrics::gauge!("bm_store_access_scope", "window" => window, "scope" => scope, "field" => field).set(f64::NAN);
                    }
                }
            }
        }
        for (scope, label) in SCOPES.iter().enumerate() {
            for (field, value) in OBSERVED_FIELDS.iter().zip(self.observed_totals(scope)) {
                metrics::gauge!("bm_store_access_observed", "scope" => *label, "field" => *field)
                    .set(value as f64);
            }
        }
        for (field, value) in [
            ("schema_version", 2.0),
            ("loss_total", self.lost.load(Ordering::SeqCst) as f64),
            (
                "sampled_events_total",
                self.order.load(Ordering::Relaxed) as f64,
            ),
            ("queue_depth", self.rx.len() as f64),
            ("buffered_events", c.staged.len() as f64),
            ("pending_producers", pending as f64),
            ("drain_deferred", u8::from(c.deferred) as f64),
            ("queue_capacity", QUEUE_CAP as f64),
            ("buffer_capacity", QUEUE_CAP as f64),
            ("safe_cutoff_seconds", c.cutoff as f64 / 1e9),
            ("poll_seconds", self.now() as f64 / 1e9),
            ("late_events_total", c.late_events as f64),
            (
                "stopped",
                u8::from(self.stopped.load(Ordering::Relaxed)) as f64,
            ),
        ] {
            metrics::gauge!("bm_store_access_collection", "field" => field).set(value);
        }
    }
}

fn telemetry() -> &'static Telemetry {
    TELEMETRY.get_or_init(Telemetry::new)
}
pub(crate) fn read(key: &Pubkey, account: Option<&AccountSharedData>, alt: bool) {
    telemetry().record(
        key,
        usize::from(alt),
        account.map(|a| a.data().len() as u64),
    );
}
pub(crate) fn writes(writes: &[bm_store::AccountWrite<'_>], deletes: &[Pubkey]) {
    let t = telemetry();
    // Mirror commit_slot's delete-before-write order and zero-lamport
    // normalization, including any identity appearing in both lists.
    for key in deletes {
        t.record(key, 2, None);
    }
    for w in writes {
        t.record(
            &w.pubkey,
            2,
            (w.lamports != 0).then_some(w.data.len() as u64),
        );
    }
}
pub(crate) fn poll() {
    telemetry().poll(false);
}
pub(crate) fn finish() {
    telemetry().poll(true);
}

fn is_valid(w: &Window, complete: bool) -> bool {
    complete && w.drops == 0 && w.overflow == 0 && w.pending_at_close == 0 && w.late_events == 0
}
fn emit(w: &Window, i: usize, duration: u64, complete: bool, loss: u64) {
    let drops = w.drops;
    let valid = is_valid(w, complete);
    let set = |field: &'static str, value: f64| {
        metrics::gauge!("bm_store_access_window", "window" => LABELS[i], "field" => field)
            .set(value);
    };
    for (field, value) in [
        ("sequence", w.seq as f64),
        ("duration_seconds", duration as f64 / 1e9),
        ("inclusion_probability", 1.0 / SCALE as f64),
        ("selected_keys", w.selected as f64),
        ("drops", drops as f64),
        ("loss_total", loss as f64),
        ("overflow_ops", w.overflow as f64),
        ("pending_at_close", w.pending_at_close as f64),
        ("late_events", w.late_events as f64),
        ("schema_version", 2.0),
        ("valid", u8::from(valid) as f64),
        ("complete", u8::from(complete) as f64),
        ("skipped_windows", w.skipped as f64),
        ("key_capacity", CAP as f64),
        (
            "table_storage_bytes",
            (3 * SLOTS * std::mem::size_of::<Option<Key>>()) as f64,
        ),
    ] {
        set(field, value);
    }
    for (scope, c) in SCOPES.into_iter().zip(w.counts.iter()) {
        macro_rules! fields { ($($field:ident),* $(,)?) => { $(metrics::gauge!("bm_store_access_scope", "window" => LABELS[i], "scope" => scope, "field" => stringify!($field)).set(c.$field as f64);)* }; }
        fields!(
            sampled_ops,
            sampled_payload_bytes,
            sampled_absent_ops,
            sampled_encoded_bytes,
            distinct_keys,
            latest_payload_bytes,
            max_payload_bytes,
            latest_live_keys,
            latest_encoded_bytes,
            reused_read_ops,
            read_after_write_ops
        );
        for (field, value) in ESTIMATE_FIELDS.into_iter().zip([
            c.distinct_keys,
            c.latest_payload_bytes,
            c.max_payload_bytes,
            c.latest_encoded_bytes,
            c.sampled_encoded_bytes
                .saturating_sub(c.latest_encoded_bytes),
        ]) {
            metrics::gauge!("bm_store_access_scope", "window" => LABELS[i], "scope" => scope, "field" => field).set(if valid { value as f64 * SCALE as f64 } else { f64::NAN });
        }
        for (bucket, count) in c.reuse_ns_log2.iter().enumerate() {
            metrics::gauge!("bm_store_access_reuse", "window" => LABELS[i], "scope" => scope, "bucket" => bucket.to_string()).set(*count as f64);
        }
    }
    tracing::info!(target: "bm_store_access", schema_version = 2, window = LABELS[i], sequence = w.seq, duration_ns = duration, inclusion_probability = 1.0 / SCALE as f64, selected_keys = w.selected, drops, loss_total = loss, overflow_ops = w.overflow, pending_at_close = w.pending_at_close, late_events = w.late_events, valid, complete, skipped_windows = w.skipped, svm = ?w.counts[0], alt = ?w.counts[1], root_attempt = ?w.counts[2], "store access window");
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event(ns: u64, scope: usize, bytes: Option<u64>) -> Event {
        Event {
            key: Pubkey::new_from_array([7; 32]),
            hash: 0,
            ns,
            order: ns,
            scope,
            bytes,
        }
    }
    #[test]
    fn sharded_observed_totals_cover_full_population_without_window_admission() {
        #[derive(Default)]
        struct Unselected;
        impl std::hash::Hasher for Unselected {
            fn finish(&self) -> u64 {
                1
            }
            fn write(&mut self, _: &[u8]) {}
        }
        let t = Telemetry::with_hasher(std::hash::BuildHasherDefault::<Unselected>::default());
        let guard = t.consumer.lock().unwrap();
        std::thread::scope(|s| {
            for _ in 0..4 {
                let t = &t;
                s.spawn(move || {
                    for _ in 0..1000 {
                        for scope in 0..3 {
                            for bytes in [Some(7), Some(0), None] {
                                t.record(&Pubkey::new_from_array([1; 32]), scope, bytes);
                            }
                        }
                    }
                });
            }
        });
        assert_eq!(t.observed_totals(0), [12_000, 28_000, 4000, 4000, 0]);
        assert_eq!(t.observed_totals(2), [12_000, 28_000, 4000, 4000, 540_000]);
        assert_eq!(t.pending.load(Ordering::Relaxed), 0);
        assert_eq!(t.order.load(Ordering::Relaxed), 0);
        assert!(t.rx.is_empty());
        drop(guard);
        let recorder = bm_metrics::Collector::default();
        metrics::with_local_recorder(&recorder, || t.poll(false));
        let text = recorder.render();
        assert!(
            text.contains("bm_store_access_observed{scope=\"svm\",field=\"observed_ops\"} 12000\n")
        );
        assert!(
            !text.contains(
                "bm_store_access_scope{window=\"1s\",scope=\"svm\",field=\"observed_ops\"}"
            )
        );
    }
    #[test]
    fn delayed_producer_defers_closure_without_losing_population() {
        let t = Telemetry::new();
        t.pending.store(1, Ordering::SeqCst);
        t.tx.try_send(event(10, 0, Some(7))).unwrap();
        t.poll_at(false, WIDTHS[0]);
        {
            let c = t.consumer.lock().unwrap();
            assert_eq!(c.completed, [0; 3]);
            assert!(c.deferred);
            assert_eq!(c.staged.len(), 1);
        }
        // The delayed producer publishes an earlier event AFTER the first drain.
        t.tx.try_send(event(5, 2, Some(3))).unwrap();
        t.pending.store(0, Ordering::SeqCst);
        t.poll_at(false, WIDTHS[0] + 1);
        let c = t.consumer.lock().unwrap();
        assert_eq!(c.completed[0], 1);
        assert_eq!(c.valid[0], 1);
        assert_eq!(c.windows[1].counts[0].read_after_write_ops, 1);
        assert_eq!(c.windows[1].counts[0].sampled_ops, 1);
        assert_eq!(c.late_events, 0);
    }
    #[test]
    fn future_events_stay_staged_and_batch_order_does_not_change_latest_or_reuse() {
        let mut c = Consumer::new();
        c.staged.extend([
            event(35, 0, Some(9)),
            event(10, 0, Some(7)),
            event(5, 2, Some(3)),
        ]);
        c.consume(20, 0);
        assert_eq!(c.staged.len(), 1);
        assert_eq!(c.windows[0].counts[0].sampled_ops, 1);
        c.consume(40, 0);
        assert!(c.staged.is_empty());
        c.windows[0].summarize();
        assert_eq!(c.windows[0].counts[0].latest_payload_bytes, 9);
        assert_eq!(c.windows[0].counts[0].read_after_write_ops, 2);
        assert_eq!(c.windows[0].counts[0].reuse_ns_log2[5], 1);
    }
    #[test]
    fn full_deferred_buffer_is_explicit_loss_not_a_biased_valid_window() {
        let t = Telemetry::new();
        t.pending.store(1, Ordering::SeqCst);
        for n in 0..QUEUE_CAP {
            t.tx.try_send(event(n as u64 + 1, 0, Some(7))).unwrap();
        }
        t.poll_at(false, WIDTHS[0]);
        assert_eq!(t.lost.load(Ordering::Relaxed), QUEUE_CAP as u64);
        assert!(t.consumer.lock().unwrap().staged.is_empty());
        t.pending.store(0, Ordering::SeqCst);
        t.poll_at(false, 2 * WIDTHS[0]);
        let c = t.consumer.lock().unwrap();
        assert_eq!(c.valid[0], 0);
        assert_eq!(c.windows[2].drops, QUEUE_CAP as u64);
    }
    #[test]
    fn unexpected_late_event_invalidates_all_durations_immediately_and_stays_sticky() {
        let t = Telemetry::new();
        let recorder = bm_metrics::Collector::default();
        metrics::with_local_recorder(&recorder, || {
            t.poll_at(false, 60 * WIDTHS[0]);
            t.tx.try_send(event(10, 0, Some(7))).unwrap();
            t.poll_at(false, 60 * WIDTHS[0] + 1);
        });
        let text = recorder.render();
        for label in LABELS {
            assert!(
                text.contains(&format!(
                    "bm_store_access_window{{window=\"{label}\",field=\"valid\"}} 0\n"
                )),
                "{text}"
            );
        }
        t.poll_at(false, 120 * WIDTHS[0]);
        let c = t.consumer.lock().unwrap();
        assert_eq!(c.late_events, 1);
        assert!(c.windows.iter().all(|w| w.late_events == 1));
    }
    #[test]
    fn finish_with_inflight_producer_is_bounded_and_incomplete() {
        let t = Telemetry::new();
        t.pending.store(1, Ordering::SeqCst);
        t.tx.try_send(event(10, 0, Some(7))).unwrap();
        t.poll_at(true, WIDTHS[0]);
        assert_eq!(t.lost.load(Ordering::Relaxed), 1);
        let c = t.consumer.lock().unwrap();
        assert_eq!(c.completed, [0; 3]);
        assert!(
            c.windows
                .iter()
                .all(|w| w.pending_at_close == 1 && !is_valid(w, false))
        );
    }
    /// Fixed keys, hash seed and pacing; host scheduling still varies.
    /// Run with --ignored --nocapture --test-threads=1. Producer timing includes
    /// only the recording loop, not sleep or corpus construction. The long leg
    /// installs the local BM recorder on the polling thread, not an HTTP exporter.
    #[test]
    #[ignore = "manual bounded concurrent telemetry pressure/overhead experiment"]
    fn pressure_experiment() {
        use std::time::Duration;
        for (producers, batches, batch_size, paced, collect, instrument, hot) in [
            (4, 3000, 15, true, false, false, false),
            (4, 3000, 15, true, false, true, false),
            (8, 1000, 100, false, false, true, false),
            (4, 3000, 15, true, true, true, true),
            (4, 62_000, 15, true, true, true, false),
        ] {
            let t = Telemetry::with_hasher(std::hash::BuildHasherDefault::<
                std::collections::hash_map::DefaultHasher,
            >::default());
            let collector = bm_metrics::Collector::default();
            let keys: Vec<_> = (0u64..65_536)
                .map(|n| {
                    let mut bytes = [0; 32];
                    bytes[..8].copy_from_slice(&n.to_le_bytes());
                    Pubkey::new_from_array(bytes)
                })
                .collect();
            let hot_index = keys
                .iter()
                .position(|key| t.hash.hash_one(key).is_multiple_of(SCALE))
                .unwrap();
            let barrier = std::sync::Barrier::new(producers + 1);
            let done = std::sync::atomic::AtomicUsize::new(0);
            let begin = Instant::now();
            let mut producer_ns = 0;
            let mut poll_ns = 0;
            let mut poll_max_ns = 0;
            let mut polls = 0;
            let mut queue_peak = 0;
            std::thread::scope(|s| {
                let handles: Vec<_> = (0..producers)
                    .map(|p| {
                        let (t, keys, barrier, done) = (&t, &keys, &barrier, &done);
                        s.spawn(move || {
                            barrier.wait();
                            let start = Instant::now();
                            let mut cost = 0;
                            for batch in 0..batches {
                                if paced {
                                    let due = start + Duration::from_millis(batch as u64);
                                    std::thread::sleep(
                                        due.saturating_duration_since(Instant::now()),
                                    );
                                }
                                let before = Instant::now();
                                for n in 0..batch_size {
                                    let index = (p * 7919 + batch * batch_size + n) % keys.len();
                                    if instrument {
                                        t.record(
                                            &keys[if hot { hot_index } else { index }],
                                            index % 3,
                                            Some((index % 1024) as u64),
                                        );
                                    } else {
                                        std::hint::black_box((
                                            &keys[index],
                                            index % 3,
                                            Some((index % 1024) as u64),
                                        ));
                                    }
                                }
                                cost += before.elapsed().as_nanos();
                            }
                            done.fetch_add(1, Ordering::Release);
                            cost
                        })
                    })
                    .collect();
                barrier.wait();
                while done.load(Ordering::Acquire) != producers {
                    queue_peak = queue_peak.max(t.rx.len());
                    let before = Instant::now();
                    if collect {
                        metrics::with_local_recorder(&collector, || t.poll(false));
                    } else {
                        t.poll(false);
                    }
                    let cost = before.elapsed().as_nanos();
                    poll_ns += cost;
                    poll_max_ns = poll_max_ns.max(cost);
                    polls += 1;
                    std::thread::sleep(Duration::from_millis(20));
                }
                for h in handles {
                    producer_ns += h.join().unwrap();
                }
            });
            queue_peak = queue_peak.max(t.rx.len());
            let before = Instant::now();
            if collect {
                metrics::with_local_recorder(&collector, || t.poll(false));
            } else {
                t.poll(false);
            }
            let cost = before.elapsed().as_nanos();
            poll_ns += cost;
            poll_max_ns = poll_max_ns.max(cost);
            polls += 1;
            let attempts = producers * batches * batch_size;
            let c = t.consumer.lock().unwrap();
            eprintln!(
                "pressure producers={producers} paced={paced} recorder={collect} instrument={instrument} hot={hot} attempts={attempts} wall_ms={} producer_ns_per_event={} loss_total={} sampled_events={} queue_peak={queue_peak} polls={polls} poll_mean_ns={} poll_max_ns={poll_max_ns} observed_ops={} completed={:?} valid={:?} late_events={} buffered={} queued={}",
                begin.elapsed().as_millis(),
                producer_ns / attempts as u128,
                t.lost.load(Ordering::Relaxed),
                t.order.load(Ordering::Relaxed),
                poll_ns / polls,
                (0..3).map(|s| t.observed_totals(s)[0]).sum::<u64>(),
                c.completed,
                c.valid,
                c.late_events,
                c.staged.len(),
                t.rx.len()
            );
        }
    }
    #[test]
    fn publication_scaling_loss_overflow_and_incomplete_validity() {
        let mut w = Window::new();
        w.record(Pubkey::new_unique(), 0, 0, Some(7), 0);
        w.summarize();
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || emit(&w, 0, WIDTHS[0], true, 0));
        let text = collector.render();
        assert!(text.contains("bm_store_access_scope{window=\"1s\",scope=\"svm\",field=\"estimated_latest_payload_bytes\"} 448\n"), "{text}");
        assert!(text.contains("bm_store_access_window{window=\"1s\",field=\"valid\"} 1\n"));
        for (loss, overflow, complete, pending) in [
            (1, 0, true, 0),
            (0, 1, true, 0),
            (0, 0, false, 0),
            (0, 0, true, 1),
        ] {
            w.overflow = overflow;
            w.drops = loss;
            w.pending_at_close = pending;
            metrics::with_local_recorder(&collector, || emit(&w, 0, WIDTHS[0], complete, loss));
            let text = collector.render();
            assert!(text.contains("bm_store_access_window{window=\"1s\",field=\"valid\"} 0\n"));
            assert!(text.contains("bm_store_access_scope{window=\"1s\",scope=\"svm\",field=\"estimated_latest_payload_bytes\"} NaN\n"), "{text}");
        }
    }
    #[test]
    fn reset_recovers_loss_baseline_and_skips_without_allocation() {
        let mut c = Consumer::new();
        c.windows[0].record(Pubkey::new_unique(), 0, 0, Some(4), 0);
        c.consume(WIDTHS[0], 3);
        assert_eq!(c.valid[0], 0);
        c.consume(2 * WIDTHS[0], 3);
        assert_eq!(c.valid[0], 0); // previous interval overlapped the lossy drain
        c.consume(5 * WIDTHS[0], 3);
        assert_eq!(c.valid[0], 1);
        assert_eq!(c.windows[0].skipped, 2);
        assert_eq!(c.windows[0].selected, 0);
        assert_eq!(c.windows[0].counts[0].sampled_ops, 0);
    }
    #[test]
    fn finish_is_idempotent_and_stops_admission() {
        let t = Telemetry::new();
        t.poll(true);
        t.record(&Pubkey::new_unique(), 0, Some(1));
        t.poll(true);
        assert!(t.stopped.load(Ordering::Relaxed));
        assert_eq!(t.observed_totals(0), [0; 5]);
        assert!(t.rx.is_empty());
    }
    #[test]
    fn repeats_absence_zero_delete_reuse_and_scaling() {
        let mut w = Window::new();
        let key = Pubkey::new_unique();
        w.record(key, 0, 0, Some(10), 0);
        w.record(key, 0, 2, Some(20), 1);
        w.record(key, 0, 0, Some(0), 8);
        w.record(key, 0, 2, None, 9);
        w.record(key, 0, 1, None, 10);
        w.record(Pubkey::new_unique(), 64, 0, Some(3), 11);
        w.record(Pubkey::new_unique(), 1, 0, Some(7), 12);
        w.summarize();
        assert_eq!(w.selected, 2);
        assert_eq!(w.counts[0].sampled_ops, 3);
        assert_eq!(w.counts[0].distinct_keys * SCALE, 128);
        assert_eq!(w.counts[0].latest_payload_bytes, 3);
        assert_eq!(w.counts[0].max_payload_bytes, 13);
        assert_eq!(w.counts[0].latest_live_keys, 2);
        assert_eq!(w.counts[0].read_after_write_ops, 1);
        assert_eq!(w.counts[1].read_after_write_ops, 1);
        assert_eq!(w.counts[0].reuse_ns_log2[4], 1);
        assert_eq!(w.counts[1].reuse_ns_log2[2], 1);
        assert_eq!(w.counts[2].sampled_encoded_bytes, 84);
        assert_eq!(w.counts[2].latest_encoded_bytes, 0);
        assert_eq!(w.counts[2].sampled_absent_ops, 1);
    }
    #[test]
    fn capacity_and_fixed_memory() {
        // Channel slot stamp/alignment/header allowance is deliberately larger
        // than pinned crossbeam-channel's array slot overhead (one usize stamp).
        let tables = 3 * SLOTS * std::mem::size_of::<Option<Key>>();
        let events = 2 * QUEUE_CAP * (std::mem::size_of::<Event>() + 64);
        assert!(tables + events + std::mem::size_of::<Telemetry>() + 4096 < 16 * 1024 * 1024);
        let mut w = Window::new();
        for i in 0..CAP + 10 {
            w.record(Pubkey::new_unique(), (i as u64) * SCALE, 2, Some(1), 0);
        }
        assert_eq!(w.selected, CAP);
        assert_eq!(w.overflow, 10);
        assert_eq!(w.counts[2].sampled_ops, (CAP + 10) as u64);
    }
    #[test]
    fn always_on_initializes_once_without_configuration() {
        let t = telemetry();
        assert!(std::ptr::eq(t, telemetry()));
        for w in &t.consumer.lock().unwrap().windows {
            assert_eq!(w.keys.len(), SLOTS);
        }
    }
    #[test]
    fn rotation_is_bounded() {
        let mut c = Consumer::new();
        c.consume(60 * WIDTHS[0], 0);
        assert_eq!(c.windows.each_ref().map(|w| w.seq), [60, 6, 1]);
        assert_eq!(c.completed, [1, 1, 1]);
        assert_eq!(c.valid, [1, 1, 1]);
    }
    #[test]
    fn consumer_lock_never_blocks_producers_and_queue_is_bounded() {
        let t = Telemetry::new();
        let key = Pubkey::new_unique();
        let guard = t.consumer.lock().unwrap();
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..6000 {
                        t.selected(&key, 0, 0, Some(1));
                    }
                });
            }
        });
        assert_eq!(t.rx.len(), QUEUE_CAP);
        assert_eq!(t.lost.load(Ordering::Relaxed), 24_000 - QUEUE_CAP as u64);
        assert_eq!(t.pending.load(Ordering::Relaxed), 0);
        drop(guard);
        t.poll(false);
        assert!(
            t.consumer
                .lock()
                .unwrap()
                .windows
                .iter()
                .all(|w| w.drops != 0)
        );
    }
}
