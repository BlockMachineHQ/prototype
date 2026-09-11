//! Bounded replay-only evidence. The unit implementations compile out of the
//! default handler/coordinator path, including channel payload storage.
use std::{
    fs::OpenOptions,
    io::{self, BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use crate::{
    ReplayTransaction,
    overlay::{RetainedBudget, RetainedCharge, RetainedOwner},
};
use bm_shred::CompletedSlotVersion;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_svm_transaction::svm_message::SVMMessage;

const MAX_TASKS: usize = 8192;
const MAX_REQUESTS: usize = MAX_TASKS * 256;
const OUTPUT_CAP: u64 = 256 << 20;
const FIXED_BYTES: u64 = 128 << 10;

// Absolute per-thread CPU nanoseconds, never a coordinator clock. A failed
// clock read is absent evidence, not a zero-duration sample.
#[cfg(target_os = "linux")]
fn thread_cpu_ns() -> Option<u64> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes one initialized, live timespec.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) } != 0 {
        return None;
    }
    cpu_ns(ts.tv_sec as i128, ts.tv_nsec as i128)
}

#[cfg(any(target_os = "linux", test))]
fn cpu_ns(seconds: i128, nanos: i128) -> Option<u64> {
    if seconds < 0 || !(0..1_000_000_000).contains(&nanos) {
        return None;
    }
    u64::try_from(seconds.checked_mul(1_000_000_000)?.checked_add(nanos)?).ok()
}

#[cfg(not(target_os = "linux"))]
fn thread_cpu_ns() -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
fn thread_rusage() -> Option<[u64; 4]> {
    // SAFETY: libc 0.2.189's Linux rusage is a C POD of timeval/c_long
    // fields and padding, all valid zeroed. Use its ABI, not a local layout.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: the pointer is aligned, writable and live for the call.
    if unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) } != 0 {
        return None;
    }
    rusage_counts([
        usage.ru_minflt as i128,
        usage.ru_majflt as i128,
        usage.ru_nvcsw as i128,
        usage.ru_nivcsw as i128,
    ])
}

#[cfg(not(target_os = "linux"))]
fn thread_rusage() -> Option<[u64; 4]> {
    None
}

#[cfg(any(target_os = "linux", test))]
fn rusage_counts(raw: [i128; 4]) -> Option<[u64; 4]> {
    let mut counts = [0; 4];
    for (count, value) in counts.iter_mut().zip(raw) {
        *count = u64::try_from(value).ok()?;
    }
    Some(counts)
}

fn rusage_delta(boundaries: [Option<[u64; 4]>; 2], same_domain: bool) -> Option<[u64; 4]> {
    if !same_domain {
        return None;
    }
    let (start, end) = (boundaries[0]?, boundaries[1]?);
    let mut delta = [0; 4];
    for i in 0..4 {
        delta[i] = end[i].checked_sub(start[i])?;
    }
    Some(delta)
}

fn write_counts(out: &mut impl Write, counts: Option<[u64; 4]>) -> io::Result<()> {
    match counts {
        Some(counts) => write!(out, "{counts:?}"),
        None => write!(out, "null"),
    }
}

pub(crate) const HANDLER: usize = 1;
pub(crate) const CHECK: usize = 2;
pub(crate) const CHECK_END: usize = 3;
pub(crate) const SVM: usize = 4;
pub(crate) const SVM_END: usize = 5;
pub(crate) const COLLECT: usize = 6;
pub(crate) const COLLECT_END: usize = 7;
pub(crate) const COMMIT: usize = 8;
pub(crate) const COMMIT_END: usize = 9;
pub(crate) const SEND: usize = 10;
pub(crate) const RECEIVE: usize = 11;
pub(crate) const DESCHEDULE: usize = 12;

fn number(value: Option<&str>, default: u64, max: u64, name: &str) -> u64 {
    let Some(value) = value else { return default };
    assert!(
        !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()),
        "{name}: expected unsigned decimal"
    );
    let n = value
        .parse::<u64>()
        .unwrap_or_else(|_| panic!("{name}: integer overflow"));
    assert!(n <= max, "{name}: maximum is {max}");
    n
}

pub(crate) struct Control {
    pending: Mutex<Option<Pending>>,
    dir: PathBuf,
    skip: u64,
    slots: u64,
    successful: AtomicU64,
    selected: AtomicU64,
    skipped: AtomicU64,
    disabled: AtomicBool,
    _charge: RetainedCharge,
}

impl Control {
    pub(crate) fn from_env(budget: &Arc<RetainedBudget>) -> Option<Self> {
        fn env(name: &str) -> Option<String> {
            match std::env::var(name) {
                Ok(v) => Some(v),
                Err(std::env::VarError::NotPresent) => None,
                Err(e) => panic!("{name}: {e}"),
            }
        }
        let slots = number(
            env("BM_REPLAY_TIMELINE_SLOTS").as_deref(),
            0,
            64,
            "BM_REPLAY_TIMELINE_SLOTS",
        );
        let skip = number(
            env("BM_REPLAY_TIMELINE_SKIP").as_deref(),
            256,
            1_000_000,
            "BM_REPLAY_TIMELINE_SKIP",
        );
        if slots == 0 {
            return None;
        }
        assert!(
            skip >= 150,
            "BM_REPLAY_TIMELINE_SKIP: minimum is 150 successful banks"
        );
        let charge = reserve(budget, FIXED_BYTES);
        // Validate configuration even when optional retention refuses, but only
        // retain its path/control metadata under the precharged allowance.
        let dir = env("BM_REPLAY_TIMELINE_DIR").expect("BM_REPLAY_TIMELINE_DIR is required");
        assert!(
            !dir.is_empty() && dir.len() <= 4096,
            "BM_REPLAY_TIMELINE_DIR: expected 1..4096 bytes"
        );
        let Some(charge) = charge else {
            tracing::warn!(
                reason = "control_reservation_refused",
                "replay timeline disabled"
            );
            return None;
        };
        Some(Self {
            pending: Mutex::new(None),
            dir: PathBuf::from(dir),
            skip,
            slots,
            successful: AtomicU64::new(0),
            selected: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            disabled: AtomicBool::new(false),
            _charge: charge,
        })
    }

    pub(crate) fn successful(&self) {
        let _ = self
            .successful
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < self.skip).then_some(n + 1)
            });
    }

    pub(crate) fn stage(
        &self,
        capture: Capture,
        metadata: Option<CompletedSlotVersion>,
        block_hash: Hash,
        bank_hash: Hash,
        handlers: usize,
    ) {
        let Ok(mut pending) = self.pending.lock() else {
            self.disabled.store(true, Ordering::Relaxed);
            self.skip_capture("diagnostic_state_poisoned");
            return;
        };
        *pending = Some(Pending {
            capture,
            metadata,
            block_hash,
            bank_hash,
            handlers,
        });
    }

    /// Run only after the retained attempt's original cleanup/error arbitration.
    /// Overcost, freeze/publication reservation failure and panic never publish.
    pub(crate) fn finish_bank(&self, success: bool) {
        if success {
            self.successful();
        }
        let Ok(mut pending) = self.pending.lock() else {
            return;
        };
        let pending = pending.take();
        if success && let Some(p) = pending {
            self.write(p.capture, p.metadata, p.block_hash, p.bank_hash, p.handlers);
        }
    }

    fn skip_capture(&self, reason: &'static str) {
        let skipped = self.skipped.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::warn!(reason, skipped, "replay timeline capture skipped");
    }

    pub(crate) fn start(
        &self,
        budget: &Arc<RetainedBudget>,
        txs: &[Vec<ReplayTransaction>],
        positions: &[(usize, usize)],
    ) -> Option<Capture> {
        if self.disabled.load(Ordering::Relaxed)
            || self.successful.load(Ordering::Relaxed) < self.skip
        {
            return None;
        }
        // Refusals consume the finite selection budget too. No retry-until-success.
        let attempt = self
            .selected
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < self.slots).then_some(n + 1)
            })
            .ok()?;
        let tasks = positions.len();
        let requests = txs
            .iter()
            .flatten()
            .map(|tx| tx.account_keys().len())
            .sum::<usize>();
        let Some(bytes) = capture_bytes(tasks, requests) else {
            self.skip_capture("oversized");
            return None;
        };
        let Some(charge) = reserve(budget, bytes) else {
            self.skip_capture("reservation_refused");
            return None;
        };
        // Everything below, including boxed channel payloads, output buffering,
        // path formatting and the resolved sanitized key copy, is precharged.
        let requests = txs
            .iter()
            .flatten()
            .map(|tx| {
                tx.account_keys()
                    .iter()
                    .enumerate()
                    .map(|(i, key)| (*key, tx.is_writable(i)))
                    .collect()
            })
            .collect();
        Some(Capture {
            origin: Instant::now(),
            attempt,
            requests,
            positions: positions.to_vec(),
            events: (0..tasks).map(|_| None).collect(),
            serial: 0,
            completed: false,
            _charge: charge,
        })
    }

    pub(crate) fn write(
        &self,
        mut capture: Capture,
        metadata: Option<CompletedSlotVersion>,
        block_hash: Hash,
        bank_hash: Hash,
        handlers: usize,
    ) {
        capture.completed = true;
        let Some(metadata) = metadata else {
            self.skip_capture("missing_raw_identity");
            return;
        };
        if capture.events.iter().any(Option::is_none) {
            self.skip_capture("incomplete");
            return;
        }
        #[cfg(test)]
        capture.assert_order();
        let result = (|| {
            let path = self.dir.join(format!(
                "replay-timeline-{}-{}-{}-{}.jsonl",
                std::process::id(),
                metadata.slot,
                metadata.version_tag,
                capture.attempt
            ));
            // Never overwrite earlier evidence; no directory creation or fallback.
            let partial = path.with_extension("jsonl.partial");
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&partial)?;
            let mut writer = Capped {
                inner: BufWriter::with_capacity(64 << 10, file),
                left: OUTPUT_CAP,
            };
            capture.write_to(&mut writer, metadata, block_hash, bank_hash, handlers)?;
            writer.flush()?;
            // Publish only a completely flushed stream. hard_link refuses an
            // existing destination atomically; rename would overwrite evidence.
            std::fs::hard_link(&partial, &path)?;
            std::fs::remove_file(partial)
        })();
        if let Err(error) = result {
            self.disabled.store(true, Ordering::Relaxed);
            tracing::warn!(%error, "replay timeline IO failed; evidence disabled (.partial files are unpublished)");
        }
    }
}

struct Pending {
    capture: Capture,
    metadata: Option<CompletedSlotVersion>,
    block_hash: Hash,
    bank_hash: Hash,
    handlers: usize,
}

fn reserve(budget: &Arc<RetainedBudget>, bytes: u64) -> Option<RetainedCharge> {
    let limit = budget.limit();
    budget
        .reserve_below_as(RetainedOwner::Evidence, bytes, limit - (limit >> 4))
        .ok()
}

fn capture_bytes(tasks: usize, requests: usize) -> Option<u64> {
    if tasks > MAX_TASKS || requests > MAX_REQUESTS {
        return None;
    }
    // Independent allowance for copied requests, Vec allocation slack, ordered
    // results, boxed worker records and larger crossbeam channel blocks. Output
    // is streamed, but conservatively reserve the entire disk byte ceiling too.
    Some(
        OUTPUT_CAP
            + FIXED_BYTES
            + tasks as u64 * (4096 + size_of::<Event>() as u64)
            + requests as u64 * 128,
    )
}

pub(crate) trait Worker: Send {
    fn mark(&mut self, _stage: usize) {}
    fn handler(&mut self, _id: usize) {}
    fn native(&mut self, _timings: &solana_svm_timings::ExecuteTimings) {}
}
impl Worker for () {}

pub(crate) struct Event {
    origin: Instant,
    handler: usize,
    stamps: [u64; 13],
    cpu: [Option<u64>; 10],
    cpu_probe_wall_ns: [u64; 10],
    cpu_domain: Option<std::thread::ThreadId>,
    cpu_domain_valid: bool,
    rusage: [Option<[u64; 4]>; 2],
    rusage_probe_wall_ns: [u64; 2],
    native_us: [u64; 8],
    dispatch_seq: u64,
    receive_seq: u64,
    deschedule_seq: u64,
}
impl Worker for Box<Event> {
    fn mark(&mut self, stage: usize) {
        self.stamps[stage] = self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        if (HANDLER..=SEND).contains(&stage) {
            let domain = std::thread::current().id();
            if let Some(prior) = self.cpu_domain {
                self.cpu_domain_valid &= prior == domain;
            } else {
                self.cpu_domain = Some(domain);
            }
            let start = Instant::now();
            self.cpu[stage - HANDLER] = thread_cpu_ns();
            self.cpu_probe_wall_ns[stage - HANDLER] =
                start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            // Exactly two reads on the existing successful-task hook path.
            // Both share the CPU domain guard. The boundary interval includes
            // intervening diagnostic probes; it is not causal off-CPU time.
            if stage == HANDLER || stage == SEND {
                let boundary = usize::from(stage == SEND);
                let start = Instant::now();
                self.rusage[boundary] = thread_rusage();
                self.rusage_probe_wall_ns[boundary] =
                    start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            }
        }
    }
    fn handler(&mut self, id: usize) {
        self.handler = id;
        self.mark(HANDLER);
    }
    fn native(&mut self, t: &solana_svm_timings::ExecuteTimings) {
        use solana_svm_timings::ExecuteTimingType as T;
        self.native_us = [
            t.metrics[T::ProgramCacheUs].0,
            t.metrics[T::LoadUs].0,
            t.metrics[T::ExecuteUs].0,
            t.details.create_vm_us.0,
            t.details.execute_us.0,
            t.details.create_executor_load_elf_us.0,
            t.details.create_executor_verify_code_us.0,
            t.details.create_executor_jit_compile_us.0,
        ];
    }
}

pub(crate) trait Collector: Send {
    type Worker: Worker;
    fn dispatch(&mut self, id: usize) -> Self::Worker;
    fn receive(&mut self, worker: &mut Self::Worker);
    fn deschedule(&mut self, id: usize, worker: Self::Worker);
}
impl Collector for () {
    type Worker = ();
    fn dispatch(&mut self, _: usize) {}
    fn receive(&mut self, _: &mut ()) {}
    fn deschedule(&mut self, _: usize, _: ()) {}
}

pub(crate) struct Capture {
    origin: Instant,
    attempt: u64,
    requests: Vec<Vec<(Pubkey, bool)>>,
    positions: Vec<(usize, usize)>,
    events: Vec<Option<Box<Event>>>,
    serial: u64,
    completed: bool,
    _charge: RetainedCharge,
}
impl Collector for Capture {
    type Worker = Box<Event>;
    fn dispatch(&mut self, _: usize) -> Box<Event> {
        self.serial += 1;
        let mut event = Box::new(Event {
            origin: self.origin,
            handler: 0,
            stamps: [0; 13],
            cpu: [None; 10],
            cpu_probe_wall_ns: [0; 10],
            cpu_domain: None,
            cpu_domain_valid: true,
            rusage: [None; 2],
            rusage_probe_wall_ns: [0; 2],
            native_us: [0; 8],
            dispatch_seq: self.serial,
            receive_seq: 0,
            deschedule_seq: 0,
        });
        event.mark(0);
        event
    }
    fn receive(&mut self, event: &mut Box<Event>) {
        event.mark(RECEIVE);
        self.serial += 1;
        event.receive_seq = self.serial;
    }
    fn deschedule(&mut self, id: usize, mut event: Box<Event>) {
        event.mark(DESCHEDULE);
        self.serial += 1;
        event.deschedule_seq = self.serial;
        self.events[id] = Some(event);
    }
}
impl Drop for Capture {
    fn drop(&mut self) {
        if !self.completed {
            tracing::warn!(
                attempt = self.attempt,
                reason = "failed_bank",
                skipped = 1,
                "replay timeline capture skipped; no partial bank published"
            );
        }
    }
}
impl Capture {
    #[cfg(test)]
    fn assert_order(&self) {
        use std::collections::{HashMap, HashSet};
        let mut writers = HashMap::new();
        let mut readers: HashMap<Pubkey, HashSet<usize>> = HashMap::new();
        let mut serial = Vec::new();
        for (i, event) in self.events.iter().enumerate() {
            let e = event.as_ref().unwrap();
            assert!(e.stamps.windows(2).all(|w| w[0] <= w[1]));
            assert!(e.stamps[COMMIT_END] > 0);
            assert!(e.dispatch_seq < e.receive_seq && e.receive_seq < e.deschedule_seq);
            serial.extend([
                (e.dispatch_seq, e.stamps[0]),
                (e.receive_seq, e.stamps[RECEIVE]),
                (e.deschedule_seq, e.stamps[DESCHEDULE]),
            ]);
            let mut parents = HashSet::new();
            for (key, write) in &self.requests[i] {
                if let Some(parent) = writers.get(key) {
                    parents.insert(*parent);
                }
                if *write {
                    parents.extend(readers.remove(key).unwrap_or_default());
                    writers.insert(*key, i);
                } else {
                    readers.entry(*key).or_default().insert(i);
                }
            }
            for parent in parents {
                let prior: &Event = self.events[parent].as_ref().unwrap();
                assert!(prior.deschedule_seq < e.dispatch_seq);
                assert!(prior.stamps[DESCHEDULE] <= e.stamps[0]);
            }
        }
        serial.sort_unstable();
        for (i, (seq, _)) in serial.iter().enumerate() {
            assert_eq!(*seq, i as u64 + 1);
        }
        assert!(serial.windows(2).all(|w| w[0].1 <= w[1].1));
    }

    fn write_to(
        &self,
        out: &mut impl Write,
        m: CompletedSlotVersion,
        block: Hash,
        bank: Hash,
        handlers: usize,
    ) -> io::Result<()> {
        write!(
            out,
            "{{\"rusage\":{{\"source\":\"{}\",\"unit\":\"count\",\"fields\":[\"minflt\",\"majflt\",\"nvcsw\",\"nivcsw\"],\"stages\":[1,10],\"domain\":\"cpu_domain\",\"probe_unit\":\"wall_ns\",\"boundary\":\"after_cpu_probe\"}},",
            if cfg!(target_os = "linux") {
                "getrusage(RUSAGE_THREAD)"
            } else {
                "unsupported"
            }
        )?;
        write!(
            out,
            "\"cpu_unit\":\"ns_thread_absolute\",\"cpu_clock\":\"{}\",\"cpu_stages\":[1,2,3,4,5,6,7,8,9,10],\"cpu_domain_kind\":\"rust_thread_id_capture_local\",\"cpu_probe_unit\":\"wall_ns\",",
            if cfg!(target_os = "linux") {
                "CLOCK_THREAD_CPUTIME_ID"
            } else {
                "unsupported"
            }
        )?;
        writeln!(
            out,
            "\"type\":\"header\",\"schema\":2,\"slot\":{},\"parent_slot\":{},\"block_id\":\"{}\",\"parent_block_id\":\"{}\",\"version_tag\":\"{}\",\"block_hash\":\"{}\",\"bank_hash\":\"{}\",\"handlers\":{},\"tasks\":{},\"time_unit\":\"ns_since_capture\",\"native_unit\":\"us\",\"stages\":[\"dispatch\",\"handler\",\"check\",\"check_end\",\"svm\",\"svm_end\",\"collect\",\"collect_end\",\"commit\",\"commit_end\",\"done_send_begin\",\"done_receive\",\"native_deschedule_end\"],\"native_fields\":[\"program_cache\",\"load\",\"execute\",\"vm_create\",\"vm_execute_inner\",\"load_elf\",\"verify_code\",\"jit_compile\"]}}",
            m.slot,
            m.parent_slot,
            m.block_id,
            m.parent_block_id,
            m.version_tag,
            block,
            bank,
            handlers,
            self.events.len()
        )?;
        for (id, event) in self.events.iter().enumerate() {
            let e = event
                .as_ref()
                .ok_or_else(|| io::Error::other("incomplete timeline"))?;
            let (entry, tx) = self.positions[id];
            write!(
                out,
                "{{\"type\":\"tx\",\"id\":{id},\"entry\":{entry},\"transaction\":{tx},\"handler\":{},\"stamps\":{:?},\"native_us\":{:?},\"serial\":[{},{},{}],\"requests\":[",
                e.handler, e.stamps, e.native_us, e.dispatch_seq, e.receive_seq, e.deschedule_seq
            )?;
            for (i, (key, writable)) in self.requests[id].iter().enumerate() {
                if i != 0 {
                    write!(out, ",")?;
                }
                write!(out, "[\"{key}\",{writable}]")?;
            }
            write!(
                out,
                "],\"cpu_domain\":\"{:?}\",\"cpu_domain_valid\":{},\"cpu_probe_wall_ns\":{:?},\"cpu_stamps\":[",
                e.cpu_domain, e.cpu_domain_valid, e.cpu_probe_wall_ns
            )?;
            for (i, stamp) in e.cpu.iter().enumerate() {
                if i != 0 {
                    write!(out, ",")?;
                }
                match stamp {
                    Some(n) => write!(out, "{n}")?,
                    None => write!(out, "null")?,
                }
            }
            write!(out, "],\"rusage_boundaries\":[")?;
            write_counts(out, e.rusage[0])?;
            write!(out, ",")?;
            write_counts(out, e.rusage[1])?;
            write!(out, "],\"rusage_delta\":")?;
            write_counts(out, rusage_delta(e.rusage, e.cpu_domain_valid))?;
            writeln!(
                out,
                ",\"rusage_probe_wall_ns\":{:?}}}",
                e.rusage_probe_wall_ns
            )?;
        }
        writeln!(
            out,
            "{{\"type\":\"complete\",\"tasks\":{}}}",
            self.events.len()
        )
    }
}

struct Capped<W> {
    inner: W,
    left: u64,
}
impl<W: Write> Write for Capped<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.left {
            return Err(io::Error::other("timeline output cap"));
        }
        let n = self.inner.write(bytes)?;
        self.left -= n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
impl Control {
    pub(crate) fn for_test(budget: &Arc<RetainedBudget>, dir: PathBuf) -> Self {
        Self {
            pending: Mutex::new(None),
            dir,
            skip: 150,
            slots: 16,
            successful: AtomicU64::new(150),
            selected: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            disabled: AtomicBool::new(false),
            _charge: reserve(budget, FIXED_BYTES).unwrap(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_units_and_invalid_clock_values() {
        assert_eq!(cpu_ns(2, 123), Some(2_000_000_123));
        assert_eq!(cpu_ns(0, 0), Some(0));
        for (s, ns) in [(-1, 0), (0, -1), (0, 1_000_000_000), (i128::MAX, 0)] {
            assert_eq!(cpu_ns(s, ns), None);
        }
    }

    #[test]
    fn rusage_counts_deltas_and_unavailable_are_not_durations_or_zero() {
        assert_eq!(rusage_counts([1, 2, 3, 4]), Some([1, 2, 3, 4]));
        assert_eq!(rusage_counts([0; 4]), Some([0; 4]));
        assert_eq!(rusage_counts([0, -1, 0, 0]), None);
        assert_eq!(rusage_counts([i128::MAX, 0, 0, 0]), None);
        let start = Some([10, 20, 30, 40]);
        let end = Some([11, 22, 33, 44]);
        assert_eq!(rusage_delta([start, end], true), Some([1, 2, 3, 4]));
        assert_eq!(rusage_delta([start, start], true), Some([0; 4]));
        assert_eq!(rusage_delta([end, start], true), None);
        assert_eq!(rusage_delta([start, end], false), None);
        assert_eq!(rusage_delta([None, end], true), None);
        assert_eq!(rusage_delta([start, None], true), None);
        let mut out = Vec::new();
        write_counts(&mut out, None).unwrap();
        write_counts(&mut out, Some([0; 4])).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "null[0, 0, 0, 0]");
    }

    #[test]
    fn cpu_is_worker_owned_and_domain_changes_are_detected() {
        let budget = Arc::new(RetainedBudget::default());
        let control = Control::for_test(&budget, PathBuf::new());
        let mut capture = control.start(&budget, &[], &[]).unwrap();
        let mut event = capture.dispatch(0);
        assert!(event.cpu_domain.is_none());
        assert_eq!(event.cpu_probe_wall_ns, [0; 10]);
        assert_eq!(event.rusage, [None; 2]);
        assert_eq!(event.rusage_probe_wall_ns, [0; 2]);
        event.handler(0);
        let boundary = event.rusage;
        let boundary_probes = event.rusage_probe_wall_ns;
        for stage in CHECK..SEND {
            event.mark(stage);
        }
        assert_eq!(event.rusage, boundary);
        assert_eq!(event.rusage_probe_wall_ns, boundary_probes);
        event.mark(SEND);
        let cpu = event.cpu;
        let probes = event.cpu_probe_wall_ns;
        let usage = event.rusage;
        let usage_probes = event.rusage_probe_wall_ns;
        capture.receive(&mut event);
        event.mark(DESCHEDULE);
        assert_eq!(event.cpu, cpu);
        assert_eq!(event.cpu_probe_wall_ns, probes);
        assert_eq!(event.rusage, usage);
        assert_eq!(event.rusage_probe_wall_ns, usage_probes);
        #[cfg(not(target_os = "linux"))]
        {
            assert_eq!(cpu, [None; 10]);
            assert_eq!(usage, [None; 2]);
            assert_eq!(rusage_delta(usage, true), None);
        }
        #[cfg(target_os = "linux")]
        {
            assert!(cpu.iter().all(Option::is_some));
            assert!(cpu.windows(2).all(|w| w[0] <= w[1]));
            assert!(usage.iter().all(Option::is_some));
            assert!(rusage_delta(usage, true).is_some());
        }
        let event = std::thread::spawn(move || {
            event.mark(SEND);
            event
        })
        .join()
        .unwrap();
        assert!(!event.cpu_domain_valid);
        assert_eq!(rusage_delta(event.rusage, event.cpu_domain_valid), None);
        // The production-off implementation is still a zero-sized no-op, with
        // no Event/clock/ThreadId or clone path reachable through these methods.
        let mut off = ();
        off.handler(0);
        off.mark(SEND);
        assert_eq!(size_of_val(&off), 0);
        assert!(
            capture_bytes(1, 0).unwrap() >= OUTPUT_CAP + FIXED_BYTES + size_of::<Event>() as u64
        );
    }

    #[test]
    fn config_caps_are_strict_and_finite() {
        assert_eq!(number(None, 0, 64, "slots"), 0);
        assert_eq!(number(Some("64"), 0, 64, "slots"), 64);
        for value in ["", "-1", "+1", " 16", "1.0", "65", "18446744073709551616"] {
            assert!(std::panic::catch_unwind(|| number(Some(value), 0, 64, "slots")).is_err());
        }
        assert!(capture_bytes(MAX_TASKS, MAX_REQUESTS).is_some());
        assert!(capture_bytes(MAX_TASKS + 1, 0).is_none());
        assert!(capture_bytes(1, MAX_REQUESTS + 1).is_none());
        assert_eq!(
            size_of::<super::super::ExecJob<()>>(),
            size_of::<(usize, super::super::Task, usize, usize)>()
        );
    }

    #[test]
    fn refusal_preserves_publication_reserve_and_consumes_selection() {
        let budget = Arc::new(RetainedBudget::default());
        let control = Control::for_test(&budget, PathBuf::new());
        control.successful.store(149, Ordering::Relaxed);
        assert!(control.start(&budget, &[], &[]).is_none());
        assert_eq!(control.selected.load(Ordering::Relaxed), 0);
        control.successful();
        let before = budget.used();
        let hold = budget
            .reserve(budget.limit() - (budget.limit() >> 4) - before)
            .unwrap();
        let used = budget.used();
        for _ in 0..64 {
            assert!(control.start(&budget, &[], &[]).is_none());
        }
        assert_eq!(control.selected.load(Ordering::Relaxed), 16);
        assert_eq!(control.skipped.load(Ordering::Relaxed), 16);
        assert_eq!(budget.used(), used);
        drop(hold);
        assert!(
            control.start(&budget, &[], &[]).is_none(),
            "refusal is not unlimited retry"
        );
        drop(control);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn oversized_selection_and_failed_retained_bank_never_publish() {
        let budget = Arc::new(RetainedBudget::default());
        let control = Control::for_test(
            &budget,
            PathBuf::from("/nonexistent-bm-timeline-test/directory"),
        );
        assert!(
            control
                .start(&budget, &[], &vec![(0, 0); MAX_TASKS + 1])
                .is_none()
        );
        assert_eq!(control.skipped.load(Ordering::Relaxed), 1);
        let capture = control.start(&budget, &[], &[]).unwrap();
        control.stage(capture, None, Hash::default(), Hash::default(), 2);
        assert!(budget.used() > FIXED_BYTES);
        control.finish_bank(false);
        assert_eq!(budget.used(), FIXED_BYTES);
        assert!(
            !control.disabled.load(Ordering::Relaxed),
            "failure must not attempt IO"
        );
        assert!(control.pending.lock().unwrap().is_none());
    }

    #[test]
    fn output_is_stream_capped_and_incomplete_has_no_footer() {
        let budget = Arc::new(RetainedBudget::default());
        let control = Control::for_test(&budget, PathBuf::new());
        let mut capture = control.start(&budget, &[], &[]).unwrap();
        let metadata = CompletedSlotVersion {
            slot: 2,
            parent_slot: 1,
            block_id: Hash::new_unique(),
            parent_block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        let mut out = Capped {
            inner: Vec::new(),
            left: 10,
        };
        assert!(
            capture
                .write_to(&mut out, metadata, Hash::default(), Hash::default(), 2)
                .is_err()
        );
        assert!(out.inner.len() <= 10);
        assert!(!String::from_utf8(out.inner).unwrap().contains("complete"));
        let mut out = Vec::new();
        capture
            .write_to(&mut out, metadata, Hash::default(), Hash::default(), 2)
            .unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("\"time_unit\":\"ns_since_capture\""));
        assert!(text.contains("\"native_unit\":\"us\""));
        assert!(text.contains("\"unit\":\"count\""));
        #[cfg(not(target_os = "linux"))]
        assert!(text.contains("\"rusage\":{\"source\":\"unsupported\""));
        assert!(text.ends_with("{\"type\":\"complete\",\"tasks\":0}\n"));
        let mut event = capture.dispatch(0);
        event.handler(0);
        for stage in CHECK..=SEND {
            event.mark(stage);
        }
        capture.receive(&mut event);
        capture.events.push(None);
        capture.positions.push((0, 0));
        capture.requests.push(vec![]);
        capture.deschedule(0, event);
        let mut out = Vec::new();
        capture
            .write_to(&mut out, metadata, Hash::default(), Hash::default(), 2)
            .unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.ends_with("{\"type\":\"complete\",\"tasks\":1}\n"));
        #[cfg(not(target_os = "linux"))]
        {
            assert!(text.contains("\"rusage_boundaries\":[null,null],\"rusage_delta\":null"));
            assert!(
                text.contains("\"cpu_stamps\":[null,null,null,null,null,null,null,null,null,null]")
            );
        }
        capture.events[0] = None;
        let mut out = Vec::new();
        assert!(
            capture
                .write_to(&mut out, metadata, Hash::default(), Hash::default(), 2)
                .is_err()
        );
        assert!(
            !String::from_utf8(out)
                .unwrap()
                .contains("\"type\":\"complete\"")
        );
        drop(capture);
        assert_eq!(budget.used(), FIXED_BYTES);
    }

    #[test]
    fn native_units_are_raw_microseconds_and_io_failure_disables() {
        let budget = Arc::new(RetainedBudget::default());
        let control = Control::for_test(
            &budget,
            PathBuf::from("/nonexistent-bm-timeline-test/directory"),
        );
        let mut capture = control.start(&budget, &[], &[]).unwrap();
        let mut event = capture.dispatch(0);
        let mut native = solana_svm_timings::ExecuteTimings::default();
        native.metrics[solana_svm_timings::ExecuteTimingType::ProgramCacheUs].0 = 123;
        native.details.create_executor_jit_compile_us.0 = 7;
        event.native(&native);
        assert_eq!(event.native_us[0], 123);
        assert_eq!(event.native_us[7], 7);
        let metadata = CompletedSlotVersion {
            slot: 2,
            parent_slot: 1,
            block_id: Hash::new_unique(),
            parent_block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        control.write(capture, Some(metadata), Hash::default(), Hash::default(), 2);
        assert!(control.disabled.load(Ordering::Relaxed));
        assert!(control.start(&budget, &[], &[]).is_none());
        assert_eq!(budget.used(), FIXED_BYTES);
    }
}
