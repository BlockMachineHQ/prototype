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
    Some(OUTPUT_CAP + FIXED_BYTES + tasks as u64 * 4096 + requests as u64 * 128)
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
    native_us: [u64; 8],
    dispatch_seq: u64,
    receive_seq: u64,
    deschedule_seq: u64,
}
impl Worker for Box<Event> {
    fn mark(&mut self, stage: usize) {
        self.stamps[stage] = self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64;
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
        writeln!(
            out,
            "{{\"type\":\"header\",\"schema\":1,\"slot\":{},\"parent_slot\":{},\"block_id\":\"{}\",\"parent_block_id\":\"{}\",\"version_tag\":\"{}\",\"block_hash\":\"{}\",\"bank_hash\":\"{}\",\"handlers\":{},\"tasks\":{},\"time_unit\":\"ns_since_capture\",\"native_unit\":\"us\",\"stages\":[\"dispatch\",\"handler\",\"check\",\"check_end\",\"svm\",\"svm_end\",\"collect\",\"collect_end\",\"commit\",\"commit_end\",\"done_send_begin\",\"done_receive\",\"native_deschedule_end\"],\"native_fields\":[\"program_cache\",\"load\",\"execute\",\"vm_create\",\"vm_execute_inner\",\"load_elf\",\"verify_code\",\"jit_compile\"]}}",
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
            writeln!(out, "]}}")?;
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
        assert!(text.ends_with("{\"type\":\"complete\",\"tasks\":0}\n"));
        capture.events.push(None);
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
