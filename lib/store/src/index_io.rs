//! Linux direct-I/O batches for immutable sorted-index windows. Account data,
//! fork visibility and delta writes remain owned by their existing layers.
use std::{
    alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
    collections::VecDeque,
    fs::File,
    io,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::{Arc, Mutex},
    time::Instant,
};

use io_uring::{
    IoUring, opcode,
    types::{CancelBuilder, Fd},
};

use crate::{base::IndexEntry, index_cache::IndexCache};

pub(crate) const WIDTH: usize = 32;
pub(crate) const ALIGN: usize = 4096;
pub(crate) const MAX_READ: usize = 128 * 1024;
// One owned sequential index batch (32 * 1024 * 48 bytes) plus bookkeeping.
const IO_RESERVE: usize = WIDTH * MAX_READ + 2 * 1024 * 1024;
pub(crate) const SCAN_ROWS: usize = WIDTH * 1024;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum FileKey {
    Index(u8),
    Account(u32),
}

#[derive(Clone, Copy)]
pub(crate) struct RangeRead {
    pub file: FileKey,
    pub offset: u64,
    pub len: usize,
    pub minimum: usize,
}

#[derive(Clone, Copy)]
pub(crate) struct Plan {
    pub key: [u8; 32],
    offset: u64,
    read_len: usize,
    leading: usize,
    entries: usize,
}

impl Plan {
    pub(crate) fn read_len(&self) -> usize {
        self.read_len
    }
    pub(crate) fn new(key: [u8; 32], lo: usize, hi: usize) -> Option<Self> {
        let entries = hi.checked_sub(lo)?;
        if entries == 0 {
            return None;
        }
        let start = lo.checked_mul(size_of::<IndexEntry>())?;
        let end = hi.checked_mul(size_of::<IndexEntry>())?;
        let aligned = start / ALIGN * ALIGN;
        let len = end
            .checked_sub(aligned)?
            .div_ceil(ALIGN)
            .checked_mul(ALIGN)?;
        (len != 0 && len <= MAX_READ).then_some(Self {
            key,
            offset: aligned as u64,
            read_len: len,
            leading: start - aligned,
            entries,
        })
    }
}

struct Buffer {
    pointer: NonNull<u8>,
    layout: Layout,
}

// SAFETY: this uniquely owned allocation moves only while no operation is
// accessing it. Reader serializes all submissions/completions under one mutex.
unsafe impl Send for Buffer {}

impl Buffer {
    fn new(len: usize) -> Self {
        let layout = Layout::from_size_align(len, ALIGN).expect("bounded aligned read");
        // SAFETY: valid nonzero layout, released with the identical layout.
        let pointer = NonNull::new(unsafe { alloc_zeroed(layout) })
            .unwrap_or_else(|| handle_alloc_error(layout));
        Self { pointer, layout }
    }

    fn bytes(&self) -> &[u8] {
        // SAFETY: callers access bytes only after all corresponding CQEs arrive.
        unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.layout.size()) }
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        // SAFETY: Flight cancels/drains or quarantines buffers before release.
        unsafe { dealloc(self.pointer.as_ptr(), self.layout) };
    }
}

struct Read {
    request: RangeRead,
    file: Arc<File>,
    buffer: Buffer,
}

struct State {
    ring: IoUring,
    files: VecDeque<(FileKey, Arc<File>)>,
    reads: Vec<Read>,
    buffers: Vec<Buffer>,
    calls: u64,
    io_reads: u64,
    io_bytes: u64,
    io_ns: u128,
}

/// Own every address and fd reachable by the kernel until completion. On an
/// error/unwind, synchronously cancel submitted work and discard the ring (there
/// is no SQPOLL, so unsubmitted SQEs cannot start themselves). If cancellation
/// itself fails, quarantine this one bounded state rather than free live buffers.
/// Reader remains failed; subsequent calls cannot allocate another failed batch.
struct Flight {
    state: Option<State>,
    armed: bool,
}

impl Drop for Flight {
    fn drop(&mut self) {
        if self.armed
            && let Some(state) = self.state.take()
        {
            let result = state
                .ring
                .submitter()
                .register_sync_cancel(None, CancelBuilder::any());
            if let Err(error) = result
                && error.kind() != io::ErrorKind::NotFound
            {
                tracing::error!(%error, "index I/O cancellation failed; quarantining bounded kernel-owned buffers");
                std::mem::forget(state);
            }
        }
    }
}

pub(crate) struct IndexIo {
    pub cache: IndexCache,
    directory: PathBuf,
    state: Mutex<Option<State>>,
}

impl IndexIo {
    pub(crate) fn read_rows(&self, shard: u8, lo: usize, hi: usize) -> io::Result<Vec<IndexEntry>> {
        let count = hi
            .checked_sub(lo)
            .filter(|count| *count > 0 && *count <= SCAN_ROWS)
            .ok_or_else(|| io::Error::other("invalid bounded index scan"))?;
        let mut key = [0; 32];
        key[0] = shard;
        let plans: Vec<_> = (lo..hi)
            .step_by(1024)
            .map(|start| {
                Plan::new(key, start, (start + 1024).min(hi))
                    .ok_or_else(|| io::Error::other("index scan offset overflow"))
            })
            .collect::<io::Result<_>>()?;
        let requests: Vec<_> = plans
            .iter()
            .map(|plan| RangeRead {
                file: FileKey::Index(shard),
                offset: plan.offset,
                len: plan.read_len,
                minimum: plan.leading + plan.entries * size_of::<IndexEntry>(),
            })
            .collect();
        let mut rows = Vec::with_capacity(count);
        self.read_ranges(
            "scan",
            &requests,
            |_| open_direct(&self.directory.join(format!("shard_{shard:03}.idx"))),
            |id, bytes| {
                let plan = plans[id];
                let end = plan.leading + plan.entries * size_of::<IndexEntry>();
                rows.extend_from_slice(bytemuck::cast_slice(&bytes[plan.leading..end]));
                Ok(())
            },
        )?;
        Ok(rows)
    }

    /// Required lookup returns its result directly, rather than rereading the
    /// eviction cache after releasing the I/O mutex. Oversized prefix runs use
    /// bounded explicit binary-search probes instead of falling back to mmap.
    pub(crate) fn lookup(
        &self,
        key: [u8; 32],
        mut lo: usize,
        mut hi: usize,
    ) -> io::Result<Option<IndexEntry>> {
        self.check_health("demand", "index")?;
        if let Some(value) = self.cache.get(&key) {
            return Ok(value);
        }
        let value = loop {
            if lo == hi {
                break None;
            }
            if let Some(plan) = Plan::new(key, lo, hi) {
                let mut value = None;
                self.read_index_plan(plan, |entries| {
                    value = entries
                        .binary_search_by_key(&key, |entry| entry.pubkey)
                        .ok()
                        .map(|i| entries[i]);
                })?;
                break value;
            }
            let mid = lo + (hi - lo) / 2;
            let plan = Plan::new(key, mid, mid + 1)
                .ok_or_else(|| io::Error::other("index offset overflow"))?;
            let mut row = None;
            self.read_index_plan(plan, |entries| row = Some(entries[0]))?;
            let row = row.expect("one complete index row");
            match row.pubkey.cmp(&key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => break Some(row),
            }
        };
        self.cache.insert(key, value);
        Ok(value)
    }

    fn read_index_plan(
        &self,
        plan: Plan,
        mut consume: impl FnMut(&[IndexEntry]),
    ) -> io::Result<()> {
        let needed = plan.leading + plan.entries * size_of::<IndexEntry>();
        self.read_ranges(
            "demand",
            &[RangeRead {
                file: FileKey::Index(plan.key[0]),
                offset: plan.offset,
                len: plan.read_len,
                minimum: needed,
            }],
            |key| {
                let FileKey::Index(shard) = key else {
                    unreachable!()
                };
                open_direct(&self.directory.join(format!("shard_{shard:03}.idx")))
            },
            |_, bytes| {
                consume(bytemuck::cast_slice(&bytes[plan.leading..needed]));
                Ok(())
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn read_count(&self) -> u64 {
        self.state.lock().unwrap().as_ref().unwrap().io_reads
    }
    pub(crate) fn check_health(&self, purpose: &'static str, kind: &'static str) -> io::Result<()> {
        let lock_wait =
            crate::read_metrics::Timer::new("bm_store_read_lock_wait_ns_total", purpose, kind);
        let state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("index I/O mutex poisoned"))?;
        drop(lock_wait);
        if state.is_none() {
            return Err(io::Error::other("index I/O previously failed"));
        }
        Ok(())
    }
    pub(crate) fn new(directory: &Path, bytes: usize) -> io::Result<Self> {
        if !(8 * 1024 * 1024..=256 * 1024 * 1024).contains(&bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "BM_INDEX_PREFETCH_BYTES must be 0 or 8..256 MiB",
            ));
        }
        let ring = IoUring::new(WIDTH as u32)?;
        // Require synchronous cancellation support up front, not after an error.
        match ring
            .submitter()
            .register_sync_cancel(None, CancelBuilder::any())
        {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let cache = IndexCache::new(bytes - IO_RESERVE)?;
        tracing::info!(
            budget_bytes = bytes,
            queue_depth = WIDTH,
            max_read_bytes = MAX_READ,
            "explicit snapshot index prefetch enabled"
        );
        Ok(Self {
            cache,
            directory: directory.to_path_buf(),
            state: Mutex::new(Some(State {
                ring,
                files: VecDeque::with_capacity(WIDTH),
                reads: Vec::with_capacity(WIDTH),
                buffers: (0..WIDTH).map(|_| Buffer::new(MAX_READ)).collect(),
                calls: 0,
                io_reads: 0,
                io_bytes: 0,
                io_ns: 0,
            })),
        })
    }

    #[cfg(test)]
    pub(crate) fn read_batch(&self, plans: &[Plan]) -> io::Result<()> {
        self.read_batch_for(plans, "preparation")
    }

    pub(crate) fn read_batch_for(&self, plans: &[Plan], purpose: &'static str) -> io::Result<()> {
        if plans.len() > WIDTH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many index plans",
            ));
        }
        // Several keys commonly name the same jump window. Read each physical
        // range once; retain key-level cache semantics and bounded batch memory.
        let mut requests: Vec<RangeRead> = Vec::with_capacity(plans.len());
        let mut owners = Vec::with_capacity(plans.len());
        for plan in plans {
            let request = RangeRead {
                file: FileKey::Index(plan.key[0]),
                offset: plan.offset,
                len: plan.read_len,
                minimum: plan.leading + plan.entries * size_of::<IndexEntry>(),
            };
            let id = if let Some(id) = requests.iter().position(|existing| {
                existing.file == request.file
                    && existing.offset == request.offset
                    && existing.len == request.len
            }) {
                requests[id].minimum = requests[id].minimum.max(request.minimum);
                id
            } else {
                requests.push(request);
                requests.len() - 1
            };
            owners.push(id);
        }
        self.read_ranges(
            purpose,
            &requests,
            |key| {
                let FileKey::Index(shard) = key else {
                    return Err(io::Error::other("wrong index file kind"));
                };
                open_direct(&self.directory.join(format!("shard_{shard:03}.idx")))
            },
            |id, bytes| {
                for (plan, owner) in plans.iter().zip(&owners) {
                    if *owner != id {
                        continue;
                    }
                    let needed = plan.leading + plan.entries * size_of::<IndexEntry>();
                    let entries: &[IndexEntry] = bytemuck::cast_slice(&bytes[plan.leading..needed]);
                    let value = entries
                        .binary_search_by_key(&plan.key, |entry| entry.pubkey)
                        .ok()
                        .map(|index| entries[index]);
                    self.cache.insert(plan.key, value);
                }
                Ok(())
            },
        )
    }

    /// The consumer runs after every CQE, but under the reader mutex. It may
    /// decode/copy bytes; callers must publish values only after this returns.
    pub(crate) fn read_ranges(
        &self,
        purpose: &'static str,
        requests: &[RangeRead],
        mut open: impl FnMut(FileKey) -> io::Result<File>,
        mut consume: impl FnMut(usize, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if requests.is_empty() {
            return Ok(());
        }
        let kind = match requests[0].file {
            FileKey::Index(_) => "index",
            FileKey::Account(_) => "payload",
        };
        // Declared before lock/Flight so error cleanup completes before emission.
        struct Outcome(&'static str, &'static str, bool, u64);
        impl Drop for Outcome {
            fn drop(&mut self) {
                if self.3 != 0 {
                    crate::read_metrics::count(
                        "bm_store_read_requests_total",
                        self.0,
                        self.1,
                        self.3,
                    );
                }
                if !self.2 {
                    crate::read_metrics::count("bm_store_read_errors_total", self.0, self.1, 1);
                }
            }
        }
        let mut outcome = Outcome(purpose, kind, false, 0);
        if requests.len() > WIDTH
            || requests.iter().any(|r| {
                r.len == 0
                    || r.len > MAX_READ
                    || !r.len.is_multiple_of(ALIGN)
                    || !r.offset.is_multiple_of(ALIGN as u64)
                    || r.minimum == 0
                    || r.minimum > r.len
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid direct read batch",
            ));
        }
        let lock_wait =
            crate::read_metrics::Timer::new("bm_store_read_lock_wait_ns_total", purpose, kind);
        let mut owner = self
            .state
            .lock()
            .map_err(|_| io::Error::other("index I/O mutex poisoned"))?;
        drop(lock_wait);
        let state = owner
            .take()
            .ok_or_else(|| io::Error::other("index I/O previously failed"))?;
        let mut flight = Flight {
            state: Some(state),
            armed: false,
        };
        let state = flight.state.as_mut().expect("owned state");
        state.reads.clear();
        for request in requests {
            let key = request.file;
            let file = if let Some(position) = state.files.iter().position(|entry| entry.0 == key) {
                let entry = state.files.remove(position).expect("located fd");
                let file = entry.1.clone();
                state.files.push_back(entry);
                file
            } else {
                let file = Arc::new(open(key)?);
                if state.files.len() == WIDTH {
                    state.files.pop_front();
                }
                state.files.push_back((key, file.clone()));
                file
            };
            state.reads.push(Read {
                request: *request,
                file,
                buffer: state
                    .buffers
                    .pop()
                    .expect("completed buffers returned to pool"),
            });
        }
        let start = Instant::now();
        let io_timer = crate::read_metrics::Timer::new("bm_store_read_io_ns_total", purpose, kind);
        flight.armed = true;
        for (id, read) in state.reads.iter().enumerate() {
            let entry = opcode::Read::new(
                Fd(read.file.as_raw_fd()),
                read.buffer.pointer.as_ptr(),
                read.request.len as u32,
            )
            .offset(read.request.offset)
            .build()
            .user_data(id as u64);
            // SAFETY: Flight owns fds/buffers through completion or cancellation.
            unsafe { state.ring.submission().push(&entry) }
                .map_err(|_| io::Error::other("unexpected full index submission queue"))?;
            outcome.3 += 1;
        }
        let mut completed = [None; WIDTH];
        let mut left = state.reads.len();
        while left != 0 {
            match state.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
            for event in state.ring.completion() {
                let id = event.user_data() as usize;
                if id >= state.reads.len() || completed[id].is_some() {
                    return Err(io::Error::other("unexpected index completion identity"));
                }
                completed[id] = Some(event.result());
                left -= 1;
            }
        }
        flight.armed = false;
        drop(io_timer);
        state.calls += 1;
        state.io_reads += state.reads.len() as u64;
        state.io_ns += start.elapsed().as_nanos();
        // Count all successful CQEs even if validation/decoding of an earlier
        // request fails. Negative and impossible oversized results add no bytes.
        let bytes = state
            .reads
            .iter()
            .zip(completed)
            .filter_map(|(read, result)| {
                result
                    .filter(|n| *n >= 0 && *n as usize <= read.request.len)
                    .map(|n| n as u64)
            })
            .sum();
        crate::read_metrics::count("bm_store_read_bytes_total", purpose, kind, bytes);
        for (id, (read, result)) in state.reads.iter().zip(completed).enumerate() {
            let result = result.expect("every read completed");
            if result < 0 {
                return Err(io::Error::from_raw_os_error(-result));
            }
            if result as usize > read.request.len {
                return Err(io::Error::other(
                    "index completion exceeds submitted length",
                ));
            }
            if (result as usize) < read.request.minimum {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short immutable file range",
                ));
            }
            state.io_bytes += result as u64;
            consume(id, &read.buffer.bytes()[..result as usize])?;
        }
        if state.calls.is_multiple_of(32) {
            tracing::info!(
                batches = state.calls,
                reads = state.io_reads,
                bytes = state.io_bytes,
                io_ms = (state.io_ns / 1_000_000) as u64,
                "snapshot direct read totals"
            );
        }
        for read in state.reads.drain(..) {
            state.buffers.push(read.buffer);
        }
        *owner = flight.state.take();
        outcome.2 = true;
        Ok(())
    }
}

pub(crate) fn open_direct(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags};
    Ok(File::from(rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::DIRECT | OFlags::CLOEXEC,
        Mode::empty(),
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "manual release instrumentation overhead measurement; not replay throughput"]
    fn direct_read_attribution_overhead() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<_> = (0..1024u64)
            .map(|n| {
                let mut key = [0; 32];
                key[8..16].copy_from_slice(&n.to_be_bytes());
                IndexEntry {
                    pubkey: key,
                    av_index: 0,
                    _pad: 0,
                    offset: n,
                }
            })
            .collect();
        crate::base::write_shard_index(dir.path(), 0, &rows).unwrap();
        let reader = IndexIo::new(dir.path(), 8 << 20).unwrap();
        let plan = Plan::new(rows[0].pubkey, 0, rows.len()).unwrap();
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            for _ in 0..100 {
                reader.read_batch(&[plan]).unwrap();
            }
            for sample in 0..5 {
                let start = Instant::now();
                for _ in 0..2000 {
                    reader.read_batch(&[plan]).unwrap();
                }
                println!(
                    "direct_read_attribution enabled={} sample={} batches=2000 elapsed_ns={}",
                    crate::read_metrics::enabled(),
                    sample,
                    start.elapsed().as_nanos()
                );
            }
        });
    }

    #[test]
    fn read_metrics_separate_purposes_and_count_failed_batches() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            let dir = tempfile::tempdir().unwrap();
            let row = IndexEntry {
                pubkey: [0; 32],
                av_index: 0,
                _pad: 0,
                offset: 7,
            };
            crate::base::write_shard_index(dir.path(), 0, &[row]).unwrap();
            let reader = IndexIo::new(dir.path(), 8 << 20).unwrap();
            assert_eq!(reader.lookup([0; 32], 0, 1).unwrap().unwrap().offset, 7);
            reader
                .read_batch_for(&[Plan::new([0; 32], 0, 1).unwrap()], "required_preparation")
                .unwrap();
            reader
                .read_batch(&[Plan::new([0; 32], 0, 1).unwrap()])
                .unwrap();
            assert!(
                reader
                    .read_batch(&[Plan::new([0; 32], 1, 2).unwrap()])
                    .is_err()
            );
            assert!(
                reader
                    .read_batch(&[Plan::new([0; 32], 0, 1).unwrap()])
                    .is_err()
            );
            // An empty no-op is neither an attempt nor an error.
            reader.read_batch(&[]).unwrap();
        });
        let text = collector.render();
        if !crate::read_metrics::enabled() {
            assert!(!text.contains("bm_store_read_"), "{text}");
            return;
        }
        let value = |name: &str, purpose: &str| -> u64 {
            text.lines()
                .find(|line| {
                    line.starts_with(&format!("{name}{{"))
                        && line.contains(&format!("purpose=\"{purpose}\""))
                })
                .unwrap_or_else(|| panic!("missing {name}/{purpose}: {text}"))
                .split_whitespace()
                .last()
                .unwrap()
                .parse()
                .unwrap()
        };
        assert_eq!(value("bm_store_read_requests_total", "demand"), 1);
        assert_eq!(
            value("bm_store_read_requests_total", "required_preparation"),
            1
        );
        assert_eq!(value("bm_store_read_requests_total", "preparation"), 2);
        assert_eq!(value("bm_store_read_errors_total", "preparation"), 2);
        assert_eq!(
            value("bm_store_read_bytes_total", "demand"),
            size_of::<IndexEntry>() as u64
        );
        assert!(value("bm_store_read_lock_wait_ns_total", "demand") > 0);
        assert!(value("bm_store_read_io_ns_total", "demand") > 0);
    }

    #[test]
    fn direct_index_windows_preserve_present_absent_and_eof_results() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<_> = (0..3000u64)
            .map(|n| {
                let mut key = [0; 32];
                key[..8].copy_from_slice(&(n * 2).to_be_bytes());
                IndexEntry {
                    pubkey: key,
                    av_index: n as u32,
                    _pad: 0,
                    offset: n * 100,
                }
            })
            .collect();
        crate::base::write_shard_index(dir.path(), 0, &rows).unwrap();
        let reader = IndexIo::new(dir.path(), 8 << 20).unwrap();
        let mut initial_buffers: Vec<_> = reader
            .state
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .buffers
            .iter()
            .map(|buffer| buffer.pointer.as_ptr() as usize)
            .collect();
        initial_buffers.sort_unstable();
        let present = rows[2999].pubkey;
        let mut absent = present;
        absent[31] = 1;
        reader
            .read_batch(&[
                Plan::new(present, 2048, rows.len()).unwrap(),
                Plan::new(absent, 2048, rows.len()).unwrap(),
            ])
            .unwrap();
        assert_eq!(reader.cache.get(&present).unwrap().unwrap().offset, 299900);
        assert!(matches!(reader.cache.get(&absent), Some(None)));
        assert_eq!(
            reader.read_count(),
            1,
            "shared windows issue one physical read"
        );
        let mut returned_buffers: Vec<_> = reader
            .state
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .buffers
            .iter()
            .map(|buffer| buffer.pointer.as_ptr() as usize)
            .collect();
        returned_buffers.sort_unstable();
        assert_eq!(
            initial_buffers, returned_buffers,
            "reuse the same bounded buffer pool"
        );
        // Demand a complete row beyond EOF: never cache phantom absence, and
        // subsequent reads fail rather than restarting a partially failed ring.
        let bad = Plan::new([0; 32], 3000, 3001).unwrap();
        assert_eq!(
            reader.read_batch(&[bad]).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(reader.cache.get(&[0; 32]).is_none());
        assert!(reader.read_batch(&[bad]).is_err());
    }

    #[test]
    fn oversized_prefix_windows_decline_without_allocation() {
        assert!(Plan::new([0; 32], 0, 100_000).is_none());
        assert!(Plan::new([0; 32], usize::MAX, usize::MAX).is_none());
        assert!(Plan::new([0; 32], 2, 1).is_none());
        assert!(Plan::new([0; 32], 1, 1).is_none());
    }

    #[test]
    fn required_lookup_handles_large_prefix_and_never_masks_failed_io_with_cache() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<_> = (0..35_000u64)
            .map(|n| {
                let mut pubkey = [0; 32];
                pubkey[8..16].copy_from_slice(&(n * 2).to_be_bytes());
                IndexEntry {
                    pubkey,
                    av_index: 0,
                    _pad: 0,
                    offset: n,
                }
            })
            .collect();
        crate::base::write_shard_index(dir.path(), 0, &rows).unwrap();
        let reader = IndexIo::new(dir.path(), 8 << 20).unwrap();
        for lo in (0..rows.len()).step_by(SCAN_ROWS) {
            let hi = (lo + SCAN_ROWS).min(rows.len());
            let scanned = reader.read_rows(0, lo, hi).unwrap();
            assert_eq!(
                bytemuck::cast_slice::<_, u8>(&scanned),
                bytemuck::cast_slice::<_, u8>(&rows[lo..hi])
            );
        }
        for n in [0, 4999, 34_999] {
            assert_eq!(
                reader
                    .lookup(rows[n].pubkey, 0, rows.len())
                    .unwrap()
                    .unwrap()
                    .offset,
                n as u64
            );
        }
        let mut absent = rows[4999].pubkey;
        absent[31] = 1;
        assert!(reader.lookup(absent, 0, rows.len()).unwrap().is_none());
        // Truncation must poison the reader; even a cached key must subsequently
        // report the failure rather than letting a partially failed store run.
        let bad = Plan::new([0; 32], rows.len(), rows.len() + 1).unwrap();
        assert!(reader.read_batch(&[bad]).is_err());
        assert!(reader.lookup(rows[0].pubkey, 0, rows.len()).is_err());
    }

    #[test]
    fn in_flight_read_is_cancelled_before_buffer_drop_on_unwind() {
        use std::os::{fd::OwnedFd, unix::net::UnixStream};
        let dir = tempfile::tempdir().unwrap();
        let reader = IndexIo::new(dir.path(), 8 << 20).unwrap();
        let (socket, _peer_kept_open_without_data) = UnixStream::pair().unwrap();
        let entered = std::sync::atomic::AtomicBool::new(false);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut state = reader.state.lock().unwrap().take().unwrap();
            state.reads.push(Read {
                request: RangeRead {
                    file: FileKey::Index(0),
                    offset: 0,
                    len: 4096,
                    minimum: 1,
                },
                file: Arc::new(File::from(OwnedFd::from(socket))),
                buffer: Buffer::new(4096),
            });
            let mut flight = Flight {
                state: Some(state),
                armed: true,
            };
            let state = flight.state.as_mut().unwrap();
            let read = &state.reads[0];
            let entry =
                opcode::Read::new(Fd(read.file.as_raw_fd()), read.buffer.pointer.as_ptr(), 1)
                    .build();
            // SAFETY: the armed Flight owns the live fd and buffer on unwind.
            unsafe { state.ring.submission().push(&entry) }.unwrap();
            assert_eq!(state.ring.submit().unwrap(), 1);
            assert!(state.ring.completion().is_empty());
            entered.store(true, std::sync::atomic::Ordering::Relaxed);
            panic!("exercise in-flight cleanup");
        }));
        assert!(result.is_err());
        assert!(entered.load(std::sync::atomic::Ordering::Relaxed));
        assert!(reader.check_health("demand", "index").is_err());
    }
}
