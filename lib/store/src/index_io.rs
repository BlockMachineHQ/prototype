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
const IO_RESERVE: usize = WIDTH * MAX_READ + 512 * 1024;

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
    #[cfg(test)]
    pub(crate) fn read_count(&self) -> u64 {
        self.state.lock().unwrap().as_ref().unwrap().io_reads
    }
    pub(crate) fn check_health(&self) -> io::Result<()> {
        let state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("index I/O mutex poisoned"))?;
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

    pub(crate) fn read_batch(&self, plans: &[Plan]) -> io::Result<()> {
        let requests: Vec<_> = plans
            .iter()
            .map(|plan| RangeRead {
                file: FileKey::Index(plan.key[0]),
                offset: plan.offset,
                len: plan.read_len,
                minimum: plan.leading + plan.entries * size_of::<IndexEntry>(),
            })
            .collect();
        self.read_ranges(
            &requests,
            |key| {
                let FileKey::Index(shard) = key else {
                    return Err(io::Error::other("wrong index file kind"));
                };
                open_direct(&self.directory.join(format!("shard_{shard:03}.idx")))
            },
            |id, bytes| {
                let plan = plans[id];
                let needed = plan.leading + plan.entries * size_of::<IndexEntry>();
                let entries: &[IndexEntry] = bytemuck::cast_slice(&bytes[plan.leading..needed]);
                let value = entries
                    .binary_search_by_key(&plan.key, |entry| entry.pubkey)
                    .ok()
                    .map(|index| entries[index]);
                self.cache.insert(plan.key, value);
                Ok(())
            },
        )
    }

    /// The consumer runs after every CQE, but under the reader mutex. It may
    /// decode/copy bytes; callers must publish values only after this returns.
    pub(crate) fn read_ranges(
        &self,
        requests: &[RangeRead],
        mut open: impl FnMut(FileKey) -> io::Result<File>,
        mut consume: impl FnMut(usize, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if requests.is_empty() {
            return Ok(());
        }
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
        let mut owner = self
            .state
            .lock()
            .map_err(|_| io::Error::other("index I/O mutex poisoned"))?;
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
        state.calls += 1;
        state.io_reads += state.reads.len() as u64;
        state.io_ns += start.elapsed().as_nanos();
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
                "snapshot direct prefetch totals"
            );
        }
        for read in state.reads.drain(..) {
            state.buffers.push(read.buffer);
        }
        *owner = flight.state.take();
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
        assert!(reader.check_health().is_err());
    }
}
