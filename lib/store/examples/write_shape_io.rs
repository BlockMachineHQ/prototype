//! Bounded write-shape experiment, NOT a production account backend. Compare
//! current store commits with packed direct-I/O transport. Packing here is an
//! append-only transport control: it has no persistent index or reclamation.
//! Usage: write_shape_io TRACE NEW_DIRECTORY store|direct [queue_depth]

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("This measurement requires Linux io_uring/O_DIRECT");
    std::process::exit(1);
}

#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    linux::run()
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{
        alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
        collections::{HashMap, HashSet},
        fs::{self, File},
        io::{self, Cursor, Read},
        os::fd::AsRawFd,
        path::Path,
        ptr::NonNull,
        time::Instant,
    };

    use bm_store::{AccountWrite, AccountsStore, Checkpoint};
    use io_uring::{IoUring, opcode, types};
    use solana_pubkey::Pubkey;

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
    const MEMORY_LIMIT: usize = 128 << 20;
    const FILE_LIMIT: u64 = 8 << 30;
    const CHUNK: usize = 64 << 10;

    struct Frame {
        slot: u64,
        writes: Vec<(Pubkey, usize, bool)>,
        deletes: Vec<Pubkey>,
    }

    fn bytes<const N: usize>(input: &mut Cursor<Vec<u8>>) -> io::Result<[u8; N]> {
        let mut out = [0; N];
        input.read_exact(&mut out)?;
        Ok(out)
    }

    fn decode(path: &Path) -> Result<Vec<Frame>> {
        let file = File::open(path)?;
        let mut raw = Vec::new();
        file.take((16 << 20) + 1).read_to_end(&mut raw)?;
        if raw.len() > 16 << 20 {
            return Err("trace exceeds bound".into());
        }
        let mut input = Cursor::new(raw);
        if bytes::<8>(&mut input)? != *b"BMWRITE1" {
            return Err("invalid magic".into());
        }
        let mut frames = Vec::new();
        loop {
            match bytes::<1>(&mut input)?[0] {
                0 => {
                    let count = u32::from_le_bytes(bytes(&mut input)?) as usize;
                    if count != frames.len() || input.position() != input.get_ref().len() as u64 {
                        return Err("invalid footer or trailing data".into());
                    }
                    return Ok(frames);
                }
                1 if frames.len() < 256 => {}
                _ => return Err("invalid frame tag or count".into()),
            }
            let slot = u64::from_le_bytes(bytes(&mut input)?);
            let nw = u32::from_le_bytes(bytes(&mut input)?) as usize;
            let nd = u32::from_le_bytes(bytes(&mut input)?) as usize;
            if nw as u64 * 41 + nd as u64 * 32 > input.get_ref().len() as u64 - input.position() {
                return Err("frame exceeds trace".into());
            }
            let mut writes = Vec::with_capacity(nw);
            let mut payload = 0usize;
            for _ in 0..nw {
                let key = Pubkey::new_from_array(bytes(&mut input)?);
                let len = usize::try_from(u64::from_le_bytes(bytes(&mut input)?))?;
                let live = bytes::<1>(&mut input)?[0];
                payload = payload.checked_add(len).ok_or("payload overflow")?;
                if payload > MEMORY_LIMIT || live > 1 {
                    return Err("frame exceeds memory bound or invalid live flag".into());
                }
                writes.push((key, len, live == 1));
            }
            let deletes = (0..nd)
                .map(|_| bytes(&mut input).map(Pubkey::new_from_array))
                .collect::<io::Result<_>>()?;
            frames.push(Frame {
                slot,
                writes,
                deletes,
            });
        }
    }

    struct Aligned {
        pointer: NonNull<u8>,
        layout: Layout,
    }

    impl Aligned {
        fn new(size: usize) -> Self {
            let layout = Layout::from_size_align(size.max(4096), 4096).unwrap();
            // SAFETY: valid nonzero layout; released with the same layout.
            let pointer = NonNull::new(unsafe { alloc_zeroed(layout) })
                .unwrap_or_else(|| handle_alloc_error(layout));
            Self { pointer, layout }
        }
        fn as_mut_slice(&mut self) -> &mut [u8] {
            // SAFETY: this owner exclusively borrows its live allocation.
            unsafe { std::slice::from_raw_parts_mut(self.pointer.as_ptr(), self.layout.size()) }
        }
    }

    impl Drop for Aligned {
        fn drop(&mut self) {
            // SAFETY: all successful operations are completed before release.
            unsafe { dealloc(self.pointer.as_ptr(), self.layout) }
        }
    }

    fn fatal(error: impl std::fmt::Display) -> ! {
        // An I/O failure terminates this isolated benchmark. Do not unwind and
        // free buffers while requests could still be in flight; process teardown
        // owns cancellation. A production backend requires explicit drain logic.
        eprintln!("write-shape I/O experiment failed: {error}");
        std::process::exit(1)
    }

    fn transfer(
        ring: &mut IoUring,
        file: &File,
        buffer: &mut Aligned,
        len: usize,
        offset: u64,
        depth: usize,
        read: bool,
    ) {
        let pointer = buffer.pointer.as_ptr();
        let mut start = 0;
        while start < len {
            let sizes: Vec<_> = (start..len)
                .step_by(CHUNK)
                .take(depth)
                .map(|pos| (pos, (len - pos).min(CHUNK)))
                .collect();
            for (index, &(pos, size)) in sizes.iter().enumerate() {
                // SAFETY: the complete aligned buffer remains live and is not
                // accessed until every request in this group has completed.
                let ptr = unsafe { pointer.add(pos) };
                let entry = if read {
                    opcode::Read::new(types::Fd(file.as_raw_fd()), ptr, size as u32)
                        .offset(offset + pos as u64)
                        .build()
                } else {
                    opcode::Write::new(types::Fd(file.as_raw_fd()), ptr, size as u32)
                        .offset(offset + pos as u64)
                        .build()
                }
                .user_data(index as u64);
                unsafe { ring.submission().push(&entry) }.unwrap_or_else(|e| fatal(e));
            }
            let mut seen = vec![false; sizes.len()];
            let mut completed = 0;
            while completed < sizes.len() {
                match ring.submit_and_wait(1) {
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => fatal(error),
                }
                for event in ring.completion() {
                    let id = event.user_data() as usize;
                    if id >= sizes.len() || seen[id] || event.result() != sizes[id].1 as i32 {
                        fatal(format!(
                            "unexpected/short CQE id={id} result={}",
                            event.result()
                        ));
                    }
                    seen[id] = true;
                    completed += 1;
                }
            }
            start = sizes.last().unwrap().0 + sizes.last().unwrap().1;
        }
    }

    fn payload(key: &Pubkey, slot: u64, len: usize) -> Vec<u8> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(key.as_array());
        hasher.update(&slot.to_le_bytes());
        let mut data = vec![0; len];
        hasher.finalize_xof().fill(&mut data);
        data
    }

    pub(super) fn run() -> Result<()> {
        let args: Vec<_> = std::env::args().collect();
        if args.len() < 4 || args.len() > 5 || !matches!(args[3].as_str(), "store" | "direct") {
            return Err(
                "usage: write_shape_io TRACE NEW_DIRECTORY store|direct [queue_depth]".into(),
            );
        }
        let depth: usize = args.get(4).map(|s| s.parse()).transpose()?.unwrap_or(32);
        if !(1..=128).contains(&depth) {
            return Err("queue depth must be 1..128".into());
        }
        let frames = decode(Path::new(&args[1]))?;
        if frames.is_empty() {
            return Err("measurement requires at least one root".into());
        }
        let sizes: Vec<_> = frames
            .iter()
            .map(|f| {
                f.writes
                    .iter()
                    .filter(|w| w.2)
                    .map(|w| 64 + w.1)
                    .sum::<usize>()
                    .div_ceil(4096)
                    * 4096
            })
            .collect();
        let capacity = sizes.iter().sum::<usize>() as u64;
        let largest = sizes.iter().copied().max().unwrap_or(4096);
        if capacity > FILE_LIMIT || largest > MEMORY_LIMIT {
            return Err("scratch-file or buffer bound exceeded".into());
        }
        fs::create_dir(&args[2])?; // refuse an existing store/directory
        let setup = Instant::now();
        let direct = args[3] == "direct";
        let store = if direct {
            None
        } else {
            Some(AccountsStore::open(Path::new(&args[2]))?)
        };
        let file = if direct {
            use rustix::fs::{FallocateFlags, Mode, OFlags};
            let fd = rustix::fs::open(
                Path::new(&args[2]).join("packed.dat"),
                OFlags::CREATE | OFlags::EXCL | OFlags::RDWR | OFlags::DIRECT,
                Mode::RUSR | Mode::WUSR,
            )?;
            let file = File::from(fd);
            if capacity != 0 {
                rustix::fs::fallocate(&file, FallocateFlags::empty(), 0, capacity)?;
            }
            Some(file)
        } else {
            None
        };
        let mut buffer = Aligned::new(largest);
        let mut ring = if direct {
            Some(IoUring::new(depth as u32)?)
        } else {
            None
        };
        let setup_seconds = setup.elapsed().as_secs_f64();
        let mut expected = HashMap::new();
        let mut touched = HashSet::new();
        let mut hash = blake3::Hasher::new();
        let mut offset = 0;
        let mut commit_seconds = 0.;
        let mut generation_seconds = 0.;
        for (frame, &size) in frames.iter().zip(&sizes) {
            let generation = Instant::now();
            let data: Vec<_> = frame
                .writes
                .iter()
                .map(|(key, len, _)| payload(key, frame.slot, *len))
                .collect();
            generation_seconds += generation.elapsed().as_secs_f64();
            let writes: Vec<_> = frame
                .writes
                .iter()
                .zip(&data)
                .map(|((key, _, live), data)| AccountWrite {
                    pubkey: *key,
                    lamports: u64::from(*live),
                    rent_epoch: 0,
                    owner: Pubkey::default(),
                    executable: false,
                    data,
                })
                .collect();
            let start = Instant::now();
            if let Some(store) = &store {
                store.commit_slot(frame.slot, &writes, &frame.deletes, None)?;
            } else {
                let out = &mut buffer.as_mut_slice()[..size];
                out.fill(0);
                let mut pos = 0;
                for write in writes.iter().filter(|w| w.lamports != 0) {
                    out[pos..pos + 8].copy_from_slice(&frame.slot.to_le_bytes());
                    out[pos + 8..pos + 16].copy_from_slice(&1u64.to_le_bytes());
                    out[pos + 60..pos + 64]
                        .copy_from_slice(&(write.data.len() as u32).to_le_bytes());
                    out[pos + 64..pos + 64 + write.data.len()].copy_from_slice(write.data);
                    pos += 64 + write.data.len();
                }
                transfer(
                    ring.as_mut().unwrap(),
                    file.as_ref().unwrap(),
                    &mut buffer,
                    size,
                    offset,
                    depth,
                    false,
                );
            }
            commit_seconds += start.elapsed().as_secs_f64();
            if direct {
                hash.update(&buffer.as_mut_slice()[..size]);
            }
            for key in &frame.deletes {
                touched.insert(*key);
                expected.remove(key);
            }
            for (key, len, live) in &frame.writes {
                touched.insert(*key);
                if *live {
                    expected.insert(*key, (frame.slot, *len));
                } else {
                    expected.remove(key);
                }
            }
            offset += size as u64;
        }
        let verification = Instant::now();
        if let Some(store) = &store {
            for (key, &(slot, len)) in &expected {
                let actual = store.get(key)?.ok_or("missing final account")?;
                if actual.modification_slot != slot
                    || actual.lamports != 1
                    || actual.rent_epoch != 0
                    || actual.owner != Pubkey::default()
                    || actual.executable
                    || actual.data != payload(key, slot, len)
                {
                    return Err("store readback mismatch".into());
                }
            }
            for key in touched.iter().filter(|key| !expected.contains_key(key)) {
                if store.get(key)?.is_some() {
                    return Err("deleted account survived".into());
                }
            }
        } else {
            let wanted = hash.finalize();
            let mut actual = blake3::Hasher::new();
            let mut offset = 0;
            for &size in &sizes {
                buffer.as_mut_slice()[..size].fill(0);
                transfer(
                    ring.as_mut().unwrap(),
                    file.as_ref().unwrap(),
                    &mut buffer,
                    size,
                    offset,
                    depth,
                    true,
                );
                actual.update(&buffer.as_mut_slice()[..size]);
                offset += size as u64;
            }
            if actual.finalize() != wanted {
                return Err("direct packed-byte readback mismatch".into());
            }
        }
        let verification_seconds = verification.elapsed().as_secs_f64();
        let durability = Instant::now();
        if let Some(store) = &store {
            let checkpoint = Checkpoint {
                lt_hash: Vec::new(),
                bank_hashes: Vec::new(),
                recent_blockhashes: Vec::new(),
                running_state: vec![0],
                sections: Vec::new(),
            };
            store.commit_slot(frames.last().unwrap().slot, &[], &[], Some(&checkpoint))?;
            store.persist_on_shutdown()?;
        } else {
            file.as_ref().unwrap().sync_all()?;
            File::open(&args[2])?.sync_all()?;
        }
        println!(
            "{{\"mode\":\"{}\",\"roots\":{},\"queue_depth\":{},\"chunk_bytes\":{},\"packed_bytes\":{},\"setup_seconds\":{},\"generation_seconds\":{},\"commit_seconds\":{},\"verification_seconds\":{},\"durability_seconds\":{},\"verification\":\"passed\",\"limits\":\"Synthetic contents; empty initial state; direct mode is append-only transport without index or reclamation. Completion timing excludes final durability sync and is not replay throughput. Scratch output is not reusable as a runtime store.\"}}",
            args[3],
            frames.len(),
            depth,
            CHUNK,
            capacity,
            setup_seconds,
            generation_seconds,
            commit_seconds,
            verification_seconds,
            durability.elapsed().as_secs_f64()
        );
        Ok(())
    }
}
