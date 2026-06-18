use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};

use solana_clock::Slot;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_ledger::shred::{Error as ShredError, ShredFlags, Shredder, layout};
use thiserror::Error;
use wincode::{Deserialize as _, containers::Vec as WincodeVec};

const SEGMENT_TARGET_BYTES: u64 = 256 * 1024 * 1024;
const RECORD_HEADER_LEN: u64 = 8 + 4 + 1 + 4;
const DATA_SHRED_PARENT_OFFSET_START: usize = 83;
const DATA_SHRED_PARENT_OFFSET_END: usize = 85;

#[derive(Clone)]
pub struct ShredWindow {
    inner: Arc<Mutex<WindowInner>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotComplete {
    pub slot: Slot,
    pub parent_slot: Slot,
}

#[derive(Debug, Clone)]
pub struct RepairTarget {
    pub slot: Slot,
    pub highest_request_index: Option<u64>,
    pub missing: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertResult {
    Ignored,
    Duplicate,
    Inserted,
    Completed(SlotComplete),
}

#[derive(Debug, Error)]
pub enum WindowError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("shred error: {0}")]
    Shred(String),
    #[error("invalid shred: {0}")]
    InvalidShred(&'static str),
    #[error("slot {slot} has conflicting parent slots: {first} and {second}")]
    ConflictingParentSlots {
        slot: Slot,
        first: Slot,
        second: Slot,
    },
    #[error("slot {slot} has conflicting last indexes: {first} and {second}")]
    ConflictingLastIndex { slot: Slot, first: u32, second: u32 },
    #[error("slot {slot} is incomplete")]
    IncompleteSlot { slot: Slot },
    #[error("entry decode failed: {0}")]
    EntryDecode(String),
}

type Result<T> = std::result::Result<T, WindowError>;

struct WindowInner {
    root: Slot,
    segments_dir: PathBuf,
    disk_cap_bytes: u64,
    active_segment: u64,
    active_size: u64,
    writer: BufWriter<File>,
    segments: BTreeMap<u64, SegmentMeta>,
    slots: BTreeMap<Slot, SlotMeta>,
    total_segment_bytes: u64,
}

#[derive(Debug, Default)]
struct SegmentMeta {
    bytes: u64,
    live_shreds: usize,
}

#[derive(Debug)]
struct SlotMeta {
    parent_slot: Slot,
    last_index: Option<u32>,
    highest_seen: u32,
    received: BTreeSet<u32>,
    completed_data_indexes: BTreeSet<u32>,
    locations: BTreeMap<u32, ShredLocation>,
    bytes: u64,
    last_seen: Instant,
    completion_sent: bool,
}

#[derive(Debug, Clone, Copy)]
struct ShredLocation {
    segment: u64,
    offset: u64,
    len: u32,
}

impl ShredWindow {
    pub fn open(path: impl AsRef<Path>, disk_cap_bytes: u64, root: Slot) -> Result<Self> {
        let dir = path.as_ref().to_path_buf();
        if dir.exists() {
            fs::remove_dir_all(&dir)?;
        }
        let segments_dir = dir.join("segments");
        fs::create_dir_all(&segments_dir)?;

        let active_segment = 0;
        let writer = open_segment_writer(&segments_dir, active_segment)?;
        let mut segments = BTreeMap::new();
        segments.insert(active_segment, SegmentMeta::default());

        Ok(Self {
            inner: Arc::new(Mutex::new(WindowInner {
                root,
                segments_dir,
                disk_cap_bytes,
                active_segment,
                active_size: 0,
                writer,
                segments,
                slots: BTreeMap::new(),
                total_segment_bytes: 0,
            })),
        })
    }

    pub fn root(&self) -> Slot {
        self.inner.lock().unwrap().root
    }

    pub fn insert_payload(&self, payload: &[u8]) -> Result<InsertResult> {
        self.inner.lock().unwrap().insert_payload(payload)
    }

    pub fn take_slot(&self, slot: Slot) -> Result<Option<(Slot, Vec<Entry>)>> {
        let (parent_slot, completed_data_indexes, locations, segments_dir) = {
            let mut inner = self.inner.lock().unwrap();
            inner.writer.flush()?;
            let Some(meta) = inner.slots.remove(&slot) else {
                return Ok(None);
            };
            if !meta.is_complete() {
                inner.slots.insert(slot, meta);
                return Err(WindowError::IncompleteSlot { slot });
            }
            let locations: Vec<_> = meta
                .locations
                .iter()
                .map(|(&index, &loc)| (index, loc))
                .collect();
            let completed_data_indexes = meta.completed_data_indexes.clone();
            (
                meta.parent_slot,
                completed_data_indexes,
                locations,
                inner.segments_dir.clone(),
            )
        };

        let payloads = read_payloads(&segments_dir, &locations)?;
        self.inner
            .lock()
            .unwrap()
            .remove_slot_locations(&locations)?;
        let entries = decode_slot_entries(slot, payloads, &completed_data_indexes)?;
        Ok(Some((parent_slot, entries)))
    }

    pub fn prune_below(&self, root: Slot) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        inner.root = root;
        let to_remove: Vec<_> = inner.slots.range(..=root).map(|(&slot, _)| slot).collect();
        for slot in to_remove {
            if let Some(meta) = inner.slots.remove(&slot) {
                let locations: Vec<_> = meta
                    .locations
                    .iter()
                    .map(|(&index, &loc)| (index, loc))
                    .collect();
                inner.remove_slot_locations(&locations)?;
            }
        }
        Ok(())
    }

    pub fn repair_targets(
        &self,
        max_slots: usize,
        max_missing_per_slot: usize,
        frontier_probe: usize,
    ) -> Vec<RepairTarget> {
        let inner = self.inner.lock().unwrap();
        let mut wanted: BTreeSet<Slot> = inner
            .slots
            .iter()
            .filter_map(|(&slot, meta)| (!meta.is_complete() && slot > inner.root).then_some(slot))
            .collect();

        for meta in inner.slots.values() {
            if meta.parent_slot > inner.root {
                match inner.slots.get(&meta.parent_slot) {
                    Some(parent) if parent.is_complete() => {}
                    _ => {
                        wanted.insert(meta.parent_slot);
                    }
                }
            }
        }

        // Frontier probe: proactively target the next `frontier_probe` *unknown*
        // slots just above root. Without this an empty window never bootstraps —
        // `repair_targets` would only ever expand slots we already hold a shred
        // for, but on a fresh snapshot nothing seeds the window (live turbine is
        // out of the prefilter range), so replay can never advance past the
        // snapshot slot. These slots hit the `else` arm below → a
        // HighestWindowIndex(slot, 0) probe; responders reveal which slots exist
        // (mainnet skips some), and the real next slot's parent pointer lets the
        // replay feed step over any skipped numbers. The probe window slides
        // forward automatically as replay advances root (`prune_below`).
        let mut slot = inner.root.saturating_add(1);
        let mut probed = 0usize;
        let mut scanned = 0usize;
        let max_scan = frontier_probe.saturating_mul(4);
        while probed < frontier_probe && scanned < max_scan {
            if !inner.slots.contains_key(&slot) {
                wanted.insert(slot);
                probed += 1;
            }
            slot = slot.saturating_add(1);
            scanned += 1;
        }

        wanted
            .into_iter()
            .take(max_slots)
            .map(|slot| {
                if let Some(meta) = inner.slots.get(&slot) {
                    let highest_request_index = meta
                        .last_index
                        .is_none()
                        .then_some(u64::from(meta.highest_seen.saturating_add(1)));
                    let missing = meta
                        .last_index
                        .map(|last_index| {
                            (0..=last_index)
                                .filter(|index| !meta.received.contains(index))
                                .take(max_missing_per_slot)
                                .collect()
                        })
                        .unwrap_or_default();
                    RepairTarget {
                        slot,
                        highest_request_index,
                        missing,
                    }
                } else {
                    RepairTarget {
                        slot,
                        highest_request_index: Some(0),
                        missing: Vec::new(),
                    }
                }
            })
            .collect()
    }
}

impl WindowInner {
    fn insert_payload(&mut self, payload: &[u8]) -> Result<InsertResult> {
        let flags = match layout::get_flags(payload) {
            Ok(flags) => flags,
            Err(ShredError::InvalidShredType) => return Ok(InsertResult::Ignored),
            Err(error) => return Err(WindowError::Shred(error.to_string())),
        };
        let slot = layout::get_slot(payload).ok_or(WindowError::InvalidShred("missing slot"))?;
        if slot <= self.root {
            return Ok(InsertResult::Ignored);
        }
        let index = layout::get_index(payload).ok_or(WindowError::InvalidShred("missing index"))?;
        let parent_slot = parse_parent_slot(payload, slot)?;

        let slot_exists = self.slots.contains_key(&slot);
        if let Some(meta) = self.slots.get(&slot) {
            if meta.received.contains(&index) {
                return Ok(InsertResult::Duplicate);
            }
            if meta.parent_slot != parent_slot {
                return Err(WindowError::ConflictingParentSlots {
                    slot,
                    first: meta.parent_slot,
                    second: parent_slot,
                });
            }
            if let Some(first) = meta.last_index {
                if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) && first != index {
                    return Err(WindowError::ConflictingLastIndex {
                        slot,
                        first,
                        second: index,
                    });
                }
            }
        }

        if !slot_exists {
            self.slots.insert(
                slot,
                SlotMeta {
                    parent_slot,
                    last_index: None,
                    highest_seen: 0,
                    received: BTreeSet::new(),
                    completed_data_indexes: BTreeSet::new(),
                    locations: BTreeMap::new(),
                    bytes: 0,
                    last_seen: Instant::now(),
                    completion_sent: false,
                },
            );
        }

        let location = self.append_payload(slot, index, flags, payload)?;
        let meta = self.slots.get_mut(&slot).expect("slot inserted above");
        meta.last_seen = Instant::now();
        meta.highest_seen = meta.highest_seen.max(index);
        meta.bytes = meta.bytes.saturating_add(u64::from(location.len));
        meta.received.insert(index);
        meta.locations.insert(index, location);
        if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
            meta.completed_data_indexes.insert(index);
        }
        if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) {
            meta.last_index = Some(index);
        }

        let result = if meta.is_complete() && !meta.completion_sent {
            meta.completion_sent = true;
            InsertResult::Completed(SlotComplete { slot, parent_slot })
        } else {
            InsertResult::Inserted
        };

        self.enforce_disk_cap()?;
        Ok(result)
    }

    fn append_payload(
        &mut self,
        slot: Slot,
        index: u32,
        flags: ShredFlags,
        payload: &[u8],
    ) -> Result<ShredLocation> {
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| WindowError::InvalidShred("payload too large"))?;
        let record_len = RECORD_HEADER_LEN + u64::from(payload_len);
        if self.active_size > 0 && self.active_size + record_len > SEGMENT_TARGET_BYTES {
            self.rotate_segment()?;
        }

        let payload_offset = self.active_size + RECORD_HEADER_LEN;
        self.writer.write_all(&slot.to_le_bytes())?;
        self.writer.write_all(&index.to_le_bytes())?;
        self.writer.write_all(&[flags.bits()])?;
        self.writer.write_all(&payload_len.to_le_bytes())?;
        self.writer.write_all(payload)?;

        self.active_size += record_len;
        self.total_segment_bytes += record_len;
        let segment = self
            .segments
            .get_mut(&self.active_segment)
            .expect("active segment exists");
        segment.bytes += record_len;
        segment.live_shreds += 1;

        Ok(ShredLocation {
            segment: self.active_segment,
            offset: payload_offset,
            len: payload_len,
        })
    }

    fn rotate_segment(&mut self) -> Result<()> {
        self.writer.flush()?;
        self.active_segment = self.active_segment.saturating_add(1);
        self.active_size = 0;
        self.writer = open_segment_writer(&self.segments_dir, self.active_segment)?;
        self.segments
            .insert(self.active_segment, SegmentMeta::default());
        Ok(())
    }

    fn enforce_disk_cap(&mut self) -> Result<()> {
        if self.disk_cap_bytes == 0 {
            return Ok(());
        }
        while self.total_segment_bytes > self.disk_cap_bytes {
            let Some((&slot, _)) = self.slots.iter().next() else {
                break;
            };
            let Some(meta) = self.slots.remove(&slot) else {
                break;
            };
            let before = self.total_segment_bytes;
            let locations: Vec<_> = meta
                .locations
                .iter()
                .map(|(&index, &loc)| (index, loc))
                .collect();
            self.remove_slot_locations(&locations)?;
            if self.total_segment_bytes == before && self.slots.is_empty() {
                break;
            }
        }
        Ok(())
    }

    fn remove_slot_locations(&mut self, locations: &[(u32, ShredLocation)]) -> Result<()> {
        for (_, location) in locations {
            if let Some(segment) = self.segments.get_mut(&location.segment) {
                segment.live_shreds = segment.live_shreds.saturating_sub(1);
            }
        }
        self.reclaim_segments()
    }

    fn reclaim_segments(&mut self) -> Result<()> {
        let reclaim: Vec<_> = self
            .segments
            .iter()
            .filter_map(|(&segment_id, meta)| {
                (segment_id != self.active_segment && meta.live_shreds == 0).then_some(segment_id)
            })
            .collect();
        for segment_id in reclaim {
            if let Some(meta) = self.segments.remove(&segment_id) {
                self.total_segment_bytes = self.total_segment_bytes.saturating_sub(meta.bytes);
                let path = segment_path(&self.segments_dir, segment_id);
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }
}

impl SlotMeta {
    fn is_complete(&self) -> bool {
        let Some(last_index) = self.last_index else {
            return false;
        };
        let mut expected = 0;
        for index in self.received.range(..=last_index) {
            if *index != expected {
                return false;
            }
            expected = expected.saturating_add(1);
        }
        expected == last_index.saturating_add(1)
    }
}

fn parse_parent_slot(payload: &[u8], slot: Slot) -> Result<Slot> {
    let bytes = payload
        .get(DATA_SHRED_PARENT_OFFSET_START..DATA_SHRED_PARENT_OFFSET_END)
        .ok_or(WindowError::InvalidShred("missing parent offset"))?;
    let parent_offset = u16::from_le_bytes(bytes.try_into().unwrap());
    if parent_offset == 0 && slot != 0 {
        return Err(WindowError::InvalidShred("invalid zero parent offset"));
    }
    slot.checked_sub(Slot::from(parent_offset))
        .ok_or(WindowError::InvalidShred("parent offset underflow"))
}

fn read_payloads(segments_dir: &Path, locations: &[(u32, ShredLocation)]) -> Result<Vec<Vec<u8>>> {
    let mut files = HashMap::<u64, File>::new();
    let mut payloads = Vec::with_capacity(locations.len());
    for (_, location) in locations {
        if let std::collections::hash_map::Entry::Vacant(entry) = files.entry(location.segment) {
            entry.insert(File::open(segment_path(segments_dir, location.segment))?);
        }
        let file = files
            .get_mut(&location.segment)
            .expect("segment file opened above");
        file.seek(SeekFrom::Start(location.offset))?;
        let mut payload = vec![0; location.len as usize];
        file.read_exact(&mut payload)?;
        payloads.push(payload);
    }
    Ok(payloads)
}

fn decode_slot_entries(
    slot: Slot,
    payloads: Vec<Vec<u8>>,
    completed_data_indexes: &BTreeSet<u32>,
) -> Result<Vec<Entry>> {
    let mut entries = Vec::new();
    let mut range = Vec::<Vec<u8>>::new();

    for payload in payloads {
        let index =
            layout::get_index(&payload).ok_or(WindowError::InvalidShred("missing index"))?;
        range.push(payload);
        if completed_data_indexes.contains(&index) {
            let bytes = Shredder::deshred(range.iter().map(|payload| payload.as_slice()))
                .map_err(|e| WindowError::Shred(e.to_string()))?;
            let decoded = <WincodeVec<Entry, MaxDataShredsLen>>::deserialize(&bytes)
                .map_err(|e| WindowError::EntryDecode(e.to_string()))?;
            entries.extend(decoded);
            range.clear();
        }
    }

    if !range.is_empty() {
        return Err(WindowError::IncompleteSlot { slot });
    }

    Ok(entries)
}

fn open_segment_writer(segments_dir: &Path, segment_id: u64) -> Result<BufWriter<File>> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(segment_path(segments_dir, segment_id))?;
    Ok(BufWriter::new(file))
}

fn segment_path(segments_dir: &Path, segment_id: u64) -> PathBuf {
    segments_dir.join(format!("{segment_id:012}.log"))
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};

    use super::*;

    #[test]
    fn completes_out_of_order_and_decodes_once() {
        let dir = temp_dir();
        let (window, data, entries) = test_window_with_shreds(&dir, 10, 9, true, 0);

        for shred in data.iter().rev() {
            let result = window.insert_payload(shred.payload()).unwrap();
            if shred.index() != data[0].index() {
                assert_ne!(
                    result,
                    InsertResult::Completed(SlotComplete {
                        slot: 10,
                        parent_slot: 9
                    })
                );
            }
        }

        let (_, decoded) = window.take_slot(10).unwrap().unwrap();
        assert_eq!(decoded, entries);
        assert!(window.take_slot(10).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn duplicate_shreds_are_not_appended_twice() {
        let dir = temp_dir();
        let (window, data, entries) = test_window_with_shreds(&dir, 11, 10, true, 0);

        assert_eq!(
            window.insert_payload(data[0].payload()).unwrap(),
            InsertResult::Inserted
        );
        assert_eq!(
            window.insert_payload(data[0].payload()).unwrap(),
            InsertResult::Duplicate
        );
        for shred in data.iter().skip(1) {
            let _ = window.insert_payload(shred.payload()).unwrap();
        }

        let (_, decoded) = window.take_slot(11).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn missing_last_shred_blocks_completion() {
        let dir = temp_dir();
        let (window, data, _) = test_window_with_shreds(&dir, 12, 11, true, 0);
        let last = data.last().unwrap();

        for shred in data.iter().take(data.len() - 1) {
            assert_ne!(
                window.insert_payload(shred.payload()).unwrap(),
                InsertResult::Completed(SlotComplete {
                    slot: 12,
                    parent_slot: 11
                })
            );
        }
        assert!(matches!(
            window.take_slot(12),
            Err(WindowError::IncompleteSlot { slot: 12 })
        ));
        assert_eq!(
            window.insert_payload(last.payload()).unwrap(),
            InsertResult::Completed(SlotComplete {
                slot: 12,
                parent_slot: 11
            })
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn coding_shreds_are_ignored() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, 1024 * 1024, 0).unwrap();
        let keypair = Keypair::new();
        let shredder = Shredder::new(13, 12, 0, 0).unwrap();
        let entries = vec![Entry::new(&Hash::default(), 1, Vec::new())];
        let (_, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            true,
            Hash::default(),
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );

        assert!(!coding.is_empty());
        for shred in coding {
            assert_eq!(
                window.insert_payload(shred.payload()).unwrap(),
                InsertResult::Ignored
            );
        }
        assert!(window.take_slot(13).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn frontier_probe_seeds_empty_window() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, 1024 * 1024, 100).unwrap();

        // Without a probe an empty window has nothing to repair → no bootstrap.
        assert!(window.repair_targets(128, 16, 0).is_empty());

        // With a probe, the next N unknown slots above root become targets, each
        // a HighestWindowIndex(slot, 0) request to discover whether it exists.
        let targets = window.repair_targets(128, 16, 4);
        let slots: Vec<_> = targets.iter().map(|target| target.slot).collect();
        assert_eq!(slots, vec![101, 102, 103, 104]);
        assert!(
            targets
                .iter()
                .all(|target| target.highest_request_index == Some(0)
                    && target.missing.is_empty())
        );

        // max_slots still caps the total fan-out.
        let capped: Vec<_> = window
            .repair_targets(2, 16, 4)
            .iter()
            .map(|target| target.slot)
            .collect();
        assert_eq!(capped, vec![101, 102]);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn parent_offset_parser_matches_typed_shred() {
        let dir = temp_dir();
        let (_, data, _) = test_window_with_shreds(&dir, 14, 9, true, 0);
        let payload = data[0].payload();
        assert_eq!(
            parse_parent_slot(payload, 14).unwrap(),
            data[0].parent().unwrap()
        );
        fs::remove_dir_all(dir).unwrap();
    }

    fn test_window_with_shreds(
        dir: &Path,
        slot: Slot,
        parent: Slot,
        is_last_in_slot: bool,
        next_shred_index: u32,
    ) -> (ShredWindow, Vec<Shred>, Vec<Entry>) {
        let window = ShredWindow::open(dir, 1024 * 1024, parent).unwrap();
        let keypair = Keypair::new();
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let entries = vec![
            Entry::new(&Hash::default(), 1, Vec::new()),
            Entry::new(&Hash::default(), 2, Vec::new()),
        ];
        let (data, _) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            is_last_in_slot,
            Hash::default(),
            next_shred_index,
            next_shred_index,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        (window, data, entries)
    }

    fn temp_dir() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "bm-shred-window-test-{}-{nanos}",
            std::process::id()
        ))
    }
}
