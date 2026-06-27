use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};

use solana_clock::Slot;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_ledger::shred::{
    Error as ShredError, ReedSolomonCache, Shred, ShredFlags, Shredder, layout, recover,
};
use thiserror::Error;
use wincode::{Deserialize as _, containers::Vec as WincodeVec};

const SEGMENT_TARGET_BYTES: u64 = 256 * 1024 * 1024;
const RECORD_HEADER_LEN: u64 = 8 + 4 + 1 + 4;
const DATA_SHRED_PARENT_OFFSET_START: usize = 83;
const DATA_SHRED_PARENT_OFFSET_END: usize = 85;
/// `CodingShredHeader.num_data_shreds` (u16, LE) — sits right after the 83-byte
/// common header. Reading the batch's data count from a coding shred is how a
/// FEC set learns how many data shreds it needs even when the `data_complete`
/// data shred (which carries the same fact for received-only completion) was the
/// one lost in transit.
const CODING_NUM_DATA_OFFSET_START: usize = 83;
const CODING_NUM_DATA_OFFSET_END: usize = 85;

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

/// Whether recording an incoming shred actually changed window state — drives
/// whether `insert_payload` bothers to attempt FEC recovery + a completion check.
enum RecordStatus {
    New,
    Duplicate,
    Ignored,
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
    /// Cumulative data shreds reconstructed by FEC recovery (observability).
    recovered_shreds: u64,
    /// Cumulative slots dropped by the disk-cap guard (observability).
    cap_evicted_slots: u64,
    rs_cache: ReedSolomonCache,
    /// Last time the disk-cap guard warned it could not evict without dropping
    /// the replay frontier — rate-limits that warning off the per-append hot path.
    last_cap_warn: Option<Instant>,
}

#[derive(Debug, Default)]
struct SegmentMeta {
    bytes: u64,
    live_shreds: usize,
}

#[derive(Debug)]
struct SlotMeta {
    /// `None` until the first data shred (received or FEC-recovered) is recorded —
    /// coding shreds carry no parent pointer, so a slot seeded only by coding
    /// shreds has no parent until recovery reconstructs a data shred.
    parent_slot: Option<Slot>,
    last_index: Option<u32>,
    highest_seen: u32,
    received: BTreeSet<u32>,
    completed_data_indexes: BTreeSet<u32>,
    locations: BTreeMap<u32, ShredLocation>,
    /// Erasure (FEC) sets keyed by `fec_set_index`, used only to drive
    /// Reed-Solomon recovery of missing data shreds; resolved sets free their
    /// buffers but the (small) bookkeeping is retained to drop late duplicates.
    batches: BTreeMap<u32, FecBatch>,
    completion_sent: bool,
}

/// One erasure (FEC) set — the data + coding shreds sharing a `fec_set_index`.
/// Received payloads are buffered only until the set resolves (every data shred
/// received, or the missing ones reconstructed from the coding shreds), then the
/// buffer is freed. Recovered *data* shreds are written to disk via the normal
/// data path so the rest of the window (completion, `take_slot`) treats them
/// identically to received ones; coding shreds never touch disk.
#[derive(Debug, Default)]
struct FecBatch {
    /// Number of data shreds in the set — learned from a coding shred's header
    /// or from the `data_complete` data shred, whichever arrives first.
    num_data: Option<u32>,
    /// Count of distinct data shreds buffered for this set (received indexes are
    /// deduped by `SlotMeta::received` before they reach here, so a plain counter
    /// matches the old `BTreeSet` length).
    data_count: u32,
    coding_indexes: BTreeSet<u32>,
    /// Received payloads (data + coding) held for `recover`; cleared on resolve.
    buffered: Vec<Vec<u8>>,
    resolved: bool,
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
                recovered_shreds: 0,
                cap_evicted_slots: 0,
                rs_cache: ReedSolomonCache::default(),
                last_cap_warn: None,
            })),
        })
    }

    pub fn root(&self) -> Slot {
        self.inner.lock().unwrap().root
    }

    /// On-disk size of the warm shred window (sum of live segment bytes).
    pub fn disk_bytes(&self) -> u64 {
        self.inner.lock().unwrap().total_segment_bytes
    }

    /// Cumulative data shreds reconstructed by FEC recovery.
    pub fn recovered_total(&self) -> u64 {
        self.inner.lock().unwrap().recovered_shreds
    }

    /// Cumulative slots dropped by the disk-cap guard.
    pub fn cap_evicted_total(&self) -> u64 {
        self.inner.lock().unwrap().cap_evicted_slots
    }

    /// Bytes the window is currently over its disk cap (0 if under cap or
    /// uncapped). Nonzero means the frontier-safe guard is tolerating overage
    /// because the lowest retained slot is still owed to replay.
    pub fn cap_overage_bytes(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        if inner.disk_cap_bytes > 0 {
            inner
                .total_segment_bytes
                .saturating_sub(inner.disk_cap_bytes)
        } else {
            0
        }
    }

    /// Incomplete slots above the replay root — the repair backlog.
    pub fn incomplete_slots(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner
            .slots
            .iter()
            .filter(|(slot, meta)| **slot > inner.root && !meta.is_complete())
            .count() as u64
    }

    /// Complete slots above the replay root — the replay-ready backlog. During
    /// the bootstrap spool (root pinned at the snapshot slot, replay not yet
    /// running) this is how much of the `[S, tip]` gap repair has already made
    /// replayable; it should climb toward the live span as backfill closes the
    /// gap, which is the bootstrap go/no-go signal.
    pub fn complete_slots_above_root(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner
            .slots
            .iter()
            .filter(|(slot, meta)| **slot > inner.root && meta.is_complete())
            .count() as u64
    }

    /// Highest tracked slot minus root — how far the on-disk window stretches.
    pub fn span_slots(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner
            .slots
            .keys()
            .next_back()
            .copied()
            .unwrap_or(inner.root)
            .saturating_sub(inner.root)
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
            let parent_slot = meta
                .parent_slot
                .expect("complete slot has data shred 0, which carries the parent");
            (
                parent_slot,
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

    /// Decode a COMPLETE slot's entries WITHOUT consuming it — the slot's shreds
    /// stay on disk and in the window for the real `take_slot` at replay. Used to
    /// harvest vote transactions from blocks buffered AHEAD of the replay frontier
    /// (fork-choice confirmation), at the cost of a second deshred of those slots.
    /// Returns `None` when the slot is absent or not yet complete — there are no
    /// votes to harvest from it yet.
    pub fn peek_entries(&self, slot: Slot) -> Result<Option<Vec<Entry>>> {
        let (completed_data_indexes, locations, segments_dir) = {
            let mut inner = self.inner.lock().unwrap();
            inner.writer.flush()?;
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            if !meta.is_complete() {
                return Ok(None);
            }
            let locations: Vec<_> = meta
                .locations
                .iter()
                .map(|(&index, &loc)| (index, loc))
                .collect();
            (
                meta.completed_data_indexes.clone(),
                locations,
                inner.segments_dir.clone(),
            )
        };
        let payloads = read_payloads(&segments_dir, &locations)?;
        let entries = decode_slot_entries(slot, payloads, &completed_data_indexes)?;
        Ok(Some(entries))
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

    /// `confirmed_chain` is the fork-choice confirmed chain from root upward
    /// (`[root, c1, c2, …]`, consecutive entries parent/child). It is the ONLY
    /// thing that justifies treating a slot as skipped: the interior of every
    /// confirmed edge is provably absent on the canonical fork, so those slots are
    /// excluded from repair, and forward probing starts above the confirmed tip
    /// instead of root+1 — this is what stops repair endlessly chasing
    /// cluster-skipped slots. `heaviest_chain` is the heaviest fork-choice chain
    /// from root; targets whose parent lies on it (plus the forward probe) are
    /// emitted FIRST, so the caller's bounded per-tick request budget is spent on
    /// the likely-canonical fork before any dead-fork remnant — agave's
    /// `get_best_orphans`/`get_best_shreds` weighted traversal
    /// (`repair_weighted_traversal.rs`) reduced to chain membership. Pass empty
    /// slices (bootstrap, no fork choice) to get the legacy root-anchored blind
    /// probe with no reordering.
    pub fn repair_targets(
        &self,
        max_slots: usize,
        max_missing_per_slot: usize,
        frontier_probe: usize,
        heaviest_chain: &[Slot],
        confirmed_chain: &[Slot],
    ) -> Vec<RepairTarget> {
        let inner = self.inner.lock().unwrap();

        // Provably-skipped interior of the confirmed chain + the confirmed tip
        // (the floor for forward probing). Below the tip the canonical chain is
        // settled, so nothing there needs probing and the gaps must not be chased.
        let confirmed_tip = confirmed_chain
            .last()
            .copied()
            .unwrap_or(inner.root)
            .max(inner.root);
        let mut skipped: BTreeSet<Slot> = BTreeSet::new();
        for pair in confirmed_chain.windows(2) {
            for gap in (pair[0].saturating_add(1))..pair[1] {
                skipped.insert(gap);
            }
        }
        let heaviest: HashSet<Slot> = heaviest_chain.iter().copied().collect();

        let mut wanted: BTreeSet<Slot> = inner
            .slots
            .iter()
            .filter_map(|(&slot, meta)| {
                (!meta.is_complete() && slot > inner.root && !skipped.contains(&slot))
                    .then_some(slot)
            })
            .collect();

        for meta in inner.slots.values() {
            if let Some(parent_slot) = meta.parent_slot
                && parent_slot > inner.root
                && !skipped.contains(&parent_slot)
            {
                match inner.slots.get(&parent_slot) {
                    Some(parent) if parent.is_complete() => {}
                    _ => {
                        wanted.insert(parent_slot);
                    }
                }
            }
        }

        // Frontier probe: proactively target the next `frontier_probe` *unknown*
        // slots just above the confirmed tip. Without this an empty window never
        // bootstraps — `repair_targets` would only ever expand slots we already
        // hold a shred for, but on a fresh snapshot nothing seeds the window (live
        // turbine is out of the prefilter range), so replay can never advance past
        // the snapshot slot. These slots hit the `else` arm below → a
        // HighestWindowIndex(slot, 0) probe; responders reveal which slots exist
        // (mainnet skips some), and the real next slot's parent pointer lets the
        // replay feed step over any skipped numbers. Anchoring at the confirmed
        // tip (not root) means once the canonical chain confirms past a skipped
        // run, the probe marches forward instead of re-probing the dead gap every
        // tick. The window slides forward automatically as replay advances root.
        let mut probe: BTreeSet<Slot> = BTreeSet::new();
        let mut slot = confirmed_tip.saturating_add(1);
        let mut probed = 0usize;
        let mut scanned = 0usize;
        let max_scan = frontier_probe.saturating_mul(4);
        while probed < frontier_probe && scanned < max_scan {
            if !inner.slots.contains_key(&slot) {
                probe.insert(slot);
                wanted.insert(slot);
                probed += 1;
            }
            slot = slot.saturating_add(1);
            scanned += 1;
        }

        // Order heaviest-fork-first: a wanted slot is high priority if it extends
        // the heaviest chain (its parent is on that chain) or it is a forward
        // probe; everything else (dead-fork remnants, unknown parents) trails. The
        // caller drains targets in order against a fixed per-tick request budget,
        // so this is what starves dead forks of repair bandwidth.
        let is_priority = |slot: Slot| -> bool {
            if probe.contains(&slot) {
                return true;
            }
            match inner.slots.get(&slot).and_then(|meta| meta.parent_slot) {
                Some(parent) => heaviest.contains(&parent),
                None => false,
            }
        };
        let (mut priority, mut rest): (Vec<Slot>, Vec<Slot>) =
            wanted.into_iter().partition(|&slot| is_priority(slot));
        priority.sort_unstable();
        rest.sort_unstable();

        priority
            .into_iter()
            .chain(rest)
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
        let slot = layout::get_slot(payload).ok_or(WindowError::InvalidShred("missing slot"))?;
        if slot <= self.root {
            return Ok(InsertResult::Ignored);
        }
        let index = layout::get_index(payload).ok_or(WindowError::InvalidShred("missing index"))?;
        let fec_set_index = layout::get_fec_set_index(payload)
            .ok_or(WindowError::InvalidShred("missing fec set index"))?;

        // `get_flags` yields the data shred's flags, or `InvalidShredType` for a
        // coding shred (which has no flags byte). That's our data-vs-coding split.
        let status = match layout::get_flags(payload) {
            Ok(flags) => self.record_data(slot, index, fec_set_index, flags, payload)?,
            Err(ShredError::InvalidShredType) => {
                self.record_coding(slot, index, fec_set_index, payload)?
            }
            Err(error) => return Err(WindowError::Shred(error.to_string())),
        };
        match status {
            RecordStatus::Duplicate => return Ok(InsertResult::Duplicate),
            RecordStatus::Ignored => return Ok(InsertResult::Ignored),
            RecordStatus::New => {}
        }

        // A newly recorded shred may complete its erasure set — reconstruct the
        // missing data shreds and land them on disk like received ones.
        self.try_recover(slot, fec_set_index)?;

        let meta = self.slots.get_mut(&slot).expect("slot recorded above");
        let result = if meta.is_complete() && !meta.completion_sent {
            meta.completion_sent = true;
            let parent_slot = meta
                .parent_slot
                .expect("complete slot has data shred 0, which carries the parent");
            InsertResult::Completed(SlotComplete { slot, parent_slot })
        } else {
            InsertResult::Inserted
        };

        self.enforce_disk_cap()?;
        Ok(result)
    }

    fn ensure_slot(&mut self, slot: Slot) -> &mut SlotMeta {
        self.slots.entry(slot).or_insert_with(|| SlotMeta {
            parent_slot: None,
            last_index: None,
            highest_seen: 0,
            received: BTreeSet::new(),
            completed_data_indexes: BTreeSet::new(),
            locations: BTreeMap::new(),
            batches: BTreeMap::new(),
            completion_sent: false,
        })
    }

    /// Record a data shred (received via turbine/repair, or FEC-recovered):
    /// append it to disk and update the slot's index/parent/completion state.
    /// Recovered shreds reach here too, so this is the single place a data shred
    /// becomes part of the window.
    fn record_data(
        &mut self,
        slot: Slot,
        index: u32,
        fec_set_index: u32,
        flags: ShredFlags,
        payload: &[u8],
    ) -> Result<RecordStatus> {
        let parent_slot = parse_parent_slot(payload, slot)?;
        if let Some(meta) = self.slots.get(&slot) {
            if meta.received.contains(&index) {
                return Ok(RecordStatus::Duplicate);
            }
            if let Some(existing) = meta.parent_slot
                && existing != parent_slot
            {
                return Err(WindowError::ConflictingParentSlots {
                    slot,
                    first: existing,
                    second: parent_slot,
                });
            }
            if let Some(first) = meta.last_index
                && flags.contains(ShredFlags::LAST_SHRED_IN_SLOT)
                && first != index
            {
                return Err(WindowError::ConflictingLastIndex {
                    slot,
                    first,
                    second: index,
                });
            }
        }

        let location = self.append_payload(slot, index, flags, payload)?;
        let meta = self.ensure_slot(slot);
        if meta.parent_slot.is_none() {
            meta.parent_slot = Some(parent_slot);
        }
        meta.highest_seen = meta.highest_seen.max(index);
        meta.received.insert(index);
        meta.locations.insert(index, location);
        if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
            meta.completed_data_indexes.insert(index);
        }
        if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) {
            meta.last_index = Some(index);
        }

        // Buffer for recovery only while the set is unresolved. A resolved set
        // (e.g. one whose missing shreds we just rebuilt) skips this — it neither
        // needs nor re-grows a buffer.
        let batch = meta.batches.entry(fec_set_index).or_default();
        if !batch.resolved {
            batch.data_count = batch.data_count.saturating_add(1);
            batch.buffered.push(payload.to_vec());
            if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                batch.num_data = Some(index.saturating_sub(fec_set_index).saturating_add(1));
            }
        }
        Ok(RecordStatus::New)
    }

    /// Record a coding shred — buffered in memory for FEC recovery only, never
    /// written to disk. Learns the set's data count from the coding header.
    fn record_coding(
        &mut self,
        slot: Slot,
        index: u32,
        fec_set_index: u32,
        payload: &[u8],
    ) -> Result<RecordStatus> {
        let num_data = coding_num_data(payload);
        let meta = self.ensure_slot(slot);
        let batch = meta.batches.entry(fec_set_index).or_default();
        if batch.resolved {
            return Ok(RecordStatus::Ignored);
        }
        if !batch.coding_indexes.insert(index) {
            return Ok(RecordStatus::Duplicate);
        }
        if batch.num_data.is_none() {
            batch.num_data = num_data;
        }
        batch.buffered.push(payload.to_vec());
        Ok(RecordStatus::New)
    }

    /// Reed-Solomon recover an erasure set's missing data shreds once enough of
    /// its shreds (data + coding) have arrived, then land each reconstructed data
    /// shred on disk via [`Self::record_data`]. A no-op until the set is both
    /// recoverable and actually missing data.
    fn try_recover(&mut self, slot: Slot, fec_set_index: u32) -> Result<()> {
        let recovered: Vec<Vec<u8>> = {
            let Some(meta) = self.slots.get_mut(&slot) else {
                return Ok(());
            };
            let Some(batch) = meta.batches.get_mut(&fec_set_index) else {
                return Ok(());
            };
            if batch.resolved {
                return Ok(());
            }
            let Some(num_data) = batch.num_data else {
                return Ok(());
            };
            let have_data = batch.data_count;
            if have_data >= num_data {
                // Every data shred already in hand — nothing to recover; free RAM.
                batch.resolved = true;
                batch.buffered = Vec::new();
                return Ok(());
            }
            if have_data + (batch.coding_indexes.len() as u32) < num_data {
                return Ok(()); // not yet recoverable
            }

            let shreds: Vec<Shred> = batch
                .buffered
                .iter()
                .filter_map(|p| Shred::new_from_serialized_shred(p.clone()).ok())
                .collect();
            batch.resolved = true;
            batch.buffered = Vec::new();
            match recover(shreds, &self.rs_cache) {
                Ok(iter) => iter
                    .flatten()
                    .filter(Shred::is_data)
                    .map(|shred| shred.payload().to_vec())
                    .collect(),
                Err(error) => {
                    tracing::debug!(slot, fec_set_index, %error, "FEC recover failed");
                    Vec::new()
                }
            }
        };

        let mut count = 0u64;
        for payload in &recovered {
            let Some(index) = layout::get_index(payload) else {
                continue;
            };
            let Some(fec) = layout::get_fec_set_index(payload) else {
                continue;
            };
            let Ok(flags) = layout::get_flags(payload) else {
                continue; // recovered shred should be data; skip anything else
            };
            if let RecordStatus::New = self.record_data(slot, index, fec, flags, payload)? {
                count += 1;
            }
        }
        if count > 0 {
            self.recovered_shreds = self.recovered_shreds.saturating_add(count);
            tracing::debug!(
                slot,
                fec_set_index,
                recovered = count,
                "FEC recovered data shreds"
            );
        }
        Ok(())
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
            // Frontier-safety: only slots at or below `root` have been replayed
            // (or were never replayable) and are safe to drop to reclaim old
            // segments. A slot ABOVE `root` is still owed to the replay feed —
            // evicting it would silently drop the replay frontier (a hole the
            // feed builds later state on), which is exactly the corruption the
            // original unconditional evict-lowest caused. Per fidelity
            // discipline we refuse, tolerate the overage, and warn that the cap
            // is undersized for the live `[root, tip]` window. (The only way to
            // free disk is to drop the oldest — i.e. lowest — slots, since their
            // shreds live in the reclaimable non-active segments; reclaiming
            // here without dropping the frontier would require segment
            // compaction, which is not silent-safe and out of scope.)
            if slot > self.root {
                self.warn_cap_exceeded(slot);
                break;
            }
            let Some(meta) = self.slots.remove(&slot) else {
                break;
            };
            self.cap_evicted_slots = self.cap_evicted_slots.saturating_add(1);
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

    /// Rate-limited (10 s) warning that the disk cap is exceeded but the lowest
    /// retained slot is above the replay root, so evicting it would corrupt
    /// replay. Off the per-append hot path via `last_cap_warn`.
    fn warn_cap_exceeded(&mut self, frontier_slot: Slot) {
        const WARN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
        let now = Instant::now();
        let due = self
            .last_cap_warn
            .is_none_or(|last| now.duration_since(last) >= WARN_INTERVAL);
        if !due {
            return;
        }
        self.last_cap_warn = Some(now);
        tracing::warn!(
            used_bytes = self.total_segment_bytes,
            cap_bytes = self.disk_cap_bytes,
            root = self.root,
            frontier_slot,
            "shred window over disk cap but the lowest retained slot is above the replay \
             root — refusing to evict the replay frontier; raise --shred-disk-cap (disk \
             will exceed the cap until replay advances the root)",
        );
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

fn coding_num_data(payload: &[u8]) -> Option<u32> {
    let bytes = payload.get(CODING_NUM_DATA_OFFSET_START..CODING_NUM_DATA_OFFSET_END)?;
    Some(u32::from(u16::from_le_bytes(bytes.try_into().ok()?)))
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
    use std::sync::atomic::{AtomicU64, Ordering};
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
    fn fec_recovery_reconstructs_missing_data_shred() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, 1024 * 1024, 12).unwrap();
        let keypair = Keypair::new();
        let shredder = Shredder::new(13, 12, 0, 0).unwrap();
        let entries = vec![
            Entry::new(&Hash::default(), 1, Vec::new()),
            Entry::new(&Hash::default(), 2, Vec::new()),
        ];
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            true,
            Hash::default(),
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        assert!(
            !coding.is_empty(),
            "test needs coding shreds to recover from"
        );

        // Feed every data shred but one — the slot must stay incomplete, since
        // raw data alone is non-contiguous.
        let dropped = data.len() / 2;
        let mut completed = None;
        for (i, shred) in data.iter().enumerate() {
            if i == dropped {
                continue;
            }
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completed = Some(c);
            }
        }
        assert!(
            completed.is_none(),
            "slot must not complete while a data shred is missing"
        );

        // The coding shreds let Reed-Solomon rebuild the dropped data shred,
        // which completes the slot and is itself decodable off disk.
        for shred in &coding {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completed = Some(c);
            }
        }
        assert_eq!(
            completed,
            Some(SlotComplete {
                slot: 13,
                parent_slot: 12
            }),
            "FEC recovery should complete the slot"
        );

        let (_, decoded) = window.take_slot(13).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn frontier_probe_seeds_empty_window() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, 1024 * 1024, 100).unwrap();

        // Without a probe an empty window has nothing to repair → no bootstrap.
        assert!(window.repair_targets(128, 16, 0, &[], &[]).is_empty());

        // With a probe, the next N unknown slots above root become targets, each
        // a HighestWindowIndex(slot, 0) request to discover whether it exists.
        let targets = window.repair_targets(128, 16, 4, &[], &[]);
        let slots: Vec<_> = targets.iter().map(|target| target.slot).collect();
        assert_eq!(slots, vec![101, 102, 103, 104]);
        assert!(
            targets
                .iter()
                .all(|target| target.highest_request_index == Some(0) && target.missing.is_empty())
        );

        // max_slots still caps the total fan-out.
        let capped: Vec<_> = window
            .repair_targets(2, 16, 4, &[], &[])
            .iter()
            .map(|target| target.slot)
            .collect();
        assert_eq!(capped, vec![101, 102]);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repair_targets_skip_confirmed_gaps_and_probe_above_tip() {
        let dir = temp_dir();
        // Root 100; the confirmed chain has stepped 100 → 105 (101-104 skipped).
        let window = ShredWindow::open(&dir, 1024 * 1024, 100).unwrap();
        let confirmed = [100u64, 105];

        // Probe targets the next unknown slots ABOVE the confirmed tip (105),
        // never re-probing the skipped 101-104.
        let targets = window.repair_targets(128, 16, 4, &confirmed, &confirmed);
        let slots: Vec<_> = targets.iter().map(|target| target.slot).collect();
        assert_eq!(slots, vec![106, 107, 108, 109]);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn disk_cap_never_evicts_above_root() {
        let dir = temp_dir();
        // A 1-byte cap puts the window "over cap" the instant any shred lands,
        // so enforce_disk_cap runs on every append. Root is 100; slot 101 is the
        // replay frontier the feed will consume next.
        let window = ShredWindow::open(&dir, 1, 100).unwrap();
        let keypair = Keypair::new();
        let shredder = Shredder::new(101, 100, 0, 0).unwrap();
        let entries = vec![
            Entry::new(&Hash::default(), 1, Vec::new()),
            Entry::new(&Hash::default(), 2, Vec::new()),
        ];
        let (data, _) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            true,
            Hash::default(),
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );

        let mut completed = false;
        for shred in &data {
            if let InsertResult::Completed(_) = window.insert_payload(shred.payload()).unwrap() {
                completed = true;
            }
        }

        // Despite being permanently over the disk cap, slot 101 (above root) was
        // never evicted: it still completes and decodes off disk. The original
        // unconditional evict-lowest would have dropped it (the frontier) mid-fill.
        assert!(
            completed,
            "a slot above root must complete, not be evicted under cap pressure"
        );
        let (parent, decoded) = window.take_slot(101).unwrap().unwrap();
        assert_eq!(parent, 100);
        assert_eq!(decoded, entries);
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
        // A process-wide counter, not just a timestamp: parallel test threads can
        // read the same coarse clock tick and otherwise collide on one directory,
        // where one test's `ShredWindow::open` deletes another's still-in-use dir.
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bm-shred-window-test-{}-{nanos}-{seq}",
            std::process::id()
        ))
    }
}
