//! Identity-qualified Tower block assembly.
//!
//! Pinned Agave 4.1.2 defines a Tower block ID as the Merkle root of the last
//! data shred. Every FEC set is keyed by its own Merkle root and chains to the
//! preceding FEC root; set zero chains to the parent block ID. This index keeps
//! alternate roots separate and never combines shreds merely because their slot
//! and data index agree.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

use bm_replay::ports::{BlockId, BlockRef, ReplayBlock, ReplayEntry};
use solana_clock::Slot;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_hash::Hash;
use solana_ledger::shred::{
    CODING_SHREDS_PER_FEC_BLOCK, DATA_SHREDS_PER_FEC_BLOCK, ReedSolomonCache, Shred, ShredFlags,
    ShredType, Shredder, layout, recover,
};
use thiserror::Error;
use wincode::{Deserialize as _, containers::Vec as WincodeVec};

pub const MAX_ALTERNATE_BLOCKS_PER_SLOT: usize = 11;
const MAX_REJECTED_BLOCK_CACHE_PER_SLOT: usize = 1024;
const DECODED_ENTRY_CHARGE_MULTIPLIER: usize = 16;
const CODING_NUM_DATA_OFFSET: usize = 83;
const CODING_NUM_CODING_OFFSET: usize = 85;
const CODING_POSITION_OFFSET: usize = 87;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompleteBlock {
    pub block: BlockRef,
    pub parent: BlockRef,
    pub parent_slot: Slot,
    pub source_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IdentityRepairTarget {
    pub slot: Slot,
    pub index: u32,
    pub fec_set_root: Hash,
    pub block_id: BlockId,
}

#[derive(Debug, Error)]
pub enum IdentityError {
    #[error("invalid shred: {0}")]
    InvalidShred(&'static str),
    #[error("slot {slot} FEC {fec_set_index} root {root} has inconsistent {field}")]
    InconsistentFec {
        slot: Slot,
        fec_set_index: u32,
        root: Hash,
        field: &'static str,
    },
    #[error("unexpected shred version {actual}, expected {expected}")]
    ShredVersion { actual: u16, expected: u16 },
    #[error("selected block requires {requested} bytes, exceeding budget {limit}")]
    LeaseOversized { requested: usize, limit: usize },
    #[error("identity spill requires {requested} bytes with {live} live, disk budget {limit}")]
    SpillBudget {
        requested: u64,
        live: u64,
        limit: u64,
    },
    #[error("block {0:?} is not complete")]
    Incomplete(BlockRef),
    #[error("block {block:?} chains to parent slot {parent_slot}, expected {expected_slot}")]
    WrongParentSlot {
        block: BlockRef,
        parent_slot: Slot,
        expected_slot: Slot,
    },
    #[error("entry decode failed: {0}")]
    EntryDecode(String),
    #[error("FEC recovery failed: {0}")]
    Recovery(String),
    #[error("identity spill I/O failed: {0}")]
    Io(#[from] std::io::Error),
}

impl IdentityError {
    /// An insert that reaches either condition has no retained copy of the
    /// arriving shred and therefore no bounded exact-version retry authority.
    pub(crate) fn requires_fatal_insert_shutdown(&self) -> bool {
        matches!(self, Self::SpillBudget { .. } | Self::Io(_))
    }
}

pub struct IdentityIndex {
    root: Slot,
    expected_shred_version: u16,
    byte_limit: usize,
    retained_bytes: usize,
    spilled_bytes: u64,
    spill_limit: u64,
    spill_len: u64,
    free_extents: BTreeMap<u64, u64>,
    spill: File,
    slots: BTreeMap<Slot, SlotIdentity>,
}

#[derive(Default)]
struct SlotIdentity {
    fecs: BTreeMap<(u32, Hash), FecVersion>,
    primary_block: Option<BlockId>,
    alternate_blocks: BTreeSet<BlockId>,
    terminal_fecs: BTreeMap<BlockId, u32>,
    rejected_blocks: BTreeSet<BlockId>,
    rejected_order: VecDeque<BlockId>,
}

#[derive(Default)]
struct FecVersion {
    chained_root: Option<Hash>,
    parent_slot: Option<Slot>,
    num_data: Option<u32>,
    data: BTreeMap<u32, StoredPayload>,
    coding: BTreeMap<u32, StoredPayload>,
    completed_data: BTreeSet<u32>,
    last_index: Option<u32>,
}

#[derive(Clone)]
enum StoredPayload {
    Resident(Vec<u8>),
    Spilled { offset: u64, len: u32 },
}

struct VersionPath<'a> {
    parent_slot: Slot,
    parent_id: BlockId,
    fecs: Vec<&'a FecVersion>,
    source_bytes: Option<usize>,
}

impl IdentityIndex {
    pub fn open(
        root: Slot,
        expected_shred_version: u16,
        byte_limit: usize,
        spill_limit: u64,
        spill_path: impl AsRef<Path>,
    ) -> Result<Self, IdentityError> {
        let spill = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(spill_path)?;
        Ok(Self {
            root,
            expected_shred_version,
            byte_limit,
            retained_bytes: 0,
            spilled_bytes: 0,
            spill_limit,
            spill_len: 0,
            free_extents: BTreeMap::new(),
            spill,
            slots: BTreeMap::new(),
        })
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub fn spilled_bytes(&self) -> u64 {
        self.spilled_bytes
    }

    pub fn set_expected_shred_version(&mut self, shred_version: u16) -> Result<(), IdentityError> {
        if !self.slots.is_empty() {
            return Err(IdentityError::InvalidShred(
                "shred version configured after identity insertion",
            ));
        }
        self.expected_shred_version = shred_version;
        Ok(())
    }

    pub fn insert(&mut self, payload: &[u8], rs: &ReedSolomonCache) -> Result<(), IdentityError> {
        let shred = Shred::new_from_serialized_shred(payload.to_vec())
            .map_err(|_| IdentityError::InvalidShred("parse"))?;
        shred
            .sanitize()
            .map_err(|_| IdentityError::InvalidShred("sanitize"))?;
        let slot = shred.slot();
        if slot <= self.root {
            return Ok(());
        }
        validate_fixed_fec(&shred, payload, self.expected_shred_version)?;
        let fec_set_index = shred.fec_set_index();
        let root = shred
            .merkle_root()
            .map_err(|_| IdentityError::InvalidShred("missing Merkle root"))?;
        let chained_root = shred
            .chained_merkle_root()
            .map_err(|_| IdentityError::InvalidShred("missing chained Merkle root"))?;
        if self
            .slots
            .get(&slot)
            .is_some_and(|state| state.rejected_blocks.contains(&BlockId::new(root)))
        {
            // Precursors can be retransmitted after this terminal BlockId was
            // rejected and its first path was evicted. Re-walk the now-present
            // path before dropping the cached terminal shred.
            if let Some(previous_fec) = fec_set_index.checked_sub(DATA_SHREDS_PER_FEC_BLOCK as u32)
            {
                self.evict_rejected_path(slot, previous_fec, chained_root)?;
            }
            return Ok(());
        }

        let existing = self
            .slots
            .get(&slot)
            .and_then(|state| state.fecs.get(&(fec_set_index, root)))
            .and_then(|fec| match shred.shred_type() {
                ShredType::Data => fec.data.get(&shred.index()),
                ShredType::Code => fec.coding.get(&shred.index()),
            })
            .cloned();
        if let Some(existing) = existing {
            if self.load_payload(&existing)? != payload {
                return Err(IdentityError::InconsistentFec {
                    slot,
                    fec_set_index,
                    root,
                    field: "payload",
                });
            }
            self.recover_fec(slot, fec_set_index, root, rs)?;
            self.refresh_admissions(slot)?;
            return Ok(());
        }

        let index = shred.index();
        let (parent_slot, flags) = match shred.shred_type() {
            ShredType::Data => {
                let parent_slot = shred
                    .parent()
                    .map_err(|_| IdentityError::InvalidShred("parent"))?;
                let flags =
                    layout::get_flags(payload).map_err(|_| IdentityError::InvalidShred("flags"))?;
                (Some(parent_slot), Some(flags))
            }
            ShredType::Code => (None, None),
        };
        if let Some(fec) = self
            .slots
            .get(&slot)
            .and_then(|state| state.fecs.get(&(fec_set_index, root)))
        {
            check_consistent(
                fec.chained_root,
                chained_root,
                slot,
                fec_set_index,
                root,
                "chained Merkle root",
            )?;
            check_consistent(
                fec.num_data,
                DATA_SHREDS_PER_FEC_BLOCK as u32,
                slot,
                fec_set_index,
                root,
                "data count",
            )?;
            if let Some(parent_slot) = parent_slot {
                check_consistent(
                    fec.parent_slot,
                    parent_slot,
                    slot,
                    fec_set_index,
                    root,
                    "parent slot",
                )?;
            }
            if flags.is_some_and(|flags| flags.contains(ShredFlags::LAST_SHRED_IN_SLOT)) {
                check_consistent(
                    fec.last_index,
                    index,
                    slot,
                    fec_set_index,
                    root,
                    "last index",
                )?;
            }
        }

        if flags.is_some_and(|flags| flags.contains(ShredFlags::LAST_SHRED_IN_SLOT))
            && self.admission_is_full(slot, BlockId::new(root))
        {
            self.record_rejected(slot, BlockId::new(root));
            self.evict_rejected_path(slot, fec_set_index, root)?;
            return Ok(());
        }

        let stored = self.store_payload(payload)?;
        let fec = self
            .slots
            .entry(slot)
            .or_default()
            .fecs
            .entry((fec_set_index, root))
            .or_default();
        fec.chained_root.get_or_insert(chained_root);
        fec.num_data.get_or_insert(DATA_SHREDS_PER_FEC_BLOCK as u32);
        if let Some(parent_slot) = parent_slot {
            fec.parent_slot.get_or_insert(parent_slot);
        }
        if let Some(flags) = flags {
            if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                fec.completed_data.insert(index);
            }
            if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) {
                fec.last_index.get_or_insert(index);
            }
            fec.data.insert(index, stored);
        } else {
            fec.coding.insert(index, stored);
        }
        self.recover_fec(slot, fec_set_index, root, rs)?;
        self.refresh_admissions(slot)?;
        Ok(())
    }

    pub fn rescan_complete(&mut self) -> Vec<CompleteBlock> {
        let mut out = Vec::new();
        for (&slot, state) in &self.slots {
            let terminal: Vec<(u32, Hash)> = state
                .fecs
                .iter()
                .filter_map(|(&(index, root), fec)| fec.last_index.map(|_| (index, root)))
                .collect();
            for (last_fec, root) in terminal {
                let id = BlockId::new(root);
                if state.primary_block != Some(id) && !state.alternate_blocks.contains(&id) {
                    continue;
                }
                if let Some(path) = version_path(state, last_fec, root) {
                    let parent_slot = path.parent_slot;
                    let parent_id = path.parent_id;
                    let source_bytes = path.source_bytes.unwrap_or(usize::MAX);
                    out.push(CompleteBlock {
                        block: BlockRef { slot, id },
                        parent: BlockRef {
                            slot: parent_slot,
                            id: parent_id,
                        },
                        parent_slot,
                        source_bytes,
                    });
                }
            }
        }
        out.sort_unstable_by_key(|block| block.block);
        out
    }

    pub fn repair_targets(&self, max_targets: usize) -> Vec<IdentityRepairTarget> {
        let mut targets = Vec::with_capacity(max_targets);
        if max_targets == 0 {
            return targets;
        }
        for (&slot, state) in &self.slots {
            let block_ids = state
                .primary_block
                .into_iter()
                .chain(state.alternate_blocks.iter().copied());
            for block_id in block_ids {
                let Some(mut fec_set_index) = state.terminal_fecs.get(&block_id).copied() else {
                    continue;
                };
                let mut fec_root = block_id.hash();
                loop {
                    let Some(fec) = state.fecs.get(&(fec_set_index, fec_root)) else {
                        for index in fec_set_index..fec_set_index + DATA_SHREDS_PER_FEC_BLOCK as u32
                        {
                            targets.push(IdentityRepairTarget {
                                slot,
                                index,
                                fec_set_root: fec_root,
                                block_id,
                            });
                            if targets.len() == max_targets {
                                return targets;
                            }
                        }
                        break;
                    };
                    for index in fec_set_index..fec_set_index + DATA_SHREDS_PER_FEC_BLOCK as u32 {
                        if !fec.data.contains_key(&index) {
                            targets.push(IdentityRepairTarget {
                                slot,
                                index,
                                fec_set_root: fec_root,
                                block_id,
                            });
                            if targets.len() == max_targets {
                                return targets;
                            }
                        }
                    }
                    if fec_set_index == 0 {
                        break;
                    }
                    let Some(chained_root) = fec.chained_root else {
                        break;
                    };
                    fec_set_index -= DATA_SHREDS_PER_FEC_BLOCK as u32;
                    fec_root = chained_root;
                }
            }
        }
        targets
    }

    pub fn lease(
        &mut self,
        block: BlockRef,
        max_block_bytes: usize,
    ) -> Result<ReplayBlock, IdentityError> {
        let (parent, requested) = {
            let state = self
                .slots
                .get(&block.slot)
                .ok_or(IdentityError::Incomplete(block))?;
            let (&(last_fec, _), _) = state
                .fecs
                .range((0, block.id.hash())..=(u32::MAX, block.id.hash()))
                .find(|((_, root), fec)| *root == block.id.hash() && fec.last_index.is_some())
                .ok_or(IdentityError::Incomplete(block))?;
            let path = version_path(state, last_fec, block.id.hash())
                .ok_or(IdentityError::Incomplete(block))?;
            let data_bytes = path
                .fecs
                .iter()
                .flat_map(|fec| fec.data.values())
                .try_fold(0usize, |total, payload| {
                    total.checked_add(payload_len(payload))
                });
            let data_count = path
                .fecs
                .iter()
                .try_fold(0usize, |total, fec| total.checked_add(fec.data.len()));
            (
                BlockRef {
                    slot: path.parent_slot,
                    id: path.parent_id,
                },
                lease_envelope(path.source_bytes, data_bytes, data_count, max_block_bytes)?,
            )
        };
        let (data, completed) = {
            let state = self
                .slots
                .get(&block.slot)
                .ok_or(IdentityError::Incomplete(block))?;
            let (&(last_fec, _), _) = state
                .fecs
                .range((0, block.id.hash())..=(u32::MAX, block.id.hash()))
                .find(|((_, root), fec)| *root == block.id.hash() && fec.last_index.is_some())
                .ok_or(IdentityError::Incomplete(block))?;
            let path = version_path(state, last_fec, block.id.hash())
                .ok_or(IdentityError::Incomplete(block))?;
            let data = path
                .fecs
                .iter()
                .flat_map(|fec| fec.data.values().cloned())
                .collect::<Vec<_>>();
            let completed = path
                .fecs
                .iter()
                .flat_map(|fec| fec.completed_data.iter().copied())
                .collect::<BTreeSet<_>>();
            (data, completed)
        };
        let payloads = data
            .iter()
            .map(|payload| self.load_payload(payload))
            .collect::<Result<Vec<_>, _>>()?;
        let entries = decode_entries(payloads, completed)?;
        Ok(ReplayBlock::new(block, parent, entries.into(), requested))
    }

    pub fn prune(&mut self, root: BlockRef) -> Result<(), IdentityError> {
        self.root = root.slot;
        let remove: Vec<Slot> = self
            .slots
            .range(..=root.slot)
            .map(|(&slot, _)| slot)
            .collect();
        for slot in remove {
            if let Some(state) = self.slots.remove(&slot) {
                self.release_slot(state)?;
            }
        }
        Ok(())
    }

    fn store_payload(&mut self, payload: &[u8]) -> Result<StoredPayload, IdentityError> {
        if self.byte_limit == 0
            || self.retained_bytes.saturating_add(payload.len()) <= self.byte_limit
        {
            self.retained_bytes = self.retained_bytes.saturating_add(payload.len());
            return Ok(StoredPayload::Resident(payload.to_vec()));
        }
        let len: u32 = payload
            .len()
            .try_into()
            .map_err(|_| IdentityError::InvalidShred("payload too large"))?;
        let len_u64 = u64::from(len);
        let reusable = self.free_extents.iter().find_map(|(&offset, &extent_len)| {
            (extent_len >= len_u64).then_some((offset, extent_len))
        });
        let (offset, appended) = if let Some((offset, extent_len)) = reusable {
            self.free_extents.remove(&offset);
            if extent_len > len_u64 {
                self.free_extents
                    .insert(offset + len_u64, extent_len - len_u64);
            }
            (offset, false)
        } else {
            let next = self
                .spill_len
                .checked_add(len_u64)
                .ok_or(IdentityError::SpillBudget {
                    requested: len_u64,
                    live: self.spilled_bytes,
                    limit: self.spill_limit,
                })?;
            if next > self.spill_limit {
                return Err(IdentityError::SpillBudget {
                    requested: len_u64,
                    live: self.spilled_bytes,
                    limit: self.spill_limit,
                });
            }
            (self.spill_len, true)
        };
        let write_result = self
            .spill
            .seek(SeekFrom::Start(offset))
            .and_then(|_| self.spill.write_all(payload));
        if let Err(error) = write_result {
            if appended {
                let _ = self.spill.set_len(self.spill_len);
            } else {
                self.release_extent(offset, len_u64)?;
            }
            return Err(error.into());
        }
        if appended {
            self.spill_len += len_u64;
        }
        self.spilled_bytes = self.spilled_bytes.saturating_add(len_u64);
        Ok(StoredPayload::Spilled { offset, len })
    }

    fn load_payload(&mut self, payload: &StoredPayload) -> Result<Vec<u8>, IdentityError> {
        match payload {
            StoredPayload::Resident(bytes) => Ok(bytes.clone()),
            StoredPayload::Spilled { offset, len } => {
                self.spill.seek(SeekFrom::Start(*offset))?;
                let mut bytes = vec![0u8; *len as usize];
                self.spill.read_exact(&mut bytes)?;
                Ok(bytes)
            }
        }
    }

    fn recover_fec(
        &mut self,
        slot: Slot,
        fec_set_index: u32,
        root: Hash,
        rs: &ReedSolomonCache,
    ) -> Result<(), IdentityError> {
        let buffered = {
            let fec = self
                .slots
                .get(&slot)
                .unwrap()
                .fecs
                .get(&(fec_set_index, root))
                .unwrap();
            let Some(num_data) = fec.num_data else {
                return Ok(());
            };
            if fec.data.len() >= num_data as usize {
                return Ok(());
            }
            if fec.data.len().saturating_add(fec.coding.len()) < num_data as usize {
                return Ok(());
            }
            fec.data
                .values()
                .chain(fec.coding.values())
                .cloned()
                .collect::<Vec<_>>()
        };
        let buffered = buffered
            .iter()
            .map(|payload| {
                self.load_payload(payload).and_then(|bytes| {
                    Shred::new_from_serialized_shred(bytes)
                        .map_err(|_| IdentityError::InvalidShred("buffered recovery shred"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let recovered = recover(buffered, rs)
            .map_err(|error| IdentityError::Recovery(error.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| IdentityError::Recovery(error.to_string()))?;
        let existing = self
            .slots
            .get(&slot)
            .unwrap()
            .fecs
            .get(&(fec_set_index, root))
            .unwrap();
        let additions: Vec<(u32, Vec<u8>, ShredFlags)> = recovered
            .into_iter()
            .filter(|shred| {
                shred.shred_type() == ShredType::Data && shred.merkle_root().ok() == Some(root)
            })
            .map(|shred| {
                let index = shred.index();
                let payload = shred.payload().to_vec();
                validate_fixed_fec(&shred, &payload, self.expected_shred_version)?;
                let flags = layout::get_flags(&payload)
                    .map_err(|_| IdentityError::InvalidShred("recovered flags"))?;
                Ok((index, payload, flags))
            })
            .filter(
                |addition: &Result<(u32, Vec<u8>, ShredFlags), IdentityError>| match addition {
                    Ok((index, _, _)) => !existing.data.contains_key(index),
                    Err(_) => true,
                },
            )
            .collect::<Result<_, IdentityError>>()?;
        if let Some((index, _, _)) = additions
            .iter()
            .find(|(_, _, flags)| flags.contains(ShredFlags::LAST_SHRED_IN_SLOT))
        {
            check_consistent(
                existing.last_index,
                *index,
                slot,
                fec_set_index,
                root,
                "last index",
            )?;
        }
        let retained_before = self.retained_bytes;
        let spilled_before = self.spilled_bytes;
        let spill_len_before = self.spill_len;
        let free_extents_before = self.free_extents.clone();
        let mut stored = Vec::with_capacity(additions.len());
        for (index, payload, flags) in additions {
            match self.store_payload(&payload) {
                Ok(payload) => stored.push((index, payload, flags)),
                Err(error) => {
                    self.retained_bytes = retained_before;
                    self.spilled_bytes = spilled_before;
                    self.spill_len = spill_len_before;
                    self.free_extents = free_extents_before;
                    let _ = self.spill.set_len(spill_len_before);
                    return Err(error);
                }
            }
        }
        let fec = self
            .slots
            .get_mut(&slot)
            .unwrap()
            .fecs
            .get_mut(&(fec_set_index, root))
            .unwrap();
        for (index, payload, flags) in stored {
            fec.data.insert(index, payload);
            if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                fec.completed_data.insert(index);
            }
            if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) {
                set_consistent(
                    &mut fec.last_index,
                    index,
                    slot,
                    fec_set_index,
                    root,
                    "last index",
                )?;
            }
        }
        Ok(())
    }

    fn refresh_admissions(&mut self, slot: Slot) -> Result<(), IdentityError> {
        let terminal: Vec<(BlockId, u32)> = self
            .slots
            .get(&slot)
            .into_iter()
            .flat_map(|state| {
                state
                    .fecs
                    .iter()
                    .filter_map(|(&(fec_set_index, root), fec)| {
                        fec.last_index.map(|_| (BlockId::new(root), fec_set_index))
                    })
            })
            .collect();
        for (id, terminal_fec) in terminal {
            let state = self.slots.get_mut(&slot).unwrap();
            if state.primary_block == Some(id)
                || state.alternate_blocks.contains(&id)
                || state.rejected_blocks.contains(&id)
            {
                if !state.rejected_blocks.contains(&id) {
                    state.terminal_fecs.insert(id, terminal_fec);
                }
                continue;
            }
            if state.primary_block.is_none() {
                state.primary_block = Some(id);
                state.terminal_fecs.insert(id, terminal_fec);
            } else if state.alternate_blocks.len() < MAX_ALTERNATE_BLOCKS_PER_SLOT {
                state.alternate_blocks.insert(id);
                state.terminal_fecs.insert(id, terminal_fec);
            } else {
                let _ = state;
                self.record_rejected(slot, id);
                self.evict_rejected_path(slot, terminal_fec, id.hash())?;
            }
        }
        Ok(())
    }

    fn admission_is_full(&self, slot: Slot, id: BlockId) -> bool {
        let Some(state) = self.slots.get(&slot) else {
            return false;
        };
        state.primary_block.is_some()
            && state.primary_block != Some(id)
            && !state.alternate_blocks.contains(&id)
            && state.alternate_blocks.len() >= MAX_ALTERNATE_BLOCKS_PER_SLOT
    }

    fn record_rejected(&mut self, slot: Slot, id: BlockId) {
        let state = self.slots.entry(slot).or_default();
        if !state.rejected_blocks.insert(id) {
            return;
        }
        state.rejected_order.push_back(id);
        if state.rejected_order.len() > MAX_REJECTED_BLOCK_CACHE_PER_SLOT
            && let Some(expired) = state.rejected_order.pop_front()
        {
            state.rejected_blocks.remove(&expired);
        }
    }

    fn evict_rejected_path(
        &mut self,
        slot: Slot,
        terminal_fec: u32,
        terminal_root: Hash,
    ) -> Result<(), IdentityError> {
        let remove = {
            let Some(state) = self.slots.get(&slot) else {
                return Ok(());
            };
            let rejected = fec_path_keys(state, terminal_fec, terminal_root);
            let mut accepted = BTreeSet::new();
            for id in state
                .primary_block
                .into_iter()
                .chain(state.alternate_blocks.iter().copied())
            {
                if let Some((&(last_fec, root), _)) = state
                    .fecs
                    .range((0, id.hash())..=(u32::MAX, id.hash()))
                    .find(|((_, root), fec)| *root == id.hash() && fec.last_index.is_some())
                {
                    accepted.extend(fec_path_keys(state, last_fec, root));
                }
            }
            rejected
                .into_iter()
                .filter(|key| !accepted.contains(key))
                .collect::<Vec<_>>()
        };
        let removed = {
            let state = self.slots.get_mut(&slot).unwrap();
            remove
                .into_iter()
                .filter_map(|key| state.fecs.remove(&key))
                .collect::<Vec<_>>()
        };
        for fec in removed {
            self.release_fec(fec)?;
        }
        Ok(())
    }

    fn release_slot(&mut self, state: SlotIdentity) -> Result<(), IdentityError> {
        for fec in state.fecs.into_values() {
            self.release_fec(fec)?;
        }
        Ok(())
    }

    fn release_fec(&mut self, fec: FecVersion) -> Result<(), IdentityError> {
        for payload in fec.data.into_values().chain(fec.coding.into_values()) {
            match payload {
                StoredPayload::Resident(bytes) => {
                    self.retained_bytes = self.retained_bytes.saturating_sub(bytes.len());
                }
                StoredPayload::Spilled { offset, len } => {
                    let len = u64::from(len);
                    self.spilled_bytes = self.spilled_bytes.saturating_sub(len);
                    self.release_extent(offset, len)?;
                }
            }
        }
        Ok(())
    }

    fn release_extent(&mut self, mut offset: u64, mut len: u64) -> Result<(), IdentityError> {
        if let Some((&previous_offset, &previous_len)) =
            self.free_extents.range(..offset).next_back()
            && previous_offset + previous_len == offset
        {
            self.free_extents.remove(&previous_offset);
            offset = previous_offset;
            len += previous_len;
        }
        if let Some((&next_offset, &next_len)) = self.free_extents.range(offset..).next()
            && offset + len == next_offset
        {
            self.free_extents.remove(&next_offset);
            len += next_len;
        }
        self.free_extents.insert(offset, len);
        while let Some((&tail_offset, &tail_len)) = self.free_extents.last_key_value()
            && tail_offset + tail_len == self.spill_len
        {
            self.free_extents.remove(&tail_offset);
            self.spill_len = tail_offset;
        }
        self.spill.set_len(self.spill_len)?;
        Ok(())
    }
}

fn set_consistent<T: Copy + Eq>(
    target: &mut Option<T>,
    value: T,
    slot: Slot,
    fec_set_index: u32,
    root: Hash,
    field: &'static str,
) -> Result<(), IdentityError> {
    match target {
        Some(existing) if *existing != value => Err(IdentityError::InconsistentFec {
            slot,
            fec_set_index,
            root,
            field,
        }),
        Some(_) => Ok(()),
        None => {
            *target = Some(value);
            Ok(())
        }
    }
}

fn check_consistent<T: Copy + Eq>(
    target: Option<T>,
    value: T,
    slot: Slot,
    fec_set_index: u32,
    root: Hash,
    field: &'static str,
) -> Result<(), IdentityError> {
    if target.is_some_and(|existing| existing != value) {
        return Err(IdentityError::InconsistentFec {
            slot,
            fec_set_index,
            root,
            field,
        });
    }
    Ok(())
}

fn validate_fixed_fec(
    shred: &Shred,
    payload: &[u8],
    expected_shred_version: u16,
) -> Result<(), IdentityError> {
    if shred.version() != expected_shred_version {
        return Err(IdentityError::ShredVersion {
            actual: shred.version(),
            expected: expected_shred_version,
        });
    }
    let fec_set_index = shred.fec_set_index();
    if !fec_set_index.is_multiple_of(DATA_SHREDS_PER_FEC_BLOCK as u32) {
        return Err(IdentityError::InvalidShred("unaligned fixed FEC set"));
    }
    match shred.shred_type() {
        ShredType::Data => {
            if !(fec_set_index..fec_set_index + DATA_SHREDS_PER_FEC_BLOCK as u32)
                .contains(&shred.index())
            {
                return Err(IdentityError::InvalidShred(
                    "data index outside fixed FEC set",
                ));
            }
        }
        ShredType::Code => {
            let num_data = read_u16(payload, CODING_NUM_DATA_OFFSET)
                .ok_or(IdentityError::InvalidShred("coding data count"))?;
            let num_coding = read_u16(payload, CODING_NUM_CODING_OFFSET)
                .ok_or(IdentityError::InvalidShred("coding parity count"))?;
            let position = read_u16(payload, CODING_POSITION_OFFSET)
                .ok_or(IdentityError::InvalidShred("coding position"))?;
            if usize::from(num_data) != DATA_SHREDS_PER_FEC_BLOCK
                || usize::from(num_coding) != CODING_SHREDS_PER_FEC_BLOCK
                || usize::from(position) >= CODING_SHREDS_PER_FEC_BLOCK
            {
                return Err(IdentityError::InvalidShred("non-fixed FEC configuration"));
            }
        }
    }
    Ok(())
}

fn read_u16(payload: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        payload.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn version_path(state: &SlotIdentity, last_fec: u32, block_root: Hash) -> Option<VersionPath<'_>> {
    let mut index = last_fec;
    let mut root = block_root;
    let mut reverse = Vec::new();
    let mut parent_slot = None;
    let parent_id;
    loop {
        let fec = state.fecs.get(&(index, root))?;
        let num_data = fec.num_data?;
        if (index..index.checked_add(num_data)?)
            .any(|data_index| !fec.data.contains_key(&data_index))
        {
            return None;
        }
        if let Some(value) = fec.parent_slot {
            set_same(&mut parent_slot, value)?;
        }
        reverse.push(fec);
        let chained = fec.chained_root?;
        if index == 0 {
            parent_id = BlockId::new(chained);
            break;
        }
        index = index.checked_sub(DATA_SHREDS_PER_FEC_BLOCK as u32)?;
        root = chained;
    }
    reverse.reverse();
    let source_bytes = reverse
        .iter()
        .flat_map(|fec| fec.data.values().chain(fec.coding.values()))
        .map(payload_len)
        .try_fold(0usize, usize::checked_add);
    Some(VersionPath {
        parent_slot: parent_slot?,
        parent_id,
        fecs: reverse,
        source_bytes,
    })
}

fn lease_envelope(
    source_bytes: Option<usize>,
    data_bytes: Option<usize>,
    data_count: Option<usize>,
    limit: usize,
) -> Result<usize, IdentityError> {
    // Cover retained source, payload copies, Vec headers, and a conservative
    // decoded-container expansion envelope before cloning resident payloads or
    // reading spill extents. The multiplier is not an exact allocator bound.
    let requested = source_bytes.zip(data_bytes).zip(data_count).and_then(
        |((source_bytes, data_bytes), data_count)| {
            data_bytes
                .checked_mul(DECODED_ENTRY_CHARGE_MULTIPLIER)
                .and_then(|decoded| source_bytes.checked_add(data_bytes)?.checked_add(decoded))
                .and_then(|total| {
                    data_count
                        .checked_mul(std::mem::size_of::<Vec<u8>>())
                        .and_then(|headers| total.checked_add(headers))
                })
        },
    );
    match requested {
        Some(requested) if requested <= limit => Ok(requested),
        requested => Err(IdentityError::LeaseOversized {
            requested: requested.unwrap_or(usize::MAX),
            limit,
        }),
    }
}

fn fec_path_keys(
    state: &SlotIdentity,
    terminal_fec: u32,
    terminal_root: Hash,
) -> BTreeSet<(u32, Hash)> {
    let mut keys = BTreeSet::new();
    let mut index = terminal_fec;
    let mut root = terminal_root;
    loop {
        let key = (index, root);
        let Some(fec) = state.fecs.get(&key) else {
            break;
        };
        keys.insert(key);
        if index == 0 {
            break;
        }
        let Some(chained_root) = fec.chained_root else {
            break;
        };
        let Some(previous) = index.checked_sub(DATA_SHREDS_PER_FEC_BLOCK as u32) else {
            break;
        };
        index = previous;
        root = chained_root;
    }
    keys
}

fn set_same<T: Copy + Eq>(target: &mut Option<T>, value: T) -> Option<()> {
    match target {
        Some(existing) if *existing != value => None,
        Some(_) => Some(()),
        None => {
            *target = Some(value);
            Some(())
        }
    }
}

fn payload_len(payload: &StoredPayload) -> usize {
    match payload {
        StoredPayload::Resident(bytes) => bytes.len(),
        StoredPayload::Spilled { len, .. } => *len as usize,
    }
}

fn decode_entries(
    payloads: Vec<Vec<u8>>,
    completed: impl IntoIterator<Item = u32>,
) -> Result<Vec<ReplayEntry>, IdentityError> {
    let completed: BTreeSet<u32> = completed.into_iter().collect();
    let mut entries = Vec::new();
    let mut range = Vec::new();
    for payload in payloads {
        let index = layout::get_index(&payload).ok_or(IdentityError::InvalidShred("data index"))?;
        range.push(payload);
        if completed.contains(&index) {
            let bytes = Shredder::deshred(range.iter().map(Vec::as_slice))
                .map_err(|error| IdentityError::EntryDecode(error.to_string()))?;
            let decoded = <WincodeVec<Entry, MaxDataShredsLen>>::deserialize(&bytes)
                .map_err(|error| IdentityError::EntryDecode(error.to_string()))?;
            entries.extend(decoded.into_iter().map(replay_entry));
            range.clear();
        }
    }
    if range.is_empty() {
        Ok(entries)
    } else {
        Err(IdentityError::EntryDecode("unterminated data set".into()))
    }
}

pub(crate) fn replay_entry(entry: Entry) -> ReplayEntry {
    ReplayEntry {
        num_hashes: entry.num_hashes,
        hash: entry.hash,
        transactions: entry.transactions,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};

    use super::*;

    fn identity(limit: usize) -> IdentityIndex {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "bm-identity-{}-{}.spill",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        IdentityIndex::open(100, 0, limit, 1024 * 1024 * 1024, path).unwrap()
    }

    fn lease_budget() -> usize {
        1024 * 1024 * 1024
    }

    fn make_shreds(
        slot: Slot,
        parent: Slot,
        parent_id: Hash,
        entries: Vec<Entry>,
    ) -> (Vec<Shred>, Vec<Shred>, Vec<Entry>) {
        make_shreds_with_version(slot, parent, parent_id, entries, 0)
    }

    fn make_shreds_with_version(
        slot: Slot,
        parent: Slot,
        parent_id: Hash,
        entries: Vec<Entry>,
        shred_version: u16,
    ) -> (Vec<Shred>, Vec<Shred>, Vec<Entry>) {
        let shredder = Shredder::new(slot, parent, 0, shred_version).unwrap();
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &Keypair::new(),
            &entries,
            true,
            parent_id,
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        (data, coding, entries)
    }

    fn entries(seed: u64, count: usize) -> Vec<Entry> {
        (0..count)
            .scan(Hash::new_unique(), |hash, index| {
                let entry = Entry::new(hash, seed.saturating_add(index as u64), Vec::new());
                *hash = entry.hash;
                Some(entry)
            })
            .collect()
    }

    #[test]
    fn agave_shreds_keep_interleaved_alternate_versions_separate() {
        let parent = Hash::new_unique();
        let (a_data, _, a_entries) = make_shreds(101, 100, parent, entries(1, 128));
        let (b_data, _, b_entries) = make_shreds(101, 100, parent, entries(10_000, 128));
        let a_id = BlockId::new(a_data.last().unwrap().merkle_root().unwrap());
        let b_id = BlockId::new(b_data.last().unwrap().merkle_root().unwrap());
        assert_ne!(a_id, b_id);

        let mut index = identity(1);
        let rs = ReedSolomonCache::default();
        for offset in 0..a_data.len().max(b_data.len()) {
            if let Some(shred) = a_data.get(offset) {
                index.insert(shred.payload(), &rs).unwrap();
            }
            if let Some(shred) = b_data.get(offset) {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }

        let complete = index.rescan_complete();
        assert_eq!(complete.len(), 2);
        let a = BlockRef {
            slot: 101,
            id: a_id,
        };
        let b = BlockRef {
            slot: 101,
            id: b_id,
        };
        let budget = lease_budget();
        let a_entries = a_entries.into_iter().map(replay_entry).collect::<Vec<_>>();
        let b_entries = b_entries.into_iter().map(replay_entry).collect::<Vec<_>>();
        assert_eq!(index.lease(a, budget).unwrap().entries.as_ref(), a_entries);
        assert_eq!(index.lease(b, budget).unwrap().entries.as_ref(), b_entries);
        assert!(complete.iter().all(|version| {
            version.parent
                == BlockRef {
                    slot: 100,
                    id: BlockId::new(parent),
                }
        }));
    }

    #[test]
    fn agave_coding_shreds_recover_missing_data_for_exact_root() {
        let parent = Hash::new_unique();
        let (data, coding, expected) = make_shreds(102, 100, parent, entries(1, 256));
        assert!(data.len() > 1);
        let block = BlockRef {
            slot: 102,
            id: BlockId::new(data.last().unwrap().merkle_root().unwrap()),
        };
        let missing = data.len() / 2;
        let mut index = identity(1);
        let rs = ReedSolomonCache::default();
        for (offset, shred) in data.iter().enumerate() {
            if offset != missing {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }
        for shred in &coding {
            index.insert(shred.payload(), &rs).unwrap();
        }

        let expected = expected.into_iter().map(replay_entry).collect::<Vec<_>>();
        assert_eq!(index.rescan_complete()[0].block, block);
        assert_eq!(
            index.lease(block, lease_budget()).unwrap().entries.as_ref(),
            expected
        );
    }

    #[test]
    fn identity_budget_full_spills_without_dropping_completion() {
        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 2));
        let mut index = identity(1);
        for shred in &data {
            index
                .insert(shred.payload(), &ReedSolomonCache::default())
                .unwrap();
        }
        assert_eq!(index.retained_bytes(), 0);
        assert!(index.spilled_bytes() > 0);
        assert_eq!(index.rescan_complete().len(), 1);
    }

    #[test]
    fn lease_is_non_destructive_until_ack_prunes_source() {
        let (data, _, expected) = make_shreds(101, 100, Hash::new_unique(), entries(1, 8));
        let block = BlockRef {
            slot: 101,
            id: BlockId::new(data.last().unwrap().merkle_root().unwrap()),
        };
        let mut index = identity(0);
        for shred in &data {
            index
                .insert(shred.payload(), &ReedSolomonCache::default())
                .unwrap();
        }
        let retained = index.retained_bytes();
        let budget = lease_budget();
        let expected = expected.into_iter().map(replay_entry).collect::<Vec<_>>();
        assert_eq!(
            index.lease(block, budget).unwrap().entries.as_ref(),
            expected
        );
        assert_eq!(
            index.lease(block, budget).unwrap().entries.as_ref(),
            expected
        );
        assert_eq!(index.retained_bytes(), retained);

        index.prune(block).unwrap();
        assert!(matches!(
            index.lease(block, budget),
            Err(IdentityError::Incomplete(_))
        ));
        assert_eq!(index.retained_bytes(), 0);
    }

    #[test]
    fn alternate_block_limit_is_per_slot_and_excludes_primary() {
        let mut index = identity(0);
        let rs = ReedSolomonCache::default();
        for seed in 0..MAX_ALTERNATE_BLOCKS_PER_SLOT + 2 {
            let (data, _, _) =
                make_shreds(101, 100, Hash::new_unique(), entries(seed as u64 + 1, 2));
            for shred in data {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }
        assert_eq!(
            index.rescan_complete().len(),
            1 + MAX_ALTERNATE_BLOCKS_PER_SLOT
        );
        let state = index.slots.get(&101).unwrap();
        assert_eq!(state.alternate_blocks.len(), MAX_ALTERNATE_BLOCKS_PER_SLOT);
        assert_eq!(state.fecs.len(), 1 + MAX_ALTERNATE_BLOCKS_PER_SLOT);
    }

    #[test]
    fn excess_alternates_release_unique_resident_and_spilled_state() {
        let mut index = identity(1);
        let rs = ReedSolomonCache::default();
        for seed in 0..1 + MAX_ALTERNATE_BLOCKS_PER_SLOT {
            let (data, _, _) =
                make_shreds(101, 100, Hash::new_unique(), entries(seed as u64 + 1, 64));
            for shred in data {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }
        let admitted_resident = index.retained_bytes();
        let admitted_spilled = index.spilled_bytes();
        let admitted_file_len = index.spill.metadata().unwrap().len();
        let admitted_fecs = index.slots[&101].fecs.len();

        for seed in 100..200 {
            let (data, coding, _) = make_shreds(101, 100, Hash::new_unique(), entries(seed, 64));
            for shred in data.into_iter().chain(coding) {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }

        assert_eq!(index.retained_bytes(), admitted_resident);
        assert_eq!(index.spilled_bytes(), admitted_spilled);
        assert_eq!(index.spill.metadata().unwrap().len(), admitted_file_len);
        assert_eq!(index.slots[&101].fecs.len(), admitted_fecs);
        assert!(admitted_file_len <= index.spill_limit);
    }

    #[test]
    fn spill_budget_is_hard_and_prune_reclaims_file_extents() {
        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 8));
        let payload_len = data[0].payload().len() as u64;
        let mut index = identity(1);
        index.spill_limit = payload_len;
        index
            .insert(data[0].payload(), &ReedSolomonCache::default())
            .unwrap();
        assert_eq!(index.spill.metadata().unwrap().len(), payload_len);
        let (other, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(2, 8));
        assert!(matches!(
            index.insert(other[0].payload(), &ReedSolomonCache::default()),
            Err(IdentityError::SpillBudget { limit, .. }) if limit == payload_len
        ));
        assert_eq!(index.spill.metadata().unwrap().len(), payload_len);

        index
            .prune(BlockRef {
                slot: 101,
                id: BlockId::new(Hash::new_unique()),
            })
            .unwrap();
        assert_eq!(index.spilled_bytes(), 0);
        assert_eq!(index.spill.metadata().unwrap().len(), 0);
    }

    #[test]
    fn terminal_spill_pressure_has_no_bounded_repair_authority() {
        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 1024));
        assert!(data.len() > 1, "fixture must have a terminal precursor");
        let terminal = data.last().unwrap();
        let block_id = BlockId::new(terminal.merkle_root().unwrap());
        let mut index = identity(1);
        index.spill_limit = data[..data.len() - 1]
            .iter()
            .map(|shred| shred.payload().len() as u64)
            .sum();
        let rs = ReedSolomonCache::default();
        for shred in &data[..data.len() - 1] {
            index.insert(shred.payload(), &rs).unwrap();
        }

        let error = index.insert(terminal.payload(), &rs).unwrap_err();
        assert!(matches!(error, IdentityError::SpillBudget { .. }));
        assert!(error.requires_fatal_insert_shutdown());
        assert!(index.rescan_complete().is_empty());
        assert!(
            index
                .repair_targets(DATA_SHREDS_PER_FEC_BLOCK)
                .iter()
                .all(|target| target.block_id != block_id),
            "failed terminal shred must not manufacture repair authority"
        );
    }

    #[test]
    fn spill_reuses_holes_left_below_live_payloads() {
        let rs = ReedSolomonCache::default();
        let mut index = identity(1);
        for slot in [101, 102] {
            let (data, _, _) = make_shreds(slot, slot - 1, Hash::new_unique(), entries(slot, 2));
            for shred in data {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }
        let full_len = index.spill.metadata().unwrap().len();
        let full_live = index.spilled_bytes();
        index
            .prune(BlockRef {
                slot: 101,
                id: BlockId::new(Hash::new_unique()),
            })
            .unwrap();
        assert!(index.spilled_bytes() < full_live);
        assert_eq!(index.spill.metadata().unwrap().len(), full_len);

        let (data, _, _) = make_shreds(103, 102, Hash::new_unique(), entries(103, 2));
        for shred in data {
            index.insert(shred.payload(), &rs).unwrap();
        }
        assert_eq!(index.spilled_bytes(), full_live);
        assert_eq!(index.spill.metadata().unwrap().len(), full_len);
    }

    #[test]
    fn wrong_version_and_non_fixed_fec_are_rejected_before_admission() {
        let (wrong_version, _, _) =
            make_shreds_with_version(101, 100, Hash::new_unique(), entries(1, 2), 7);
        let mut index = identity(0);
        assert!(matches!(
            index.insert(wrong_version[0].payload(), &ReedSolomonCache::default()),
            Err(IdentityError::ShredVersion {
                actual: 7,
                expected: 0
            })
        ));
        assert!(index.slots.is_empty());

        let (_, coding, _) = make_shreds(101, 100, Hash::new_unique(), entries(2, 2));
        let mut payload = coding[0].payload().to_vec();
        payload[CODING_NUM_DATA_OFFSET..CODING_NUM_DATA_OFFSET + 2]
            .copy_from_slice(&31u16.to_le_bytes());
        let shred = Shred::new_from_serialized_shred(payload.clone()).unwrap();
        assert!(matches!(
            validate_fixed_fec(&shred, &payload, 0),
            Err(IdentityError::InvalidShred("non-fixed FEC configuration"))
        ));

        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(3, 2));
        let mut payload = data[0].payload().to_vec();
        payload[79..83].copy_from_slice(&1u32.to_le_bytes());
        assert!(matches!(
            index.insert(&payload, &ReedSolomonCache::default()),
            Err(IdentityError::InvalidShred("parse"))
        ));
        assert!(index.slots.is_empty());
    }

    #[test]
    fn lease_limit_is_checked_before_payload_load_and_decode() {
        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 8));
        let block = BlockRef {
            slot: 101,
            id: BlockId::new(data.last().unwrap().merkle_root().unwrap()),
        };
        let mut index = identity(1);
        for shred in data {
            index
                .insert(shred.payload(), &ReedSolomonCache::default())
                .unwrap();
        }
        let requested = index.lease(block, lease_budget()).unwrap().retained_bytes();
        assert!(matches!(
            index.lease(block, requested - 1),
            Err(IdentityError::LeaseOversized {
                requested: actual,
                limit,
            }) if actual == requested && limit == requested - 1
        ));
        assert_eq!(
            index.lease(block, requested).unwrap().retained_bytes(),
            requested
        );
    }

    #[test]
    fn oversized_spilled_lease_does_not_read_payload_or_decode() {
        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 8));
        let block = BlockRef {
            slot: 101,
            id: BlockId::new(data.last().unwrap().merkle_root().unwrap()),
        };
        let mut index = identity(1);
        for shred in data {
            index
                .insert(shred.payload(), &ReedSolomonCache::default())
                .unwrap();
        }
        assert!(index.spilled_bytes() > 0);
        index.spill.set_len(0).unwrap();

        assert!(matches!(
            index.lease(block, 1),
            Err(IdentityError::LeaseOversized { limit: 1, .. })
        ));
    }

    #[test]
    fn lease_envelope_overflow_is_oversized() {
        assert!(matches!(
            lease_envelope(Some(1), Some(usize::MAX), Some(1), usize::MAX),
            Err(IdentityError::LeaseOversized {
                requested: usize::MAX,
                limit: usize::MAX,
            })
        ));
        assert!(matches!(
            lease_envelope(Some(1), Some(1), None, usize::MAX),
            Err(IdentityError::LeaseOversized {
                requested: usize::MAX,
                limit: usize::MAX,
            })
        ));
    }

    #[test]
    fn incomplete_terminal_version_yields_block_and_fec_directed_repairs() {
        let (data, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 64));
        let block_id = BlockId::new(data.last().unwrap().merkle_root().unwrap());
        let fec_root = data.last().unwrap().merkle_root().unwrap();
        let mut index = identity(0);
        index
            .insert(data.last().unwrap().payload(), &ReedSolomonCache::default())
            .unwrap();
        let targets = index.repair_targets(128);
        assert!(targets.iter().any(|target| {
            target.slot == 101
                && target.block_id == block_id
                && target.fec_set_root == fec_root
                && target.index != data.last().unwrap().index()
        }));
        assert!(targets.iter().all(|target| target.block_id == block_id));
    }

    #[test]
    fn directed_repair_collection_stops_at_caller_cap() {
        let mut index = identity(0);
        let rs = ReedSolomonCache::default();
        for seed in 0..=MAX_ALTERNATE_BLOCKS_PER_SLOT {
            let (data, _, _) =
                make_shreds(101, 100, Hash::new_unique(), entries(seed as u64 + 1, 64));
            index.insert(data.last().unwrap().payload(), &rs).unwrap();
        }

        assert!(index.repair_targets(0).is_empty());
        let targets = index.repair_targets(3);
        assert_eq!(targets.len(), 3);
        assert!(targets.iter().all(|target| target.slot == 101));
    }

    #[test]
    fn rejected_multifec_terminal_retransmit_evicts_new_precursors() {
        let mut index = identity(0);
        let rs = ReedSolomonCache::default();
        for seed in 0..=MAX_ALTERNATE_BLOCKS_PER_SLOT {
            let (data, _, _) =
                make_shreds(101, 100, Hash::new_unique(), entries(seed as u64 + 1, 2));
            for shred in data {
                index.insert(shred.payload(), &rs).unwrap();
            }
        }
        let admitted_fecs = index.slots[&101].fecs.len();

        let (rejected, _, _) = make_shreds(101, 100, Hash::new_unique(), entries(10_000, 1024));
        let terminal = rejected.last().unwrap();
        let terminal_fec = terminal.fec_set_index();
        let terminal_root = terminal.merkle_root().unwrap();
        assert!(terminal_fec > 0, "fixture must span multiple FEC sets");
        for shred in &rejected {
            index.insert(shred.payload(), &rs).unwrap();
        }
        assert_eq!(index.slots[&101].fecs.len(), admitted_fecs);

        for shred in rejected
            .iter()
            .filter(|shred| shred.fec_set_index() < terminal_fec)
        {
            index.insert(shred.payload(), &rs).unwrap();
        }
        assert!(index.slots[&101].fecs.len() > admitted_fecs);

        index.insert(terminal.payload(), &rs).unwrap();
        assert_eq!(index.slots[&101].fecs.len(), admitted_fecs);
        assert!(
            index.slots[&101]
                .rejected_blocks
                .contains(&BlockId::new(terminal_root))
        );
    }

    #[test]
    fn failed_recovery_publication_remains_retryable_without_partial_data() {
        let (data, coding, _) = make_shreds(101, 100, Hash::new_unique(), entries(1, 256));
        let missing = data.len() / 2;
        let missing_index = data[missing].index();
        let mut index = identity(0);
        for (offset, shred) in data.iter().enumerate() {
            if offset != missing {
                index
                    .insert(shred.payload(), &ReedSolomonCache::default())
                    .unwrap();
            }
        }

        let read_only_path = std::env::temp_dir().join(format!(
            "bm-identity-read-only-{}-{}",
            std::process::id(),
            missing_index
        ));
        std::fs::write(&read_only_path, []).unwrap();
        index.byte_limit = index.retained_bytes + coding[0].payload().len();
        index.spill = File::open(&read_only_path).unwrap();
        assert!(matches!(
            index.insert(coding[0].payload(), &ReedSolomonCache::default()),
            Err(IdentityError::Io(_))
        ));
        let fec = index.slots.get(&101).unwrap().fecs.values().next().unwrap();
        assert!(!fec.data.contains_key(&missing_index));

        let retry_path = read_only_path.with_extension("retry");
        index.spill = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&retry_path)
            .unwrap();
        index.byte_limit = 0;
        index
            .insert(coding[0].payload(), &ReedSolomonCache::default())
            .unwrap();
        assert!(
            index
                .slots
                .get(&101)
                .unwrap()
                .fecs
                .values()
                .next()
                .unwrap()
                .data
                .contains_key(&missing_index)
        );
    }
}
