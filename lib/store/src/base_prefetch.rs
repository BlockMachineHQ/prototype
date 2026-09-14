//! Immutable snapshot payload preparation. Current-view publication belongs to
//! OverlayStore, after checking hot/delta shadows under its existing lock order.
use super::*;
use crate::index_io::{ALIGN, FileKey, MAX_READ, RangeRead, WIDTH, open_direct};
use std::io;

const MAX_RECORD: usize = 16 * 1024 * 1024;
const MAX_CALL_BYTES: usize = 128 * 1024 * 1024;

pub(super) struct AccountPrefetch {
    names: Vec<String>,
    directory: PathBuf,
    pub(super) enabled: bool,
    // The configured scratch allowance covers one preparation/demand operation,
    // not one allocation per concurrent replay worker.
    scratch_gate: std::sync::Mutex<()>,
}

impl AccountPrefetch {
    pub(super) fn metadata(&self) -> Result<Vec<BaseAppendVec>> {
        self.names
            .par_iter()
            .map(|name| {
                let slot = append_vec_slot(name)?;
                let len = usize::try_from(std::fs::metadata(self.directory.join(name))?.len())
                    .map_err(|_| invalid("appendvec size overflow"))?;
                if len == 0 {
                    return Err(invalid("empty appendvec").into());
                }
                Ok(BaseAppendVec {
                    mmap: None,
                    len,
                    modification_slot: slot,
                })
            })
            .collect()
    }
    pub(super) fn new(names: Vec<String>, directory: PathBuf) -> Self {
        Self {
            names,
            directory,
            enabled: false,
            scratch_gate: std::sync::Mutex::new(()),
        }
    }

    pub(super) fn enable(&mut self, budget: usize) -> Result<()> {
        let names = self
            .names
            .capacity()
            .saturating_mul(size_of::<String>())
            .saturating_add(self.names.iter().map(String::capacity).sum::<usize>());
        // Allocator slack plus one encoded and one decoded large account.
        // The shared ring's fixed buffers are charged to the index budget.
        let required = names
            .saturating_mul(4)
            .saturating_add(2 * MAX_RECORD + 1024 * 1024);
        if budget < required || budget > 512 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "BM_BASE_PREFETCH_BYTES requires {required}..536870912 bytes for this snapshot"
                ),
            )
            .into());
        }
        self.enabled = true;
        tracing::info!(
            budget_bytes = budget,
            metadata_allowance = names * 4,
            "explicit snapshot account prefetch enabled"
        );
        Ok(())
    }

    fn open(&self, key: FileKey) -> io::Result<File> {
        let FileKey::Account(index) = key else {
            return Err(io::Error::other("wrong account file kind"));
        };
        let name = self
            .names
            .get(index as usize)
            .ok_or_else(|| io::Error::other("account file index out of range"))?;
        open_direct(&self.directory.join(name))
    }
}

#[derive(Clone, Copy)]
struct AccountPlan {
    key: Pubkey,
    file: u32,
    offset: u64,
    leading: usize,
    file_size: usize,
    slot: u64,
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn decode(plan: &AccountPlan, bytes: &[u8]) -> io::Result<AccountView> {
    let record = appendvec::parse_at(bytes, plan.leading).map_err(invalid)?;
    if record.pubkey != plan.key.to_bytes() {
        return Err(invalid("base index points at a different account"));
    }
    Ok(AccountView {
        pubkey: plan.key,
        modification_slot: plan.slot,
        lamports: record.lamports,
        rent_epoch: record.rent_epoch,
        owner: Pubkey::new_from_array(record.owner),
        executable: record.executable,
        data: record.data.to_vec(),
    })
}

impl Base {
    /// Required immutable payload read. Metadata and body travel through the
    /// same ring; no optional lookahead limit or mmap fallback applies.
    pub(super) fn read_account(&self, key: Pubkey, entry: IndexEntry) -> Result<AccountView> {
        self.read_account_at(entry.av_index, entry.offset, Some(key))
    }

    pub(super) fn read_account_at(
        &self,
        file: u32,
        record_offset: u64,
        expected: Option<Pubkey>,
    ) -> Result<AccountView> {
        let config = self
            .account_prefetch
            .as_ref()
            .expect("configured account reader");
        let scratch_wait = crate::read_metrics::Timer::new(
            "bm_store_read_scratch_wait_ns_total",
            "demand",
            "payload",
        );
        let _scratch = config
            .scratch_gate
            .lock()
            .map_err(|_| io::Error::other("account I/O scratch mutex poisoned"))?;
        drop(scratch_wait);
        let reader = self.index_io.as_ref().expect("configured index reader");
        reader.check_health("demand", "payload")?;
        let av = self
            .append_vecs
            .get(file as usize)
            .ok_or_else(|| invalid("base av_index out of range"))?;
        let offset = record_offset / ALIGN as u64 * ALIGN as u64;
        let leading = (record_offset - offset) as usize;
        let header_end = leading + appendvec::STORE_META_OVERHEAD;
        let header_len = header_end.div_ceil(ALIGN) * ALIGN;
        let mut plan = AccountPlan {
            key: expected.unwrap_or_default(),
            file,
            offset,
            leading,
            file_size: av.len,
            slot: av.modification_slot,
        };
        let mut data = Vec::new();
        let mut needed = 0;
        let mut copied = 0;
        reader.read_ranges(
            "demand",
            &[RangeRead {
                file: FileKey::Account(plan.file),
                offset,
                len: header_len,
                minimum: header_end,
            }],
            |file| config.open(file),
            |_, bytes| {
                let actual =
                    Pubkey::new_from_array(bytes[leading + 16..leading + 48].try_into().unwrap());
                if expected.is_some_and(|key| key != actual) {
                    return Err(invalid("base index points at a different account"));
                }
                plan.key = actual;
                needed = leading
                    .checked_add(appendvec::record_size(bytes, leading).map_err(invalid)?)
                    .ok_or_else(|| invalid("account size overflow"))?;
                if offset
                    .checked_add(needed as u64)
                    .is_none_or(|end| end > plan.file_size as u64)
                {
                    return Err(invalid("account data exceeds snapshot file"));
                }
                if needed > MAX_RECORD {
                    return Err(invalid("account exceeds bounded direct-read scratch"));
                }
                data.resize(needed, 0);
                copied = bytes.len().min(needed);
                data[..copied].copy_from_slice(&bytes[..copied]);
                Ok(())
            },
        )?;
        // A short header read is legal only at EOF, where the validated record
        // is already complete. Otherwise copied is aligned for the next batch.
        while copied < needed {
            let mut requests = Vec::with_capacity(WIDTH);
            let start = copied;
            let aligned = needed.div_ceil(ALIGN) * ALIGN;
            for position in (start..aligned).step_by(MAX_READ).take(WIDTH) {
                requests.push(RangeRead {
                    file: FileKey::Account(plan.file),
                    offset: offset + position as u64,
                    len: (aligned - position).min(MAX_READ),
                    minimum: (needed - position).min(MAX_READ),
                });
            }
            reader.read_ranges(
                "demand",
                &requests,
                |file| config.open(file),
                |id, bytes| {
                    let position = start + id * MAX_READ;
                    let len = bytes.len().min(needed - position);
                    data[position..position + len].copy_from_slice(&bytes[..len]);
                    Ok(())
                },
            )?;
            copied = (start + requests.len() * MAX_READ).min(needed);
        }
        Ok(decode(&plan, &data)?)
    }

    pub(crate) fn prefetch_accounts<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a Pubkey>,
        mut consume: impl FnMut(AccountView),
    ) -> Result<()> {
        let Some(config) = self
            .account_prefetch
            .as_ref()
            .filter(|config| config.enabled)
        else {
            return Ok(());
        };
        let io = self
            .index_io
            .as_ref()
            .expect("account prefetch requires index reader");
        io.check_health("preparation", "payload")?;
        let mut remaining = MAX_CALL_BYTES;
        let mut keys = keys.into_iter();
        loop {
            let scratch_wait = crate::read_metrics::Timer::new(
                "bm_store_read_scratch_wait_ns_total",
                "preparation",
                "payload",
            );
            let scratch = config
                .scratch_gate
                .lock()
                .map_err(|_| io::Error::other("account I/O scratch mutex poisoned"))?;
            drop(scratch_wait);
            let mut chunk = Vec::with_capacity(WIDTH);
            for key in keys.by_ref().take(WIDTH) {
                if !chunk.contains(key) {
                    chunk.push(*key);
                }
            }
            if chunk.is_empty() {
                break;
            }
            if remaining < ALIGN {
                crate::read_metrics::count(
                    "bm_store_prepare_budget_stops_total",
                    "preparation",
                    "payload",
                    1,
                );
                break;
            }
            self.prefetch_indices_budget(chunk.iter(), &mut remaining, "preparation")?;
            let mut plans = Vec::with_capacity(WIDTH);
            let mut requests = Vec::with_capacity(WIDTH);
            for key in chunk {
                if remaining < ALIGN {
                    crate::read_metrics::count(
                        "bm_store_prepare_budget_stops_total",
                        "preparation",
                        "payload",
                        1,
                    );
                    break;
                }
                // An unprepared/oversized index window retains the demand path.
                let Some(entry) = io.cache.get(key.as_array()).flatten() else {
                    continue;
                };
                let av = self
                    .append_vecs
                    .get(entry.av_index as usize)
                    .ok_or_else(|| invalid("base av_index out of range"))?;
                let offset = entry.offset / ALIGN as u64 * ALIGN as u64;
                let leading = (entry.offset - offset) as usize;
                let minimum = leading + appendvec::STORE_META_OVERHEAD;
                let len = minimum.div_ceil(ALIGN) * ALIGN;
                if len > remaining {
                    crate::read_metrics::count(
                        "bm_store_prepare_budget_stops_total",
                        "preparation",
                        "payload",
                        1,
                    );
                    break;
                }
                remaining -= len;
                plans.push(AccountPlan {
                    key,
                    file: entry.av_index,
                    offset,
                    leading,
                    file_size: av.len,
                    slot: av.modification_slot,
                });
                requests.push(RangeRead {
                    file: FileKey::Account(entry.av_index),
                    offset,
                    len,
                    minimum,
                });
            }
            let mut ready = Vec::with_capacity(WIDTH);
            let mut large = Vec::with_capacity(WIDTH);
            io.read_ranges(
                "preparation",
                &requests,
                |key| config.open(key),
                |id, bytes| {
                    let plan = plans[id];
                    let size = appendvec::record_size(bytes, plan.leading).map_err(invalid)?;
                    let needed = plan
                        .leading
                        .checked_add(size)
                        .ok_or_else(|| invalid("account size overflow"))?;
                    if plan
                        .offset
                        .checked_add(needed as u64)
                        .is_none_or(|end| end > plan.file_size as u64)
                    {
                        return Err(invalid("account data exceeds snapshot file"));
                    }
                    if needed <= bytes.len() {
                        ready.push(decode(&plan, bytes)?);
                    } else {
                        let aligned = needed
                            .div_ceil(ALIGN)
                            .checked_mul(ALIGN)
                            .ok_or_else(|| invalid("account alignment overflow"))?;
                        if aligned <= MAX_RECORD {
                            large.push((plan, needed, aligned));
                        }
                    }
                    Ok(())
                },
            )?;
            // Publication is outside the reader mutex, preserving lock order.
            drop(scratch);
            for view in ready {
                consume(view);
            }
            for (plan, needed, aligned) in large {
                if aligned > remaining {
                    crate::read_metrics::count(
                        "bm_store_prepare_budget_stops_total",
                        "preparation",
                        "payload",
                        1,
                    );
                    continue;
                }
                remaining -= aligned;
                let scratch_wait = crate::read_metrics::Timer::new(
                    "bm_store_read_scratch_wait_ns_total",
                    "preparation",
                    "payload",
                );
                let scratch = config
                    .scratch_gate
                    .lock()
                    .map_err(|_| io::Error::other("account I/O scratch mutex poisoned"))?;
                drop(scratch_wait);
                let mut data = vec![0; aligned];
                let mut position = 0;
                while position < aligned {
                    let mut offsets = Vec::with_capacity(WIDTH);
                    let mut reads = Vec::with_capacity(WIDTH);
                    for start in (position..aligned).step_by(MAX_READ).take(WIDTH) {
                        let len = (aligned - start).min(MAX_READ);
                        offsets.push(start);
                        reads.push(RangeRead {
                            file: FileKey::Account(plan.file),
                            offset: plan.offset + start as u64,
                            len,
                            minimum: (needed - start).min(len),
                        });
                    }
                    io.read_ranges(
                        "preparation",
                        &reads,
                        |key| config.open(key),
                        |id, bytes| {
                            let start = offsets[id];
                            data[start..start + bytes.len()].copy_from_slice(bytes);
                            Ok(())
                        },
                    )?;
                    position = offsets.last().unwrap() + reads.last().unwrap().len;
                }
                let view = decode(&plan, &data)?;
                drop(data);
                drop(scratch);
                consume(view);
            }
        }
        Ok(())
    }
}
