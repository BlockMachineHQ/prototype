//! Optional discovery of already charged payloads, never a second native cache.
//! Native identities bind complete program/programdata bytes (including loader
//! state/authority), addresses, owners, executable flags, modification slots and
//! native size/deployment/effective slots. They exclude balances, rent_epoch and
//! execution slot. Environment pointer equality is checked separately; native
//! AccountLoader resolution and receipt validation remain authoritative.

use super::{ProgramCacheEntry, ProgramRuntimeEnvironment, RetainedCompiledProgram, SvmArc};
use crate::overlay::{RetainedBudget, RetainedCharge, RetainedOwner};
use solana_svm::program_loader::{
    ProgramAccountIdentity, ProgramLoadCache, VerifiedProgramReceipt,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

const MAX_RECORDS: usize = 512;
// Per-node allowance includes BTree slack, receipts, both weak control blocks,
// composite reservation allocations and private native index capacity. Active
// nodes/charges are never refunded before the processor dies, even on eviction.
const RECORD_BYTES: u64 = 1024;

struct DiscoveryCharge {
    _global: RetainedCharge,
    _local: RetainedCharge,
}

#[derive(Default)]
pub(super) struct Discovery {
    records: Mutex<BTreeMap<([u8; 32], usize), DiscoveryRecord>>,
    budget: Arc<RetainedBudget>,
    _charge: Option<DiscoveryCharge>,
}

struct DiscoveryRecord {
    program: Weak<RetainedCompiledProgram>,
    _charge: DiscoveryCharge,
}

impl Discovery {
    pub(super) fn new(global: &Arc<RetainedBudget>) -> Option<Arc<Self>> {
        let mut discovery = Self::default();
        // Cover the driver-scoped registry header, local-budget allocation and
        // initial BTree node slack even when no retained payload is discovered.
        discovery._charge = Some(discovery.reserve(global)?);
        Some(Arc::new(discovery))
    }

    fn reserve(&self, global: &Arc<RetainedBudget>) -> Option<DiscoveryCharge> {
        let limit = global.limit();
        let local = self
            .budget
            .reserve_below_as(
                RetainedOwner::Other,
                RECORD_BYTES,
                RetainedOwner::ProgramCacheMetadata.cache_quota(limit)? / 32,
            )
            .ok()?;
        let global = global
            .reserve_below_as(
                RetainedOwner::ProgramCacheMetadata,
                RECORD_BYTES,
                limit - (limit >> 4),
            )
            .ok()?;
        Some(DiscoveryCharge {
            _global: global,
            _local: local,
        })
    }

    pub(super) fn prune(&self) {
        self.records
            .lock()
            .unwrap()
            .retain(|_, record| record.program.strong_count() != 0);
    }

    pub(super) fn register(
        &self,
        program: &Arc<RetainedCompiledProgram>,
        global: &Arc<RetainedBudget>,
    ) {
        let Some(receipt) = &program.receipt else {
            return;
        };
        let Some(entry) = receipt.entry() else { return };
        if !SvmArc::ptr_eq(&entry, &program.entry) {
            return;
        }
        let key = (
            *receipt.identity().as_bytes(),
            SvmArc::as_ptr(&entry) as usize,
        );
        let mut records = self.records.lock().unwrap();
        records.retain(|_, record| record.program.strong_count() != 0);
        if records.contains_key(&key) {
            return;
        }
        if records.len() == MAX_RECORDS {
            event("refused");
            return;
        }
        let Some(charge) = self.reserve(global) else {
            event("refused");
            return;
        };
        records.insert(
            key,
            DiscoveryRecord {
                program: Arc::downgrade(program),
                _charge: charge,
            },
        );
    }
}

pub(super) struct ActiveReuse {
    discovery: Arc<Discovery>,
    global: Arc<RetainedBudget>,
    records: Mutex<BTreeMap<usize, ActiveRecord>>,
    _charge: DiscoveryCharge,
}

struct ActiveRecord {
    receipt: VerifiedProgramReceipt,
    acquired: Option<Arc<RetainedCompiledProgram>>,
    _charge: DiscoveryCharge,
}

impl ActiveReuse {
    pub(super) fn new(discovery: Arc<Discovery>, global: Arc<RetainedBudget>) -> Option<Self> {
        discovery.prune();
        let charge = discovery.reserve(&global).or_else(|| {
            event("refused");
            None
        })?;
        Some(Self {
            discovery,
            global,
            records: Mutex::new(BTreeMap::new()),
            _charge: charge,
        })
    }

    pub(super) fn acquired(
        &self,
        entry: &SvmArc<ProgramCacheEntry>,
    ) -> Option<Arc<RetainedCompiledProgram>> {
        self.records
            .lock()
            .unwrap()
            .get(&(SvmArc::as_ptr(entry) as usize))
            .and_then(|record| record.acquired.as_ref())
            .filter(|program| SvmArc::ptr_eq(&program.entry, entry))
            .cloned()
    }

    pub(super) fn receipt(
        &self,
        entry: &SvmArc<ProgramCacheEntry>,
    ) -> Option<VerifiedProgramReceipt> {
        self.records
            .lock()
            .unwrap()
            .get(&(SvmArc::as_ptr(entry) as usize))
            .filter(|record| {
                record
                    .receipt
                    .entry()
                    .is_some_and(|old| SvmArc::ptr_eq(&old, entry))
            })
            .map(|record| record.receipt.clone())
    }
}

impl ProgramLoadCache for ActiveReuse {
    fn lookup(
        &self,
        identity: &ProgramAccountIdentity,
        environment: &ProgramRuntimeEnvironment,
    ) -> Option<VerifiedProgramReceipt> {
        let mut discovered = self.discovery.records.lock().unwrap();
        discovered.retain(|_, record| record.program.strong_count() != 0);
        for ((digest, _), record) in
            discovered.range((*identity.as_bytes(), 0)..=(*identity.as_bytes(), usize::MAX))
        {
            debug_assert_eq!(digest, identity.as_bytes());
            let Some(program) = record.program.upgrade() else {
                continue;
            };
            if program.entry.program.get_environment() != Some(environment) {
                continue;
            }
            let Some(receipt) = &program.receipt else {
                continue;
            };
            if receipt.identity() != identity
                || !receipt
                    .entry()
                    .is_some_and(|entry| SvmArc::ptr_eq(&entry, &program.entry))
            {
                continue;
            }
            let receipt = receipt.clone();
            let key = SvmArc::as_ptr(&program.entry) as usize;
            let mut records = self.records.lock().unwrap();
            if let Some(record) = records.get_mut(&key) {
                record.acquired = Some(program);
            } else {
                if records.len() == MAX_RECORDS {
                    event("refused");
                    break;
                }
                let Some(charge) = self.discovery.reserve(&self.global) else {
                    event("refused");
                    break;
                };
                records.insert(
                    key,
                    ActiveRecord {
                        receipt: receipt.clone(),
                        acquired: Some(program),
                        _charge: charge,
                    },
                );
            }
            // The wrapper is now pinned through private processor destruction,
            // not merely until this callback (or this SVM entry call) returns.
            event("hit");
            return Some(receipt);
        }
        event("miss");
        None
    }

    fn on_load(&self, receipt: &VerifiedProgramReceipt) {
        event("on_load");
        let Some(entry) = receipt.entry() else { return };
        let key = SvmArc::as_ptr(&entry) as usize;
        let mut records = self.records.lock().unwrap();
        if records.contains_key(&key) {
            return;
        }
        if records.len() == MAX_RECORDS {
            event("refused");
            return;
        }
        let Some(charge) = self.discovery.reserve(&self.global) else {
            event("refused");
            return;
        };
        // Only weak provenance. Cold loads must earn an ordinary payload
        // reservation at freeze before they can enter discovery.
        records.insert(
            key,
            ActiveRecord {
                receipt: receipt.clone(),
                acquired: None,
                _charge: charge,
            },
        );
    }
}

fn event(result: &'static str) {
    metrics::counter!(crate::metrics::PROGRAM_CACHE_DISCOVERY, "result" => result).increment(1);
}

#[cfg(test)]
#[path = "compiled_reuse_tests.rs"]
mod tests;
