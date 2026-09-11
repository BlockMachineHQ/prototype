//! Bounded residency, private leases and optional weak discovery/ranking history.
//! None of these structures is a native visibility index.
//! Native identities bind complete program/programdata bytes (including loader
//! state/authority), addresses, owners, executable flags, modification slots and
//! native size/deployment/effective slots. They exclude balances, rent_epoch and
//! execution slot. Environment pointer equality is checked separately; native
//! AccountLoader resolution and receipt validation remain authoritative.

use super::{ProgramCacheEntry, ProgramRuntimeEnvironment, RetainedCompiledProgram, SvmArc};
use crate::overlay::{RetainedBudget, RetainedCharge, RetainedOwner};
use solana_program_runtime::{
    invoke_context::InvokeContext, program_metrics::ProgramStatistics,
    solana_sbpf::program::BuiltinProgram,
};
use solana_svm::program_loader::{
    ProgramAccountIdentity, ProgramLoadCache, VerifiedProgramReceipt,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

const MAX_RECORDS: usize = 512;
// Per-node allowance includes BTree slack, receipts, both weak control blocks,
// composite reservation allocations and private native index capacity. Active
// nodes/charges are never refunded before the processor dies, even on eviction.
const RECORD_BYTES: u64 = 1024;
// At most 2 MiB of history inside the SAME combined discovery subquota (4 MiB
// at the default 8 GiB global cap). Each record reserves its fixed cursor backing,
// weak-held allocation headers and BTree slack before allocating. Concurrent cold
// siblings beyond the cursor bound lose optional history rather than grow it.
const HISTORY_BYTES: u64 = 4096;
const MAX_HISTORY_STATS: usize = 8;

// Weak environment identity prevents address reuse without retaining its backing
// syscall registry. Stats cursors identify allocations, not wrappers/bank slots:
// inherited, rediscovered and sibling entries can all share the same counters.
type EnvironmentWeak = Weak<BuiltinProgram<InvokeContext<'static, 'static>>>;
struct HistoryCursor {
    stats: Weak<ProgramStatistics>,
    observed: u64,
}

struct HistoryRecord {
    environment: EnvironmentWeak,
    cursors: Vec<HistoryCursor>,
    uses: u64,
    last_access: u64,
    _charge: DiscoveryCharge,
}

struct DiscoveryCharge {
    _global: RetainedCharge,
    _local: Option<RetainedCharge>,
}

/// Strong residency is driver-scoped, not frozen-bank-scoped. The fixed backing
/// is reserved before allocation and never grows. No native work runs under this
/// mutex. Entries precede the charge so destruction refunds only after dropping
/// the backing and its owners.
pub(super) struct Residency {
    entries: Mutex<Vec<Arc<RetainedCompiledProgram>>>,
    _charge: RetainedCharge,
}

impl Residency {
    pub(super) fn new(global: &Arc<RetainedBudget>) -> Option<Self> {
        let charge = global
            .reserve_below_as(
                RetainedOwner::ProgramCacheMetadata,
                RECORD_BYTES * (MAX_RECORDS as u64 + 1),
                global.limit() - (global.limit() >> 4),
            )
            .ok()?;
        Some(Self {
            entries: Mutex::new(Vec::with_capacity(MAX_RECORDS)),
            _charge: charge,
        })
    }

    pub(super) fn retain(&self, wanted: impl Fn(&SvmArc<ProgramCacheEntry>) -> bool) {
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|program| wanted(&program.entry));
    }

    pub(super) fn insert(&self, program: Arc<RetainedCompiledProgram>) {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if entries.iter().any(|old| Arc::ptr_eq(old, &program)) {
            return;
        }
        assert!(entries.len() < MAX_RECORDS, "bounded resident selection");
        entries.push(program);
    }
}

/// f03c7c3's exporter collects a filtered/flattened iterator with geometric Vec
/// growth. Cover capacity rounding AND overlapping old/new backing during growth.
/// This is an insertion bound, deliberately not MAX_LOADED_ENTRY_COUNT.
pub(super) fn selection_bytes(insertions: u64) -> Option<u64> {
    let count = usize::try_from(insertions).ok()?;
    let capacity = count.max(1).checked_next_power_of_two()?.max(4);
    let bytes = capacity
        .checked_mul(4)?
        .checked_mul(std::mem::size_of::<(
            solana_pubkey::Pubkey,
            u64,
            SvmArc<ProgramCacheEntry>,
        )>())?
        .checked_add(1024)?;
    u64::try_from(bytes).ok()
}

#[derive(Default)]
pub(super) struct Discovery {
    records: Mutex<BTreeMap<([u8; 32], usize), DiscoveryRecord>>,
    history: Mutex<BTreeMap<([u8; 32], usize), HistoryRecord>>,
    history_suppressed: AtomicBool,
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
        self.reserve_bytes(global, RECORD_BYTES)
    }

    fn reserve_bytes(&self, global: &Arc<RetainedBudget>, bytes: u64) -> Option<DiscoveryCharge> {
        let limit = global.limit();
        let local = self
            .budget
            .reserve_below_as(
                RetainedOwner::Other,
                bytes,
                global.cache_quota(RetainedOwner::ProgramCacheMetadata)? / 32,
            )
            .ok()?;
        let global = global
            .reserve_below_as(
                RetainedOwner::ProgramCacheMetadata,
                bytes,
                limit - (limit >> 4),
            )
            .ok()?;
        Some(DiscoveryCharge {
            _global: global,
            _local: Some(local),
        })
    }

    pub(super) fn prune(&self) {
        self.records
            .lock()
            .unwrap()
            .retain(|_, record| record.program.strong_count() != 0);
        self.history
            .lock()
            .unwrap()
            .retain(|_, record| record.environment.strong_count() != 0);
    }

    /// Optional frequency continuity for ranking ONLY. Called after all native
    /// visibility/ancestry/idle fences, at freeze with execution workers joined.
    /// Never changes native counters, supplies code, or authorizes a loader hit.
    pub(super) fn ranking_score(
        &self,
        receipt: &VerifiedProgramReceipt,
        entry: &SvmArc<ProgramCacheEntry>,
        environment: &ProgramRuntimeEnvironment,
        native_reloads: bool,
        global: &Arc<RetainedBudget>,
    ) -> Option<u64> {
        use std::sync::atomic::Ordering::Relaxed;
        // Native replacement can copy counters between independent statistics
        // allocations, including into rediscovered/shared entries. Receipts do
        // not describe that lineage. Suppress history for this Discovery's whole
        // lifetime: both source and destination can survive in ancestor banks,
        // so even rebuilding history later would recount their overlapping uses.
        // f03c7c3's other merge sites (deploy and upcoming-env preparation) make
        // fresh entries WITHOUT verified loader receipts and cannot enter here.
        if native_reloads {
            self.suppress_history();
            history_event("suppressed");
            return None;
        }
        if self.history_suppressed.load(Ordering::Acquire) {
            history_event("suppressed");
            return None;
        }
        if !receipt
            .entry()
            .is_some_and(|verified| SvmArc::ptr_eq(&verified, entry))
            || !matches!(
                entry.program,
                solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(_)
            )
            || entry.program.get_environment() != Some(environment)
        {
            history_event("invalid_entry");
            return None;
        }
        let key = (
            *receipt.identity().as_bytes(),
            SvmArc::as_ptr(environment) as usize,
        );
        let mut history = self.history.lock().unwrap();
        // Suppression may have begun after the fast-path check. No observation
        // queued behind suppression may recreate a record or reserve metadata.
        if self.history_suppressed.load(Ordering::Acquire) {
            history_event("suppressed");
            return None;
        }
        if !history.contains_key(&key) {
            // Bounded optional replacement. Dropping an entire history loses its
            // sum AND watermarks together; it cannot double count into an old sum.
            if history.len() == MAX_RECORDS {
                let oldest = history
                    .iter()
                    .min_by_key(|(key, value)| (value.last_access, **key))
                    .map(|(key, _)| *key)
                    .expect("full history");
                history.remove(&oldest);
            }
            let Some(charge) = self.reserve_bytes(global, HISTORY_BYTES) else {
                history_event("budget_refused");
                return None;
            };
            history.insert(
                key,
                HistoryRecord {
                    environment: SvmArc::downgrade(environment),
                    cursors: Vec::with_capacity(MAX_HISTORY_STATS),
                    uses: 0,
                    last_access: 0,
                    _charge: charge,
                },
            );
        }
        let record = history.get_mut(&key).unwrap();
        record
            .cursors
            .retain(|cursor| cursor.stats.strong_count() != 0);
        let observed = entry.stats.uses.load(Relaxed);
        let cursor = if let Some(index) = record
            .cursors
            .iter()
            .position(|cursor| cursor.stats.as_ptr() == SvmArc::as_ptr(&entry.stats))
        {
            &mut record.cursors[index]
        } else {
            if record.cursors.len() == MAX_HISTORY_STATS {
                // Forget the sum too: a later observation of this untracked
                // allocation must not add copied native history into an old sum.
                history.remove(&key);
                history_event("cursor_limit");
                return None;
            }
            record.cursors.push(HistoryCursor {
                stats: SvmArc::downgrade(&entry.stats),
                observed: 0,
            });
            record.cursors.last_mut().unwrap()
        };
        // Counter regression/wrap is optional information loss, never a guessed
        // huge frequency increment. Discard sum and watermarks together.
        let delta = observed.checked_sub(cursor.observed);
        cursor.observed = observed;
        record.last_access = record
            .last_access
            .max(entry.latest_access_slot.load(Relaxed));
        if delta.is_none() {
            history.remove(&key);
            history_event("counter_regression");
            return None;
        }
        record.uses = record.uses.saturating_add(delta.unwrap());
        // Partial optional coverage cannot lower the native frequency. Current
        // recovery cost and access remain native; no cross-bank timing EMA merge.
        history_event("used");
        Some(history_score(
            entry.latest_access_slot.load(Relaxed),
            entry.stats.compilation_time_ema.load(Relaxed),
            record.uses.max(observed),
        ))
    }

    /// Irreversible until driver restart creates a new Discovery. Publish first
    /// to refuse new readers, then wait for any in-flight update and refund all
    /// history under its mutex. The flag is never reset by pruning or teardown.
    pub(super) fn suppress_history(&self) {
        if !self.history_suppressed.swap(true, Ordering::AcqRel) {
            metrics::counter!(crate::metrics::PROGRAM_CACHE_HISTORY_SUPPRESSED).increment(1);
        }
        self.history.lock().unwrap().clear();
    }

    #[cfg(test)]
    pub(super) fn discard_history(&self) {
        self.history.lock().unwrap().clear();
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

// Exact integer formula in pinned f03c7c3 program_cache_entry::retention_score
// (private upstream). Only the frequency input differs. Differential edge tests
// bind this small policy projection to the public native entry method.
fn history_score(last_access: u64, recovery_cost: u64, uses: u64) -> u64 {
    let weight = (recovery_cost as u128).wrapping_mul(uses as u128);
    last_access.saturating_add(u64::from(u128::BITS.wrapping_sub(weight.leading_zeros())))
}

pub(super) struct ActiveReuse {
    discovery: Option<Arc<Discovery>>,
    global: Arc<RetainedBudget>,
    records: Mutex<BTreeMap<usize, ActiveRecord>>,
    _charge: DiscoveryCharge,
}

struct ActiveRecord {
    receipt: Option<VerifiedProgramReceipt>,
    acquired: Option<Arc<RetainedCompiledProgram>>,
    _charge: DiscoveryCharge,
}

impl ActiveReuse {
    pub(super) fn discovery_enabled(&self) -> bool {
        self.discovery.is_some()
    }
    #[cfg(test)]
    pub(super) fn new(discovery: Arc<Discovery>, global: Arc<RetainedBudget>) -> Option<Self> {
        Self::new_private(Some(discovery), global)
    }

    pub(super) fn new_private(
        discovery: Option<Arc<Discovery>>,
        global: Arc<RetainedBudget>,
    ) -> Option<Self> {
        if let Some(discovery) = &discovery {
            discovery.prune();
        }
        let charge = Self::reserve_in(discovery.as_deref(), &global).or_else(|| {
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

    fn reserve_in(
        discovery: Option<&Discovery>,
        global: &Arc<RetainedBudget>,
    ) -> Option<DiscoveryCharge> {
        if let Some(discovery) = discovery {
            return discovery.reserve(global);
        }
        Some(DiscoveryCharge {
            _global: global
                .reserve_below_as(
                    RetainedOwner::ProgramCacheMetadata,
                    RECORD_BYTES,
                    global.limit() - (global.limit() >> 4),
                )
                .ok()?,
            _local: None,
        })
    }

    /// Mandatory for EVERY imported native Arc, including receipt-less exact
    /// parent seeds. Reserve and install ownership before exposing the native Arc.
    /// Refusal is a cold fallback, not a borrowed/unaccounted seed.
    pub(super) fn acquire(&self, program: &Arc<RetainedCompiledProgram>) -> bool {
        let key = SvmArc::as_ptr(&program.entry) as usize;
        let mut records = self.records.lock().unwrap();
        if let Some(record) = records.get_mut(&key) {
            record.acquired = Some(program.clone());
            return true;
        }
        if records.len() == MAX_RECORDS {
            return false;
        }
        let Some(charge) = Self::reserve_in(self.discovery.as_deref(), &self.global) else {
            return false;
        };
        records.insert(
            key,
            ActiveRecord {
                receipt: program.receipt.clone(),
                acquired: Some(program.clone()),
                _charge: charge,
            },
        );
        true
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
                    .as_ref()
                    .and_then(|receipt| receipt.entry())
                    .is_some_and(|old| SvmArc::ptr_eq(&old, entry))
            })
            .and_then(|record| record.receipt.clone())
    }
}

impl ProgramLoadCache for ActiveReuse {
    fn lookup(
        &self,
        identity: &ProgramAccountIdentity,
        environment: &ProgramRuntimeEnvironment,
    ) -> Option<VerifiedProgramReceipt> {
        let discovery = self.discovery.as_ref()?;
        let mut discovered = discovery.records.lock().unwrap();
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
            if !self.acquire(&program) {
                event("refused");
                break;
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
        let Some(charge) = Self::reserve_in(self.discovery.as_deref(), &self.global) else {
            event("refused");
            return;
        };
        // Only weak provenance. Cold loads must earn an ordinary payload
        // reservation at freeze before they can enter discovery.
        records.insert(
            key,
            ActiveRecord {
                receipt: Some(receipt.clone()),
                acquired: None,
                _charge: charge,
            },
        );
    }
}

fn event(result: &'static str) {
    metrics::counter!(crate::metrics::PROGRAM_CACHE_DISCOVERY, "result" => result).increment(1);
}

fn history_event(result: &'static str) {
    metrics::counter!(crate::metrics::PROGRAM_CACHE_HISTORY, "result" => result).increment(1);
}

#[cfg(test)]
#[path = "compiled_reuse_tests.rs"]
mod tests;
