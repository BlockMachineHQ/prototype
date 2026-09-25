//! Owned per-range verification using the pinned production result collector.
//! Every submitted job returns a result, including on unwind, so cleanup cannot
//! strand native pending-job accounting. A worker panic remains a fatal outcome.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use rayon::ThreadPool;
use solana_entry::entry::{self, EntryVerificationData, UnverifiedSignatures};
use solana_hash::Hash;
use solana_ledger::{
    block_error::BlockError,
    blockstore_processor::{
        AsyncVerificationProgress, AsyncVerificationResult, BlockstoreProcessorError,
    },
};

use crate::{feed::ReplayFeedError, overlay::RetainedCharge};

// Pinned AsyncVerificationProgress uses a 100,000-element array channel. Include
// per-slot stamp/alignment and queue metadata, separately from owned job bytes.
// The provenance test guards this private native capacity against pin drift.
pub(crate) const QUEUE_RETAINED_BYTES: u64 =
    100_000 * (std::mem::size_of::<AsyncVerificationResult>() as u64 + 16) + 4096;

pub(crate) struct VerificationQueue {
    progress: AsyncVerificationProgress,
    _charge: RetainedCharge,
}

impl VerificationQueue {
    pub(crate) fn new(charge: RetainedCharge) -> Self {
        Self {
            progress: AsyncVerificationProgress::new(),
            _charge: charge,
        }
    }
}

pub(crate) struct Verification {
    slot: u64,
    queue: Option<VerificationQueue>,
    panicked: Arc<AtomicBool>,
    poh_us: u64,
    signatures_us: u64,
    failed: bool,
}

impl Verification {
    pub(crate) fn new(slot: u64, queue: VerificationQueue) -> Self {
        Self {
            slot,
            queue: Some(queue),
            panicked: Arc::new(AtomicBool::new(false)),
            poh_us: 0,
            signatures_us: 0,
            failed: false,
        }
    }

    fn spawn(
        &mut self,
        pool: &ThreadPool,
        work: impl FnOnce() -> AsyncVerificationResult + Send + 'static,
    ) -> Result<(), ReplayFeedError> {
        let panicked = self.panicked.clone();
        let result = self.queue.as_mut().unwrap().progress.spawn(
            pool,
            &mut self.poh_us,
            &mut self.signatures_us,
            move || {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
                    Ok(result) => result,
                    Err(_) => {
                        // The process panic hook is still invoked. Return a result
                        // solely to make drain possible; never treat this as a bad
                        // candidate or a reusable successful verification session.
                        panicked.store(true, Ordering::Release);
                        AsyncVerificationResult {
                            poh_verify_elapsed: 0,
                            transaction_verify_elapsed: 0,
                            error: Some(BlockstoreProcessorError::InvalidBlock(
                                BlockError::InvalidEntryHash,
                            )),
                        }
                    }
                }
            },
        );
        self.map_result(result)
    }

    pub(crate) fn poh(
        &mut self,
        pool: &ThreadPool,
        entries: Vec<EntryVerificationData>,
        start: Hash,
        charge: RetainedCharge,
    ) -> Result<(), ReplayFeedError> {
        self.spawn(pool, move || {
            let _charge = charge;
            let mut wall = crate::wall_metrics::Wall::new("verify", crate::wall_metrics::VERIFY);
            wall.enter(1);
            let state = entry::verify_entries_cpu(&entries, &start);
            let error = (!state.status()).then_some(BlockstoreProcessorError::InvalidBlock(
                BlockError::InvalidEntryHash,
            ));
            if error.is_none() {
                wall.outcome("ok");
            }
            AsyncVerificationResult {
                poh_verify_elapsed: state.poh_duration_us(),
                transaction_verify_elapsed: 0,
                error,
            }
        })
    }

    pub(crate) fn signatures(
        &mut self,
        pool: &ThreadPool,
        signatures: UnverifiedSignatures,
        charge: RetainedCharge,
    ) -> Result<(), ReplayFeedError> {
        self.spawn(pool, move || {
            let _charge = charge;
            let mut wall = crate::wall_metrics::Wall::new("verify", crate::wall_metrics::VERIFY);
            wall.enter(2);
            let start = std::time::Instant::now();
            let error = signatures
                .verify()
                .map_err(BlockstoreProcessorError::from)
                .err();
            if error.is_none() {
                wall.outcome("ok");
            }
            AsyncVerificationResult {
                poh_verify_elapsed: 0,
                transaction_verify_elapsed: start.elapsed().as_micros() as u64,
                error,
            }
        })
    }

    pub(crate) fn collect(&mut self) -> Result<(), ReplayFeedError> {
        let result = self
            .queue
            .as_mut()
            .unwrap()
            .progress
            .collect_available_results(&mut self.poh_us, &mut self.signatures_us);
        self.map_result(result)
    }

    pub(crate) fn finish(&mut self) -> Result<(), ReplayFeedError> {
        let result = self
            .queue
            .as_mut()
            .unwrap()
            .progress
            .wait_for_all_results(&mut self.poh_us, &mut self.signatures_us);
        self.map_result(result)
    }

    fn map_result(
        &mut self,
        result: Result<(), BlockstoreProcessorError>,
    ) -> Result<(), ReplayFeedError> {
        if self.panicked.load(Ordering::Acquire) {
            self.failed = true;
            return Err(ReplayFeedError::SlotReplayPanicked { slot: self.slot });
        }
        self.failed |= result.is_err();
        result.map_err(|error| match error {
            BlockstoreProcessorError::InvalidBlock(error) => tick_error(self.slot, error),
            BlockstoreProcessorError::InvalidTransaction(_) => ReplayFeedError::BlockVerify {
                slot: self.slot,
                reason: "transaction signature",
            },
            error => ReplayFeedError::BankState(format!("verification result: {error}")),
        })
    }
    /// Only a drained, error-free collector is reusable. Its reservation follows
    /// it into the driver's reclaimable idle cache, like ReplayStage's freelist.
    pub(crate) fn into_idle(mut self) -> Option<VerificationQueue> {
        let result = self.finish();
        if result.is_ok() && !self.failed {
            self.queue.take()
        } else {
            None
        }
    }

    #[cfg(test)]
    pub(crate) fn test_job(
        &mut self,
        pool: &ThreadPool,
        work: impl FnOnce() -> AsyncVerificationResult + Send + 'static,
    ) -> Result<(), ReplayFeedError> {
        self.spawn(pool, work)
    }
}

impl Drop for Verification {
    fn drop(&mut self) {
        // Also runs on sanitation/admission errors and unwinds, before the
        // enclosing retained-parent scope can restore the mutable workspace.
        if self.queue.is_some() {
            let _ = self.finish();
        }
    }
}

pub(crate) fn tick_error(slot: u64, error: BlockError) -> ReplayFeedError {
    ReplayFeedError::BlockVerify {
        slot,
        reason: match error {
            BlockError::TooManyTicks => "too many ticks",
            BlockError::TooFewTicks => "too few ticks",
            BlockError::TrailingEntry => "slot did not end with a tick",
            BlockError::InvalidTickHashCount => "invalid tick hash count",
            BlockError::InvalidLastTick => "invalid last tick",
            BlockError::Incomplete => "incomplete block",
            BlockError::InvalidEntryHash => "PoH entry-hash chain",
            BlockError::DuplicateBlock => "duplicate block",
        },
    }
}
