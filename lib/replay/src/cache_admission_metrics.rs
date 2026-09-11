//! Freeze-boundary lifecycle accounting, not transaction or compilation counts.
//! Stack-local accumulation adds no clocks, atomics, or per-program registry calls.
//! Drop emits aggregate counters through the metrics recorder; the no-atomics
//! statement applies to accumulation, not recorder internals or cache admission.

#[derive(Clone, Copy)]
pub(super) enum Outcome {
    Candidate,
    EntryLimit,
    SelectionMetadata,
    LatestNotLoaded,
    Environment,
    FutureDeployment,
    Idle,
    Ancestry,
    OutputMetadata,
    Inherited,
    Rediscovered,
    Admitted,
    PayloadRefused,
    MissingReceipt,
    RankedOut,
    PrivateLeaseRefused,
    PoolUnavailable,
}

const LABELS: [&str; 17] = [
    "candidate",
    "entry_limit",
    "selection_metadata",
    "latest_not_loaded",
    "environment",
    "future_deployment",
    "idle",
    "ancestry",
    "output_metadata",
    "inherited",
    "rediscovered",
    "admitted",
    "payload_refused",
    "missing_receipt",
    "ranked_out",
    "private_lease_refused",
    "pool_unavailable",
];

#[derive(Default)]
pub(super) struct AdmissionMetrics {
    counts: [u64; 17],
    bytes: [u64; 17],
}

impl AdmissionMetrics {
    pub(super) fn count(&mut self, outcome: Outcome, count: usize) {
        self.counts[outcome as usize] += count as u64;
    }

    pub(super) fn payload(&mut self, outcome: Outcome, bytes: u64) {
        self.count(outcome, 1);
        self.bytes[outcome as usize] += bytes;
    }
}

impl Drop for AdmissionMetrics {
    fn drop(&mut self) {
        for (index, outcome) in LABELS.into_iter().enumerate() {
            if self.counts[index] != 0 {
                metrics::counter!(crate::metrics::PROGRAM_CACHE_ADMISSION, "outcome" => outcome)
                    .increment(self.counts[index]);
            }
            if self.bytes[index] != 0 {
                metrics::counter!(crate::metrics::PROGRAM_CACHE_ADMISSION_BYTES, "outcome" => outcome)
                    .increment(self.bytes[index]);
            }
        }
    }
}
