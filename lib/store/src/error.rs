use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("malformed {context}: {reason}")]
    Malformed {
        context: &'static str,
        reason: String,
    },
    #[error("schema version mismatch: on-disk {found}, expected {expected}")]
    SchemaMismatch { found: u32, expected: u32 },
    #[error(
        "torn checkpoint: durable bank_slot {bank_slot} != checkpoint_slot {checkpoint_slot} \
         (the accounts + checkpoint must persist together)"
    )]
    TornCheckpoint {
        bank_slot: u64,
        checkpoint_slot: u64,
    },
    /// On-disk state that doesn't reconcile on open (missing/short index, a
    /// state file referencing an absent segment, a corrupt serialized blob).
    /// bm-store is a derived artifact with no crash recovery — re-extract.
    #[error("corrupt store state: {0}")]
    Corrupt(String),
    /// The filesystem lacks runway to back a new delta segment. Fail loud here
    /// rather than let a later mmap store SIGBUS on a full disk.
    #[error("disk exhausted: need {needed} bytes for a new delta segment, {available} available")]
    DiskExhausted { needed: u64, available: u64 },
}

impl From<bincode::Error> for StoreError {
    fn from(e: bincode::Error) -> Self {
        StoreError::Corrupt(format!("bincode: {e}"))
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;
