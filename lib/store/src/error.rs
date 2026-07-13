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
    /// On-disk state that doesn't reconcile on open (missing/short index, a
    /// state file referencing an absent segment, a corrupt serialized blob).
    /// bm-store is a derived artifact: unclean recovery may discard the delta;
    /// clean corruption fails loud and requires a pristine base/re-extract.
    #[error("corrupt store state: {0}")]
    Corrupt(String),
    /// The filesystem lacks runway to back a new delta segment. Fail loud here
    /// rather than let a later mmap store SIGBUS on a full disk.
    #[error("disk exhausted: need {needed} bytes for a new delta segment, {available} available")]
    DiskExhausted { needed: u64, available: u64 },
    /// Another process holds the exclusive store lock (`meta/lock`). Two
    /// processes mutating one mmap store corrupt it — refuse, never share.
    #[error("store at {dir} is locked by another process")]
    Locked { dir: std::path::PathBuf },
    /// A bank-hash mismatch reached a durable generation. Resuming this store
    /// would build on known-divergent state; only a pristine base/re-extract is
    /// allowed.
    #[error("store at {dir} is poisoned and cannot resume")]
    Poisoned { dir: std::path::PathBuf },
}

impl From<bincode::Error> for StoreError {
    fn from(e: bincode::Error) -> Self {
        StoreError::Corrupt(format!("bincode: {e}"))
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;
