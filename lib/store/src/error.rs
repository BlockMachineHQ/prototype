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
    /// This derived store cannot be reused under the clean-shutdown-only
    /// contract. The caller must replace it from a fresh network snapshot.
    #[error("store at {dir} requires a fresh snapshot: {reason}")]
    FreshSnapshotRequired {
        dir: std::path::PathBuf,
        reason: &'static str,
    },
    #[error("store at {dir} refuses a shutdown checkpoint after replay divergence")]
    PersistenceRefused { dir: std::path::PathBuf },
    #[error("store at {dir} has no checkpoint captured by this shutdown")]
    NoShutdownCheckpoint { dir: std::path::PathBuf },
    #[error("invalid shutdown checkpoint: {reason}")]
    InvalidCheckpoint { reason: &'static str },
    #[error("store at {dir} is closed after its shutdown checkpoint")]
    StoreClosed { dir: std::path::PathBuf },
    /// On-disk state that doesn't reconcile on open (missing/short index, a
    /// state file referencing an absent segment, a corrupt serialized blob).
    /// bm-store is a derived artifact: corruption fails loud and requires a
    /// fresh snapshot.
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
    #[error("configured owner set has {count} entries; maximum is 65535")]
    TooManyOwners { count: usize },
    #[error("owner {owner} is not in the configured GPA index set")]
    UnindexedOwner { owner: solana_pubkey::Pubkey },
    #[error("owner indexes have not converged for this store open")]
    OwnerIndexesNotReady,
    #[error("GPA query has {count} filters; maximum is 4")]
    GpaFilterLimit { count: usize },
    #[error("malformed GPA filter: {reason}")]
    MalformedGpaFilter { reason: &'static str },
    #[error("GPA accumulated results exceed the {limit} byte limit")]
    GpaResultLimit { limit: usize },
}

impl From<bincode::Error> for StoreError {
    fn from(e: bincode::Error) -> Self {
        StoreError::Corrupt(format!("bincode: {e}"))
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;
