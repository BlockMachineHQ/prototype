use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error(transparent)]
    Db(#[from] rocksdb::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("missing column family `{0}`")]
    MissingCf(&'static str),
    #[error("malformed `{cf}` value: {reason}")]
    Malformed { cf: &'static str, reason: String },
    #[error("schema version mismatch: on-disk {found}, expected {expected}")]
    SchemaMismatch { found: u32, expected: u32 },
    #[error(
        "torn checkpoint: durable bank_slot {bank_slot} != checkpoint_slot {checkpoint_slot} \
         (the accounts + checkpoint must commit in one batch)"
    )]
    TornCheckpoint {
        bank_slot: u64,
        checkpoint_slot: u64,
    },
}

pub type Result<T> = std::result::Result<T, StoreError>;
