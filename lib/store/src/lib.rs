//! `bm-store` — rocksdb-backed `AccountsStore`. The mutable on-disk
//! account layer that `bm-snap` bulk-loads from snapshot ingest and that
//! `bm-replay` (future) will commit per-slot writebacks against.
//!
//! Three column families: `accounts` (pubkey → record), `owner_index`
//! (owner ‖ pubkey → ε; prefix-scanned), `meta` (small literal keys).
//! SST-builder ingest is the only write path fast enough to match the
//! current Phase A scatter throughput; `Put` is reserved for per-slot
//! commits where the per-batch volume is small.

mod encode;
mod error;
mod sst;
mod store;

pub use error::{Result, StoreError};
pub use sst::{
    AccountEmit, AccountSource, OwnerEmit, SstHandles, build_account_shard_sst,
    build_owner_shard_sst,
};
pub use store::{AccountView, AccountWrite, AccountsStore, Checkpoint};
