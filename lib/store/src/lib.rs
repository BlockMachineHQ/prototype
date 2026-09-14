//! `bm-store` — single-version `AccountsStore` over an immutable mmap'd
//! snapshot append-vec base plus a bounded slab/free-list delta. No rocksdb:
//! bm's confirmation-gated linear fork choice never reorgs, so one version per
//! pubkey is enough (see `docs/design/bm-accounts-store.md` and
//! `docs/design/bounded-slab-delta.md`).
//!
//! - `base` (immutable): the landed snapshot append-vecs + a per-shard sorted
//!   `(pubkey -> av_index, offset)` index, memory-mapped read-only.
//! - `delta` (mutable): replay writes land in class-homogeneous mmap'd slab
//!   segments (overwrites recycle slots via free-lists, so capacity plateaus
//!   toward the live set), indexed by an in-RAM sharded map; tombstones shadow
//!   deleted base accounts.
//!
//! The bootstrap pipeline (`bm-snapshot`) builds the base via the
//! `accounts_dir` / `write_base_*` / `write_bootstrap_meta` helpers; the replay
//! overlay (`bm-replay`) reads via `get` and writes via `commit_slot`.

mod appendvec;
mod base;
mod delta;
mod encode;
mod error;
#[cfg(any(target_os = "linux", test))]
mod index_cache;
#[cfg(target_os = "linux")]
mod index_io;
mod store;
mod write_trace;

pub use base::{BaseFile, BaseRecord, IndexEntry};
pub use error::{Result, StoreError};
pub use store::{
    AccountLocation, AccountView, AccountWrite, AccountsStore, Checkpoint, DeltaAccountIndexEntry,
    DeltaTierStats, accounts_dir, write_base_registry, write_base_shard_index,
    write_bootstrap_meta,
};
