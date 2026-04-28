//! In-memory account state for the SVM-direct replay path (D9).
//!
//! Replaces `solana-runtime::Bank` + `AccountsDb` as the source of truth for
//! account state. Single-fork only in v0 — see `docs/stages.md` "v0 explicit
//! stubs."

pub mod leader_schedule;
pub mod snapshot_loader;
pub mod store;
pub mod sysvars;

pub use store::{AccountEntry, AccountStore};
