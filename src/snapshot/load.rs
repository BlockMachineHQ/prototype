//! Reconstruct a `Bank`/`BankForks` from a downloaded snapshot, with our
//! `AccountsUpdateNotifierShim` wired in BEFORE the load so each restored
//! account fires through the broadcast bus.
//!
//! Status: skeleton. The full implementation needs:
//!  1. Genesis: download + parse `genesis.tar.bz2` from the same peer (via
//!     `solana_genesis_utils::download_then_check_genesis_hash`) into a
//!     `GenesisConfig`.
//!  2. Build a `SnapshotConfig` (paths, archive format, intervals — most
//!     fields can default for our read-only use; verify which are required).
//!  3. Build `ProcessOptions` (verify it's the bank_forks_utils one, not the
//!     blockstore_processor one).
//!  4. Call `solana_ledger::bank_forks_utils::try_load_bank_forks_from_snapshot`
//!     with `accounts_update_notifier: Some(notifier)` and our exit handle.
//!  5. Return the resulting `Arc<RwLock<BankForks>>` plus the
//!     `StartingSnapshotHashes` for downstream verification.
//!
//! See `~/.claude/projects/-Users-aniketprajapati-Projects-BlockMachine-prototype/memory/m1_api_surface_beta7.md`
//! for the exact `try_load_bank_forks_from_snapshot` signature.

use std::path::Path;
use std::sync::{Arc, RwLock};

use solana_runtime::bank_forks::BankForks;

use crate::geyser::AccountsUpdateNotifierShim;

type AnyError = Box<dyn std::error::Error + Send + Sync>;

/// Placeholder. Will call `try_load_bank_forks_from_snapshot` with the
/// notifier wired in. The function shape matches the eventual real one so
/// callers can wire it now and the implementation lands later.
pub fn load_bank_forks(
    _archives_dir: &Path,
    _accounts_db_path: &Path,
    _notifier: Arc<AccountsUpdateNotifierShim>,
) -> Result<Arc<RwLock<BankForks>>, AnyError> {
    Err("snapshot::load::load_bank_forks not yet implemented (M1 wip)".into())
}
