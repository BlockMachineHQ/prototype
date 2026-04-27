//! Reconstruct a `Bank`/`BankForks` from a downloaded snapshot, with our
//! `AccountsUpdateNotifierShim` wired in BEFORE the load so each restored
//! account fires through the broadcast bus.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;

use agave_snapshots::snapshot_config::SnapshotConfig;
use agave_snapshots::snapshot_hash::StartingSnapshotHashes;
use solana_accounts_db::accounts_db::AccountsDbConfig;
use solana_accounts_db::accounts_index::{AccountIndex, AccountSecondaryIndexes};
use solana_download_utils::download_genesis_if_missing;
use solana_genesis_config::{DEFAULT_GENESIS_ARCHIVE, GenesisConfig};
use solana_genesis_utils::{MAX_GENESIS_ARCHIVE_UNPACKED_SIZE, open_genesis_config};
use solana_ledger::bank_forks_utils::{self, BankForksUtilsError};
use solana_ledger::blockstore_processor::ProcessOptions;
use solana_runtime::bank_forks::BankForks;

use crate::geyser::AccountsUpdateNotifierShim;

type AnyError = Box<dyn std::error::Error + Send + Sync>;

/// Where in `ledger_dir` we put each piece of derived state. Keeping the
/// derivation in one place so callers don't sprinkle `join("accounts")` calls.
pub struct LedgerLayout {
    pub root: PathBuf,
    pub accounts: PathBuf,
    pub bank_snapshots: PathBuf,
}

impl LedgerLayout {
    pub fn new(ledger_dir: &Path) -> Self {
        Self {
            root: ledger_dir.to_path_buf(),
            accounts: ledger_dir.join("accounts"),
            bank_snapshots: ledger_dir.join("bank_snapshots"),
        }
    }

    pub fn ensure(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.root)?;
        std::fs::create_dir_all(&self.accounts)?;
        std::fs::create_dir_all(&self.bank_snapshots)?;
        Ok(())
    }
}

/// Download `genesis.tar.bz2` from `rpc_addr` into `ledger_dir`, unpack it,
/// and return the parsed `GenesisConfig`. No-op fast-path if it's already on
/// disk (common across restarts).
pub fn prepare_genesis(rpc_addr: &SocketAddr, ledger_dir: &Path) -> Result<GenesisConfig, AnyError> {
    std::fs::create_dir_all(ledger_dir)?;
    let final_archive = ledger_dir.join(DEFAULT_GENESIS_ARCHIVE);

    if !final_archive.exists() {
        tracing::info!(rpc = %rpc_addr, dest = %final_archive.display(), "downloading genesis");
        let tmp = download_genesis_if_missing(rpc_addr, &final_archive, true)
            .map_err(|e| format!("genesis download failed: {e}"))?;
        std::fs::rename(&tmp, &final_archive)?;
    } else {
        tracing::info!(path = %final_archive.display(), "genesis archive already on disk");
    }

    open_genesis_config(ledger_dir, MAX_GENESIS_ARCHIVE_UNPACKED_SIZE)
        .map_err(|e| format!("open_genesis_config: {e}").into())
}

/// Reconstruct `BankForks` from the highest snapshot archive in
/// `archives_dir`. The notifier is wired in BEFORE load, so every restored
/// account fans out through the broadcast bus.
///
/// Blocks for minutes — call from `spawn_blocking`.
pub fn load_bank_forks(
    genesis_config: &GenesisConfig,
    archives_dir: &Path,
    layout: &LedgerLayout,
    notifier: Arc<AccountsUpdateNotifierShim>,
    exit: Arc<AtomicBool>,
) -> Result<(Arc<RwLock<BankForks>>, StartingSnapshotHashes), AnyError> {
    layout.ensure()?;

    let mut snapshot_config = SnapshotConfig::new_load_only();
    snapshot_config.full_snapshot_archives_dir = archives_dir.to_path_buf();
    snapshot_config.incremental_snapshot_archives_dir = archives_dir.to_path_buf();
    snapshot_config.bank_snapshots_dir = layout.bank_snapshots.clone();

    let process_options = ProcessOptions {
        accounts_db_config: accounts_db_config(),
        ..ProcessOptions::default()
    };
    let account_paths = vec![layout.accounts.clone()];

    tracing::info!(
        archives = %archives_dir.display(),
        accounts = %layout.accounts.display(),
        bank_snapshots = %layout.bank_snapshots.display(),
        "loading bank from snapshot",
    );

    let result = bank_forks_utils::try_load_bank_forks_from_snapshot(
        genesis_config,
        &account_paths,
        &snapshot_config,
        &process_options,
        Some(notifier),
        exit,
    );

    match result {
        Ok(Some((bank_forks, Some(hashes)))) => {
            let slot = bank_forks.read().unwrap().root_bank().slot();
            tracing::info!(root_slot = slot, "bank forks loaded");
            Ok((bank_forks, hashes))
        }
        Ok(Some((_, None))) => Err("snapshot loaded but no StartingSnapshotHashes returned".into()),
        Ok(None) => {
            Err(format!("no snapshot archive found in {}", archives_dir.display()).into())
        }
        Err(e @ BankForksUtilsError::AccountPathsNotPresent) => Err(e.into()),
        Err(e) => Err(format!("snapshot load failed: {e}").into()),
    }
}

/// Secondary indexes we want available immediately after load so M2/M11 (gPA,
/// token queries) don't require a re-scan. Keep the rest of `AccountsDbConfig`
/// at default — every override is a compatibility risk across agave bumps.
fn accounts_db_config() -> AccountsDbConfig {
    let mut indexes = AccountSecondaryIndexes::default();
    indexes.indexes.insert(AccountIndex::ProgramId);
    indexes.indexes.insert(AccountIndex::SplTokenMint);
    indexes.indexes.insert(AccountIndex::SplTokenOwner);

    AccountsDbConfig {
        account_indexes: Some(indexes),
        ..AccountsDbConfig::default()
    }
}
