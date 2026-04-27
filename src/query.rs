//! M2 sanity check. Resolve `--query-account` and `--query-program` against
//! the freshly-loaded `Bank` so we can diff our state against `getAccountInfo`
//! / `getProgramAccounts` at the same slot, before plumbing TVU/replay.
//!
//! Read-only — never mutates the bank.

use solana_account::ReadableAccount;
use solana_accounts_db::accounts_index::{ScanConfig, ScanOrder};
use solana_pubkey::Pubkey;
use solana_runtime::bank::Bank;

pub fn run(bank: &Bank, accounts: &[Pubkey], programs: &[Pubkey]) {
    let slot = bank.slot();

    for pk in accounts {
        match bank.get_account(pk) {
            Some(acc) => tracing::info!(
                slot,
                pubkey = %pk,
                lamports = acc.lamports(),
                owner = %acc.owner(),
                executable = acc.executable(),
                rent_epoch = acc.rent_epoch(),
                data_len = acc.data().len(),
                "query-account hit",
            ),
            None => tracing::info!(slot, pubkey = %pk, "query-account miss"),
        }
    }

    if programs.is_empty() {
        return;
    }

    // ProgramId index was opted into via accounts_db_config(); without it,
    // load_by_program falls back to a full scan and warns. ScanOrder::Unsorted
    // matches RPC's gPA default and is cheaper.
    let config = ScanConfig::new(ScanOrder::Unsorted);
    for pk in programs {
        match bank.get_program_accounts(pk, &config) {
            Ok(accs) => {
                let total_lamports: u128 = accs.iter().map(|(_, a)| a.lamports() as u128).sum();
                tracing::info!(
                    slot,
                    program = %pk,
                    count = accs.len(),
                    total_lamports,
                    "query-program ok",
                );
            }
            Err(e) => tracing::warn!(slot, program = %pk, error = %e, "query-program failed"),
        }
    }
}
