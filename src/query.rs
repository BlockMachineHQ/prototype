//! Sanity check (was M2): resolve `--query-account` and `--query-program`
//! against the SVM-direct in-memory store. Lets us diff our state vs.
//! `getAccountInfo` / `getProgramAccounts` at the snapshot slot before
//! wiring shred replay.
//!
//! Read-only — never mutates the store.
//!
//! `--query-program` does a full-store linear scan (no secondary index). Fine
//! for sanity checks on mainnet (~500k+ accounts walked in seconds); a real
//! gPA replacement would need an owner-index.

use solana_account::ReadableAccount;
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::state::AccountStore;

pub fn run(store: &AccountStore, snapshot_slot: Slot, accounts: &[Pubkey], programs: &[Pubkey]) {
    let slot = snapshot_slot;

    for pk in accounts {
        match store.get(pk) {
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

    for pk in programs {
        let mut count = 0usize;
        let mut total_lamports = 0u128;
        store.for_each(|_, acc| {
            if acc.owner() == pk {
                count += 1;
                total_lamports += acc.lamports() as u128;
            }
        });
        tracing::info!(
            slot,
            program = %pk,
            count,
            total_lamports,
            "query-program ok",
        );
    }
}
