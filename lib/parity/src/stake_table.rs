//! Parity-local stand-in for `solana_runtime::epoch_stakes::VersionedEpochStakes`.
//!
//! [bm-parity] The vendored `heaviest_subtree_fork_choice` consumes exactly
//! one method of the upstream type: `vote_account_stake(&Pubkey) -> u64`
//! (upstream: `self.stakes().vote_accounts().get_delegated_stake(pubkey)`).
//! The upstream type cannot be constructed outside `solana-runtime` without
//! the `dev-context-only-utils` feature, which cascades through six crates
//! and would add Cargo.lock entries as a side effect of a test-only harness
//! (forbidden by dependency discipline; see DEPENDENCIES.md). This mirror
//! preserves the consumed method surface exactly so the vendored logic body
//! stays verbatim; the differential harness feeds both it and bm's
//! `EpochStakeCatalog` from the same fixture stake table.

use std::collections::HashMap;

use solana_pubkey::Pubkey;

pub struct VersionedEpochStakes {
    stakes: HashMap<Pubkey, u64>,
    total_stake: u64,
}

impl VersionedEpochStakes {
    pub fn new(stakes: HashMap<Pubkey, u64>, total_stake: u64) -> Self {
        Self {
            stakes,
            total_stake,
        }
    }

    /// Mirrors upstream `VersionedEpochStakes::vote_account_stake`.
    pub fn vote_account_stake(&self, vote_account: &Pubkey) -> u64 {
        self.stakes.get(vote_account).copied().unwrap_or(0)
    }

    /// Mirrors upstream `VersionedEpochStakes::total_stake`.
    pub fn total_stake(&self) -> u64 {
        self.total_stake
    }
}
