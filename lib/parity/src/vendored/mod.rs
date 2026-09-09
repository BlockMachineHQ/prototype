//! Shared pinned-Agave consensus exports and bm's adapted Tower selection.
//!
//! The historical consumer paths remain stable, but the six complete modules
//! execute runtime's implementation, also reexported by native core. Only
//! `tower_selection` remains adapted locally. SOURCE_MANIFEST.txt records current
//! source identities separately from the original vendoring origin;
//! DEPENDENCIES.md describes the source cut and validation boundary.

pub use solana_runtime::consensus::{
    SlotHashKey, heaviest_subtree_fork_choice, latest_validator_votes_for_frozen_banks,
    tower_vote_state, tree_diff, unfrozen_gossip_verified_vote_hashes, vote_stake_tracker,
};

#[rustfmt::skip]
#[allow(clippy::all)]
pub mod tower_selection;
