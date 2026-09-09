//! Vendored pinned-Agave consensus modules.
//!
//! [bm-parity] Common rules for every file in this module:
//!
//! - Original source: BlockMachineHQ/agave git revision
//!   `3e516432e5d4029c16ee88c59a9bda02e997cb5a` (upstream Agave
//!   `v4.2.1 @ c4b48df` plus bm's Bank-free `shred::recover` export).
//!   SOURCE_MANIFEST.txt separately records the currently resolved fork;
//!   provenance tests check these source blobs against that Cargo dependency.
//! - Complete-module bodies are unchanged except for enumerated adaptations;
//!   Tower assembly/progress are adapted projections, not verbatim modules.
//!   DEPENDENCIES.md and SOURCE_MANIFEST.txt own the exact cut, allowed
//!   adaptations and source identities; headers route to those distinctions.
//! - Upstream `#[cfg(test)]` unit tests are preserved where their interfaces
//!   permit; where a test module requires upstream test infrastructure that
//!   is not vendored (e.g. `core/src/vote_simulator.rs`, `Bank` fixtures),
//!   the module is excluded and that fact is recorded in the header and in
//!   DEPENDENCIES.md.
//! - Files are `#[rustfmt::skip]` and clippy-exempt: upstream formatting and
//!   lint baselines differ from bm's; correctness here is enforced by the
//!   preserved upstream tests and the differential runner, not by house
//!   style lints.

#[rustfmt::skip]
#[allow(clippy::all)]
pub mod heaviest_subtree_fork_choice;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod latest_validator_votes_for_frozen_banks;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod tower_selection;
pub mod tower_vote_state;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod tree_diff;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod unfrozen_gossip_verified_vote_hashes;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod vote_stake_tracker;
