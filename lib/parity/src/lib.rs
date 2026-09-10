//! # bm-parity - pinned consensus algorithms and transition evidence
//!
//! Implements the algorithm tier of the [Agave observer-bank parity design]
//! (docs/design/agave-observer-bank-parity.md, "Phase 0"): shared pinned-Agave
//! runtime consensus and locally adapted Tower selection. Public-contract
//! integration tests and synthetic HSF fixtures cover sibling banks, exact-hash
//! votes and duplicate versions. Vote-tally differential tests compare bm's
//! `SlotConfirm` with the pinned `VoteStakeTracker`.
//!
//! The replay shadow selector consumes runtime HSF and adapted Tower selection;
//! this crate also provides algorithm and transition-evidence harnesses.
//! Source-cut and runtime acceptance are separate: `DEPENDENCIES.md` records
//! the implemented cut and adaptations, and `SOURCE_MANIFEST.txt` pins the
//! exact upstream source identities. Neither document claims a gate pass.
//!
//! ## Source policy
//!
//! [`vendored`] preserves historical consumer paths through runtime reexports.
//! Only Tower selection retains an adapted local body and origin header.
//! Current runtime implementations, native core reexports and adapted Tower
//! projections have distinct provenance checks. Native dependency unit tests
//! stay upstream and are not executed by bm's gate.
//!
//! ## Differential contract
//!
//! `bm_shred::vote_tally` remains under differential test at the exact 52%
//! duplicate and >2/3 optimistic-confirmation thresholds. It is not a custom
//! replay-selection gate.
//!
//! HSF fixtures declare a topology, stake table and ordered vote stream, then
//! assert explicit native-algorithm expectations. There is no separate bm
//! fork-choice implementation or BM-vs-Agave HSF baseline in this harness.
//! These synthetic tests do not establish independent runtime parity acceptance.

pub mod conflict;
pub mod fixtures;
pub mod gossip_decode;
pub mod stake_table;
pub mod trace;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod vendored;
