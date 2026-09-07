//! # bm-parity - pinned consensus algorithms and transition evidence
//!
//! Implements the algorithm tier of the [Agave observer-bank parity design]
//! (docs/design/agave-observer-bank-parity.md, "Phase 0"): vendored
//! pinned-Agave consensus modules run their upstream unit tests where
//! interfaces permit. Synthetic HSF fixtures cover sibling banks, exact-hash
//! votes and duplicate versions. Vote-tally differential tests compare bm's
//! `SlotConfirm` with the pinned `VoteStakeTracker`.
//!
//! The replay shadow selector consumes the vendored HSF and Tower leaves;
//! this crate also provides algorithm and transition-evidence harnesses.
//! Source-cut and runtime acceptance are separate: `DEPENDENCIES.md` records
//! the implemented cut and adaptations, and `SOURCE_MANIFEST.txt` pins the
//! exact upstream source identities. Neither document claims a gate pass.
//!
//! ## Vendoring policy
//!
//! Every file under [`vendored`] carries a provenance header naming the
//! pinned BlockMachineHQ/Agave revision (`3e51643`) and source path, plus the
//! adaptations from upstream (see [`vendored`] for the common rules).
//! Complete-module bodies and adapted progress/assembly projections have
//! distinct provenance guarantees, enforced by source and algorithm tests.
//!
//! ## Differential contract
//!
//! `bm_shred::vote_tally` remains under differential test at the exact 52%
//! duplicate and >2/3 optimistic-confirmation thresholds. It is not a custom
//! replay-selection gate.
//!
//! HSF fixtures declare a topology, stake table and ordered vote stream, then
//! assert explicit vendored-algorithm expectations. There is no separate bm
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
