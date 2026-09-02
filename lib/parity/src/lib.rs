//! # bm-parity — Phase 0 algorithm-tier differential harness
//!
//! Implements the algorithm tier of the [Agave observer-bank parity design]
//! (docs/design/agave-observer-bank-parity.md, "Phase 0"): vendored
//! pinned-Agave consensus modules run their upstream unit tests where
//! interfaces permit, and shared synthetic fixtures (sibling banks, votes
//! with hashes and roots, duplicate hashes, root transitions) drive both the
//! vendored modules and bm's re-implemented ports with identical inputs,
//! asserting identical state transitions.
//!
//! This crate is a **test and evidence surface only**. Nothing here is wired
//! into the bm runtime. It is also **not** the final vendored cut: open
//! review gate 6 (operator decision on the exact vendored source cut) owns
//! that; [`DEPENDENCIES.md`](../DEPENDENCIES.md) records the compile-level
//! dependency findings this cut produced.
//!
//! ## Vendoring policy
//!
//! Every file under [`vendored`] carries a provenance header naming the
//! pinned BlockMachineHQ/Agave revision (`3e51643`) and source path, plus the
//! exact deviations from upstream (see [`vendored`] for the common rules:
//! verbatim body text, `#[rustfmt::skip]`, module-level clippy exemption,
//! every cut or import change marked inline with `[bm-parity]`).
//!
//! ## Differential contract
//!
//! bm's ports under differential test:
//!
//! - `bm_shred::fork_choice` — reduced `HeaviestSubtreeForkChoice` port
//!   (slot-keyed, hash-agnostic, plus bm's 52% confirmation latch);
//! - `bm_shred::vote_tally` — `VoteStakeTracker` reduced to one slot and
//!   re-expressed at the 52% duplicate threshold.
//!
//! Fixtures in [`fixtures`](../fixtures) declare a fork topology, a stake
//! table, and an ordered vote stream. The runner replays them through both
//! engines and asserts per-step subtree-weight equality (when the fixture
//! stays within bm's slot-only identity model) plus explicit final
//! expectations for each engine. Semantic differences that are documented
//! product decisions (bm's confirmation latch, bm's inability to represent
//! conflicting block versions — STATUS P0-10) are asserted as expected
//! divergences, never silently ignored.

pub mod conflict;
pub mod fixtures;
pub mod gossip_decode;
pub mod stake_table;
pub mod trace;
#[rustfmt::skip]
#[allow(clippy::all)]
pub mod vendored;
