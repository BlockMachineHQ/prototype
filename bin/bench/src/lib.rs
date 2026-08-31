//! `bm-bench` — head-to-head Yellowstone slot-stream bench.
//!
//! Subscribes to slot updates on two `geyser.Geyser` endpoints with one
//! identical request, observes both streams for a fixed window on the
//! bench's own monotonic clock, and reports per-status first-arrival deltas
//! (A − B) plus a head-to-head winner on a chosen primary status.
//!
//! Fairness contract: both endpoints receive byte-identical
//! `SubscribeRequest`s (a single slots filter with `interslot_updates:
//! true` — bm forwards `SLOT_PROCESSED` only with it, while Agave ignores
//! the unknown field), the window starts only once both streams are live,
//! and arrivals are stamped at the bench so a single host's clock compares
//! both. Server `created_at` timestamps span two hosts and their clock
//! skew, so they are never used for deltas.
//!
//! Status semantics differ between implementations: bm's `SLOT_CONFIRMED`
//! is its 52% duplicate-confirmation gate, not Solana `confirmed`, and
//! bm's single irreversible commit collapses Agave's processed/finalized
//! frontier distinction.

pub mod collect;
pub mod endpoint;
pub mod report;
pub mod status;
