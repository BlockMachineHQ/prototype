//! Per-slot distinct-voter stake tally — agave's `VoteStakeTracker`
//! (`core/src/consensus/vote_stake_tracker.rs`) reduced to one slot. Shared by
//! the replay-fidelity oracle (`bm_replay::oracle`) and vote-driven fork choice
//! (`bm_shred::fork_choice`). The shared cutoff calculation lives in `bm_epoch`.

pub use bm_epoch::{SlotConfirm, VoteOutcome};
