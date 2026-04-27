//! Stage 1 of the pipeline: download a full snapshot from a peer found via
//! gossip, then reconstruct a `Bank`/`BankForks` with our geyser notifier
//! wired in BEFORE load so the snapshot stream emits restore notifications.

pub mod fetch;
pub mod load;
