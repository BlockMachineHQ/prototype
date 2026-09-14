//! Native Agave Bank replay with BM storage, ingress and fanout ownership.

pub mod bridge;
pub mod commitment;
pub mod driver;
/// Native Bank execution and root ownership used by `driver`.
pub mod execution;
pub mod feed;
pub mod gossip;
pub mod ingress;
pub mod live;
pub mod metrics;
pub mod policy;

/// Signed transport batch. Native consensus owns signature, signer, root and
/// epoch intake; preserving the complete transaction preserves native ordering.
pub type GossipVoteBatch = Vec<solana_transaction::Transaction>;

pub use live::{forward_prefilter_max, spawn_spool_collector};
