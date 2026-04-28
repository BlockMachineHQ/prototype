//! Stage 1 of the pipeline: download a full (and optionally incremental)
//! snapshot archive from a peer found via gossip. Parsing the archive into
//! the in-memory `AccountStore` lives in `state::snapshot_loader`.

pub mod fetch;
