//! Paired-checkout fixture harness for the production account backend source.
// Keep the paired dependency graph isolated while exercising the exact same
// implementation as the production workspace.
#[path = "../../../lib/native-store/src/lib.rs"]
mod backend;
pub use backend::*;
