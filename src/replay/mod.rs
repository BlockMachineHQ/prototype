//! SVM-direct replay layer (D9 / MS4).
//!
//! Drives `solana-svm::TransactionBatchProcessor` against
//! `state::store::AccountStore`. No `Bank`, no `BankForks`, no `AccountsDb`.
//! See `docs/business-plan.md` D9 and `docs/stages.md` MS4 for context.

pub mod alt;
pub mod callback;
pub mod demo;
pub mod driver;
pub mod feed;

pub use driver::{LAMPORTS_PER_SIGNATURE, ReplayDriver, SingleForkGraph};
pub use feed::SvmFeed;
