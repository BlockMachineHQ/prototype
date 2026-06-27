//! Vote extraction from deshredded block entries, WITHOUT an SVM, account store,
//! or address-lookup-table resolution. Replicated verbatim from
//! `bm_replay::oracle::vote_bank_hash_versioned` so the probe shares bm's exact
//! vote-parse semantics without pulling in the replay crate's SVM/store deps.

use solana_clock::Slot;
use solana_hash::Hash;
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey;
use solana_transaction::{Transaction, versioned::VersionedTransaction};
use solana_vote::vote_parser;

/// The `(vote_account, last_voted_slot, attested_bank_hash)` a vote transaction
/// carries, or `None` for a non-vote transaction. Extracted from a RAW
/// `VersionedTransaction` read out of a deshredded block WITHOUT sanitizing or
/// resolving address-lookup tables: a vote transaction always carries the vote
/// program + vote account in its STATIC account keys (votes never route the vote
/// account through a lookup table), so we pre-filter on the static program id and
/// hand the legacy form to agave's own `parse_vote_transaction`. v0 vote
/// transactions do not occur in practice (validators send legacy votes); we skip
/// them rather than fabricate an ALT context — a missed v0 vote can only *delay*
/// a confirmation, never corrupt one.
pub fn vote_bank_hash(tx: &VersionedTransaction) -> Option<(Pubkey, Slot, Hash)> {
    let message = &tx.message;
    let instruction = message.instructions().first()?;
    let program_id = message
        .static_account_keys()
        .get(usize::from(instruction.program_id_index))?;
    if !solana_sdk_ids::vote::check_id(program_id) {
        return None;
    }
    let VersionedMessage::Legacy(legacy_message) = message else {
        return None;
    };
    let legacy = Transaction {
        signatures: tx.signatures.clone(),
        message: legacy_message.clone(),
    };
    let (vote_account, vote, _switch_proof, _signature) =
        vote_parser::parse_vote_transaction(&legacy)?;
    let (slot, hash) = vote.last_voted_slot_hash()?;
    Some((vote_account, slot, hash))
}
