//! Gossip packet decoding for Phase 0 fixture carving: recover the full
//! `(voter, slot, bank hash, root)` vote state that bm's runtime listener
//! discards, plus the cluster's `DuplicateShred` proofs, from raw captured
//! gossip payloads.
//!
//! Wire path: `solana_gossip::gossip_decode_to_effects` (public behind the
//! `conformance` feature; see DEPENDENCIES.md for why this beats mirroring
//! the `pub(crate)` Protocol surface) yields protosol structs whose
//! `GossipVote.transaction` bytes are a wincode-serialized
//! [`Transaction`]; `solana_vote::vote_parser::parse_vote_transaction` then
//! yields the parsed vote with `last_voted_slot_hash()` and the proposed
//! root. Records are **unverified** at carve time (signature verification
//! is offline tooling's choice); bm's runtime path verifies before use.

use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_transaction::Transaction;
use solana_vote::vote_parser::parse_vote_transaction;
use solana_vote::vote_transaction::VoteTransaction;

use protosol::protos::{GossipCrdsValue, GossipEffects, gossip_crds_data, gossip_msg::Msg};

/// One recovered gossip vote with the full state bm's listener drops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipVoteRecord {
    /// Node identity that signed the CRDS value.
    pub from: Pubkey,
    /// Vote account the transaction writes.
    pub vote_account: Pubkey,
    /// Last-voted slot.
    pub slot: Slot,
    /// Attested bank hash for `slot`.
    pub hash: Hash,
    /// Proposed root (TowerSync / VoteStateUpdate), if any.
    pub root: Option<Slot>,
    /// Origin wallclock from the CRDS value.
    pub wallclock: u64,
}

/// One cluster-disseminated duplicate-shred proof (a `CrdsData::
/// DuplicateShred` value): evidence that some validator observed two
/// versions of `(slot, shred_index)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateShredRecord {
    pub from: Pubkey,
    pub wallclock: u64,
    pub slot: Slot,
    pub shred_index: u32,
    /// Wire discriminant of the shred type in the proof.
    pub shred_type: u32,
    pub num_chunks: u32,
    pub chunk_index: u32,
    pub chunk: Vec<u8>,
}

/// Outcome of decoding one captured gossip payload: the push/pull CRDS
/// values, a valid packet carrying some other message (ping, pong, prune,
/// pull request — not decode failures), or an invalid payload.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodedGossip {
    Values(Vec<GossipCrdsValue>),
    NonPushPull,
    Invalid,
}

/// Classify decoded gossip effects. Split out from the byte-level entry
/// point so the push/pull-versus-other-versus-invalid mapping is testable
/// without crafting signed wire packets.
pub fn classify_gossip_effects(effects: GossipEffects) -> DecodedGossip {
    if !effects.valid {
        return DecodedGossip::Invalid;
    }
    let Some(msg) = effects.msg.and_then(|m| m.msg) else {
        return DecodedGossip::Invalid;
    };
    match msg {
        Msg::PushMessage(m) => DecodedGossip::Values(m.values),
        Msg::PullResponse(m) => DecodedGossip::Values(m.values),
        _ => DecodedGossip::NonPushPull,
    }
}

/// Decode one captured gossip payload into its CRDS values. Returns `None`
/// for invalid payloads or non-push/pull messages (pings, prunes).
pub fn decode_gossip_packet(payload: &[u8]) -> Option<Vec<GossipCrdsValue>> {
    match decode_gossip_packet_detail(payload) {
        DecodedGossip::Values(values) => Some(values),
        _ => None,
    }
}

/// Byte-level decode with the failure reason split: pings/prunes/pull
/// requests are legitimate non-push/pull gossip traffic, not decode
/// failures (the pre-split counter overcounted them).
pub fn decode_gossip_packet_detail(payload: &[u8]) -> DecodedGossip {
    let effects: GossipEffects = solana_gossip::gossip_decode_to_effects(payload);
    classify_gossip_effects(effects)
}

/// Extract vote records and duplicate-shred proofs from decoded CRDS
/// values. Unparseable entries are skipped (carving is offline analysis of
/// untrusted network data).
pub fn extract_records(
    values: &[GossipCrdsValue],
) -> (Vec<GossipVoteRecord>, Vec<DuplicateShredRecord>) {
    let mut votes = Vec::new();
    let mut dup_shreds = Vec::new();
    for value in values {
        let Some(data) = &value.data else { continue };
        match &data.data {
            Some(gossip_crds_data::Data::Vote(vote)) => {
                let Ok(from) = Pubkey::try_from(vote.from.as_slice()) else {
                    continue;
                };
                let Ok(tx) = wincode::deserialize::<Transaction>(&vote.transaction) else {
                    continue;
                };
                let Some((vote_account, vote_tx, _switch_proof, _signature)) =
                    parse_vote_transaction(&tx)
                else {
                    continue;
                };
                let Some((slot, hash)) = vote_tx.last_voted_slot_hash() else {
                    continue;
                };
                let root = match &vote_tx {
                    VoteTransaction::Vote(_) => None,
                    VoteTransaction::VoteStateUpdate(v)
                    | VoteTransaction::CompactVoteStateUpdate(v) => v.root,
                    VoteTransaction::TowerSync(t) => t.root,
                };
                votes.push(GossipVoteRecord {
                    from,
                    vote_account,
                    slot,
                    hash,
                    root,
                    wallclock: vote.wallclock,
                });
            }
            Some(gossip_crds_data::Data::DuplicateShred(dup)) => {
                let Ok(from) = Pubkey::try_from(dup.from.as_slice()) else {
                    continue;
                };
                dup_shreds.push(DuplicateShredRecord {
                    from,
                    wallclock: dup.wallclock,
                    slot: dup.slot,
                    shred_index: dup.shred_index,
                    shred_type: dup.shred_type,
                    num_chunks: dup.num_chunks,
                    chunk_index: dup.chunk_index,
                    chunk: dup.chunk.clone(),
                });
            }
            _ => {}
        }
    }
    (votes, dup_shreds)
}
