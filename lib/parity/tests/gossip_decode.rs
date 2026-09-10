//! Gossip vote decode roundtrip: build a real signed TowerSync vote
//! transaction (the shape mainnet gossip votes carry), push it through the
//! wincode-transaction + protosol extraction path, and assert the full
//! `(voter, slot, hash, root)` recovery bm's runtime listener discards.

use bm_parity::gossip_decode::{DecodedGossip, decode_gossip_packet_detail, extract_records};
use protosol::protos::{GossipCrdsData, GossipCrdsValue, gossip_crds_data};
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_signer::Signer;
use solana_transaction::Transaction;
use solana_vote::vote_transaction::new_tower_sync_transaction;
use solana_vote_program::vote_state::TowerSync;

#[test]
fn detail_decode_distinguishes_non_push_pull_from_invalid_wire() {
    // Pinned gossip/src/protocol.rs::Protocol::PingMessage is variant 4,
    // with Ping<32>. Serialize the native payload behind its wire discriminant.
    let ping = solana_gossip::ping_pong::Ping::new([7u8; 32], &Keypair::new());
    let wire = wincode::serialize(&(4u32, ping)).unwrap();
    assert_eq!(
        decode_gossip_packet_detail(&wire),
        DecodedGossip::NonPushPull
    );
    assert_eq!(
        decode_gossip_packet_detail(&wire[..wire.len() - 1]),
        DecodedGossip::Invalid
    );
    assert_eq!(decode_gossip_packet_detail(&[]), DecodedGossip::Invalid);
}

#[test]
fn tower_sync_vote_recovers_slot_hash_and_root() {
    let node = Keypair::new();
    let vote_account = Keypair::new();
    let authorized_voter = Keypair::new();
    let bank_hash = Hash::new_unique();

    let mut tower = TowerSync::new_from_slot(443_182_500, bank_hash);
    tower.root = Some(443_182_400);
    let tx: Transaction = new_tower_sync_transaction(
        tower,
        Hash::new_unique(), // recent blockhash
        &node,
        &vote_account,
        &authorized_voter,
        None, // no switch proof
    );

    let tx_bytes = wincode::serialize(&tx).expect("wincode serialize vote tx");
    let value = GossipCrdsValue {
        signature: vec![0u8; 64], // carving does not verify signatures
        data: Some(GossipCrdsData {
            data: Some(gossip_crds_data::Data::Vote(protosol::protos::GossipVote {
                index: 0,
                from: node.pubkey().to_bytes().to_vec(),
                wallclock: 1_788_188_880,
                transaction: tx_bytes,
            })),
        }),
    };

    let (votes, dups) = extract_records(&[value]);
    assert!(dups.is_empty());
    let vote = votes.first().expect("vote extracted");
    assert_eq!(vote.from, node.pubkey());
    assert_eq!(vote.vote_account, vote_account.pubkey());
    assert_eq!(vote.slot, 443_182_500);
    assert_eq!(vote.hash, bank_hash);
    assert_eq!(vote.root, Some(443_182_400));
    assert_eq!(vote.wallclock, 1_788_188_880);
}
