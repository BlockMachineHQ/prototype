//! End-to-end conflict-classification test on a synthetic pcap: two real
//! shred versions of one slot (Agave `Shredder`-built merkle shreds with
//! different entries and chained roots) produce deduplicated, classified
//! conflict events; fan-out repeats and retransmissions produce none; and
//! the per-slot rollup joins conflict evidence with duplicate-shred proofs.

use bm_carve::{Stream, carve_bytes};
use bm_parity::conflict::{ConflictClass, ConflictClassifier, SlotConflictSummary, decode_capture};
use bm_parity::gossip_decode::classify_gossip_effects;
use protosol::protos::{GossipEffects, GossipMsg, gossip_msg};
use solana_entry::entry::Entry;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};
use solana_pubkey::Pubkey;

fn sll2_udp_record(
    ts_sec: u32,
    ts_usec: u32,
    src: [u8; 4],
    dst: [u8; 4],
    sport: u16,
    dport: u16,
    payload: &[u8],
) -> Vec<u8> {
    let mut rec = Vec::new();
    rec.extend_from_slice(&0x0800u16.to_be_bytes()); // ETH_P_IP
    rec.extend_from_slice(&0u16.to_be_bytes()); // reserved
    rec.extend_from_slice(&2u32.to_be_bytes()); // interface index
    rec.extend_from_slice(&1u16.to_be_bytes()); // ARPHRD_ETHER
    rec.push(0); // packet type: incoming
    rec.push(6); // link-layer address length
    rec.extend_from_slice(&[0xbc, 0x0f, 0xfe, 0x3d, 0xa3, 0xaa, 0, 0]);
    let udp_len = 8 + payload.len();
    let total_len = 20 + udp_len;
    rec.push(0x45);
    rec.push(0);
    rec.extend_from_slice(&(total_len as u16).to_be_bytes());
    rec.extend_from_slice(&0u16.to_be_bytes()); // id
    rec.extend_from_slice(&0u16.to_be_bytes()); // flags/frag
    rec.push(64); // ttl
    rec.push(17); // UDP
    rec.extend_from_slice(&0u16.to_be_bytes()); // checksum (unchecked)
    rec.extend_from_slice(&src);
    rec.extend_from_slice(&dst);
    rec.extend_from_slice(&sport.to_be_bytes());
    rec.extend_from_slice(&dport.to_be_bytes());
    rec.extend_from_slice(&(udp_len as u16).to_be_bytes());
    rec.extend_from_slice(&0u16.to_be_bytes());
    rec.extend_from_slice(payload);
    let mut out = Vec::new();
    out.extend_from_slice(&ts_sec.to_be_bytes());
    out.extend_from_slice(&ts_usec.to_be_bytes());
    out.extend_from_slice(&(rec.len() as u32).to_be_bytes());
    out.extend_from_slice(&(rec.len() as u32).to_be_bytes());
    out.extend_from_slice(&rec);
    out
}

fn pcap(records: &[Vec<u8>]) -> Vec<u8> {
    let mut out = vec![
        0xa1, 0xb2, 0xc3, 0xd4, 0, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0x00, 0x00, 0xff, 0xff, 0x00,
        0x00, 0x01, 0x14,
    ];
    for r in records {
        out.extend_from_slice(r);
    }
    out
}

fn entries(count: u64, seed: u64) -> Vec<Entry> {
    (0..count)
        .map(|i| Entry::new(&Hash::default(), seed + i, Vec::new()))
        .collect()
}

/// Build both shred versions of `slot`: `(data, coding)` per version, with
/// distinct entries and chained merkle roots so every payload differs.
fn shred_versions(slot: u64, parent: u64) -> [(Vec<Shred>, Vec<Shred>); 2] {
    let keypair = Keypair::new();
    let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
    let mut versions = Vec::new();
    for (i, count) in [3u64, 3u64].into_iter().enumerate() {
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries(count, 1_000 + 10 * i as u64),
            true,
            Hash::new_unique(), // distinct chained merkle root per version
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        versions.push((data, coding));
    }
    [versions.remove(0), versions.remove(0)]
}

#[test]
fn two_block_versions_yield_deduplicated_classified_conflicts() {
    let slot = 500u64;
    let parent = 499u64;
    let [(v1_data, v1_code), (v2_data, v2_code)] = shred_versions(slot, parent);
    assert!(!v1_data.is_empty() && !v2_data.is_empty());
    assert_eq!(v1_data.len(), v2_data.len(), "same shred-index space");

    let host = [10, 0, 0, 2];
    let turbine_peer = [141, 98, 219, 8];
    let repair_peer = [185, 199, 108, 153];
    let fanout_peer = [104, 28, 131, 90];

    let mut records = Vec::new();
    // Version 1 arrives via turbine.
    for shred in v1_data.iter().chain(&v1_code) {
        records.push(sll2_udp_record(
            1000,
            0,
            turbine_peer,
            host,
            39863,
            8001,
            shred.payload(),
        ));
    }
    // Version 2 arrives via repair (different peer, different bytes).
    let mut t = 0u32;
    for shred in v2_data.iter().chain(&v2_code) {
        t += 1;
        records.push(sll2_udp_record(
            1000,
            t,
            repair_peer,
            host,
            50000,
            9001,
            shred.payload(),
        ));
    }
    // Fan-out: the same version-2 data shred from two more peers — deduped.
    for (i, peer) in [fanout_peer, turbine_peer].into_iter().enumerate() {
        records.push(sll2_udp_record(
            1000,
            100 + i as u32,
            peer,
            host,
            (50001 + i) as u16,
            9001,
            v2_data[0].payload(),
        ));
    }
    // Repair-nonce shape: the same shred with 4 trailing nonce bytes — the
    // canonical slice parses it and the digest dedups against the unpadded
    // version (trailing bytes never reach the digest).
    let mut padded = v2_data[0].payload().to_vec();
    padded.extend_from_slice(&[0x2a, 0, 0, 0]);
    records.push(sll2_udp_record(
        1000,
        150,
        repair_peer,
        host,
        50020,
        9001,
        &padded,
    ));
    // Retransmission of the first version — same digest, no event.
    records.push(sll2_udp_record(
        1000,
        200,
        fanout_peer,
        host,
        39864,
        8001,
        v1_data[0].payload(),
    ));
    // A repair request (non-shred payload on the repair port).
    records.push(sll2_udp_record(
        1000,
        300,
        repair_peer,
        host,
        50010,
        9001,
        &[0xAB; 48],
    ));
    // Garbage gossip packet — a real decode failure.
    records.push(sll2_udp_record(
        1000,
        400,
        turbine_peer,
        host,
        8002,
        8002,
        &[0xEE; 64],
    ));

    let bytes = pcap(&records);
    let dir = std::env::temp_dir().join(format!("bm-parity-conflict-{slot}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let pcap_path = dir.join("synthetic.pcap");
    std::fs::write(&pcap_path, &bytes).unwrap();

    let counters = decode_capture(&pcap_path, &dir).unwrap();

    // Stream accounting with the failure split.
    let v1_total = (v1_data.len() + v1_code.len()) as u64;
    let v2_total = (v2_data.len() + v2_code.len()) as u64;
    assert_eq!(counters.turbine_shreds, v1_total + 1); // + retransmission
    assert_eq!(
        counters.repair_shreds,
        v2_total + 3, // + two fan-out repeats and the nonce-padded copy
    );
    assert_eq!(counters.shred_parse_failed, 0);
    assert_eq!(counters.repair_non_shred, 1);
    assert_eq!(counters.gossip_decode_failed, 1);
    assert_eq!(counters.gossip_non_push_pull, 0);

    // One event per version-2 shred (fan-out and retransmission deduped).
    assert_eq!(counters.conflict_events, v2_total);
    assert_eq!(counters.conflict_keys_data, v2_data.len() as u32);
    assert_eq!(counters.conflict_keys_code, v2_code.len() as u32);
    assert_eq!(counters.conflict_slots, 1);
    assert_eq!(counters.alt_digests_capped, 0);

    // Event lines carry the classification and version discriminators.
    let events_text =
        std::fs::read_to_string(dir.join("synthetic.shred_conflicts.ndjson")).unwrap();
    let events: Vec<serde_json::Value> = events_text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(events.len() as u64, v2_total);
    let data_events: Vec<_> = events
        .iter()
        .filter(|e| e["shred_type"] == "data")
        .collect();
    let code_events: Vec<_> = events
        .iter()
        .filter(|e| e["shred_type"] == "code")
        .collect();
    assert_eq!(data_events.len(), v2_data.len());
    assert_eq!(code_events.len(), v2_code.len());
    for e in &data_events {
        assert_eq!(e["class"], "data_conflict");
        assert_eq!(e["parent"], parent);
        assert!(e["merkle_root"].is_string());
        assert!(e["stream"].is_string());
    }
    let chained_roots: std::collections::HashSet<_> = data_events
        .iter()
        .map(|e| e["merkle_root"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(chained_roots.len(), 1, "one version-2 root");
    for e in &code_events {
        assert!(
            e["class"] == "code_same_fec" || e["class"] == "code_recomposed",
            "code conflict class: {}",
            e["class"]
        );
        assert!(e["parent"].is_null());
    }
    // Fan-out repeats never reappear.
    let srcs: std::collections::HashSet<_> = events
        .iter()
        .map(|e| e["src"].as_str().unwrap().to_string())
        .collect();
    assert!(srcs.len() <= v2_total as usize);

    // Per-slot rollup: every conflicted key has exactly two versions.
    let slots_text = std::fs::read_to_string(dir.join("synthetic.conflict_slots.ndjson")).unwrap();
    let slots: Vec<SlotConflictSummary> = slots_text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(slots.len(), 1);
    let s = &slots[0];
    assert_eq!(s.slot, slot);
    assert_eq!(s.data_conflict_keys, v2_data.len() as u32);
    assert_eq!(s.code_conflict_keys, v2_code.len() as u32);
    assert_eq!(s.data_two_version_keys, s.data_conflict_keys);
    assert_eq!(s.data_many_version_keys, 0);
    assert_eq!(s.conflict_events, v2_total);
    assert_eq!(s.dup_proofs, 0);
    assert!(!s.proof_backed);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn direction_aware_decode_excludes_host_outbound_and_mines_misdirected_shreds() {
    let slot = 700u64;
    let parent = 699u64;
    let [(v1_data, _), (v2_data, _)] = shred_versions(slot, parent);
    let host = [10, 0, 0, 2];
    let f1 = [159, 195, 49, 63];
    let peer = [141, 98, 219, 8];

    let mut records = Vec::new();
    // Inbound version-1 shreds correctly addressed to the shred port.
    for shred in &v1_data {
        records.push(sll2_udp_record(
            2000,
            0,
            peer,
            host,
            1,
            8001,
            shred.payload(),
        ));
    }
    // The host's OWN outbound gossip to a peer's gossip port (peer port
    // 8001): must not count as turbine traffic.
    records.push(sll2_udp_record(
        2000,
        1,
        host,
        peer,
        8002,
        8001,
        &[0xEE; 900],
    ));
    // A misdirected shred feed on the gossip port: version 2 arriving at
    // udp/8002 — mined as a conflict against version 1, counted as
    // misdirected rather than a gossip decode failure. Source port 8001 makes
    // the symmetric carve heuristic disagree with the destination-aware stream.
    records.push(sll2_udp_record(
        2000,
        2,
        f1,
        host,
        8001,
        8002,
        v2_data[0].payload(),
    ));
    // A genuine inbound gossip failure stays a failure.
    records.push(sll2_udp_record(
        2000,
        3,
        peer,
        host,
        8002,
        8002,
        &[0x99; 64],
    ));
    // A peer's gossip sourced from ITS udp/8001 to our gossip port:
    // destination-port classification must keep it gossip, not turbine.
    records.push(sll2_udp_record(
        2000,
        4,
        peer,
        host,
        8001,
        8002,
        &[0x77; 64],
    ));

    let bytes = pcap(&records);
    let dir = std::env::temp_dir().join(format!("bm-parity-conflict-dir-{slot}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let pcap_path = dir.join("direction.pcap");
    std::fs::write(&pcap_path, &bytes).unwrap();

    let opts = bm_parity::conflict::DecodeOptions { host: Some(host) };
    let counters = bm_parity::conflict::decode_capture_opts(&pcap_path, &dir, &opts).unwrap();

    assert_eq!(counters.host_outbound, 1);
    assert_eq!(counters.turbine_shreds, v1_data.len() as u64);
    assert_eq!(counters.shred_parse_failed, 0);
    assert_eq!(counters.misdirected_shreds, 1);
    assert_eq!(counters.gossip_decode_failed, 2);
    // The misdirected version-2 shred conflicts with version 1.
    assert_eq!(counters.conflict_events, 1);
    assert_eq!(counters.conflict_keys_data, 1);
    let events_text =
        std::fs::read_to_string(dir.join("direction.shred_conflicts.ndjson")).unwrap();
    let event: serde_json::Value =
        serde_json::from_str(events_text.lines().next().unwrap()).unwrap();
    assert_eq!(event["class"], "data_conflict");
    assert_eq!(event["stream"], "Gossip");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn direction_aware_repair_overrides_symmetric_shred_source_port() {
    let [(v1, _), (v2, _)] = shred_versions(701, 700);
    let host = [10, 0, 0, 2];
    let peer = [10, 0, 0, 3];
    let records = vec![
        sll2_udp_record(2000, 0, peer, host, 8001, 9001, v1[0].payload()),
        sll2_udp_record(2000, 1, peer, host, 8001, 9001, v2[0].payload()),
        sll2_udp_record(2000, 2, peer, host, 8001, 9001, &[0xAB; 48]),
    ];
    let dir = std::env::temp_dir().join("bm-parity-conflict-repair-direction-701");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("repair.pcap");
    std::fs::write(&path, pcap(&records)).unwrap();
    let opts = bm_parity::conflict::DecodeOptions { host: Some(host) };
    let counters = bm_parity::conflict::decode_capture_opts(&path, &dir, &opts).unwrap();
    assert_eq!(counters.repair_shreds, 2);
    assert_eq!(counters.turbine_shreds, 0);
    assert_eq!(counters.repair_non_shred, 1);
    assert_eq!(counters.shred_parse_failed, 0);
    assert_eq!(counters.conflict_events, 1);
    let text = std::fs::read_to_string(dir.join("repair.shred_conflicts.ndjson")).unwrap();
    let event: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(event["stream"], "Repair");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn duplicate_shred_proofs_join_per_slot_and_back_data_conflicts() {
    let slot = 600u64;
    let parent = 599u64;
    let [(v1_data, _), (v2_data, _)] = shred_versions(slot, parent);

    let mut classifier = ConflictClassifier::default();
    classifier.counters.packets = 2;
    // First version seen: no event yet.
    assert!(
        classifier
            .on_shred(&v1_data[0], Stream::Shred, [1, 1, 1, 1], 1)
            .is_none()
    );
    let event = classifier
        .on_shred(&v2_data[0], Stream::Repair, [2, 2, 2, 2], 2)
        .unwrap();
    assert_eq!(event.class, ConflictClass::DataConflict);

    let proof = bm_parity::gossip_decode::DuplicateShredRecord {
        from: Pubkey::new_unique(),
        wallclock: 0,
        slot,
        shred_index: 0,
        shred_type: 0b1010_0101,
        num_chunks: 7,
        chunk_index: 0,
        chunk: vec![0x42; 900],
    };
    classifier.on_dup_proof(&proof);
    let proof2 = bm_parity::gossip_decode::DuplicateShredRecord {
        from: Pubkey::new_unique(),
        chunk: vec![0x43; 400],
        ..proof
    };
    classifier.on_dup_proof(&proof2);
    // A proof for a different slot stays in its own rollup row.
    let other_slot = bm_parity::gossip_decode::DuplicateShredRecord {
        slot: slot + 1,
        ..proof
    };
    classifier.on_dup_proof(&other_slot);

    let (summaries, counters) = classifier.finish();
    let s: Vec<&SlotConflictSummary> = summaries.iter().filter(|s| s.slot == slot).collect();
    assert_eq!(s.len(), 1);
    let s = s[0];
    assert_eq!(s.data_conflict_keys, 1);
    assert_eq!(s.dup_proofs, 2);
    assert_eq!(s.dup_proof_distinct_from, 2);
    assert_eq!(s.dup_proof_chunk_bytes, 1_300);
    assert_eq!(s.dup_proof_max_chunks, 7);
    assert!(s.proof_backed);
    assert_eq!(counters.proof_backed_data_conflict_slots, 1);
    assert_eq!(counters.dup_proof_slots, 2);
    assert_eq!(counters.conflict_events, 1);
}

#[test]
fn gossip_effects_classification_splits_non_push_pull_from_invalid() {
    // A valid packet carrying a ping: legitimate gossip, not a failure.
    let ping = GossipEffects {
        valid: true,
        msg: Some(GossipMsg {
            msg: Some(gossip_msg::Msg::Ping(protosol::protos::GossipPing {
                from: vec![0; 32],
                token: vec![1; 32],
                signature: vec![2; 64],
            })),
        }),
    };
    assert_eq!(
        classify_gossip_effects(ping),
        bm_parity::gossip_decode::DecodedGossip::NonPushPull
    );

    // A packet that fails validation is a real decode failure.
    assert_eq!(
        classify_gossip_effects(GossipEffects {
            valid: false,
            msg: None,
        }),
        bm_parity::gossip_decode::DecodedGossip::Invalid
    );
}

#[test]
fn synthetic_pcap_roundtrips_through_carve() {
    // Guard: the synthetic records the conflict tests rely on still parse
    // as the streams they were built as.
    let host = [10, 0, 0, 2];
    let peer = [141, 98, 219, 8];
    let records = vec![
        sll2_udp_record(1, 0, peer, host, 1, 8001, &[0xAA; 64]),
        sll2_udp_record(1, 1, peer, host, 2, 9001, &[0xBB; 64]),
        sll2_udp_record(1, 2, peer, host, 3, 8002, &[0xCC; 64]),
    ];
    let summary = carve_bytes(&pcap(&records), "streams.pcap").unwrap();
    assert_eq!(summary.packets[0].stream, Stream::Shred);
    assert_eq!(summary.packets[1].stream, Stream::Repair);
    assert_eq!(summary.packets[2].stream, Stream::Gossip);
}
