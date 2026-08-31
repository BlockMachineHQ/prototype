//! Smoke tests over the captured fixture samples from the 2026-08-31 A1
//! window (see `fixtures/captured/PROVENANCE.md`): records parse, fields
//! carry real mainnet shapes, and the vote stream is internally consistent
//! (monotone-ish slots at cluster cadence, roots at or below last-voted
//! slots).

use std::path::Path;

fn load_lines(name: &str) -> Vec<serde_json::Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/captured")
        .join(name);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path:?}: {e}"));
    text.lines()
        .map(|l| serde_json::from_str(l).expect("valid ndjson row"))
        .collect()
}

#[test]
fn captured_gossip_vote_sample_is_wellformed() {
    let votes = load_lines("a1-gossip-votes-sample.ndjson");
    assert!(
        votes.len() >= 1000,
        "expected a real sample, got {}",
        votes.len()
    );
    let mut distinct_voters = std::collections::HashSet::new();
    let mut in_window = 0usize;
    for v in &votes {
        let slot = v["slot"].as_u64().expect("slot");
        let root = v["root"].as_u64();
        let hash = v["hash"].as_str().expect("hash");
        // Real base58 bank hashes are 43-44 chars.
        assert!((43..=44).contains(&hash.len()), "bank hash shape: {hash}");
        if let Some(root) = root {
            assert!(root <= slot, "root {root} above last-voted slot {slot}");
        }
        distinct_voters.insert(v["from"].as_str().expect("from").to_string());
        // Window slots (epoch 1025, 2026-08-31 mainnet). CRDS pull
        // responses legitimately deliver stale historical votes from
        // long-idle validators, so only the bulk must be current.
        if (443_100_000..443_200_000).contains(&slot) {
            in_window += 1;
        }
    }
    assert!(
        in_window * 10 > votes.len() * 9,
        "expected >90% window slots, got {in_window}/{}",
        votes.len()
    );
    // A real cluster sample spans many validators, not one replayed vote.
    assert!(
        distinct_voters.len() >= 100,
        "expected broad voter coverage, got {}",
        distinct_voters.len()
    );
}

#[test]
fn captured_duplicate_shred_proofs_are_wellformed() {
    let dups = load_lines("a1-duplicate-shred-proofs-sample.ndjson");
    assert!(
        dups.len() >= 100,
        "expected a real sample, got {}",
        dups.len()
    );
    for d in &dups {
        assert!(d["slot"].as_u64().expect("slot") > 0);
        assert!(d["shred_index"].as_u64().expect("shred_index") < 100_000);
        assert!(d["chunk_len"].as_u64().expect("chunk_len") > 0);
        assert!(d["num_chunks"].as_u64().expect("num_chunks") >= 1);
        assert!(
            d["chunk_index"].as_u64().expect("chunk_index") < d["num_chunks"].as_u64().unwrap()
        );
    }
}
