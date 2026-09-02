//! Algorithm-tier differential: every fixture under `fixtures/` is replayed
//! through the vendored pinned-Agave modules and bm's ports, with per-step
//! subtree-weight equality asserted inside [`bm_parity::fixtures::run`] and
//! final expectations asserted here.
//!
//! Upstream unit tests for the vendored modules (`vote_stake_tracker`,
//! `latest_validator_votes_for_frozen_banks`) run as part of this crate's
//! normal `#[cfg(test)]` compilation; the vendored HSF's upstream test module
//! is excluded with the core cut (see the module header) and its pure core
//! is covered by these fixtures instead.

use bm_parity::fixtures::{Fixture, run};

fn load(name: &str) -> Fixture {
    let path = format!("{}/fixtures/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("parse {path}: {e}"))
}

fn fixture_names() -> Vec<&'static str> {
    vec![
        "linear-chain-descendant-votes",
        "sibling-fork-defection-latch",
        "equal-weight-lower-slot-tiebreak",
        "vote-movement-subtract-on-change",
        "duplicate-slot-versions-hsf-only",
    ]
}

#[test]
fn differential_fixtures() {
    for name in fixture_names() {
        let fixture = load(name);
        let outcome = run(&fixture);

        assert_eq!(
            outcome.hsf.best_overall_slot().0,
            fixture.expect.hsf_best_overall_slot,
            "fixture {}: hsf best_overall_slot",
            fixture.id
        );
        for (key, expected) in &fixture.expect.hsf_subtree {
            let (slot, hash) = key
                .split_once(':')
                .unwrap_or_else(|| panic!("fixture {}: bad subtree key {key}", fixture.id));
            let got = outcome
                .hsf
                .stake_voted_subtree(&(
                    slot.parse().unwrap(),
                    bm_parity::fixtures::version_hash(hash.parse().unwrap()),
                ))
                .unwrap_or_else(|| panic!("fixture {}: key {key} missing", fixture.id));
            assert_eq!(got, *expected, "fixture {}: hsf subtree {key}", fixture.id);
        }

        if fixture.expect.bm_skip {
            assert!(
                outcome.bm.is_none(),
                "fixture {}: bm_skip must not drive bm",
                fixture.id
            );
            continue;
        }
        let bm = outcome.bm.as_ref().unwrap();
        assert_eq!(
            bm.confirmed_chain_from_root(),
            fixture.expect.bm_confirmed_chain,
            "fixture {}: bm confirmed chain",
            fixture.id
        );
        if let Some(expected_tip) = fixture.expect.bm_heaviest_tip {
            assert_eq!(
                bm.heaviest_tip(),
                expected_tip,
                "fixture {}: bm heaviest tip",
                fixture.id
            );
        }
    }
}
