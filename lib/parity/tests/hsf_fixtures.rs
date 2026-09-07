//! Algorithm-tier fixtures for vendored pinned-Agave HSF, with explicit
//! subtree-weight and selection expectations. This is not an independent
//! runtime differential or a comparison against a custom bm fork choice.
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
        "sibling-fork-defection",
        "equal-weight-lower-slot-tiebreak",
        "vote-movement-subtract-on-change",
        "duplicate-slot-versions-hsf-only",
    ]
}

#[test]
fn hsf_fixtures() {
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
    }
}

#[test]
fn sibling_defection_moves_stake_at_each_step() {
    let outcome = run(&load("sibling-fork-defection"));
    assert_eq!(outcome.hsf_steps.len(), 12);
    for (index, step) in outcome.hsf_steps.iter().enumerate() {
        let (old, new) = if index < 6 {
            ((index as u64 + 1) * 10, 0)
        } else {
            ((11 - index as u64) * 10, (index as u64 - 5) * 10)
        };
        assert_eq!(step["101:1"], old);
        assert_eq!(step["102:1"], new);
        assert_eq!(step["100:0"], old + new);
    }
}
