//! Run against the actual Cargo source, not a copied reference implementation.
//! This verifies source identity and retained bodies; adapted assembly is
//! algorithm-tested separately and still requires independent runtime evidence.
use std::{collections::HashMap, env, fs, path::PathBuf, process::Command};

const REVISION: &str = "3e516432e5d4029c16ee88c59a9bda02e997cb5a";

fn source_root() -> PathBuf {
    let cargo = env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env::var_os("HOME").expect("HOME or CARGO_HOME")).join(".cargo")
        });
    for repo in fs::read_dir(cargo.join("git/checkouts")).expect("Cargo git checkouts") {
        let repo = repo.unwrap().path();
        if !repo.is_dir() {
            continue;
        }
        for checkout in fs::read_dir(repo).unwrap() {
            let checkout = checkout.unwrap().path();
            if !checkout.join("core/src/consensus.rs").is_file() {
                continue;
            }
            let revision = Command::new("git")
                .current_dir(&checkout)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap();
            if revision.status.success()
                && String::from_utf8(revision.stdout).unwrap().trim() == REVISION
            {
                return checkout;
            }
        }
    }
    panic!("missing matching pinned Agave Cargo checkout {REVISION}");
}

fn compact(source: &str) -> String {
    source.chars().filter(|c| !c.is_whitespace()).collect()
}

// The retained source functions have balanced braces (including their comments
// and format strings). Compare bodies, not re-homed signatures/import paths.
fn body<'a>(source: &'a str, name: &str, occurrence: usize) -> &'a str {
    let prefix = format!("fn {name}");
    let start = source
        .match_indices(&prefix)
        .filter(|(offset, _)| {
            matches!(
                source.as_bytes().get(offset + prefix.len()),
                Some(b'(' | b'<')
            )
        })
        .nth(occurrence)
        .unwrap_or_else(|| panic!("missing {name} #{occurrence}"))
        .0;
    let start = start + source[start..].find('{').unwrap();
    let mut depth = 0;
    for (offset, byte) in source[start..].bytes().enumerate() {
        match byte {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return &source[start..=start + offset];
                }
            }
            _ => {}
        }
    }
    panic!("unbalanced source body: {name}");
}

#[test]
fn source_manifest_and_verbatim_leaf_bodies_match_cargo_pin() {
    let root = source_root();
    for line in include_str!("../SOURCE_MANIFEST.txt")
        .lines()
        .filter(|l| !l.starts_with('#'))
    {
        let (hash, path) = line.split_once(' ').unwrap();
        let output = Command::new("git")
            .current_dir(&root)
            .args(["hash-object", "--", path])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            hash,
            "source changed: {path}"
        );
    }
    let local = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/vendored");
    for (name, source_path) in [
        ("tree_diff", "core/src/consensus/tree_diff.rs"),
        ("tower_vote_state", "core/src/consensus/tower_vote_state.rs"),
        (
            "vote_stake_tracker",
            "core/src/consensus/vote_stake_tracker.rs",
        ),
        (
            "latest_validator_votes_for_frozen_banks",
            "core/src/consensus/latest_validator_votes_for_frozen_banks.rs",
        ),
        (
            "unfrozen_gossip_verified_vote_hashes",
            "core/src/unfrozen_gossip_verified_vote_hashes.rs",
        ),
    ] {
        let mut upstream = fs::read_to_string(root.join(source_path))
            .unwrap()
            .replace("crate::consensus::", "crate::vendored::");
        if name == "unfrozen_gossip_verified_vote_hashes" {
            upstream = upstream.replace("pub(crate) fn add_vote(", "pub fn add_vote(");
        }
        let vendored = fs::read_to_string(local.join(format!("{name}.rs"))).unwrap();
        let body_start = vendored.find("\nuse ").unwrap() + 1;
        assert_eq!(
            &vendored[body_start..],
            upstream,
            "unrecorded adaptation in {name}"
        );
    }
}

#[test]
fn every_retained_hsf_function_body_matches_pinned_source() {
    let root = source_root();
    let upstream =
        fs::read_to_string(root.join("core/src/consensus/heaviest_subtree_fork_choice.rs"))
            .unwrap();
    let local = include_str!("../src/vendored/heaviest_subtree_fork_choice.rs");
    let mut occurrences = HashMap::new();
    for line in local
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with("fn ") || l.starts_with("pub fn "))
    {
        let name = line
            .split_once("fn ")
            .unwrap()
            .1
            .split(['(', '<'])
            .next()
            .unwrap();
        let occurrence = occurrences.entry(name).or_insert(0);
        assert_eq!(
            compact(body(local, name, *occurrence)),
            compact(body(&upstream, name, *occurrence)),
            "HSF::{name}"
        );
        *occurrence += 1;
    }
}

#[test]
fn threshold_simulation_compares_against_pre_vote_tower_in_pinned_source() {
    let root = source_root();
    let upstream = fs::read_to_string(root.join("core/src/consensus.rs")).unwrap();
    let local = include_str!("../src/vendored/tower_selection.rs");
    for name in [
        "check_vote_stake_thresholds",
        "optimistically_bypass_vote_stake_threshold_check",
        "is_descendant_slot",
        "greatest_common_ancestor",
        "is_valid_switching_proof_vote",
    ] {
        let mut adapted = body(&upstream, name, 0)
            .replace(
                "let mut vote_state = self.vote_state.clone();",
                "let mut simulated_vote_state = self.vote_state.clone();",
            )
            .replace(
                "vote_state.process_next_vote_slot(slot)",
                "simulated_vote_state.process_next_vote_slot(slot)",
            )
            .replace(
                "vote_state.nth_recent_lockout(threshold_depth)",
                "simulated_vote_state.nth_recent_lockout(threshold_depth)",
            )
            .replace("self.vote_state", "vote_state")
            .replace("self.threshold_depth", "threshold_depth")
            .replace("self.threshold_size", "threshold_size")
            .replace("self.is_stray_last_vote()", "is_stray_last_vote")
            .replace(
                "self.check_vote_stake_threshold(",
                "check_vote_stake_threshold(",
            )
            .replace("Self::", "");
        if name == "is_valid_switching_proof_vote" {
            let trace = adapted.find("trace!(").unwrap();
            let end = trace + adapted[trace..].find(");").unwrap() + 2;
            adapted.replace_range(trace..end, "");
            adapted = adapted.replace("acnestor", "ancestor");
        }
        assert_eq!(
            compact(body(local, name, 0)),
            compact(&adapted),
            "Tower::{name}"
        );
    }
}
