use std::collections::{HashMap, HashSet};
use std::process::Command;

#[test]
fn production_dependencies_stay_within_the_oracle_boundary() {
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args(["metadata", "--format-version", "1"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("parse cargo metadata");
    let packages = metadata["packages"].as_array().expect("metadata packages");
    let package_names: HashMap<_, _> = packages
        .iter()
        .map(|package| {
            (
                package["id"].as_str().expect("package id"),
                package["name"].as_str().expect("package name"),
            )
        })
        .collect();
    let oracle_id = packages
        .iter()
        .find(|package| {
            package["name"] == "bm-oracle"
                && package["manifest_path"]
                    .as_str()
                    .is_some_and(|path| path.ends_with("/lib/oracle/Cargo.toml"))
        })
        .and_then(|package| package["id"].as_str())
        .expect("workspace bm-oracle package");
    let nodes: HashMap<_, _> = metadata["resolve"]["nodes"]
        .as_array()
        .expect("resolved nodes")
        .iter()
        .map(|node| (node["id"].as_str().expect("node id"), node))
        .collect();
    let production_dependencies = |id| {
        nodes[id]["deps"]
            .as_array()
            .expect("resolved dependencies")
            .iter()
            .filter(|dependency| {
                dependency["dep_kinds"]
                    .as_array()
                    .expect("dependency kinds")
                    .iter()
                    .any(|kind| kind["kind"].is_null() || kind["kind"] == "build")
            })
            .map(|dependency| dependency["pkg"].as_str().expect("dependency package id"))
            .collect::<Vec<_>>()
    };

    assert!(
        production_dependencies(oracle_id)
            .iter()
            .any(|id| package_names[id] == "bm-epoch"),
        "bm-oracle must directly depend on bm-epoch"
    );
    let mut reachable = HashSet::new();
    let mut pending = vec![oracle_id];
    while let Some(id) = pending.pop() {
        if reachable.insert(id) {
            pending.extend(production_dependencies(id));
        }
    }
    for forbidden in [
        "bm-replay",
        "bm-store",
        "bm-svm",
        "bm-shred",
        "solana-svm",
        "solana-ledger",
        "tokio",
    ] {
        assert!(
            !reachable.iter().any(|id| package_names[id] == forbidden),
            "bm-oracle production graph must not resolve forbidden package {forbidden}"
        );
    }
}
