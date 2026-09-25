//! Run against the actual Cargo source, not a copied reference implementation.
//! This verifies source identity and retained bodies; adapted assembly is
//! algorithm-tested separately and still requires independent runtime evidence.
use std::{fs, path::PathBuf, process::Command};

const SOURCE_MANIFEST: &str = include_str!("../SOURCE_MANIFEST.txt");

fn source_root() -> PathBuf {
    let revision = SOURCE_MANIFEST
        .lines()
        .find_map(|line| line.strip_prefix("# Resolved revision: "))
        .expect("resolved revision in source manifest");
    // Unfiltered metadata also loads unrelated, potentially uncached target crates.
    let rustc = Command::new(std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into()))
        .arg("-vV")
        .output()
        .expect("rustc host identity");
    assert!(rustc.status.success());
    let rustc = String::from_utf8(rustc.stdout).unwrap();
    let host = rustc
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .expect("rustc host triple");
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["metadata", "--format-version", "1", "--locked", "--offline"])
        .args(["--filter-platform", host])
        .output()
        .expect("Cargo metadata");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let runtimes: Vec<_> = metadata["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|package| package["name"] == "solana-runtime")
        .collect();
    assert_eq!(runtimes.len(), 1, "exactly one resolved Agave runtime");
    let runtime = runtimes[0];
    assert_eq!(
        runtime["source"].as_str().unwrap(),
        format!("git+https://github.com/BlockMachineHQ/agave.git?rev={revision}#{revision}"),
        "source manifest must track the selected Cargo dependency"
    );
    let manifest = PathBuf::from(runtime["manifest_path"].as_str().unwrap());
    let root = manifest.parent().unwrap().parent().unwrap().to_path_buf();
    let head = Command::new("git")
        .current_dir(&root)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(head.status.success());
    assert_eq!(String::from_utf8(head.stdout).unwrap().trim(), revision);
    root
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
fn selected_source_blobs_match_cargo_pin() {
    let root = source_root();
    for line in SOURCE_MANIFEST.lines().filter(|l| !l.starts_with('#')) {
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
}

#[test]
fn native_bank_and_rent_collector_delegate_sysvar_updates() {
    let root = source_root();
    let exports = fs::read_to_string(root.join("runtime/src/lib.rs")).unwrap();
    assert!(exports.contains("pub mod sysvar_updates;"));
    let bank = fs::read_to_string(root.join("runtime/src/bank.rs")).unwrap();
    assert_eq!(
        compact(body(&bank, "inherit_specially_retained_account_fields", 0)),
        "{crate::sysvar_updates::inherit_specially_retained_account_fields(old_account.as_ref())}"
    );
    assert_eq!(
        compact(body(&bank, "adjust_sysvar_balance_for_rent", 0)),
        "{crate::sysvar_updates::adjust_sysvar_balance_for_rent(&self.rent_collector.rent,account);}"
    );
    assert!(compact(&bank).contains(
        "letrent_updates=crate::sysvar_updates::rent_activation_updates(&self.rent_collector.rent,|feature_id|new_feature_activations.contains(feature_id),);forrentinrent_updates{self.rent_collector.rent=rent;self.update_rent();}"
    ));
    let collector = fs::read_to_string(root.join("runtime/src/rent_collector.rs")).unwrap();
    assert_eq!(
        compact(body(&collector, "deprecate_rent_exemption_threshold", 0)),
        "{self.rent=crate::sysvar_updates::deprecate_rent_exemption_threshold(&self.rent);}"
    );
}

#[test]
fn native_replay_uses_shared_indexed_sanitation() {
    let root = source_root();
    let entry = fs::read_to_string(root.join("entry/src/entry.rs")).unwrap();
    let processor = fs::read_to_string(root.join("ledger/src/blockstore_processor.rs")).unwrap();
    assert!(
        body(&processor, "confirm_slot_entries", 0)
            .contains("entry::validate_and_hash_transactions(")
    );
    assert!(
        body(&entry, "validate_and_hash_transactions", 0)
            .contains("validate_and_hash_transactions_with_indexes(")
    );
    let shared = compact(body(
        &entry,
        "validate_and_hash_transactions_with_indexes",
        0,
    ));
    assert!(shared.contains("constPARALLEL_VERIFY_THRESHOLD:usize=200;"));
    assert!(shared.contains(".into_par_iter().enumerate()"));
    let feed = include_str!("../../replay/src/feed.rs");
    let replay = body(feed, "replay_slot", 0);
    assert!(replay.contains("sanitize_owned_batch("));
    assert!(!replay.contains("sanitize_entry("));
    let owned = body(feed, "sanitize_owned_batch", 0);
    assert!(owned.contains("entry::validate_and_hash_transactions_with_indexes("));
    assert!(!owned.contains("entry.clone()"));
    let verification = include_str!("../../replay/src/verification.rs");
    assert!(body(verification, "poh", 0).contains("entry::verify_entries_cpu("));
}

#[test]
fn native_and_bm_share_batch_delivery() {
    let root = source_root();
    let processor = fs::read_to_string(root.join("ledger/src/blockstore_processor.rs")).unwrap();
    assert!(body(&processor, "process_entries", 0).contains("process_entries_with_processor("));
    assert!(
        body(&processor, "process_entries_with_processor", 0)
            .contains("queue_batches_with_lock_retry(")
    );
    assert!(
        body(&processor, "schedule_batches_for_execution", 0)
            .contains("schedule_batches_with_callbacks(")
    );
    let delivery = include_str!("../../replay/src/delivery.rs");
    assert!(body(delivery, "deliver_entries", 0).contains("process_entries_with_processor("));
    assert!(body(delivery, "process_batches", 1).contains("schedule_batches_with_callbacks("));
    assert!(body(delivery, "try_lock_accounts", 1).contains("try_lock_transaction_batch("));
    let feed = include_str!("../../replay/src/feed.rs");
    let execution = include_str!("../../replay/src/native_execution.rs");
    assert!(
        body(execution, "execute_slot_ranges", 0).contains("crate::delivery::deliver_entries(")
    );
    assert!(!body(feed, "replay_slot", 0).contains("check_entry_batch("));
}

#[test]
fn native_and_bm_share_session_and_attachment_orchestration() {
    let root = source_root();
    let pool = fs::read_to_string(root.join("unified-scheduler-pool/src/lib.rs")).unwrap();
    assert!(pool.contains("thread_manager: ThreadManager<BankTaskHandler<TH>>"));
    assert!(body(&pool, "execute_task_with_handler", 0).contains("H::handle("));
    let attachment =
        fs::read_to_string(root.join("runtime/src/installed_scheduler_pool.rs")).unwrap();
    assert!(body(&attachment, "with_active_scheduler", 1).contains("with_active_scheduler("));
    assert!(
        body(&attachment, "wait_for_scheduler_termination", 0)
            .contains("finish_scheduler_attachment(")
    );
    assert!(
        body(&attachment, "do_create_timeout_listener", 0)
            .contains("reclaim_scheduler_attachment(")
    );
    let execution = include_str!("../../replay/src/native_execution.rs");
    assert!(execution.contains("ReplaySession::<NativeTaskHandler>::new("));
    assert!(execution.contains("with_active_scheduler("));
    assert!(execution.contains("finish_scheduler_attachment("));
    assert!(!execution.contains("SchedulingStateMachine"));
    let replay = compact(include_str!("../../replay/src/lib.rs"));
    assert!(replay.contains("#[cfg(test)]modscheduler;"));
}

#[test]
fn native_and_bm_share_tick_validation_and_native_async_progress() {
    let root = source_root();
    let processor = fs::read_to_string(root.join("ledger/src/blockstore_processor.rs")).unwrap();
    let native = compact(body(&processor, "verify_ticks", 0));
    assert!(native.contains("verify_ticks_with_context(TickVerificationContext{"));
    for input in [
        "tick_height:bank.tick_height()",
        "max_tick_height:bank.max_tick_height()",
        "hashes_per_tick:bank.hashes_per_tick()",
        "alpenglow_ticks:migration_status.should_have_alpenglow_ticks(bank.slot())",
    ] {
        assert!(native.contains(input), "missing native bank input: {input}");
    }
    let feed = include_str!("../../replay/src/feed.rs");
    assert!(body(feed, "replay_slot", 0).contains("verify_ticks_with_context("));
    assert!(!body(feed, "replay_slot", 0).contains("verify_tick_hash_count("));
    let confirm = body(&processor, "confirm_slot_entries", 0);
    assert!(confirm.contains("progress.async_verification().spawn("));
    assert!(processor.contains("pub fn collect_available_results("));
    assert!(processor.contains("pub fn wait_for_all_results("));
    assert!(compact(&processor).contains("constRESULT_CHANNEL_CAPACITY:usize=100000;"));
    let verification = include_str!("../../replay/src/verification.rs");
    assert!(verification.contains("AsyncVerificationProgress::new()"));
    assert!(body(verification, "collect", 0).contains("collect_available_results("));
    assert!(body(verification, "finish", 0).contains("wait_for_all_results("));
}

#[test]
fn core_bpf_exports_share_bank_checks_and_rent_adapters() {
    let root = source_root();
    let exports = fs::read_to_string(root.join("runtime/src/lib.rs")).unwrap();
    assert!(compact(&exports).contains(
        "pubmodcore_bpf_migration{pubusecrate::bank::builtins::core_bpf_migration::{AccountReader,CoreBpfMigrationError,SourceBuffer,TargetBpfV2,TargetBuiltin,TargetCoreBpf,checked_add,new_target_program_account,new_target_program_data_account,};}"
    ));
    let migration =
        fs::read_to_string(root.join("runtime/src/bank/builtins/core_bpf_migration/mod.rs"))
            .unwrap();
    assert_eq!(
        compact(body(&migration, "read", 1)),
        "{self.get_account_with_fixed_root(pubkey)}"
    );
    assert_eq!(
        compact(body(&migration, "new_target_program_account", 1)),
        "{new_target_program_account(|space|self.get_minimum_balance_for_rent_exemption(space),program_data_address,)}"
    );
    assert_eq!(
        compact(body(&migration, "new_target_program_data_account", 1)),
        "{new_target_program_data_account(|space|self.get_minimum_balance_for_rent_exemption(space),self.slot,source,upgrade_authority_address,)}"
    );
    let bank = fs::read_to_string(root.join("runtime/src/bank.rs")).unwrap();
    assert_eq!(
        compact(body(&bank, "get_minimum_balance_for_rent_exemption", 0)),
        "{self.rent_collector.rent.minimum_balance(data_len).max(1)}"
    );
}

#[test]
fn runtime_exports_and_native_core_share_consensus() {
    let root = source_root();
    let exports = fs::read_to_string(root.join("runtime/src/consensus/mod.rs")).unwrap();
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
        assert!(exports.contains(&format!("pub mod {name};")));
        let reexport = fs::read_to_string(root.join(source_path)).unwrap();
        assert_eq!(
            compact(&reexport),
            format!("pubusesolana_runtime::consensus::{name}::*;"),
            "native core must reexport runtime's {name}, not a second body"
        );
    }
    let adapter =
        fs::read_to_string(root.join("core/src/consensus/heaviest_subtree_fork_choice.rs"))
            .unwrap();
    assert!(compact(&adapter).starts_with(
        "pubusesolana_runtime::consensus::{SlotHashKey,heaviest_subtree_fork_choice::{ForkWeight,GetSlotHash,HeaviestSubtreeForkChoice},};"
    ));
    assert!(adapter.contains("impl ForkChoice for HeaviestSubtreeForkChoice"));
    assert!(!adapter.contains("struct HeaviestSubtreeForkChoice"));
    let runtime =
        fs::read_to_string(root.join("runtime/src/consensus/heaviest_subtree_fork_choice.rs"))
            .unwrap();
    assert!(exports.contains("pub mod heaviest_subtree_fork_choice;"));
    // Structural delegation check, not a claim that imports are algorithm bodies.
    assert_eq!(
        compact(body(&runtime, "add_votes", 0)),
        compact(
            r#"{
        self.add_votes_with_stake_lookup(pubkey_votes, epoch_schedule, |epoch, pubkey| {
            epoch_stakes.get(&epoch).map(|stakes| stakes.vote_account_stake(pubkey)).unwrap_or(0)
        })
    }"#
        )
    );
    assert!(
        body(&runtime, "add_votes_with_stake_lookup", 0)
            .contains("generate_update_operations_with_stake_lookup")
    );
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
