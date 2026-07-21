//! Reconstruct the real `FeatureSet` active at the replay slot from the
//! snapshot store's feature-gate accounts, mirroring agave
//! `Bank::compute_active_feature_set` (runtime/src/bank.rs; ported at
//! v4.0.0-beta.7, unchanged at the 4.1.1 baseline).
//!
//! This replaces `SVMFeatureSet::all_enabled()`: `all_enabled` activates
//! features that are NOT yet live on the cluster at the replay slot, which
//! changes transaction execution semantics (syscalls, loader rules, fee math)
//! and diverges the resulting account state from the cluster's. Features only
//! activate at epoch boundaries, so this is built once at construction and is
//! constant for an intra-epoch replay.

use agave_feature_set::{FEATURE_NAMES, FeatureSet};
use solana_clock::Slot;
use solana_feature_gate_interface::state::from_account as feature_from_account;
use solana_pubkey::Pubkey;

use crate::overlay::OverlayStore;

/// Build the `FeatureSet` whose `active` set is exactly the features whose
/// gate account reports `activated_at <= slot` (agave starts from the
/// all-inactive default and activates each that has landed).
pub fn active_feature_set(store: &OverlayStore, slot: Slot) -> FeatureSet {
    active_feature_set_with_pending(store, slot, false).0
}

/// Agave boundary variant of `compute_active_feature_set`. Pending feature
/// accounts (`activated_at == None`) become active at `slot` when requested and
/// are returned so the caller can either apply their complete transition or
/// refuse the boundary before mutating state.
pub fn active_feature_set_with_pending(
    store: &OverlayStore,
    slot: Slot,
    include_pending: bool,
) -> (FeatureSet, Vec<Pubkey>) {
    let mut feature_set = FeatureSet::default();
    let mut pending = Vec::new();
    for feature_id in FEATURE_NAMES.keys() {
        // A StoreError reading a feature gate is FATAL — a masked error would
        // drop a landed feature and reconstruct the wrong FeatureSet, diverging
        // execution. A genuinely absent gate account is skipped (not activated).
        let account = store
            .get(feature_id)
            .unwrap_or_else(|e| panic!("fatal store error reading feature gate {feature_id}: {e}"));
        let Some(account) = account else {
            continue;
        };
        let Some(feature) = feature_from_account(&account.account) else {
            continue;
        };
        match feature.activated_at {
            Some(activation_slot) if slot >= activation_slot => {
                feature_set.activate(feature_id, activation_slot);
            }
            None if include_pending => {
                feature_set.activate(feature_id, slot);
                pending.push(*feature_id);
            }
            _ => {}
        }
    }
    pending.sort_unstable();
    (feature_set, pending)
}

/// Classify a PENDING feature whose epoch-boundary transition carries side
/// effects beyond the generic `activated_at` gate-account write — the exact
/// side-effect classes of agave `Bank::compute_and_apply_new_feature_activations`
/// (runtime/src/bank.rs:5586-5763 @ v4.1.2) plus the two bm-specific classes
/// whose ACTIVE state bm cannot yet replay (reward filtering, Alpenglow).
///
/// Returns `Some(class)` if the transition is NOT yet ported — the boundary
/// preflight refuses it (clean fail-closed halt) instead of writing a partial
/// transition. Returns `None` for a generic-write-only activation: the gate
/// account write is the whole boundary transition, and the feature's runtime
/// behavior rides through the real `FeatureSet` (SVM/sanitize/builtin gating
/// are all derived from it post-activation).
///
/// `raise_block_limits_to_100m` is deliberately `None`: its only side effect
/// is the cost-tracker limit swap (bank.rs:5664-5666), which is non-hash and
/// bm has no cost tracker (block cost limits are the open F2 gap) — the
/// generic write reproduces the full hash-bearing transition.
///
/// Phase references are the `wip-epoch` plan in
/// `docs/design/epoch-boundary-replay.md`; each class's port deletes its arm.
pub fn unported_boundary_transition(feature_id: &Pubkey) -> Option<&'static str> {
    use agave_feature_set as fs;
    // Rent gates (Phase 2): mutate the rent collector + rewrite the rent
    // sysvar account (bank.rs:5612-5650 → update_rent bank.rs:2494-2501).
    if *feature_id == fs::deprecate_rent_exemption_threshold::id()
        || *feature_id == fs::set_lamports_per_byte_to_6333::id()
        || *feature_id == fs::set_lamports_per_byte_to_5080::id()
        || *feature_id == fs::set_lamports_per_byte_to_2575::id()
        || *feature_id == fs::set_lamports_per_byte_to_1322::id()
        || *feature_id == fs::set_lamports_per_byte_to_696::id()
    {
        return Some("rent collector + rent sysvar write (bank.rs:5612-5650; Phase 2)");
    }
    // Inflation transitions (Phase 2): swap the bank's Inflation + burn
    // percent (bank.rs:5652-5661). Refusing ANY pair member pending is
    // conservative (agave's full-inflation trigger needs vote+enable both
    // active) — all are ancient mainnet-active features, unreachable-as-pending.
    if *feature_id == fs::pico_inflation::id()
        || *feature_id == fs::full_inflation::devnet_and_testnet::id()
        || *feature_id == fs::full_inflation::mainnet::certusone::vote::id()
        || *feature_id == fs::full_inflation::mainnet::certusone::enable::id()
    {
        return Some("inflation transition (bank.rs:5652-5661; Phase 2)");
    }
    // Builtin program enables (Phase 2): register the builtin AND write its
    // native-loader account (capitalization delta, squatter burn —
    // bank.rs:5699-5712, 5996-6036, 2844-2853). The BUILTINS entries with
    // `enable_feature_id: Some(..)` in 4.1.2 (builtins/src/lib.rs:100,107).
    if *feature_id == fs::zk_token_sdk_enabled::id()
        || *feature_id == fs::zk_elgamal_proof_program_enabled::id()
    {
        return Some("builtin enable + account write (bank.rs:5699-5712; Phase 2)");
    }
    // Core-BPF migration machinery (Phase 3): program/programdata synthesis,
    // ELF validation + program-cache deploy, capitalization burn/fund
    // (bank/builtins/core_bpf_migration/mod.rs). The three 4.1.2 consumers:
    // the stateless slashing enshrinement (builtins/src/lib.rs:113-124), the
    // p-token replacement (bank.rs:5668-5682), and stake-v5 (bank.rs:5684-5692).
    if *feature_id == fs::enshrine_slashing_program::id() {
        return Some("core-BPF stateless-builtin migration (bank.rs:5738-5755; Phase 3)");
    }
    if *feature_id == fs::replace_spl_token_with_p_token::id() {
        return Some("loader-v2 program replacement (bank.rs:5668-5682; Phase 3)");
    }
    if *feature_id == fs::upgrade_bpf_stake_program_to_v5::id() {
        return Some("core-BPF program upgrade (bank.rs:5684-5692; Phase 3)");
    }
    // bm-specific (Phase 4): agave has no boundary side effect for this gate,
    // but activation-first ordering (bank.rs:1749-1751) makes it gate THIS
    // boundary's reward calculation, and bm has not ported
    // `filter_stake_delegations` (calculation.rs:393-411) — crossing would hit
    // the fatal reward assert mid-flight instead of a clean preflight halt.
    if *feature_id == fs::stake_minimum_delegation_for_rewards::id() {
        return Some("reward filter_stake_delegations (calculation.rs:393-411; Phase 4)");
    }
    // SIMD-0232 (Phase 4): the block-revenue collector fee path
    // (fee_distribution.rs:116-257).
    if *feature_id == fs::custom_commission_collector::id() {
        return Some(
            "SIMD-0232 custom commission collector (fee_distribution.rs:116-257; Phase 4)",
        );
    }
    // VAT (Phase 5): epoch-stake filtering + conditional burn
    // (bank.rs:6082-6104, 2441-2487).
    if *feature_id == fs::validator_admission_ticket::id() {
        return Some("VAT stake filter + burn (bank.rs:6082-6104, 2441-2487; Phase 5)");
    }
    // Alpenglow: the sole DOCUMENTED PERMANENT exception (consensus +
    // block-format replacement; supporting its activation without alpenglow
    // block replay would only move the halt one slot).
    if *feature_id == fs::alpenglow::id() {
        return Some("Alpenglow consensus replacement (documented permanent exception)");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generic_write_only_features_are_supported() {
        // The exact feature that live-fired the 2026-07-20 boundary halt:
        // shred-layer-only, no boundary side effect.
        assert_eq!(
            unported_boundary_transition(
                &agave_feature_set::discard_unexpected_data_complete_shreds::id()
            ),
            None
        );
        // Non-hash cost-tracker swap only (bm has no cost tracker; F2).
        assert_eq!(
            unported_boundary_transition(&agave_feature_set::raise_block_limits_to_100m::id()),
            None
        );
    }

    #[test]
    fn side_effect_classes_are_refused() {
        for id in [
            agave_feature_set::deprecate_rent_exemption_threshold::id(),
            agave_feature_set::set_lamports_per_byte_to_696::id(),
            agave_feature_set::pico_inflation::id(),
            agave_feature_set::zk_elgamal_proof_program_enabled::id(),
            agave_feature_set::enshrine_slashing_program::id(),
            agave_feature_set::replace_spl_token_with_p_token::id(),
            agave_feature_set::upgrade_bpf_stake_program_to_v5::id(),
            agave_feature_set::stake_minimum_delegation_for_rewards::id(),
            agave_feature_set::custom_commission_collector::id(),
            agave_feature_set::validator_admission_ticket::id(),
            agave_feature_set::alpenglow::id(),
        ] {
            assert!(
                unported_boundary_transition(&id).is_some(),
                "{id} must refuse until its transition class is ported"
            );
        }
    }

    /// Every 4.1.2 builtin with an `enable_feature_id` or a
    /// `core_bpf_migration_config` must be in the refused set — a new agave
    /// builtin transition landing in a rebase must not silently become
    /// "generic-write-only" (bank.rs:5695-5755 would apply side effects bm
    /// has not ported).
    #[test]
    fn all_builtin_transition_features_are_classified() {
        for builtin in solana_builtins::BUILTINS {
            if let Some(feature_id) = builtin.enable_feature_id {
                assert!(
                    unported_boundary_transition(&feature_id).is_some(),
                    "builtin {} enable feature {feature_id} must be classified",
                    builtin.name
                );
            }
            if let Some(config) = &builtin.core_bpf_migration_config {
                assert!(
                    unported_boundary_transition(&config.feature_id).is_some(),
                    "builtin {} migration feature {} must be classified",
                    builtin.name,
                    config.feature_id
                );
            }
        }
        for stateless in solana_builtins::STATELESS_BUILTINS {
            if let Some(config) = &stateless.core_bpf_migration_config {
                assert!(
                    unported_boundary_transition(&config.feature_id).is_some(),
                    "stateless builtin {} migration feature {} must be classified",
                    stateless.name,
                    config.feature_id
                );
            }
        }
        // Precompile additions (bank.rs:5757-5763): every 4.1.2 precompile
        // ships `feature: None` (precompiles/src/lib.rs:54-72), so no boundary
        // precompile transition exists. A rebase introducing a feature-gated
        // precompile fails here and must be classified above.
        for precompile in agave_precompiles::get_precompiles() {
            assert!(
                precompile.feature.is_none(),
                "feature-gated precompile {} appeared — classify its boundary transition",
                precompile.program_id
            );
        }
    }
}
