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

/// agave's SIMD-0194 rent-exemption-threshold deprecation, ported verbatim
/// from `RentCollector::deprecate_rent_exemption_threshold`
/// (runtime/src/rent_collector.rs:50-58): fold the legacy f64 threshold into
/// `lamports_per_byte`, pin the threshold bytes to 1.0, burn to 50.
#[allow(deprecated)]
fn deprecate_rent_exemption_threshold(rent: &solana_rent::Rent) -> solana_rent::Rent {
    solana_rent::Rent {
        lamports_per_byte: (rent.lamports_per_byte as f64
            * f64::from_le_bytes(rent.exemption_threshold)) as u64,
        exemption_threshold: 1.0f64.to_le_bytes(),
        burn_percent: 50,
    }
}

/// The verbatim SIMD-0437 gate table of bank.rs:5623-5644, in listed order.
fn simd0437_rent_gates() -> [(Pubkey, u64); 5] {
    use agave_feature_set as fs;
    [
        (
            fs::set_lamports_per_byte_to_6333::id(),
            fs::set_lamports_per_byte_to_6333::LAMPORTS_PER_BYTE,
        ),
        (
            fs::set_lamports_per_byte_to_5080::id(),
            fs::set_lamports_per_byte_to_5080::LAMPORTS_PER_BYTE,
        ),
        (
            fs::set_lamports_per_byte_to_2575::id(),
            fs::set_lamports_per_byte_to_2575::LAMPORTS_PER_BYTE,
        ),
        (
            fs::set_lamports_per_byte_to_1322::id(),
            fs::set_lamports_per_byte_to_1322::LAMPORTS_PER_BYTE,
        ),
        (
            fs::set_lamports_per_byte_to_696::id(),
            fs::set_lamports_per_byte_to_696::LAMPORTS_PER_BYTE,
        ),
    ]
}

/// Whether any rent feature gate (SIMD-0194 or a SIMD-0437 step) is among the
/// newly activating features — the boundary block must then rewrite the rent
/// sysvar account (`update_rent`, bank.rs:2494-2501).
pub fn activates_rent_gate(newly_activated: &[Pubkey]) -> bool {
    newly_activated.contains(&agave_feature_set::deprecate_rent_exemption_threshold::id())
        || simd0437_rent_gates()
            .iter()
            .any(|(feature_id, _)| newly_activated.contains(feature_id))
}

/// Apply the rent feature gates of agave
/// `compute_and_apply_new_feature_activations` (bank.rs:5612-5650) for the
/// features newly activating at this boundary: SIMD-0194 first, then the five
/// SIMD-0437 `set_lamports_per_byte_*` gates in agave's listed order (so with
/// several active in one epoch the lowest table value wins, and an
/// out-of-order activation uses the most recent — the exact comment semantics
/// at bank.rs:5618-5622). Returns `Some(new_rent)` iff any gate fired.
pub fn rent_after_activations(
    current: &solana_rent::Rent,
    newly_activated: &[Pubkey],
) -> Option<solana_rent::Rent> {
    use agave_feature_set as fs;
    let mut rent: Option<solana_rent::Rent> = None;
    if newly_activated.contains(&fs::deprecate_rent_exemption_threshold::id()) {
        rent = Some(deprecate_rent_exemption_threshold(current));
    }
    for (feature_id, lamports_per_byte) in simd0437_rent_gates() {
        if newly_activated.contains(&feature_id) {
            let mut updated = rent.take().unwrap_or_else(|| current.clone());
            updated.lamports_per_byte = lamports_per_byte;
            rent = Some(updated);
        }
    }
    rent
}

/// Apply the inflation feature transitions of agave
/// `compute_and_apply_new_feature_activations` (bank.rs:5652-5661): a newly
/// activated `pico_inflation` selects `Inflation::pico()`, and a newly
/// activated member of the ENABLED full-inflation set (vote + enable both
/// active in `feature_set` — which already includes this boundary's
/// activations) selects `Inflation::full()`, in that order (full wins when
/// both fire at one boundary). agave also resets
/// `fee_rate_governor.burn_percent` to `DEFAULT_BURN_PERCENT` (= 50) — bm's
/// fee burn is the same hardcoded 50% (`fees::DEFAULT_BURN_PERCENT`), so that
/// half is structurally covered. Returns `Some(new_inflation)` iff a
/// transition fired.
pub fn inflation_after_activations(
    newly_activated: &[Pubkey],
    feature_set: &FeatureSet,
) -> Option<solana_inflation::Inflation> {
    use agave_feature_set as fs;
    let mut inflation: Option<solana_inflation::Inflation> = None;
    if newly_activated.contains(&fs::pico_inflation::id()) {
        inflation = Some(solana_inflation::Inflation::pico());
    }
    let full_enabled = feature_set.full_inflation_features_enabled();
    if newly_activated.iter().any(|id| full_enabled.contains(id)) {
        inflation = Some(solana_inflation::Inflation::full());
    }
    inflation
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
    // PORTED Phase-2 classes no longer refuse: the rent gates (SIMD-0194 + the
    // five SIMD-0437 gates — `rent_after_activations` + the boundary rent
    // sysvar write), the inflation pair handlers
    // (`inflation_after_activations`), and the builtin enables (the generic
    // BUILTINS `enable_feature_id` loop in the driver's
    // `apply_new_feature_activations` + the boundary `register_builtins`
    // rebuild).
    //
    // Core-BPF migration machinery (Phase 3): program/programdata synthesis,
    // ELF validation + program-cache deploy, capitalization burn/fund
    // (bank/builtins/core_bpf_migration/mod.rs). Classified DYNAMICALLY over
    // the builtin tables so a rebase that adds a migration config
    // auto-refuses instead of silently taking the generic path (in 4.1.2 this
    // matches exactly the stateless slashing enshrinement,
    // builtins/src/lib.rs:113-124); the two bank-hardcoded consumers follow
    // explicitly.
    let is_migration_feature = solana_builtins::BUILTINS
        .iter()
        .filter_map(|builtin| builtin.core_bpf_migration_config.as_ref())
        .chain(
            solana_builtins::STATELESS_BUILTINS
                .iter()
                .filter_map(|stateless| stateless.core_bpf_migration_config.as_ref()),
        )
        .any(|config| config.feature_id == *feature_id);
    if is_migration_feature {
        return Some("core-BPF builtin migration (bank.rs:5714-5755; Phase 3)");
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

    /// The Phase-2 side-effect classes are ported: their pending activations
    /// no longer refuse the boundary (the driver applies rent/inflation/
    /// builtin-account transitions alongside the generic write).
    #[test]
    fn ported_side_effect_classes_are_supported() {
        for id in [
            agave_feature_set::deprecate_rent_exemption_threshold::id(),
            agave_feature_set::set_lamports_per_byte_to_6333::id(),
            agave_feature_set::set_lamports_per_byte_to_696::id(),
            agave_feature_set::pico_inflation::id(),
            agave_feature_set::full_inflation::mainnet::certusone::enable::id(),
            agave_feature_set::zk_token_sdk_enabled::id(),
            agave_feature_set::zk_elgamal_proof_program_enabled::id(),
        ] {
            assert_eq!(
                unported_boundary_transition(&id),
                None,
                "{id} has a ported transition and must not refuse"
            );
        }
    }

    /// Every 4.1.2 builtin `core_bpf_migration_config` feature must refuse
    /// (Phase 3 unported), and every `enable_feature_id` must NOT (the generic
    /// BUILTINS enable loop is ported) — a new agave builtin transition
    /// landing in a rebase is forced through this classification.
    #[test]
    fn all_builtin_transition_features_are_classified() {
        for builtin in solana_builtins::BUILTINS {
            if let Some(feature_id) = builtin.enable_feature_id {
                assert_eq!(
                    unported_boundary_transition(&feature_id),
                    None,
                    "builtin {} enable feature {feature_id} is handled generically",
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

    /// SIMD-0194 deprecation math (rent_collector.rs:50-58) on the
    /// mainnet-shaped rent: 3480 lamports/byte-year at threshold 2.0 folds to
    /// 6960 lamports/byte at threshold 1.0.
    #[test]
    #[allow(deprecated)]
    fn rent_deprecation_folds_threshold() {
        let mainnet = solana_rent::Rent {
            lamports_per_byte: 3480,
            exemption_threshold: 2.0f64.to_le_bytes(),
            burn_percent: 50,
        };
        let new_rent = rent_after_activations(
            &mainnet,
            &[agave_feature_set::deprecate_rent_exemption_threshold::id()],
        )
        .expect("gate fired");
        assert_eq!(new_rent.lamports_per_byte, 6960);
        assert_eq!(new_rent.exemption_threshold, 1.0f64.to_le_bytes());
        assert_eq!(new_rent.burn_percent, 50);
        assert!(rent_after_activations(&mainnet, &[]).is_none());
    }

    /// SIMD-0437 gates apply in agave's table order (bank.rs:5618-5650): with
    /// several active in one boundary the lowest table value wins, and the
    /// deprecation composes before them.
    #[test]
    #[allow(deprecated)]
    fn rent_gates_apply_in_table_order() {
        let current = solana_rent::Rent {
            lamports_per_byte: 6960,
            exemption_threshold: 1.0f64.to_le_bytes(),
            burn_percent: 50,
        };
        let new_rent = rent_after_activations(
            &current,
            &[
                agave_feature_set::set_lamports_per_byte_to_696::id(),
                agave_feature_set::set_lamports_per_byte_to_6333::id(),
            ],
        )
        .expect("gates fired");
        assert_eq!(new_rent.lamports_per_byte, 696);
    }

    /// Inflation transition order (bank.rs:5652-5661): pico first, a
    /// fully-enabled full-inflation pair second — full wins when both fire.
    #[test]
    fn inflation_transitions_apply_in_agave_order() {
        let pico = agave_feature_set::pico_inflation::id();
        let vote = agave_feature_set::full_inflation::mainnet::certusone::vote::id();
        let enable = agave_feature_set::full_inflation::mainnet::certusone::enable::id();
        let mut feature_set = FeatureSet::default();
        assert_eq!(inflation_after_activations(&[], &feature_set), None);
        feature_set.activate(&pico, 0);
        assert_eq!(
            inflation_after_activations(&[pico], &feature_set),
            Some(solana_inflation::Inflation::pico())
        );
        // The pair triggers only once BOTH members are active in the
        // post-activation set, and it overrides a same-boundary pico.
        feature_set.activate(&vote, 0);
        assert_eq!(inflation_after_activations(&[vote], &feature_set), None);
        feature_set.activate(&enable, 0);
        assert_eq!(
            inflation_after_activations(&[pico, enable], &feature_set),
            Some(solana_inflation::Inflation::full())
        );
    }
}
