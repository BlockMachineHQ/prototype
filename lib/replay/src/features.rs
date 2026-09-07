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

use agave_feature_set::FeatureSet;
use solana_clock::Slot;
use solana_feature_gate_interface::state::from_account as feature_from_account;
use solana_pubkey::Pubkey;

use crate::overlay::OverlayStore;

pub fn active_unported_reward_feature(feature_set: &FeatureSet) -> Option<Pubkey> {
    [
        // SIMD-0232's INFLATION-reward commission extension (not the fee path,
        // which is ported): with `custom_commission_collector` active the
        // commission destination becomes `vote_state.inflation_rewards_collector()`
        // (agave calculation.rs:668-675), while bm credits vote pubkeys
        // directly. Absent on mainnet as of the 4.2.1 pin; fail closed at any
        // reward boundary where it activates.
        agave_feature_set::custom_commission_collector::id(),
    ]
    .into_iter()
    .find(|feature_id| feature_set.is_active(feature_id))
}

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
    active_feature_set_from(|key| store.get(key), slot, include_pending)
}

pub(crate) fn active_feature_set_from(
    load: impl Fn(&Pubkey) -> bm_store::Result<Option<crate::overlay::OverlayAccount>>,
    slot: Slot,
    include_pending: bool,
) -> (FeatureSet, Vec<Pubkey>) {
    compute_feature_set_from(&FeatureSet::default(), load, slot, include_pending)
}

pub(crate) fn compute_feature_set_from(
    parent: &FeatureSet,
    load: impl Fn(&Pubkey) -> bm_store::Result<Option<crate::overlay::OverlayAccount>>,
    slot: Slot,
    include_pending: bool,
) -> (FeatureSet, Vec<Pubkey>) {
    let mut feature_set = parent.clone();
    let mut pending = Vec::new();
    for feature_id in parent.inactive() {
        // A StoreError reading a feature gate is FATAL — a masked error would
        // drop a landed feature and reconstruct the wrong FeatureSet, diverging
        // execution. A genuinely absent gate account is skipped (not activated).
        let account = load(feature_id)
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

/// Whether any rent feature gate (SIMD-0194, SIMD-0437, or SIMD-0438) is among the
/// newly activating features — the boundary block must then rewrite the rent
/// sysvar account (`update_rent`, bank.rs:2494-2501).
pub fn activates_rent_gate(newly_activated: &[Pubkey]) -> bool {
    newly_activated.contains(&agave_feature_set::deprecate_rent_exemption_threshold::id())
        || newly_activated.contains(&agave_feature_set::set_lamports_per_byte_to_6960::id())
        || simd0437_rent_gates()
            .iter()
            .any(|(feature_id, _)| newly_activated.contains(feature_id))
}

/// Apply the rent feature gates of agave
/// `compute_and_apply_new_feature_activations` (bank.rs:5612-5650) for the
/// features newly activating at this boundary: SIMD-0194 first, then the five
/// SIMD-0437 `set_lamports_per_byte_*` gates in agave's listed order, then the
/// SIMD-0438 safeguard reset to 6960. The safeguard must win if it activates in
/// the same epoch as a reduction. Returns `Some(new_rent)` iff any gate fired.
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
    if newly_activated.contains(&fs::set_lamports_per_byte_to_6960::id()) {
        let mut updated = rent.take().unwrap_or_else(|| current.clone());
        updated.lamports_per_byte = fs::set_lamports_per_byte_to_6960::LAMPORTS_PER_BYTE;
        rent = Some(updated);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_active_features_are_not_reloaded_from_branch_accounts() {
        let id = agave_feature_set::enable_get_epoch_stake_syscall::id();
        let mut parent = FeatureSet::default();
        parent.activate(&id, 7);
        let (child, pending) = compute_feature_set_from(
            &parent,
            |key| {
                assert_ne!(*key, id, "pinned Bank only reads inactive feature gates");
                Ok(None)
            },
            32,
            true,
        );
        assert_eq!(child.activated_slot(&id), Some(7));
        assert!(pending.is_empty());
    }

    /// Every BUILTINS/STATELESS_BUILTINS transition (enable or migration) is
    /// handled generically by the driver's boundary loops, and every 4.1.2
    /// precompile ships `feature: None` (precompiles/src/lib.rs:54-72) — a
    /// rebase that introduces a feature-gated PRECOMPILE (bank.rs:5757-5763,
    /// `add_precompiled_account` is unported) must fail this guard.
    #[test]
    fn builtin_transitions_are_generic_and_precompiles_stay_ungated() {
        let alpenglow = agave_feature_set::alpenglow::id();
        for builtin in solana_builtins::BUILTINS {
            if let Some(feature_id) = builtin.enable_feature_id {
                assert_ne!(
                    feature_id, alpenglow,
                    "Alpenglow cannot ride the generic builtin-enable path ({})",
                    builtin.name,
                );
            }
            if let Some(config) = &builtin.core_bpf_migration_config {
                assert_ne!(
                    config.feature_id, alpenglow,
                    "Alpenglow cannot ride the generic builtin-migration path ({})",
                    builtin.name,
                );
            }
        }
        for stateless in solana_builtins::STATELESS_BUILTINS {
            if let Some(config) = &stateless.core_bpf_migration_config {
                assert_ne!(
                    config.feature_id, alpenglow,
                    "Alpenglow cannot ride the generic stateless migration path ({})",
                    stateless.name,
                );
            }
        }
        for precompile in agave_precompiles::get_precompiles() {
            assert!(
                precompile.feature.is_none(),
                "feature-gated precompile {} appeared — classify its boundary transition",
                precompile.program_id
            );
        }
    }

    #[test]
    fn unported_reward_features_are_detected_for_fail_closed_guard() {
        let mut feature_set = FeatureSet::default();
        assert_eq!(active_unported_reward_feature(&feature_set), None);
        let feature_id = agave_feature_set::custom_commission_collector::id();
        feature_set.activate(&feature_id, 42);
        assert_eq!(
            active_unported_reward_feature(&feature_set),
            Some(feature_id)
        );
    }

    /// SIMD-0392 (`relax_post_exec_min_balance_check`) is fully ported
    /// (calculation-time `delegation_may_need_adjustment`, distribution-time
    /// `adjust_delegation_for_rent`, restore-path parity) and must NOT trip the
    /// fail-closed reward guard — epoch 1027 (activation slot 443664000)
    /// depends on crossing it.
    #[test]
    fn simd_0392_no_longer_trips_the_reward_guard() {
        let mut feature_set = FeatureSet::default();
        feature_set.activate(
            &agave_feature_set::relax_post_exec_min_balance_check::id(),
            42,
        );
        assert_eq!(active_unported_reward_feature(&feature_set), None);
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

    #[test]
    fn rent_safeguard_overrides_same_boundary_reduction() {
        let current = solana_rent::Rent::default();
        let new_rent = rent_after_activations(
            &current,
            &[
                agave_feature_set::set_lamports_per_byte_to_6960::id(),
                agave_feature_set::set_lamports_per_byte_to_696::id(),
            ],
        )
        .expect("gates fired");
        assert_eq!(
            new_rent.lamports_per_byte,
            agave_feature_set::set_lamports_per_byte_to_6960::LAMPORTS_PER_BYTE
        );
        assert!(activates_rent_gate(&[
            agave_feature_set::set_lamports_per_byte_to_6960::id()
        ]));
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
