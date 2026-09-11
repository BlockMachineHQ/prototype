//! Reconstruct the real `FeatureSet` active at the replay slot from the
//! snapshot store's feature-gate accounts, mirroring agave
//! `Bank::compute_active_feature_set` (runtime/src/bank.rs at the Cargo.toml pin).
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

/// Apply the rent feature gates of agave
/// `Bank::compute_and_apply_new_feature_activations` (runtime/src/bank.rs), using
/// shared `sysvar_updates::rent_activation_updates` for the
/// features newly activating at this boundary: SIMD-0194 first, then the five
/// SIMD-0437 `set_lamports_per_byte_*` gates in agave's listed order, then the
/// SIMD-0438 safeguard reset to 6960. The safeguard must win if it activates in
/// the same epoch as a reduction. Returns `Some(new_rent)` iff any gate fired.
#[cfg(test)]
pub fn rent_after_activations(
    current: &solana_rent::Rent,
    newly_activated: &[Pubkey],
) -> Option<solana_rent::Rent> {
    solana_runtime::sysvar_updates::rent_activation_updates(current, |id| {
        newly_activated.contains(id)
    })
    .pop()
}

/// Apply the inflation feature transitions of agave
/// `Bank::compute_and_apply_new_feature_activations` (runtime/src/bank.rs): a newly
/// activated `pico_inflation` selects `Inflation::pico()`, and a newly
/// activated member of the ENABLED full-inflation set (vote + enable both
/// active in `feature_set` — which already includes this boundary's
/// activations) selects `Inflation::full()`, in that order (full wins when
/// both fire at one boundary). agave also resets
/// `fee_rate_governor.burn_percent` to `DEFAULT_BURN_PERCENT` (= 50) — bm's
/// fee burn is the same hardcoded 50% (`fees::DEFAULT_BURN_PERCENT`), and the
/// driver also resets the retained governor field. Returns `Some(new_inflation)` iff a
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
    /// handled generically by the driver's boundary loops, and every pinned
    /// precompile ships `feature: None` (`get_precompiles`, precompiles/src/lib.rs).
    /// A rebase introducing a gated precompile (`Bank::apply_new_builtin_program_feature_transitions`
    /// calls `Bank::add_precompile`, unported here) must fail this guard.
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

    /// SIMD-0194 deprecation math (`sysvar_updates::deprecate_rent_exemption_threshold`) on the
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

    /// SIMD-0437 gates apply in `sysvar_updates::rent_activation_updates` order: with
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
        assert!(
            rent_after_activations(
                &current,
                &[agave_feature_set::set_lamports_per_byte_to_6960::id()]
            )
            .is_some()
        );
    }

    /// `Bank::compute_and_apply_new_feature_activations` inflation order: pico first, a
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
