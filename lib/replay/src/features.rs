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
) -> (FeatureSet, Vec<solana_pubkey::Pubkey>) {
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
