# bm-parity vendoring dependency findings (Phase 0 minimal cut)

Compile-level findings from vendoring the pinned-Agave consensus modules into
`lib/parity`, recorded for open review gate 6 (the operator decision on the
final vendored source cut). Reference: BlockMachineHQ/agave
`3e516432e5d4029c16ee88c59a9bda02e997cb5a` (= upstream `v4.2.1 @ c4b48df`).

## Vendored in this cut

| Module | Upstream path | Verbatim? | Upstream tests kept |
|---|---|---|---|
| `tree_diff` | `core/src/consensus/tree_diff.rs` | yes, fully | n/a (no test module upstream) |
| `vote_stake_tracker` | `core/src/consensus/vote_stake_tracker.rs` | yes, fully | yes (1 test, passes unmodified) |
| `latest_validator_votes_for_frozen_banks` | `core/src/consensus/latest_validator_votes_for_frozen_banks.rs` | yes except one import path (`SlotHashKey` now resolved to the vendored HSF module) | yes (4 tests, pass unmodified) |
| `heaviest_subtree_fork_choice` | `core/src/consensus/heaviest_subtree_fork_choice.rs` | production core only; 4 documented cut sites + import rewrite (header of the vendored file lists every deviation) | no — upstream `mod test` requires `core/src/vote_simulator.rs` and `Bank`/`BankForks` fixtures |

## External dependency surface of the vendored code

All resolved through the workspace's existing `[patch.crates-io]` git pins or
already-locked crates.io versions; adding `bm-parity` changed `Cargo.lock`
only by its own package entry (no dependency identity changes):

- `ahash =0.8.12` (AHashMap), `log =0.4.33` (`info!`/`warn!`; upstream
  reaches them through the `agave` core crate root), `solana-clock`,
  `solana-epoch-schedule`, `solana-hash`, `solana-pubkey`.
- dev-only: `serde_json`, `trees =0.4.2` (upstream `new_from_tree` test
  helper), `solana-runtime =4.2.1` default features (sole use:
  `commitment::VOTE_THRESHOLD_SIZE` read by the verbatim upstream
  `vote_stake_tracker` test).

## The `VersionedEpochStakes` construction blocker

HSF's `add_votes`/`generate_update_operations`/`merge` consume
`solana_runtime::epoch_stakes::VersionedEpochStakes`, but that type is
constructible only inside `solana-runtime` (private `parse_epoch_vote_accounts`;
`new_for_tests` is gated behind `dev-context-only-utils`). Enabling that
feature — even only as a dev-dependency feature — cascades through
`agave-votor-messages`, `solana-accounts-db`, `solana-program-binaries` (not
currently in the lockfile), `solana-svm`, `solana-runtime-transaction`, and
`solana-vote`, changing `Cargo.lock` and the whole workspace feature
unification. bm-parity therefore vendors against a parity-local mirror
(`src/stake_table.rs`) exposing exactly the consumed surface
(`vote_account_stake`, `total_stake`). **Gate-6 decision required:** accept
the mirror for the final cut, or vendor/patch a constructor at the fork
revision.

## Items cut from the HSF production code, and why

1. `new_from_frozen_banks`, `new_from_bank_forks` — construct from
   `Arc<Bank>` / `Arc<RwLock<BankForks>>`.
2. `heaviest_slot_on_same_voted_fork` — consumes `Tower`.
3. `impl ForkChoice` — `compute_bank_stats` (Bank, `Measure`,
   `datapoint_info!`, `LatestValidatorVotesForFrozenBanks`) and
   `select_forks` (Bank, Tower, ProgressMap, BankForks); its two pure
   methods (`mark_fork_invalid_candidate`, `mark_fork_valid_candidate`) are
   re-homed verbatim as inherent `pub fn`s.
4. upstream `#[cfg(test)] mod test` (≈3,270 lines) — `VoteSimulator` +
   Bank-fixture bound.

## Modules known to be required by later phases (not vendored yet)

- `core/src/consensus/tower_vote_state.rs` (Tower switch/lockout/vote
  threshold; Phase 3 processed selection),
- `core/src/consensus/progress_map.rs` (confirmation-relevant progress state;
  Bank-coupled),
- `core/src/consensus/fork_choice.rs` (the `ForkChoice` trait itself),
- verified gossip/replay vote multiplexing from
  `core/src/cluster_info_vote_listener.rs`, and
- pending/frozen optimistic-confirmation transitions from
  `rpc/src/optimistically_confirmed_bank_tracker.rs`.

Each will repeat this analysis before vendoring; restoring the upstream HSF
test module verbatim (with `VoteSimulator`) is a gate-6 option that would
require a test-only `Bank`/`BankForks` surface via `solana-runtime`.
