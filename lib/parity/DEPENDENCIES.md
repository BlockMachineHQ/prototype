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
| `tower_vote_state` | `core/src/consensus/tower_vote_state.rs` | yes, fully | yes (7 tests, pass unmodified; moved `solana-vote-program` from dev to regular dep — already in the lockfile) |
| `tower_selection` | `core/src/consensus.rs` (Tower methods :804-855, :928-952, :1316-1409, switch kernel :1212) | bodies verbatim; re-homed as free functions over `TowerVoteState` with explicit threshold/stray params (header lists every deviation) | no upstream test module (Bank-coupled); 5 bm tests mirror the upstream semantics (recency/lockout, stake thresholds, switch kernel, switching-proof topology, GCA/descendant helpers) |
| `unfrozen_gossip_verified_vote_hashes` | `core/src/unfrozen_gossip_verified_vote_hashes.rs` | yes, fully (one import rewrite to the vendored latest-votes module) | yes (1 test, passes unmodified) |
| switch assembly (2026-09-04) | `core/src/consensus.rs:959-1276` (`Tower::make_check_switch_threshold_decision` + `SwitchForkDecision`) | re-homed into `tower_selection` as free functions over the vendored HSF + latest-votes maps; the bank-coupled progress-map lockout-interval loop is approximated by the replayed latest-frozen-vote map with the gossip-loop's validity predicate (every deviation in the function header) | no upstream test module (VoteSimulator/Bank-coupled); bm mirror tests in `lib/replay/src/shadow.rs` (proof assembled, insufficient proof refused, duplicate-slot collision refusal, gossip parking) |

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

## Gossip decoding: the `conformance` feature decision

Recovering gossip votes with full `(voter, slot, hash, root)` from the
captures requires decoding wire `Protocol` packets, but the entire surface
(`Protocol`, `deserialize_protocol`, `CrdsValue::data()`,
`Vote::transaction()`) is `pub(crate)` in solana-gossip 4.2.1. The public
`gossip_decode_to_effects` API (returning protosol structs whose
`GossipVote.transaction` bytes are a wincode `Transaction`) lives behind
solana-gossip's `conformance` feature. bm-parity enables it; the lockfile
cost is **protosol 9.0.1 plus prost/prost-derive 0.11.9** (anza-published
pure data crates; prost 0.14.4 was already in-tree via fanout/stream, so
both versions now coexist). The alternative — mirroring the `Protocol`
enum plus `PruneData`/`CrdsData`/`ContactInfo` shapes locally with wincode
derives — was rejected as unmaintainable. Feature unification means
workspace-wide test builds compile solana-gossip with `conformance`
(unreferenced code is link-time dead; runtime behavior unchanged). **Gate-6
note:** if the final cut vendors the consensus modules without this decode
path, drop the feature and the protosol/prost 0.11.9 lock entries.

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

- ~~the Tower switch/lockout/vote-threshold checks themselves~~ — vendored
  2026-09-03 as `tower_selection.rs` (the scoped pure leaf set:
  `is_recent`/`has_voted`/`is_locked_out`, `check_vote_stake_thresholds`
  with the single-threshold helper + optimistic bypass, the switch kernel
  `switch_threshold_exceeded`, `is_valid_switching_proof_vote`,
  `is_descendant_slot`, `greatest_common_ancestor`; `VOTE_THRESHOLD_SIZE`
  re-declared from `solana-runtime/src/commitment.rs:9` without taking the
  solana-runtime dependency). The switch-proof ASSEMBLY was re-homed
  2026-09-04 into `tower_selection.rs`
  (`make_switch_threshold_decision`/`SwitchForkDecision` over the vendored
  HSF and the vendored `LatestValidatorVotesForFrozenBanks`, with the
  lockout-interval loop approximated — see the vendored table).
  `core/src/unfrozen_gossip_verified_vote_hashes.rs` vendored verbatim the
  same day (gossip-vote parking feeding latest-votes at freeze). Still NOT
  vendored (bank/storage-coupled Tower): `new_from_bankforks`,
  `record_bank_vote(&Bank)`, `last_voted_slot_in_bank`,
  `refresh_last_vote_timestamp`, Tower save/restore (`TowerStorage`),
  `reconcile_blockstore_roots_with_external_source`, upstream's
  `check_switch_threshold` wrapper (trace-log volume gating only), and
  `HeaviestSubtreeForkChoice::heaviest_slot_on_same_voted_fork` — its only
  selection consumer is the failed-switch super-refresh, which the
  zero-stake observer profile degenerates away (`last_vote_able_to_land`
  is unconditionally true: the observer never lands votes), so it stays
  cut until a consumer exists. The propagation precondition is omitted
  per the Phase 0 profile finding.
- `core/src/consensus/progress_map.rs` (confirmation-relevant progress state;
  Bank-coupled),
- `core/src/consensus/fork_choice.rs` (the `ForkChoice` trait itself),
- verified gossip/replay vote multiplexing from
  `core/src/cluster_info_vote_listener.rs`, and
- pending/frozen optimistic-confirmation transitions from
  `rpc/src/optimistically_confirmed_bank_tracker.rs`.

## No vendoring needed: `cost_tracker` (resolved 2026-09-02)

`cost-model/src/cost_tracker.rs` was scoped for vendoring and resolved
differently: `solana-cost-model` is already a workspace dependency patched to
the same pinned fork revision (`3e51643`), and its crate root exposes
`cost_tracker`, `cost_model`, `transaction_cost`, and `block_cost_limits`
publicly behind `agave-unstable-api` (now declared explicitly on the
workspace entry rather than inherited from feature unification). Dead-bank
cost parity therefore consumes the pinned crate directly — exact code, no
copy, upstream tests live in the crate — instead of a lib/parity vendored
copy. The Phase 2 work is wiring per-bank `CostTracker::try_add` admission
into observer-bank replay (`lib/replay`), not a port.

Each will repeat this analysis before vendoring; restoring the upstream HSF
test module verbatim (with `VoteSimulator`) is a gate-6 option that would
require a test-only `Bank`/`BankForks` surface via `solana-runtime`.
