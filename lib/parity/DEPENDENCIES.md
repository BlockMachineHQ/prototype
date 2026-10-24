# bm-parity source cut and dependency findings

Implementation cut originally audited 2026-09-07. This records source identity
and allowable adaptations, not runtime parity acceptance or a gate-6/S6/S7
approval. Original source: BlockMachineHQ/agave
`3e516432e5d4029c16ee88c59a9bda02e997cb5a` (upstream `v4.2.1 @ c4b48df`
plus the Bank-free shred recovery export).

[`SOURCE_MANIFEST.txt`](SOURCE_MANIFEST.txt) owns exact source paths and Git
blob SHA-1 identities at the currently selected revision, including runtime
implementations and native core reexports/adapters. The original origin and
original Tower blob remain separately recorded; the current native Tower blob
changes only an unused test import (`ForkChoice`).
`tests/source_provenance.rs` verifies these against actual Cargo checkout
contents, runtime exports/core sharing structurally, the native HSF map API's
delegation to the lookup kernel, and retained Tower threshold/topology bodies.
It does not compare reexports as though they were implementation bodies. It fails rather than
silently skipping a missing/mismatched checkout. The source root is obtained
from locked offline Cargo metadata filtered to the rustc host platform; both
the resolved source identity and checkout HEAD must match the manifest.

The manifest also identifies the shared `schedule_next_task` primitive, its
native unified-scheduler-pool caller, and external consumer contract tests.
Their blob identities are checked from the selected Cargo source. The native
pool is also a workspace dependency: replay uses its reusable sessions through
[`native_execution.rs`](../replay/src/native_execution.rs).

## Included Source

All paths in this table are relative to the manifest's Agave revision.

| Local module | Exact source path and cut | Allowed adaptations |
|---|---|---|
| `tree_diff` | `runtime/src/consensus/tree_diff.rs` (moved from core consensus) | Runtime module reexport; no local body |
| `vote_stake_tracker` | `runtime/src/consensus/vote_stake_tracker.rs` (moved from core consensus) | Runtime module reexport; no local body |
| `tower_vote_state` | `runtime/src/consensus/tower_vote_state.rs` (moved from core consensus) | Runtime module reexport; no local body |
| `latest_validator_votes_for_frozen_banks` | `runtime/src/consensus/latest_validator_votes_for_frozen_banks.rs` (moved from core consensus) | Runtime module reexport; no local body |
| `unfrozen_gossip_verified_vote_hashes` | `runtime/src/consensus/unfrozen_gossip_verified_vote_hashes.rs` (moved from `core/src/`) | Runtime module reexport; public native `add_vote`; no local body |
| `heaviest_subtree_fork_choice` | `runtime/src/consensus/heaviest_subtree_fork_choice.rs` (kernel moved from core consensus) | Runtime module reexport; bm supplies local epoch stake lookup; native core retains ForkChoice/Tower adapter |
| `SlotHashKey` | `runtime/src/consensus/mod.rs` | Runtime type alias reexport, including historical HSF module path |
| `tower_selection` leaves | `core/src/consensus.rs`: recency, voted, lockout, vote-threshold/optimistic bypass, switching-proof vote validity, descendant/GCA helpers, constants and decision enums | Free functions and explicit Tower fields; diagnostics omitted; comment typo fixes; simulated stack renamed to preserve PRE-vote bypass input; not verbatim source |
| `tower_selection` switch assembly | `core/src/consensus.rs:959-1275`, `Tower::make_check_switch_threshold_decision` | Explicit Tower inputs, borrowed progress projection, candidate epoch stake projection; diagnostics/first-check logging omitted; algorithm order retained |
| `tower_selection` progress projection | `core/src/consensus/progress_map.rs`: interval types, `ForkStats::{computed,bank_hash,lockout_intervals}`, `ProgressMap::get_hash` | Interval shape copied with equality derives; `SwitchBankStats`/`SwitchProgress` are local borrowed projections, NOT the full ProgressMap |
| `VOTE_THRESHOLD_SIZE` | `runtime/src/commitment.rs` | Constant remains redeclared in adapted Tower selection |
| `stake_table` | Consumed surface of `runtime/src/epoch_stakes.rs` | Local `{vote account -> stake, total_stake}` projection, not the upstream struct |

The six former complete local copies are deleted. `vendored/mod.rs` preserves
consumer paths with runtime reexports; Tower selection and stake_table remain
local adaptations. `tests/runtime_consensus.rs` checks bm/runtime type identity
and public behavior, not a copied algorithm. Native core type sharing is checked
structurally from the selected source without adding a solana-core dependency.
The 54 original native tests (40 HSF, 14 leaves) are upstream and were reported
passed separately by the export owner, not run by bm's gate. The 14 leaf unit
tests formerly compiled inside bm disappear from its denominator; their public
contracts are covered by grouped integration cases (Tower lockouts/rooting,
replay/gossip latest-vote and dirty-set isolation, stake thresholds and parking).
HSF public fixtures also cover epoch lookup, ties, filtering and invalidation.

## Switch And Capture

- Replay proof uses actual **unsimulated** bank-local intervals, not latest
  replay-frozen votes. Most-recent computed banks on each fork suppress older
  computed ancestors; an uncomputed descendant does not. End equality is
  included, interval starts at/below root or on last-vote ancestry are excluded,
  and stake is deduplicated across all interval banks and the gossip pass.
- Proof numerator and denominator come from the candidate epoch. Vote-threshold
  stake/total remain bank-local. Both use the pinned strict floating-point
  comparisons. The optimistic bypass compares to the pre-vote Tower stack;
  shallow depth-4/5 failures are log-only in the wrapper, while depth 8 vetoes.
- Progress frozen hashes and HSF history are distinct. The supplied candidate
  must match the progress hash (upstream `select_forks` checks this earlier).
  Duplicate rollback uses progress hash absence/replacement while the invalid
  old vote remains in HSF. No HSF-containment approximation remains.
- The bm wrapper captures before speculative rollback, sorts interval records
  only for deterministic capture equality, and feeds HSF through the replay
  dirty set. Equal-slot batched votes collapse to the minimum hash, matching
  sequential pinned HSF updates while satisfying its one-pubkey-per-batch
  assertion. Missing epoch updates defer instead of being consumed at zero.
- Multi-version retention has no automatic slot-keyed BankForks equivalent.
  Unresolved duplicate progress refuses switch assembly. Verified repair must
  explicitly report actual progress removal while HSF retains invalid history.
  Exact-hash transaction/gossip freeze lookup is still a wrapper adaptation;
  captured landed slots use an unambiguous frozen-slot lookup. The pinned gossip
  proof loop itself ignores hash-vector order and uses progress slot topology.
- Exposed HSF duplicate-validity methods are transitions, not verification.
  Their caller must supply actual evidence, bank hashes (not Merkle identities),
  and actual retained-bank removal. No popularity guess establishes validity.

`tests/switch_proof.rs` includes interval/expiration/root, computed descendants,
dedup/38% equality/candidate epoch, the pinned common-ancestor case, pruned
gossip and duplicate-rollback cases. `lib/replay/src/shadow.rs` tests real vote
account capture, dirty-set/freeze lifecycle, same-slot permutations, validity
transitions and shallow/deep threshold behavior. These are source/algorithm
tests, not an independently produced runtime reference. Historical integration
evidence is in [Pre-Latch Integration](../../docs/reports/2026-09-07-prelatch-integration.md);
captured fixture provenance is in [PROVENANCE.md](fixtures/captured/PROVENANCE.md).
Current caller contracts are defined by `lib/replay/src/shadow.rs` and its tests.
The strict
transition comparator remains unchanged; no polling substitute is authorized.

## Excluded Source

- Native core's ForkChoice/Tower adapter is not imported. bm calls runtime
  `new`/`add_new_leaf_slot` with owned topology, not Bank constructors. Validity
  methods and `ancestors` are inherent public runtime methods. Native tests
  remain upstream; bm enables no runtime dev-context features to run them.
- Full Tower storage, timestamp refresh, persisted/stray restoration, Bank
  construction/vote recording, root reconciliation and switch-log bookkeeping.
  Pure switch assembly accepts a stray flag for source semantics; the runtime
  session-local observer passes false and invents no persisted Tower state.
- Full progress, replay/repair services and `core/src/consensus/fork_choice.rs`.
  Repair wrapper contracts were checked against
  `core/src/repair/cluster_slot_state_verifier.rs`; that service is not imported.
  The zero-stake/no-voting observer profile is still the premise for excluding
  propagation/super-refresh behavior. This cut does not authorize validator use.

## Dependency Boundary

`Cargo.toml`/`Cargo.lock` own exact dependencies and features. All 75 Agave
patches move coherently to the selected export revision. Runtime moves from a
bm-parity dev dependency to the normal workspace dependency with only
`agave-unstable-api`, not `dev-context-only-utils`. No solana-core dependency or
validator package is added. The HSF lookup closure uses current bm tables with
zero on missing stake; pending new-epoch deferral and max-slot/min-hash pubkey
collapse remain in Shadow. Explicit Tower total stakes are unchanged.
Unused direct `trees` (dev) and `log` dependencies are removed. Native runtime's
`trees` dependency is optional and is not enabled in the production graph;
the preexisting `solana-ledger -> trees` edge remains, so the package stays locked.
`solana-vote-program` stays: adapted Tower selection uses Lockout and the gossip
decode integration fixture uses TowerSync. No unrelated package versions change.

The existing gossip capture decoder uses `solana-gossip/conformance` because
Protocol/CRDS decoding is otherwise private. Its historical cost includes
`protosol 9.0.1` and `prost`/`prost-derive 0.11.9`; this was not a lock change
limited to the bm-parity package entry. Feature unification applies workspace
wide. Removing the decode path/features is a separate dependency decision.

Cost admission consumes `cost-model/src/cost_tracker.rs` directly from the same
pinned dependency behind `agave-unstable-api`; no local cost-tracker copy exists.
Independent transition capture, optimistic-confirmation service semantics and
the final authority switch remain outside this source-cut acceptance claim.
