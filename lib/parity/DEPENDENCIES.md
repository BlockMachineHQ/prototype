# bm-parity source cut and dependency findings

Implementation cut originally audited 2026-09-07. This records source identity
and allowable adaptations, not runtime parity acceptance or a gate-6/S6/S7
approval. Original source: BlockMachineHQ/agave
`3e516432e5d4029c16ee88c59a9bda02e997cb5a` (upstream `v4.2.1 @ c4b48df`
plus the Bank-free shred recovery export).

[`SOURCE_MANIFEST.txt`](SOURCE_MANIFEST.txt) owns exact source paths and Git
blob SHA-1 identities at that origin, including nonvendored wrapper sources,
and the separately identified currently resolved fork revision.
`tests/source_provenance.rs` verifies these against actual Cargo checkout
contents, five complete modules against explicit adaptations, every retained
HSF function body, and threshold/topology source bodies. It fails rather than
silently skipping a missing/mismatched checkout. The source root is obtained
from locked offline Cargo metadata filtered to the rustc host platform; both
the resolved source identity and checkout HEAD must match the manifest.

## Included Source

All paths in this table are relative to the manifest's Agave revision.

| Local module | Exact source path and cut | Allowed adaptations |
|---|---|---|
| `tree_diff` | `core/src/consensus/tree_diff.rs`, complete | Provenance header only; no upstream test module exists |
| `vote_stake_tracker` | `core/src/consensus/vote_stake_tracker.rs`, complete including test | Provenance header only |
| `tower_vote_state` | `core/src/consensus/tower_vote_state.rs`, complete including tests | Provenance header only |
| `latest_validator_votes_for_frozen_banks` | `core/src/consensus/latest_validator_votes_for_frozen_banks.rs`, complete including tests | Provenance header and `SlotHashKey` import relocation; former local replay-map accessor removed |
| `unfrozen_gossip_verified_vote_hashes` | `core/src/unfrozen_gossip_verified_vote_hashes.rs`, complete including test | Provenance header, latest-votes import relocation, `add_vote` visibility widened from `pub(crate)` to `pub` |
| `heaviest_subtree_fork_choice` | `core/src/consensus/heaviest_subtree_fork_choice.rs`, production region 1-1417 with cuts below | Imports, local epoch-stake projection, logging import, inherent public duplicate-validity methods, `ancestors` ungated for runtime, test-only dead-code allowances, comments/formatting; retained function bodies source-checked |
| `tower_selection` leaves | `core/src/consensus.rs`: recency, voted, lockout, vote-threshold/optimistic bypass, switching-proof vote validity, descendant/GCA helpers, constants and decision enums | Free functions and explicit Tower fields; diagnostics omitted; comment typo fixes; simulated stack renamed to preserve PRE-vote bypass input; not verbatim source |
| `tower_selection` switch assembly | `core/src/consensus.rs:959-1275`, `Tower::make_check_switch_threshold_decision` | Explicit Tower inputs, borrowed progress projection, candidate epoch stake projection; diagnostics/first-check logging omitted; algorithm order retained |
| `tower_selection` progress projection | `core/src/consensus/progress_map.rs`: interval types, `ForkStats::{computed,bank_hash,lockout_intervals}`, `ProgressMap::get_hash` | Interval shape copied with equality derives; `SwitchBankStats`/`SwitchProgress` are local borrowed projections, NOT the full ProgressMap |
| `VOTE_THRESHOLD_SIZE` | `runtime/src/commitment.rs` | Constant redeclared without a production runtime import |
| `stake_table` | Consumed surface of `runtime/src/epoch_stakes.rs` | Local `{vote account -> stake, total_stake}` projection, not the upstream struct |

The old blanket "mechanical-only" and "bodies verbatim" descriptions were
incorrect for Tower assembly and the local wrapper. The old gossip header also
omitted the visibility widening. Source checks now pin these distinctions.
The former `solana-runtime/src/commitment.rs` citation was not a source path;
the correct path is `runtime/src/commitment.rs`.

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
tests, not an independently produced runtime reference. Caller and producer
contracts are in [`PRE_LATCH_HANDOFF.md`](PRE_LATCH_HANDOFF.md). The strict
transition comparator remains unchanged; no polling substitute is authorized.

## Excluded Source

- HSF `new_from_frozen_banks`/`new_from_bank_forks` (232-271), which require
  Bank/BankForks; `new` and `add_new_leaf_slot` supply the owned local topology.
- HSF `heaviest_slot_on_same_voted_fork` (1139-1212), which requires Tower.
- HSF `impl ForkChoice`'s Bank-coupled `compute_bank_stats`/`select_forks`
  (1247-1328). The two pure validity methods (1329-1380) move unchanged into
  the inherent impl; TreeDiff's impl moves after it without body changes.
- HSF upstream test module (1418-4688), which requires VoteSimulator and
  Bank/BankForks fixtures. Retained production-region test helpers remain.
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

`Cargo.toml`/`Cargo.lock` own exact dependencies and features. This update adds
no dependencies, Bank/validator imports, feature flags, Cargo pins or lock edits.
The stake projection avoids enabling `solana-runtime/dev-context-only-utils`,
whose constructor/test infrastructure adds dependencies through multiple crates.
Accepting this projection for the final runtime cut still requires gate review;
constructor convenience is not proof that input stakes were captured correctly.

The existing gossip capture decoder uses `solana-gossip/conformance` because
Protocol/CRDS decoding is otherwise private. Its historical cost includes
`protosol 9.0.1` and `prost`/`prost-derive 0.11.9`; this was not a lock change
limited to the bm-parity package entry. Feature unification applies workspace
wide. Removing the decode path/features is a separate dependency decision.
The existing default-feature `solana-runtime` dev dependency supplies the
upstream vote-stake-tracker test's commitment constant, not Bank services.

Cost admission consumes `cost-model/src/cost_tracker.rs` directly from the same
pinned dependency behind `agave-unstable-api`; no local cost-tracker copy exists.
Independent transition capture, optimistic-confirmation service semantics and
the final authority switch remain outside this source-cut acceptance claim.
