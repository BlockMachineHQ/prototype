# Native program-cache replacement

Date: 2026-09-12. BM base:ad27ecc (bm-storage-independent-replay).
Pinned Agave:39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72. Local macOS/aarch64.

## Operator decision

The goal is to delete BM-specific machinery by consuming native Agave behavior,
not transplant the BM subsystem into the fork. Operator explicitly accepted native
count-based eviction instead of program-cache byte quotas. BM account storage
remains independent; the retained-account/bank budget is not a program-memory or
whole-process ceiling. No new native module, export or dependency pin is required.

## Native implementation consumed

Inspected the exact pinned source in the matching Agave worktree:

- svm/src/transaction_processor.rs: `new_from` shares `global_program_cache`;
  successful batch processing with loaded/modified entries invokes native
  `evict_using_random_selection` with90% of MAX_LOADED_ENTRY_COUNT512.
- program-runtime/src/loaded_programs.rs: native version/environment extraction,
  cooperative loading, randomized retention-score eviction and root pruning.
- runtime/src/bank.rs: root/environment pruning and deployment-slot pruning.
- core/src/replay_stage.rs: duplicate-bank purge invalidates program deployments.

BM now uses the shared native index rather than constructing a private code index
and seeding it from an immutable BM-selected resident set each candidate. Native
account resolution, loader checks, visibility delays, execution and eviction run
through the same SVM path. The optional ProgramLoadCache callback is None; prior
receipt APIs remain in the unchanged pin but BM no longer consumes them.

## Exact-bank lifecycle adapter

Native V1 fork relationships and deployments are slot-qualified. BM can retain
conflicting exact banks at one slot, including banks with the same parent. A
shared slot-only graph cannot distinguish those versions by itself.

The adapter records only the exact bank last successfully executed into the
shared cache. Extending that exact parent preserves its unrooted code. Switching
to another parent invokes native `prune` with a root-only graph before execution,
discarding all unrooted entries, including unloaded versions and tombstones.
Rejected/unwound execution also prunes unrooted entries after all handlers join.
The active exact-ancestry graph is rebound to the shared canonical graph before
the temporary graph drops. Root adoption selects the cache lineage before
advancing the native root, then uses native root/environment pruning.

This is deliberately conservative: returning to another valid fork may cold-load
its unrooted programs. It retains no parallel cache, receipt registry, secondary
ranking policy or payload-reservation graph. Rooted code survives normal switches;
native eviction still governs its residency. Parent selection no longer resets
the shared native root to a potentially older frozen account anchor.

Transaction processors retain bank-local sysvars, execution configuration,
runtime environment and upcoming-epoch preparation. `new_from` normally shares
the latter as well; BM installs a separate native preparation object from the
selected bank's saved context so speculative epoch migration cannot alter the
restored canonical selection. Builtins are registered for inherited epoch changes
and root adoption; ordinary same-epoch children use native inherited builtin state.

## Deleted machinery and telemetry

Removed compiled_reuse.rs, compiled_reuse_tests.rs, program_cache_retention_tests.rs
and cache_admission_metrics.rs; removed FrozenProgramCache, RetainedCompiledProgram,
freeze-time export/filter/ranking/retention, payload/metadata quotas and owner
categories, byte-ranking configuration, weak discovery and ranking-history tracking.
BM_PROGRAM_CACHE_MULTIPLIER and BM_EXPERIMENTAL_BYTE_CACHE_RANKING are no longer
read. An environment carrying those old names does not tune the new cache.

Removed seven program-cache quota/discovery/history/admission/refusal metric
families and dashboard panels2011–2013. Native cache/SVM measurements remain;
their documentation distinguishes execution-interval deltas from between-bank
pruning. Retained-byte metrics explicitly exclude the native program cache.
Generated dashboard/coverage checks report136 panel/row IDs,413 queries and244
explicitly referenced production metric families. No Grafana Cloud write occurred.

The implementation/dashboard change removes approximately4,700 net lines across
14 files, including obsolete policy tests, before adding this report/tracker entries.

## Validation and failures

The modified real-SBF cache regression checks warm exact-parent reuse against
forced native cold loads, different same-slot upgrade ELFs and close, descendants
visited in reverse sibling order, environment replacement, and canonical account/
checkpoint restoration. One ELF returns success; the conflicting ELF returns
Custom(1), so transfer effects distinguish genuine behavior from equal failures.

The same regression populates more than512 loaded entries and executes a real
cold program load through SVM; native eviction leaves460 loaded entries. Filler
keys share a real executable, so this establishes count behavior, not512 distinct
compilations or an RSS bound. The real-root fixture executes41 programs over40
banks, verifies the hot rooted entry remains shared, and advances durable root10.

Existing same-pool SBF success/rejection/success still checks account balances,
bank hashes, capitalization and statuses; a rejected upgrade must be absent from
the native index before the next bank runs. Epoch, historical-parent, same-pool
stake rebase and cooperative-loading panic/join regressions remain exercised.

Development failures:

- Initial compilation found four old FrozenBank cache-inspection callers; these
  now inspect the shared driver cache or validate executable/account outcomes.
- Old debug-string/cache-isolation assertions failed because shared native cache
  statistics and residency intentionally persist. Updated them to assert shared
  identity, invalidation, preserved bank/account state and terminal poison behavior.
- The first full replay run found a genuine upcoming-environment rollback error
  from `new_from` sharing preparation state. Bank-local preparation fixed it;
  the unchanged migration/competing-epoch tests pass. Other failures in that run
  were obsolete private-cache assumptions described above.
- A final source review removed the old per-parent native-root assignment;
  focused native/historical-parent checks and the full gate were rerun afterward.

Final validation commands included release/locked bm-replay filters `native_cache_`,
`same_entry_program_and_stake_commits_roll_back_on_outer_failure`,
`retained_competing_epoch_contexts_rewards_and_environments_are_isolated`,
`migration_env_boundary_selection_and_old_early_install_differ`,
`retained_scope_restores_workspace_on_success_error_panic_cost_and_budget_failure`,
`retained_cooperative_loading_panic_wakes_all_handlers`, and historical-parent tests.
All five bm-parity source_provenance tests passed. Final `make gate` passed format,
workspace check, all-target clippy, release workspace tests and release build:
**replay447 passed,2 ignored; shred100; snapshot57 unit/16 integration**.
The prior470/4 replay denominator included23 passing and2 ignored tests for the
deleted custom cache machinery. They are not claimed as new native coverage.
`python3 ops/grafana/dashboard.py --write` and `--check` passed; PromQL parsing
and live datasource validation were not performed. Cargo/lock/provenance sources
remain unchanged. Existing proc-macro-error2 future-compatibility warning remains.

No host run or store was touched. Linux/live throughput, JIT/RSS behavior under
native count eviction, branch-switch cold-load cost and sustained acceptance
remain unmeasured for this change. No causal speedup or memory reduction is claimed.
