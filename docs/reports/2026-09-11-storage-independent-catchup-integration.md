# Storage-independent replay: catch-up base integration

Date: 2026-09-11. Operator approved integrating the committed catch-up base as a
merge after a read-only ownership and overlap review.

## Inputs and resolution

- Destination: `bm-storage-independent-replay`, parent
  `da9345a6a4ec48a6e90db89b0a0cdf3d4b9e2ed5`.
- Incoming: `0.1-replay-perf-catchup`, parent
  `0d11fd68652b932d6f766b13dc4969d23369d8b4`.
- Common ancestor: `1659429010225568893b0cca29c88ababac0ddfe`.
- Incoming commits:38fa528(cache tiers),bc2f8ef(post-root repair refresh),
  f42ef92(dashboard),19192eb(tooltips),0d11fd6(fresh-bootstrap evidence).

`git merge --no-commit --no-ff 0d11fd68652b932d6f766b13dc4969d23369d8b4`
merged code automatically. Only STATUS.md and CHANGELOG.md conflicted at their
newest entries. Resolution preserves both histories, adds this integration
record, and updates stale STATUS cache/repair deployment summaries using the
incoming continuation report. Dated source reports remain unchanged.

Cargo.toml, Cargo.lock and lib/parity are identical to the destination parent.
The Agave pin remains39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72. Incoming BM cache
quotas and root/repair lifecycle integration require no new native export.
Persistent-worker execution and native lazy selection remain present alongside
both repaired root-maintenance call sites. The base worktree's uncommitted
shared-read stake-history rebase is outside these committed inputs and remains
a separate candidate; no file from that worktree was copied into this merge.

## Local validation

Platform: macOS/aarch64. All following commands passed on the combined code:

```sh
ulimit -n 65536
cargo test -p bm-replay --release --locked program_cache_multiplier
cargo test -p bm-replay --release --locked production_coordinator_executes_no_vote_siblings_roots_winner_and_drains_served_bank
cargo test -p bm-replay --release --locked scheduler::tests
cargo test -p bm-replay --release --locked persistent_execution_workers_reuse_and_quiesce_after_rejection
cargo test -p bm-replay --release --locked same_entry_program_and_stake_commits_roll_back_on_outer_failure
cargo test -p bm-parity --test source_provenance --release --locked
python3 ops/grafana/dashboard.py --check
make gate
```

Focused results:2 cache-tier tests,1 production coordinator test,13 scheduler
tests, persistent-worker and same-pool real-SBF regressions,5 provenance tests.
Expected caught panic output from invalid-width and cooperative-loader fixtures
occurred during passing tests; no test or gate stage failed.

Full gate passed formatting, workspace check, all-target clippy, release workspace
tests and release workspace build. Replay467 passed/3 ignored; shred100 passed;
snapshot57 unit/16 integration passed. The existing dependency future-compatibility
warning for proc-macro-error2 v2.0.1 remains.

Dashboard check validated139 panel/row IDs, layout bounds/non-overlap,421 queries
and251 explicitly referenced metric families. PromQL parser and live Grafana
validation were not run during integration; the original synthetic evidence is
retained in the incoming dashboard report. Final diff whitespace checks passed.

This validation establishes local integration compatibility, not a throughput or
RSS improvement. No host process, checkout, configuration or store was changed
by this integration. Linux combined-revision validation, live catch-up gain,
oracle coverage and sustained acceptance remain open.
