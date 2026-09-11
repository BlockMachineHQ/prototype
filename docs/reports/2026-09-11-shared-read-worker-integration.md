# Shared-read stake rebase and persistent-worker integration

Date: 2026-09-11. Operator approved merge, composition validation, commit and push.

## Identity and scope

- Destination parent:88c794af05696d9ecbba4f129ab16b30bb30f2ee,
  `bm-storage-independent-replay`.
- Incoming parent:4e122fdb09d684d24d4fd4e5b7a4015bb21886b7,
  `0.1-replay-perf-catchup`.
- Incoming commits:6c50e35(cold monitoring),4e122fd(shared-read rebase).
- Agave pin:39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72. Cargo.toml, Cargo.lock
  and lib/parity have no diff from the destination parent.

Code merged automatically. STATUS.md and CHANGELOG.md conflicted at their newest
entries; resolution preserves both histories and removes stale current claims
that the candidate remains uncommitted. Native exports were not changed: the
incoming work operates on BM stake histories, retained budgets and root lifecycle.
The incoming implementation report remains the owner of its design and original
benchmarks: [shared-read rebase](2026-09-11-shared-read-rebase.md).

## Composition coverage

Production root maintenance runs between candidate executions, after transaction
handler scopes finish. Both phases use the existing execution pool. The incoming
pressure regression originally used separate pools for transaction execution and
rebasing, so it did not cover this composition.

The test now keeps one four-worker ReplayHarness alive for a real vote transaction,
root adoption, parallel stake preparation/ordered descendant publication under
the existing tight retention limit, then real transfers from both serial and
parallel rebased topologies. A cfg(test) pool accessor and a fixture helper expose
this existing pool only to tests. Optional scratch must actually be admitted;
the final retained charge matches the serial requirement. Both topology results
must have equal bank hashes and credit the recipient exactly one lamport.
The existing pressure/partial-publication/error-precedence cases remain intact.

This composition test uses native vote/system execution, not a new SBF fixture.
The separate existing same-pool real-SBF rollback/reuse regression also passed.
All added integration Rust changes are test-only.

Dashboard descriptions in the generator and JSON now explicitly distinguish
overlapping stake-worker elapsed sums and retry-inclusive attempt counts from
enclosing root-rebase wall time and unique published descendants. Queries, panel
IDs and units are unchanged.

## Validation and development failures

Platform: macOS/aarch64. Release locked focused tests passed:

```text
parallel_rebase_publication_matches_serial_under_pressure
shared_read_rebase_siblings_budget_and_panic
optional_rebase_unavailable_state_preserves_structural_failure_order
descendant_rebase_capacity_failure_poisoned_writer_cannot_checkpoint
persistent_execution_workers_reuse_and_quiesce_after_rejection
same_entry_program_and_stake_commits_roll_back_on_outer_failure
```

Commands used `ulimit -n 65536` and `cargo test -p bm-replay --release --locked
<filter>`. All five `cargo test -p bm-parity --test source_provenance --release
--locked` tests passed. Full `make gate` passed formatting, workspace check,
all-target clippy, release workspace tests and release build: replay470 passed,
4 ignored; shred100; snapshot57 unit/16 integration passed. Expected caught-panic
output from failure-path fixtures is not a failed test.

The initial format check requested wrapping two new assertion chains; corrected.
Two development runs failed in the extended fixture: its first recipient was
absent, then a funded recipient also collected2500 lamports of leader fees.
The final recipient is an existing non-leader account, isolating the one-lamport
transfer. These were fixture assumptions; no production adjustment was needed.
The complete focused command sequence and full gate passed after correction.

`python3 ops/grafana/dashboard.py --check` passed139 panel/row IDs, layout checks,
421 queries and251 explicitly referenced metric families. PromQL parsing and
Cloud publication were not rerun for tooltip-only changes. No benchmark speedup
or combined-revision Linux/live acceptance is claimed.

## Last D1 observation (before this integration)

Operator-launched88c794a was observed read-only at04:56:25–04:57:25UTC,
PID34415/start ticks372264, clean checkout and matching executable device/inode
65027:689537, tmux0:1.1. Log`/home/bm/.blockmachine/logs/bm-20260911T044028Z.log`.
It reused the default ledger checkpoint446063361; prior log recorded clean
checkpoint publication04:40:15.945 and launcher exit0. New log recorded resume
at04:41:20.431. No ERROR/panic/fatal/exit line was found in the new log then.

The60.12659951s interval advanced processed446065254→446065375 (2.012/s),
tip446071324→446071511 (3.110/s), reported lag6099→6153. Matches4795→4907;
pending13 unchanged, aged-out unreconciled/mismatch/prefetch/flush errors0.
Repair stale-selection calls7 unchanged. Payload quota939524096 bytes confirms
tier1. CPU3.668 logical CPUs; RSS21630688→21599544KiB. These are bounded
pre-integration observations, not a current liveness or restart authorization.
No host operation was performed during the merge/validation task.
