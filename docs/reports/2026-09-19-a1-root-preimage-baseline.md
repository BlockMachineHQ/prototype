# A1 RA-1 preimage-maintenance baseline — 2026-09-19

## Identity and authorization

Operator requested a before/after performance experiment on A1, authorized a
checkpoint stop and same-clean-store resume, and explicitly approved committing
and pushing the bounded experiment to `bm-replay-root-cost-experiment`.
Performance evidence is profiling, not slots/second: the run is repair-driven
with no current direct shred source. No endpoint or run-setting change is planned.

Inspected A1 checkout is clean at BM
`2a97172c52a9a077134928b373b74231268092fe`; pinned Agave is
`39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`. Runtime sources, Cargo pins, Makefile
and profiler scripts have no diff from `4433296` to this documentation head.
PID 4187727 started September 15 18:16:24, running
`/home/bm/prototype/target/release/bm`; both `/proc/4187727/exe` and checkout
binary SHA-256 are
`50f0bafb3307e9a3987861276789d7324fcd7fd69a5c87395614808b30eb366b`.
This identifies the actual executable independently of the newer documentation
checkout; it is not a claim that the executable was built at that newer SHA.

Run: tmux `0:1.1`, default Makefile flags, standard ledger/snapshot/log paths,
14 execution threads, 4 GiB configured read cache, 8 GiB retained-byte limit;
profiler allowlisted environment is empty. Phase 9, zero mismatch and flush
error; repair counters advance while the direct-ingress tip is stale.

## Capture and measured baseline

On the unchanged checkout, tmux window `ra1-before` ran:

```sh
make -C /home/bm/prototype profile PROFILE_SECONDS=30
make -C /home/bm/prototype profile-export
make -C /home/bm/prototype profile-render
```

Evidence directory:
`/home/bm/.blockmachine/logs/profile-20260919T170730Z-bm-eu-a1`.
Raw traces and rendered report remain on A1; the existing analyzer fetched the
BM-filtered export locally for analysis. CPU census/sample ratio 89.27%, 5,370
samples, 109.59 sampled CPU seconds, unresolved leaf weight 17.49 seconds.
Inclusive `stage_commit_inner` sampled weight is 0.939 seconds; this includes
reserve, capture and publication and is not pure mutex time.

The unprofiled bracket is 17:07:31–17:08:01 UTC, 100 root applications and 100
advanced slots, 148,847 transactions. There are 8,955 major faults, 4.12 CPU
cores consumed on average. CPU capture envelope 17:08:01–17:08:43 includes
attachment/teardown; sample timestamps cover a narrower interval. Do not treat
the entire envelope as sampled CPU time.

| Wall scope | Unprofiled ms/root | CPU-envelope ms/advanced slot |
|---|---:|---:|
| Root commit preimages | 5.679 | 5.396 |
| Root commit publish | 2.856 | 2.877 |
| Root commit reserve | 0.765 | 0.765 |
| Root submit | 9.916 | 9.653 |
| Root adopt status-labelled scope | 4.760 | 5.083 |
| Root adopt processor | 2.198 | 2.305 |
| Root rebase | 12.600 | 14.496 |
| Feed root scope | 37.083 | 39.613 |

These scopes nest; do not add them. No mismatch or unreconciled increment in
either window. Cache counters in the unprofiled bracket show 346 reloads,
352 misses, five insertions, 539 ms aggregate JIT work and 1,944 ms aggregate
program-cache work. Counters exclude between-bank pruning, so they cannot
establish how many reloads root adoption caused.

Memory snapshot: RSS 48,462,464 KiB; anonymous 17,934,512 KiB; file PSS
30,527,418 KiB. No cgroup OOM events. Retained depth and warm file residency
must be recorded again after restart; the old process has run for days.

## Selected experiment

Batch preimage membership and insertion under one lock per anchor per pass.
Release the anchor guard before storage reads/reservations. Preserve all-plan
preflight, first-value captures, one shared value per distinct key, exact
charges/refunds, duplicate-write handling and the existing hot-lock visibility
barrier. No account-view/index/store redesign or dependency change.

Current code already shares `SavedPreimage` values: the September 15 report's
per-anchor base-read characterization does not match this implementation.
The remaining measured target includes locking and bookkeeping, not just reads.

Local fixed-workload fixture: 4,096 hot keys, 256-byte accounts, 24 measured
iterations after one warmup, setup/pin creation/vector construction/flush
excluded, release build on the local macOS machine. Baseline uses unchanged
production code plus the fixture; after uses the proposed batched path.

| Anchors | Before median / p90, us | After median / p90, us |
|---|---:|---:|
| 1 | 1251 / 1443 | 1098 / 1193 |
| 2 | 1485 / 1568 | 1162 / 1239 |
| 8 | 3147 / 3436 | 1761 / 1899 |

This is supporting controlled evidence, not an A1 improvement claim. The test
allocator/platform, hot-state inputs and lack of concurrent readers limit it.
Live before/after profiling remains required, including neutral or adverse
results. Root selection is held constant for this operator-selected maintenance
experiment, so the baseline is explicitly not fully Agave-aligned.

## RA-1 audit blockers retained

At the revision pair above, production callers show:

- `feed::apply_cluster_roots_with_pool` chooses the greater usable Tower or
  supermajority root; native `ReplayStage::handle_votable_bank` roots on Tower
  eviction and passes supermajority separately for retention.
- BM status expiry deletes individual expired-root origins and ancestry;
  native `StatusCache::purge_roots` retains blockhash buckets by maximum insertion
  slot and lookup also uses bank ancestors. Status visibility differs; a valid
  transaction-level duplicate-admission witness remains unproven.
- BM root notifications precede retirement/rebase; native `votor/root_utils`
  notifications follow the replay-maintenance callback.
- `adopt_observer_root` can over-prune valid program deployments and restore
  consumed environment preparation. Residency/lifecycle differs; execution
  error and live cost are unproven. Preserve same-slot exact-bank isolation.
- BM retains root and descendants, without native's historical finalized floor.
  Existing valid-pin containment does not establish serving parity.
- Confirmation contradiction root vetoes differ from native optimistic violation
  reporting; duplicate repair and actual oracle mismatch require separate cases.

Correct root authority first in the parity work, then native-differential status
retention, completion notifications, cache lifecycle, historical retention and
failure-contract fixtures. Root selection/restoration and scheduler/verification
quiescence remain contract checks. No RA-1 closure is claimed by this experiment.

## Local validation before deployment

- `cargo test -p bm-replay --release --locked profile_stage_commit_with_live_anchors -- --ignored --nocapture`:
  baseline and batched fixture passed (initial fixture compile missed a qualified
  `Instant`; corrected before measurement).
- `cargo test -p bm-replay --locked overlay::tests`: 22 passed, one ignored.
- New later-anchor reservation-failure test passed: earlier capture plans remain
  unpublished, all charges refund, and retry succeeds.
- `cargo fmt --all -- --check` passed.
- `make gate`: fmt/check/clippy/tests passed (451 replay passed, three ignored);
  tool's 120-second ceiling interrupted final release build. Remaining targets
  `make build profile-selftest` passed. No failed test was hidden or skipped.
- A1 build/gate/restart and post-change measurements are not yet performed in
  this baseline report.
