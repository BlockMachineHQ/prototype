# A1 RA-1 preimage batching: before/after — 2026-09-19

## Result

The bounded change reduced staging time in the controlled fixture and the
targeted preimage scope in every captured post-change live window. **Whole-root
performance acceptance remains open:** retirement became substantially more
expensive after the restart, and the live windows are not matched inputs or
matched process/cache state. No slots/second improvement is claimed.

Implementation: BM `8b13cdbcc2f06c1f3637a9d250f567ddc364bc67`, compared with clean
checkout `2a97172c52a9a077134928b373b74231268092fe` and its existing executable.
Agave remains `39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`; no dependency/feature,
root-authority, scheduler or account-representation change. The operator selected
this isolated maintenance experiment; the baseline is not fully Agave-aligned.
See the [baseline/audit report](2026-09-19-a1-root-preimage-baseline.md) for source
findings, original binary digest, initial measurements and local validation.

## Implementation and correctness checks

`OverlayStore::stage_commit_inner` now deduplicates keys once, checks membership
under one lock per anchor, releases that lock before base reads/reservations,
and publishes each anchor's entries in a batch only after all plans succeed.
It preserves shared saved values, old-reader visibility, first-value capture,
duplicate writes, deletion/recreation, failed-plan refunds and the hot-lock
barrier. It adds transient per-batch key/index vectors, not persistent indexes
or new account ownership. Missing-entry planning and map extension also change
allocation locality; the experiment is not a measurement of mutex cost alone.

Existing overlay tests cover visibility, concurrency, store-read errors and
reservation refusal. The added later-anchor refusal fixture verifies a fully
prepared earlier anchor is not published when a later reservation fails, all
charges refund, and retry succeeds. Local full gate targets and A1 `make gate`
passed; replay suite: 451 passed, three ignored. The manual timing fixture is
one of the ignored tests, run explicitly before and after locally.

Fixed hot-state local release fixture, 4,096 keys/256-byte accounts, 24 measured
iterations after one warmup: median staging time fell 1251→1098 us (one anchor),
1485→1162 us (two), 3147→1761 us (eight): 12.2%, 21.8%, 44.0%. These macOS
results support the mechanism, not the numerical size of an A1 live benefit.

## Deployment and resume

1. Captured/decoded the unchanged live process before any stop or checkout
   mutation. Baseline executable SHA-256 is recorded in the baseline report.
2. Operator explicitly approved commit/push to the task branch. Pushed `8b13cdb`.
3. `make -C /home/bm/prototype stop` from the unchanged checkout sent one SIGTERM.
   Store checkpoint persisted at **17:21:28Z**, slot **448472751**; exit status 0,
   checkpoint and resume marker present, no dirty or temporary checkpoint file.
   No escalation, store repair or replacement occurred.
4. With no bm process remaining, `git pull --ff-only`, then `make gate` on A1.
   First gate launch lacked Cargo in tmux's PATH and failed before building;
   rerunning through `bash -lc` passed all gate targets.
5. `make run` through a login shell in tmux `0:13` (`ra1-run`) resumed the same
   store with the default original flags. PID **2406099**, log
   `/home/bm/.blockmachine/logs/bm-20260919T172539Z.log`.
6. Both `/proc/2406099/exe` and checkout binary SHA-256:
   `9f8a3a10b6eb4a8abac37e095840bc7a11d7c507252aa7da6465efdc3aae1cbe`.
   Clean A1 checkout remains at `8b13cdb`; subsequent report-only commits are not
   pulled into the running checkout.

Paths: ledger `/home/bm/.blockmachine/ledger`, snapshots
`/home/bm/.blockmachine/snapshots`, logs `/home/bm/.blockmachine/logs`.
Flags remain `--ingress jito`, gossip/Jito/repair ports 8002/8001/9001,
metrics/RPC/stream ports 9100/8100/8101, all original bind addresses, shred RAM
2,048 slots/2 GiB and read cache 4 GiB. Execution width 14; retained limit 8 GiB.
Profiler allowlisted environment empty before and after. Cgroup paths differ
between tmux launches, but both have unlimited CPU/memory quotas and CPUs 0–15.
Repair is the observed input; after restart direct-ingress tip stays zero.

## Profiling evidence

All paths are under `/home/bm/.blockmachine/logs/` on A1:

| Session | Purpose |
|---|---|
| `profile-20260919T170730Z-bm-eu-a1` | Before: baseline, joint CPU/scheduler/switch stacks, memory |
| `profile-20260919T174354Z-bm-eu-a1` | Early resumed warmup: baseline only |
| `profile-20260919T174706Z-bm-eu-a1` | After: baseline, joint, memory, plus later unprofiled bracket |

Full sessions used `make profile PROFILE_SECONDS=30`, `make profile-export`,
`make profile-render`. Warmup/later brackets used `PROFILE_MODE=baseline`; the
later bracket explicitly used the after-session `PROFILE_DIR`. BM-filtered
exports were fetched using `ops/profile-replay-analyze.py fetch --host bm-eu-a1`.
Raw scheduler traces stay on A1. `report/index.html`, `export.json`, manifests
and individual capture JSON files are available in full-session directories.
Use manifest identity and capture JSON as authority: the HTML renderer contains
a historical static introductory revision string.

### Unprofiled wall-time comparison

All ms values below divide counter deltas by actual root applications, not
elapsed seconds or tip advance. Nested scopes must not be summed together.

| Metric | Before 17:07:31–17:08:01 | After 17:47:06–17:47:36 | Later 17:55:20–17:55:50 |
|---|---:|---:|---:|
| Root applications | 100 | 110 | 109 |
| Flushed account writes/root | 2691.49 | 2587.00 | 2832.10 |
| Preimages ms/root | **5.679** | **4.064** | **4.820** |
| Preimages ns/flushed write | **2110** | **1571** | **1702** |
| Publication ms/root | 2.856 | 2.100 | 2.618 |
| Reserve ms/root | 0.765 | 0.420 | 0.667 |
| Submit ms/root | 9.916 | 7.083 | 8.671 |
| Status-labelled adoption ms/root | 4.760 | 3.693 | 3.736 |
| Processor adoption ms/root | 2.198 | 0.395 | 0.439 |
| Retirement ms/root | **0.132** | **7.118** | **11.222** |
| Rebase ms/root | 12.600 | 10.971 | 11.250 |
| Root scope partition sum ms/application | 37.035 | 35.608 | 42.199 |
| Executable ancestry depth, endpoints | 31 / 31 | 31 / 31 | 31 / 31 |
| Flush backlog, endpoints | 0 / 0 | 0 / 0 | 0 / 0 |
| Major faults/second | 298 | 386 | 523 |

The later target reduction is 15.1% per root and 19.3% per flushed write; the
first full post-change bracket shows 28.4% and 25.5%. Early warmup measured
3.468 ms/root and 1329 ns/flushed write. Do not cherry-pick that best early
window. Flushed writes exclude deletes and can straddle the staging interval;
zero endpoint backlog helps, but this denominator is a workload proxy, not an
exact count of captured key/anchor pairs.

### CPU and waits

Both CPU sample spans are approximately 30 seconds; counter envelopes are
42–43 seconds including attachment/teardown. They are not interchangeable.

| CPU measurement | Before | After |
|---|---:|---:|
| Samples | 5370 | 5477 |
| Period-weighted CPU seconds | 109.592 | 111.776 |
| Census sample/process ratio | 89.27% | 90.50% |
| Unresolved leaf weight | 15.96% | 15.41% |
| Inclusive `stage_commit_inner`, sampled seconds | 0.939 | 0.837 |
| Inclusive `advance_status_root`, sampled seconds | 0.449 | 0.367 |
| Inclusive `FrozenBanks::retire`, sampled seconds | no resolved sample | 0.714 |
| Feed/coordinator role, sampled seconds | 7.367 | 7.755 |

No resolved sample is not zero cost. `stage_commit_inner` includes reservation,
capture and publication. Sparse samples and different workloads preclude an
exact percentage causal CPU saving. Scheduler windows show roughly unchanged
Rayon parking (333.1→333.7 thread-seconds) and futex-class blocked time
(199.8→194.9 thread-seconds); these overlap across threads and are not removable
root wall time or a demonstrated reader-contention improvement.

### Attribution limits and remaining measurements

- The old process had run for days; post-restart W2 occupancy is 1.26–1.60 GB
  versus 4.17 GB before. RSS, file residency, allocator/cache history and workload
  differ. Processor/status/publication scopes changed despite no edits there.
- Retirement growth is independently visible in CPU stacks under
  `FrozenBanks::retire`. That function scans retained gossip and other maps.
  At the full after bracket, gossip ownership is 136.5 MB versus zero before,
  commitment ownership 605.0 MB versus 10.8 MB. These are concrete changed-state
  leads consistent with the much larger repaired lag after downtime, not proof
  of which inlined loop consumes every added millisecond.
- Retained bytes rise from 4.30 GB before to 4.76 GB after and 5.08 GB later;
  the ownership changes above matter. Same-input accounting tests pass, but
  unmatched live memory does not prove long-run no-shift acceptance.
- At the later bracket, total root maintenance exceeds the old baseline even
  though preimages remain cheaper. The root application's complete cost has
  therefore **not** demonstrated a sustained improvement.
- Next performance attribution should isolate retirement scanning versus bank
  destruction using the recorded lag/ownership state, and compare matched
  preimage inputs/readers. RA-1 parity blockers remain separately ordered in
  STATUS; this experiment does not resolve them.

## Additional observed restart bottleneck

Store reopen took **867,062 ms (14m27s)** before replay initialization. The
checkpoint was 1,695,773,184 bytes. During decode a bounded `/proc` inspection
showed `syscr=1,170,148,466`, `rchar=1,600,045,974`, and state-file position
1,578,190,308: enormous small-read syscall volume, not a stopped reader.
`lib/store/src/store.rs::read_validated_state` feeds `File::take` directly through
`HashingReader` to bincode, with no read buffer. This is a source-backed next
startup-maintenance candidate: buffer reads while retaining exact length,
checksum, trailing-byte and corruption semantics. It was not changed in this
root experiment. Phase 5 ingest began at 17:42:02Z; this downtime created a
material lag difference and must not be attributed to the batching change.

## Runtime handoff at 17:56:52Z

A1 remains running in tmux `0:13` (`ra1-run`), PID 2406099, clean checkout at
`8b13cdb`, exact executable digest above. Phase 9, no emitted fatal metric,
zero mismatch, zero flush error/backlog, 31-deep executable ancestry,
5,114,595,524 retained bytes against 8,589,934,592.

Oracle totals: computed **1,246,787** = matched **1,243,973** + computed-unreconciled
**2,771** + pending **43**; cluster-only zero. Compared with the old leg's final
1,240,953 matches, there are **3,020 additional matches**. In the final ten-second
inspection, 44 new matches and 35,457 repair-inserted shreds; direct-ingress tip
zero, selected processed 448475852, finalized 448475820. Lag gauge 5,649 is
operational context, not the performance acceptance metric. The current writable
session has not been stopped/checkpointed again; reuse requires a new verified
clean stop. No additional restart is needed to collect the next attribution.
