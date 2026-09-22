# RAM-first writeback experiment — D1, September 22, 2026

## Result

The bounded live run eliminated **97.4334% of observed root-attempt encoded
bytes**, including its final clean-stop writeback: **14,453,715,774 → 370,964,630
bytes**. Live-record applications fell **92.2263%**, **4,382,296 → 340,667**.
This establishes cross-root write elision for this run, not equivalent physical
device-I/O or replay-throughput improvement.

**Segment space did not improve.** The live backing image grew from 273 segments /
6,715,743,188 bytes to 274 segments / 6,716,843,023 bytes after draining. The cache
never reached eviction pressure in this live leg. Synthetic cold-pressure testing
exercised eviction and showed **22.07% higher median drain-inclusive time** with
no encoded-byte reduction. Retain the experimental opt-in; do not promote this
as a general replay or memory-performance win.

## Authorization and identities

The operator explicitly approved the pre-RA-G isolated experiment, commit/push,
D1 tests, unchanged-checkout `make stop`, exact-revision `make gate`, and
tmux-managed `make run`. Clean compatible current-store reuse only; historical
closed D1 stores were not touched. No host administration, endpoint changes,
privileged profiling, snapshot replacement or store repair occurred.

- BM implementation: **`b35bce7586eb9311fc6492dc01789ed61d95a304`**,
  branch `bm-store-audit`.
- Pinned Agave: **`81df517003e157faf79b712424ba2c58550f4fd6`**, unchanged.
- Store now depends on the existing workspace-selected `solana-account 4.3.1`;
  the only lockfile change is that package's addition to bm-store's dependency list.
- Persisted schema remains **10**; no migration.
- D1 checkout: `/home/bm/prototype`.
- Candidate Linux executable SHA-256:
  `422a29ae32246f6dcae5b24d1a25e1177d52e0c732d89e13beec451dc771bef4`.
- Previous live BM: `4f1f62e9cdd61b9bf44efb753bbef50627db35a3`,
  branch `bm-replay-root-cost-experiment`, PID 3756982. Its running/checkout SHA-256
  was `5424758a7f85228462e2a8266d00ae70dc85171deea170fe598544b44951ec9d`.

The previous run was checked clean, stopped with its unchanged checkout, and
published checkpoint **449409132** at **14:46:53.589043Z** with exit 0. Dirty and
temporary-state markers were absent. Only then was the checkout switched and built.

## Implemented behavior and limits

The [experiment contract](../design/ram-first-account-store.md#september-22-isolated-experiment-contract)
owns implementation details and limits. In summary:

- Opt-in `--ram-first-store` replaces the separate read cache with a store-owned
  clean/dirty native-account cache. Dirty hot values remain in RAM until pressure
  selects eviction or an explicit terminal/checkpoint drain is requested.
- Existing replay hot/preimage locking and the bounded publication adapter remain.
  Queued completion means logical store adoption, not backing durability.
- One I/O lane serializes publication, misses, writeback and close. Cache hits
  remain available during backing I/O. There is no timer/age-based flush.
- Native account allocations are adopted without reconstructing their data.
  Current entries remain discoverable while native data owners survive. Distinct
  replaced allocations have weak-identity conservative retirement accounting;
  metadata-only successors do not accumulate repeated payload charges.
- Record-budget pressure refuses deterministically when pins cannot fit. Container
  capacities and a preallocated encoding workspace are reported separately.
  Checkpoint draining uses stack-bounded 64-key batches.
- Main retains final clean-publication authority after mandatory workers settle.
  A successful dirty-marker unlink followed by directory-sync failure now attempts
  to re-dirty the store and refuses persistence.

This is **not the full proposed consolidation**: startup/derived stake ownership,
owned compatibility/diagnostic exports, bridge serialization and native scratch/COW
remain separate allocation populations. Full process-wide payload uniqueness is
unproven. The old path remains for controlled comparisons. Direct-to-mmap encoding
and replacement of the replay publication adapter were not part of this cut.

## Validation

Complete local and exact-revision D1 Linux **`make gate` passed**, including:

- 478 replay tests passed, five manual ignores;
- 55 store tests passed, one manual benchmark ignore;
- 101 shred tests passed;
- remaining workspace tests, format/check/clippy, release build and profiler selftests.

New checks cover concurrent-miss allocation identity, escaped native data owners,
repeated metadata-only updates, distinct retained versions, oversize refusal before
payload copy, all-pinned refusal, delete/recreate, fast hit during writeback,
publication waiting behind close, dirty-marker sync failure, small-to-large cache
container transitions, fatal draining of previously queued writes, historical
values/absences, and production-coordinator sibling/root/checkpoint/reopen behavior.

The parallel grill identified the initial metadata-only retirement-charge growth;
that was corrected before deployment and is exercised across repeated same-key
updates. It also drove preallocated encoding headroom, bounded drain enumeration,
explicit container accounting, and the fatal queued-publication regression.

An initial local gate failed clippy's needless-question-mark lint; it was corrected.
The next invocation hit the tool's 120-second timeout. A complete longer-timeout
rerun passed. Neither event was treated as a passing full gate.

These are native-type/real-SVM integration fixtures, **not independent full-Bank
same-input Agave replay proof**. Replay alignment and RA-G remain open.

## D1 matched-input store benchmark

Command, repeated three times from the tested checkout before live restart:

```sh
cargo test -p bm-store --release --locked ram_first_writeback_benchmark -- --ignored --nocapture
```

Each mode uses a separate disposable temporary store. Each workload publishes
128 batches × 1,024 accounts = 131,072 live writes, with deterministic 1,024–2,560
byte payloads. RAM record budget is 16 MiB. `hot` rewrites the same 1,024 keys;
`pressure` uses new keys each batch. Both modes finish, fsync and reopen; the
test checks final counts and final-batch bytes, lamports and modification slots.
It does not replay transactions or exercise a mainnet base image.

### Exact record and space accounting (identical across the three trials)

| Workload / mode | Before-drain backing records | Final backing records | Final encoded bytes | Segments | Capacity bytes | Live record bytes | Reused allocations |
|---|---:|---:|---:|---:|---:|---:|---:|
| Hot / baseline | 131,072 | 131,072 | 243,269,632 | 2 | 268,435,456 | 1,900,544 | 130,046 |
| Hot / RAM | 0 | 1,024 | 1,900,544 | 2 | 268,435,456 | 1,900,544 | 0 |
| Pressure / baseline | 131,072 | 131,072 | 243,269,632 | 3 | 402,653,184 | 243,269,632 | 0 |
| Pressure / RAM | 123,791 | 131,072 | 243,269,632 | 3 | 402,653,184 | 243,269,632 | 0 |

Hot encoded bytes fall **99.21875%**. Pressure's remaining 7,281 live records are
written at shutdown; final bytes are unchanged. Baseline slab reuse already
avoids segment growth from repeated writes, explaining why fewer writes did not
reduce segment capacity. A lower reuse count is not itself an improvement.

### Timing, milliseconds

| Workload / mode | Trial 1 total | Trial 2 total | Trial 3 total | Median publication | Median drain | Median total |
|---|---:|---:|---:|---:|---:|---:|
| Hot / baseline | 181.997 | 156.320 | 173.695 | 172.632 | 1.062 | 173.695 |
| Hot / RAM | 224.339 | 139.337 | 155.434 | 44.675 | 110.758 | 155.434 |
| Pressure / baseline | 618.236 | 497.394 | 571.383 | 470.823 | 100.559 | 571.383 |
| Pressure / RAM | 711.631 | 696.171 | 697.485 | 598.977 | 103.556 | 697.485 |

Hot publication is **74.12% faster**, but drain-inclusive median is only **10.51%
faster** and the first hot trial regressed. Cold-pressure median total is **22.07%
slower**. Independent stage medians need not sum to the median total. Fixed mode
order, filesystem writeback/cache state, small workloads and three trials limit
timing inference. Allocator-level peaks and isolated device I/O were not measured
by this benchmark.

## Live run and drain-inclusive accounting

Launch: tmux `ram-store-run:1.1`, PID **4066295**, at **14:51:58Z**:

```sh
make run EXTRA_FLAGS=--ram-first-store
```

All other Makefile defaults were preserved: 4,294,967,296 record-budget bytes,
normal ledger/snapshot/log paths and normal endpoints. Direct-ingress tip stayed
zero; replay was repair-driven. This was not a healthy-direct-ingress tip test.

The existing checkpoint read/startup path took substantial time: base mmap
finished at 14:52:01.809Z, leader-schedule initialization began at 14:58:38.940Z,
and the replay driver was ready at **15:00:16.172Z**. This experiment did not fix
checkpoint decode or bootstrap materialization.

Stop sampling began **15:08:56Z**. The telemetry producer reported stopped at
**15:09:07Z**. `make stop` succeeded; checkpoint **449410839** was published at
**15:11:08.155965Z**. The final process sample was at 15:11:13Z; the monitor then
observed process exit. The roughly
132-second sample-start-to-checkpoint interval includes root/worker/checkpoint
work; it is not an isolated encoding timer.

Final producer/accounting evidence:

| Quantity | Value |
|---|---:|
| Root-attempt operations | 4,630,817 |
| Absent/delete operations | 248,521 |
| Live operations | 4,382,296 |
| Root-attempt payload bytes | 14,173,248,830 |
| Root-attempt encoded bytes | 14,453,715,774 |
| Final cache publications | 4,630,817 |
| Superseded dirty generations | 4,163,245 |
| Final backing live records | 340,667 |
| Final backing encoded bytes | 370,964,630 |
| Final dirty entries | 0 |
| Live-run evictions | 0 |

The encoded input is the full-population `bm_store_access_observed` root-attempt
counter, not a 1/64 sampled-window estimate. Its final operation count equals
the clean-stop cache publication count. Successful clean completion and equal
counts establish that the final denominator covered this run's adopted writes.
Final backing totals come from the **post-drain clean-checkpoint log**, not the
last feed metrics, which still reported zero backing writes during shutdown.

Final oracle accounting: **294,819 computed = 293,886 matched + 904 unreconciled
+ 29 pending**, zero mismatches. Counters include restored prior-run oracle state;
they are not all new matches. This run replayed **1,738 slots**. Coverage holes
remain, and zero mismatches does not close the oracle-coverage gate.

### Memory and backing space

- Final conservative resident record charge: **1,707,687,830 bytes**.
- Retired record charge: **20,271,801 bytes**.
- Container-capacity estimate: **253,984,768 bytes**.
- Preallocated encoding workspace: **16,777,216 bytes**.
- Sum of those accounting populations: **1.86145 GiB**; not RSS or unique payload
  capacity, and excluding native scratch/replay-owned history and mmap residency.
- RSS in the 15:06:14–15:08:15 window: **20,609,708 → 20,778,812 KiB**;
  observed process high-water then **21,629,164 KiB**.
- Backing before drain: **273 segments, 6,715,743,188 capacity bytes**.
- Clean backing after drain: **274 files, 6,716,843,023 bytes**.
- Growth: **1,099,835 bytes**. No segment-space reduction is established.

### I/O and replay observations, not matched performance acceptance

Old revision's 14:04:59–14:05:59 baseline advanced 164 replay slots with lag
511 → 548. `/proc` read bytes rose 4,385,947,648; write bytes rose 998,154,240;
cancelled-write bytes rose 454,053,888. RSS was 20,875,408 → 20,868,040 KiB.

Candidate's 15:06:14–15:08:15 window advanced 440 replay slots with lag
4089 → 4115. It issued no backing writes in that window. Its final sampled process
write-byte total, **including stop**, was **1,875,189,760 bytes**, versus 4,096
before stop; final sampled cancelled-write bytes were zero. These counters include
checkpoint and other process writes, are not device-level amplification measures,
and were sampled before process exit rather than an atomic exit snapshot.

Different slots, cache warmth, repair availability, startup downtime and workload
prevent attributing the observed slot rates to the store. Both sampled windows
grew lag. **No live replay-throughput improvement or sufficient sustained RAM
budget is established.**

## Same-store reopen

The successful first stop was verified clean, then the same `b35bce7` executable
was started with the same flags in tmux `ram-store-reopen`, PID 4068980, from
checkpoint 449410839 at **15:12:10Z**. Replay driver readiness was logged at
**15:20:27.192Z**. At **15:22:08Z**:

- **295,037 computed = 294,102 matched + 905 unreconciled + 30 pending**;
- **216 additional exact matches** relative to the first leg's final count;
- 249 replayed slots, zero mismatches and flush errors;
- lag 6,813, direct-ingress tip zero, repair-driven;
- clean checkout and exact running/checkout executable digests matched.

Even allowing all 29 prior pending hashes to reconcile, this exceeds 128 newly
computed exact matches. One additional age-out occurred; oracle coverage remains
open. The second bounded leg was then stopped using the same unchanged checkout:
**checkpoint 449411162 at 15:22:49.240568Z**, exit 0, dirty entries zero, final
112,874 backing records / 230,729,069 encoded bytes for that second lifetime.
No byte-elision percentage is claimed for the second leg, whose final input-byte
denominator was not captured.

Final read-only inspection at **15:24:15Z** confirmed the clean checkpoint,
absent dirty/temporary markers, present resume marker, clean `b35bce7` checkout
and **no bm process running**. D1 was left cleanly stopped after validation.

## Evidence locations

All remote paths below are on D1 under `/home/bm/.blockmachine/logs/`:

- `ram-store-gate-b35bce7.log`: complete Linux gate.
- `ram-store-bench-b35bce7.log`: three benchmark trials.
- `ram-store-live-b35bce7.jsonl`: three live metric/process snapshots.
- `ram-store-stop-b35bce7.jsonl`: 227 shutdown samples, including final observed
  root-attempt counters with producer stopped.
- `bm-20260922T145158Z.log`: first candidate lifecycle and final drain totals.
- `bm-20260921T164602Z.log`: previous revision and clean stop at 449409132.
- `ram-store-reopen-b35bce7.json`: bounded reopen metrics at 15:22:08Z.
- `bm-20260922T151210Z.log`: same-store reopen and second successful clean stop.

## Remaining acceptance

Keep the feature opt-in. Before promotion: sustained live eviction/pinning and
container-memory acceptance, independent native replay parity, startup/export
ownership consolidation, coherent required scan contracts, matched replay/input
performance and the existing RA-G assessment remain required. Cold-pressure cost
and long checkpoint/startup times are measured follow-ups, not accepted speedups.
