# Replay night summary — 2026-09-13 UTC

**INTERIM evidence-backed draft. The post-fix live oracle cohort/hold is pending.**
This is not the final night acceptance report. It consolidates local reports and
the operator's supplied handoff through the measured 05:02 UTC Yellowstone window;
the operator subsequently reports A1 deployment of the late-oracle fix in progress.
That deployment's completion, new process identity and cohort outcome are not yet
established by the evidence available to this draft.

## Bottom line

- Old runs were clean-stopped and **P1 595.07 GiB / A1 579.01 GiB reclaimed**,
  according to the lifecycle handoff preserved in the [fresh-run report][fresh].
  Both fresh `7e0679d` runs passed image verification, bank-hash self-check and
  Linux gates with the same running executable digest. Both initially caught up;
  P1 subsequently lost ground and has not demonstrated sustained catch-up.
- A real correctness defect made early A1 recovery look better than it was:
  the committed vote frontier stayed at bootstrap, eventually excluding future
  unfrozen gossip beyond bootstrap+8192. **`a5769c7` fixes that stale frontier.**
  A1 subsequently reached near tip with continuing legitimate admission beyond
  its restored-checkpoint+8192 boundary. This later evidence is materially stronger
  than the biased old run, but remains threshold- and duration-qualified.
- Independent Yellowstone, **04:52–05:02 UTC**: A1 **3.180420 slots/s** against
  provider **3.188767**, processed gap **16→21, sampled maximum 67**. P1
  **2.918870/s**, gap **12482→12644**. All **726 observations / 121 rounds**
  succeeded. This proves a bounded near-tip distance result, not bank-hash fidelity,
  complete oracle coverage or an eight-hour hold.
- Oracle age-outs observed during A1's recovery belong to older computed slots;
  they are not evidence that banks newly replayed near tip failed to reconcile.
  They still represent lost coverage. A separate deterministic late-vote
  projection defect is fixed in **`acea77b`**, integrated in **`32329a2`**, and
  locally gated. Its live coverage benefit is **pending**, not inferred from zero
  mismatches or from the older near-tip observation.
- Shared native write selection and actual-parent tick validation are tested
  fidelity/maintenance improvements. Ordered gossip retirement removes a measured
  bookkeeping cost. **No overall live replay speedup is established by these
  changes or by the isolated native benchmarks.** A dominant lag/retention/memory
  feedback mechanism has not been demonstrated. Storage/page-fault investigation
  remains separately delegated, with io_uring work in progress; its branch inventory
  and results are outside this report.

## Result matrix: established versus unknown

| Question | Established evidence | Unknown / acceptance boundary |
|---|---|---|
| Did fresh startup actually happen? | Same `7e0679d` executable digest, verified images and self-checks on both hosts; 847 top-level Linux tests passed, 3 ignored each. | Reclamation quantities are supplied lifecycle evidence, not remeasured here; exact deletion inventory/stop-duration records are not in the compact source. |
| Can these runs catch up? | Initial five minutes: P1 3.362/s and A1 3.604/s exceeded ~3.17/s tip. Fixed A1 gained 568 slots in the later 30-minute window. | P1 later windows lose ground. Different hosts, snapshots, revisions, instrumentation and workloads prevent causal A/B attribution. |
| Was early A1 near-tip recovery trustworthy? | Its distance was real, but `7e0679d` lost legitimate future-unfrozen vote admission after the stale ceiling. Already-frozen ancestors and root/oracle evidence could still count. | That reduced workload cannot establish healthy full-admission headroom. |
| Is fixed A1 genuinely near tip? | `a5769c7`: root progress beyond restored checkpoint+8192, replenishing eligible gossip parking, no optional parking refusals in the 03:40–04:10 capture; independent 10-minute Yellowstone gap maximum 67 later. | Not a continuous strict-tip pass, not post-oracle-fix validation, not 48-hour acceptance. |
| Are hashes faithful and fully covered? | Named windows have zero observed mismatches; exact computed/matched/age-out/pending accounting exists for the 30-minute A1 capture. | Highest matched frontier is not contiguous coverage. Yellowstone collected neither BM oracle totals nor bank hashes. Post-fix cohort remains pending. |
| Is late oracle intake fixed? | Production root-writer negative control fails on `521cdab`; selected late executed vote matches after `acea77b`; sibling, floor, rescan and terminal mismatch controls pass. | No per-historical-expiry causal join; live frequency/coverage effect unmeasured. |
| Did retirement help? | RAM-only large partial-expiry median 5.359→0.154 ms/root. Operator reports P1 retirement 2.328→0.125 ms. | Supplied overall rate 2.171 versus 2.173/s shows no overall gain; live comparison endpoints/normalization are not archived in the sources found here. |
| Is vote/commitment pressure dominant? | Pressure and refusals are measured; resolved vote-evidence CPU 2.191%, reservation 0.209% in P1 profile. | No dominant commitment-lock ownership or self-amplifying performance cycle demonstrated; unresolved CPU and readiness remain. |
| Can more native batching/pool width solve replay pace? | Controlled local fixtures demonstrate isolated wall reductions with tested outputs. | Synthetic ARM workloads omit live concurrency/commit and cannot establish Linux/JIT or live throughput benefit. |
| Is memory bounded in practice? | Short windows retain ~32 banks and show no cgroup OOM kills; anonymous growth and file-residency shifts are observed. | Reservations, mapped capacity and RSS are distinct; no complete allocator ownership, leak proof or sustained RSS acceptance. |

## 1. Lifecycle, fresh startup and loss of headroom

The [early blocked handoff][handoff] accurately records its own failed network
access and lack of cleanup/deployment. It is superseded for lifecycle outcome by
the later [fresh-run evidence][fresh], not silently combined with it as though
the same observer performed those operations.

Both fresh runs used clean
`7e0679de99391b611533f61cf8c24039ea894aaf`; running and checkout SHA-256:
`244942410482629e00012cda795109fd6b3d0b6908a0b81776cdbd273e84e571`.
Matching binaries do not make different snapshot inputs or host capacities a
controlled experiment. P1 enabled wait attribution; A1 left it unset.

| Fresh milestone / cost | P1 | A1 |
|---|---|---|
| PID / run session | 1734615 / `bm-p1-fresh-7e0679d` | 2689309 / `bm-a1-7e0679d-fresh` |
| First run-log UTC | 00:05:20.258135 | 00:01:59.436226 |
| Final consumed incremental slot | 446562872 | 446562972 |
| Image validation duration | 536.356 s | 392.192 s |
| Bank-hash self-check UTC | 00:25:13.663168 | 00:22:24.508857 |
| First log→self-check | 1193.405 s (~19m53s) | 1225.073 s (~20m25s) |
| Initial paired processed / tip slots/s | 3.362476 / 3.169192 | 3.603659 / 3.170286 |
| Initial processed gap | 2426→2368 | 1525→1395 |
| Initial end computed / matched / pending | 1006 / 1006 / 0 | 1878 / 1876 / 2 |

Initial mismatch, age-out, prefetch and flush counters were zero. Both gates were
**847 top-level passed, 3 ignored**; “851” double-counts four nested subprocess
successes. Image account-data length was logged and agreed with the manifest;
the gate checks the full lattice hash and capitalization. Archive hashes not
printed in success logs must not be substituted with bank hashes.

The [P1 transition][p1-transition], 00:36:09–00:46:09, measured **2.235/s** versus
**3.165/s**, gap **2574→3132**. Execution wall was **313.486 ms/advanced slot**,
root flush barrier **34.913 ms**, exposed verification join only **0.181 ms**.
Its full-mapping instrumentation has material unquantified observer effects.
It establishes the observed poor window, not the cause of degradation.

The [A1 transition][a1-transition], 00:36:13–00:46:13, also lost ground:
**2.772/s** versus **3.165/s**, gap **1467→1703**. The independent 15-second
collector bridge shows execution rising ~164→213→235→248 ms/slot as headroom
vanished, while refault rate fell and direct reclaim stayed flat. Later corrected
cadence measured 3.475/s, but admission-boundary evidence qualifies that recovery.
Neither correlation nor later contraction proves a physical-memory feedback loop.

### Stop/restart costs and evidence limits

Fresh bootstrap consumed roughly twenty minutes before self-check on each host,
in addition to old-run stop, cleanup, gate and launch work. Those phases cannot
be counted as replay throughput. A1's fixed-run filename is stamped02:46:00;
the report records clean checkpoint **446591307** reuse at **02:48:05.574888**,
about **125.575 s after that filename timestamp**, without re-extraction.
The actual first log-line timestamp is not supplied, so this is only a startup
timing proxy, **not total stop-to-replay downtime**. P1's later reuse is supplied
as04:22 UTC.
Exact stop request→drain→checkpoint→exit timestamps, Linux gate duration and the
full outage cost of each subsequent restart are missing from the compact sources.
No zero-cost restart or uninterrupted cohort across a deployment is assumed.

## 2. Two different correctness fixes

### Stale committed frontier: `a5769c7`

On old A1, committed frontier remained **446562972**, so the fixed future ceiling
was **446571164**. `note_applied_root` retired old evidence but did not move that
frontier; the live feed did not use the harness's separate `note_committed` path.
Past the ceiling, unfrozen vote intake was rejected before counted forwarding,
even while verified listener drainage continued. Already-frozen slots bypassed
the future ceiling, and selected-lineage executed votes still fed the oracle.
“No votes count” is therefore false. Zero parking was evidence of reduced work,
not healthy buffer drainage. See [source-backed paired monitor][frontier-live].

The [frontier regression/fix][frontier-fix] advances real feed/SVM roots beyond
bootstrap+8192 and tests future-unfrozen admission. The old runtime fails the
negative control. The fix monotonically advances committed frontier only after
successful applied-root progress; it preserves the bounded horizon and retirement.
The full candidate gate passed, including **454 replay tests, 2 ignored**;
[integration][frontier-integration] passed frontier3/wait3 in default-off and
enabled modes with runtime identity equal to the candidate.

### Persistent oracle late-root projection: `acea77b`

This is a separate lower-bound defect. The old root writer projected successful
selected-source votes only onto the newly rooted interval, discarding a later
executed vote for an older computed hash still inside oracle retention.

The [production-writer reproduction][oracle] computes slot2, executes a 40%-stake
vote, excludes a completing vote on an unselected sibling, and later successfully
executes the completing 60%-stake vote on the selected lineage. Direct Oracle
reconciliation matches; the original production root writer remains at zero
matches. The fix admits captured votes from **`oracle.floor()` through new root**,
using the same selected source path, order, two-hash voter cap and reconciled
latch. Retention remains **8192 slots**. No arbitrary sibling/gossip history is
added. BM's strict >52% duplicate gate is not Solana `confirmed` commitment.

Controls cover exactly one match on rescans, below-floor rejection and a late
conflicting capture producing typed terminal mismatch after durable adoption,
poisoning the writer and refusing checkpoint/reopen. That conflicting capture is
injected; it is not represented as a successful native bad-hash transaction.
Full local gate: **855 top-level passed, 4 ignored** (replay458/3, binary60/1).
Initial test-only Clippy failures were corrected before the complete passing gate.

Integration **`32329a29c4ab5b6fc9c675f6402c6256fc03b764`** is runtime/test/build/pin
identical to **`acea77b728be38ceb76a26d09f37fb8d54f75254`**, independently checked
again for this summary. [Integration checks][oracle-integration]: oracle28 and
wait3 in each flag mode, provenance5, profiler19, supervisor10 and formatting.
The full unchanged-runtime gate was not repeated by integration or this docs task.

## 3. Fixed A1: real admission, near-tip progress, old oracle cohort

The original [valid-tip report][valid-tip-local] is still in the misplaced
read-only evidence worktree. Its **03:40:00.787–04:10:00.787 UTC**, 361-sample
capture reverified clean `a5769c786ac289a782082e81ac42f92b3ebc80c8`, PID2755473,
and matching running/checkout binary SHA-256
`473c6c85888f36108a77b1cad4d63d6d5963a658bd6ae5a9d9cfce6085184bf9`.

| UTC bucket | Processed/s | Gossip tip/s | Processed gap | Age-outs delta |
|---|---:|---:|---|---:|
| 03:40–03:45 | 3.647 | 3.147 | 589→439 | +3 |
| 03:45–03:50 | 3.140 | 3.150 | 439→442 | +2 |
| 03:50–03:55 | 4.260 | 3.193 | 442→122 | 0 |
| 03:55–04:00 | 3.520 | 3.170 | 122→17 | +1 |
| 04:00–04:05 | 3.160 | 3.173 | 17→21 | +1 |
| 04:05–04:10 | 3.187 | 3.187 | 21→21 | +3 |

Overall **6274 processed / 5706 tip slot advancement**, **3.486/s / 3.170/s**,
net gain568. Sampled threshold runs at the end: **15 minutes within128 slots**,
**12m05s within64**, **2m20s within32**. Five-second sampling does not exclude
between-scrape excursions; this is not a 15-minute strict-tip pass.

The restored boundary was **446591307+8192=446599499**. Published finalized
evidence was already **446601701** at capture start and reached **446607975**;
root applications advanced6267. Finalized alone is past the old boundary, without
needing an exact sum of non-atomic applied-lead gauges. Gossip parking remained
eligible and replenished (**191904→12675**, sampled range5188–195212), with
zero optional capacity drops/aggregate refusals. Parking is a guard-record gauge,
not a cumulative admission count or a native parking-vector census. Listener
drainage alone is insufficient; the advancing boundary and retained population
together support legitimate admission and catch-up drainage.

**Oracle accounting:** start **38705 = 38649 matched + 42 age-outs + 14 pending**;
end **44970 = 44905 + 52 + 13**. Mismatches/disagreement/cluster-only stayed zero.
The floor moved **446593501→446599771**, oldest pending
**446593649→446599802**. `Oracle::advance_retention` ages out only computed slots
below the new floor. The ending reported floor is still below the **starting
processed slot446601733** and well below the near-tip portion beginning around
446605047. Thus the +10 age-outs concern older retained history, not newly
computed near-tip banks in this capture. Periodically emitted gauges are not
atomic, and no exact per-expiry slot/vote list was captured; they do not provide
a transaction-level causal join to the late-root defect.

**The positive and negative conclusions coexist:** old coverage was lost; new
near-tip banks are not shown to have aged out; their full reconciliation/expiry
outcome must still be followed as a separate cohort. Zero mismatches is not
complete coverage, and the later local fix cannot retroactively recover already
expired hashes or prove why each expired.

## 4. Independent Yellowstone comparison

The [ten-minute source report][yellowstone-local] analyzes a finite prefix of the
primary-owned supervised run, not a new provider/host request by this summary.
Provider receipt window **04:52:12.518445–05:02:12.746223 UTC**, rounds23–143:
**121 complete contiguous rounds, 726 successful observations** (484 provider,
242 BM), no missing rounds or observed slot regressions.

| Series | Slot endpoints | Slots/s | Provider-minus-BM gap start→end / min / max |
|---|---|---:|---|
| Provider processed | 446616065→446617979 | 3.188767 | — |
| Provider finalized | 446616034→446617948 | 3.188768 | — |
| P1 `521cdab`, supplied PID1830635 | 446603583→446605335 | 2.918870 | 12482→12644 / 12482 / 12647 |
| A1 `a5769c7`, supplied PID2755473 | 446616049→446617958 | 3.180420 | 16→21 / 1 / 67 |

A1 gap buckets:107/121 samples0–31,13/121 samples32–63,1/121 samples64–127.
Its first half was3.012184/s (gap16→67), second3.348652/s (67→21).
P1 lost162 slots overall; A1 lost5 while remaining near the sampled provider tip.
These are each series' own monotonic endpoint rates, not executed-bank counts.

BM receipts lagged same-round provider receipts by **485–708 ms P1 / 502–780 ms
A1**; exporter delay is unknown. Maximum receive gaps were5.076/5.150/5.207s
(provider/P1/A1). Sampled gap extrema are not continuous bounds or exact latency.
BM identities came from the supplied handoff, not remote revalidation by this
observer. No BM root durability, oracle counts, age-outs or bank hashes were
collected. Provider finalized progress does not establish BM finality.

Supervisor launch: **04:50:15.160552 UTC**, first childPID9189; configured8h total,
1h legs,16 attempts,256MiB output,5s polling. At this report's inspected prefix
there was no leg/run end. A launch and ten-minute success do not establish eight
hours of coverage. Earlier TLS-only and failed/partial probe reports remain
historical evidence, superseded only for the comparison measured here.

## 5. Native sharing, benchmarks and retirement

### Shared native write selection

[Agave `930d26acab1139e5bc0a8535298e15946fc772ca`][native-write] exports the
existing Bank account-write collector without changing its implementation.
BM consumer `2bad2ca` uses it for success, executed-failure and fees-only rollback
selection; the adapter retains transaction order/last-write wins and zero-lamport
writes. Group-wide outer rejection, stake-success effects and BM store ownership
remain separately enforced. All75 immutable Cargo identities/provenance were
updated coherently. Native collector7, BM focused9, provenance5 and no-override
full gate **844 passed/3 ignored** passed. Existing loader15 passed; a targeted
cooperative-loading panic reproducer was **not attempted**, so no loader fix is
claimed. The extra borrowed-reference vector/traversal has no measured live gain.

### Actual-parent tick state and shared native validation

[Agave `63bca54a15bd12de505a11aa6f0f5258356db537`][ticks] supplies the same
tick-validation helper to ledger production and BM consumer `9150ab5`. Actual
manifest tick/max heights survive bootstrap and original-anchor clean resume;
retained parents supply their own heights, including incomplete frozen parents
and skipped slots. Advanced applied-root resume derives completed heights from
existing validated full-bank provenance with checked arithmetic. No invented
complete-bootstrap default, checkpoint-format change or Alpenglow expansion.
Native error ordering and tick-hash-counter side effects are shared.

Native entry28/ledger335 passed (ledger3 ignored), production check/Clippy passed;
immutable BM gate **852 passed/3 ignored**. The narrative STATUS entry says
replay455/3, while the detailed gate report says **replay455/2 plus binary60/1**;
this summary uses the detailed top-level accounting, not a blended count.
Combined native+retirement `395ba27` / docs `521cdab` passed **853/4**,
replay456/3 and binary60/1; tick filter9 includes two incidental name matches,
retirement1 and explicit manual benchmark1 also passed. [Combined evidence][combined].

### Isolated native experiments: useful limits, no live speed claim

- **Verification**, native benchmark commit `4c388de4c5`, [source report][verify-local]:
  fixed128-entry/2048-signed-transfer fixture, 800000 declared PoH hashes, persistent
  pool widths1/2/4 on Apple M3 Max. PoH wall medians **119.699→60.138→30.393 ms**,
  process CPU ~119.6–120.4ms. Sequential full batch **186.419→94.137→47.859 ms**;
  it is not async live orchestration. Width4 batch sanitation saves ~0.62ms versus
  per-entry at ~0.23ms extra CPU. Correctness/negative controls,63 timing samples,
  entry25 and10 original benchmark test-mode cases passed. More verification CPU
  parallelism is not evidence of a replay gain when live exposed join is tiny.
- **Warm SVM singleton/batch**, native commit `4ddd002840`, [source report][svm-local]:
  same256 independent builtin/SBF transactions, width1, batches1/2/4/8/16,
  two processes and384 timing samples on ARM's **interpreter**, not x86 JIT.
  Batch16 paired savings: builtin **253.1/262.5 ns per transaction** (13.82/14.30%),
  SBF **565.6/532.7 ns** (7.46/7.13%). Five-builtin cache clone only **39–42 ns/call**;
  actual empty call ~64–70ns. All192 paired differences positive; full loaded
  outputs/execution details and nontrivial writes agree, but backing fetch counts
  decrease with batching. No commit/rejection restoration or scheduler boundaries
  are modeled. Native integration48 passed/1 manual ignored, narrow Clippy passed.
  This does not isolate removable setup cost or justify a new execution API.

Both reports retain compiler/linker deviations: mixed LLVM/Apple linker inputs
initially failed. Verification selected Apple C/C++ with original thin LTO;
SVM additionally disabled native/Rust LTO for its measured binary. These are
different benchmark build conditions, not product dependency changes or comparable
Linux timings. No production batching change follows from these experiments.

### Ordered gossip retirement

[Candidate `cad7ecc`][retirement] replaces the full lease-map scan with an ordered
bounded range cursor, keeping all root-slot hash/voter siblings and final-owner
charge release. Reviewed complexity is O(log N + expired entries), no retained
suffix recount. Native's separate cache still uses its own `split_off`; BM's
accounting stays local. Root0/max, repeated roots, siblings and cloned leases pass.

At393216 entries, local no-expiry medians **5.204 ms→0.000333 ms/root**;
partial expiry **5.359→0.154 ms/root**, zero range allocations. Full expiry
**21.438→21.042 ms** is roughly unchanged: required destruction still costs work.
Empty-map costs are negligible. Four methods, alternating order, exact remaining
keys/charges and allocator assertions were checked; this is RAM-only evidence.

**Operator-supplied later P1 observation:** retirement **2.328→0.125 ms**,
overall processed pace **2.171 versus 2.173 slots/s**. This supports a narrower
bookkeeping reduction, not an overall speedup. No separate archived live-comparison
report, exact endpoints, stage-denominator definition or process-pair identity
was found in the inspected sources. These supplied values are retained with that
provenance limit rather than promoted to a controlled benchmark.

## 6. Profiling findings, observer overhead and evidence-transfer gaps

The [vote-pressure profile][vote-profile] measured real pressure on fixed P1:
02:28:42–02:33:42, **2.893652/s versus3.163681/s**, gap7009→7090,
optional rejects+107109, commitment667.85MB and gossip201.33MB charged.
The earlier20s CPU window resolved vote evidence **2.191%**, reservation **0.209%**,
execution pool **38.758%**, verification **22.066%**, native cache **1.200%**;
**14.137%** of leaves were unresolved, sampled/process CPU coverage **89.264%**.
Do not apply those earlier CPU percentages to the later five-minute wall meter.

Measured execution was **214.844 ms/advanced slot**; mean dispatch→receive
**37.529 µs/task**, completion→deschedule **136.044 µs/task**. These overlap and
begin after selection, so do not identify pre-dispatch dependency readiness.
Switch stacks identify Rayon parking, not a commitment mutex owner. Retained
budget operations are atomics, not a hidden budget mutex. Significant futex sleep
can include legitimate idle work and timed listener waits.

**Do not repeat the expensive full-map capture pattern as a routine meter.**
P1's transition read ~60MiB maps every5s and ~350MiB full smaps; A1's ~430000-map
walks produced ~1GiB uncompressed and caused **38.486/77.194s cadence gaps**.
No matched observer-free control measured their overhead. The corrected A1 meter
omitted full smaps/perf and recovered five-second cadence; it cannot reconstruct
missed transition samples. Later P1 profiling bounded native map synthesis to500ms
and did not perform explicit full inventories. Mapping classes are not allocator
owners, and anonymous growth alone is not a leak proof.

Evidence availability must be distinguished from conclusions:

| Evidence set | Verified / retained | Transfer or interpretation limit |
|---|---|---|
| [Old sparse/canary profiles][profile-evidence] | Compact results and sidecars in Git; full summaries/local initial telemetry retained. | Root-owned raw perf SCP failed; no complete off-host raw backup or exact symbol binary export established for these old sessions. Eight-hour local telemetry copies are initial prefixes, not completed runs. CPU exit255 captures are rejected; cause unknown. |
| [P1 transition][p1-transition] | Raw archive1190738928 bytes; all294 source-file hashes verified in source report, including root-owned perf. | Archive/large views are ignored local artifacts, not in a fresh clone. 16.498% unresolved CPU; ~89.581% sample/process coverage; profiling/map observer effects unquantified. |
| [A1 transition][a1-transition] | Original manifest and compact edition retain archive/perf/source hashes. | Large raw/maps remain in the original misplaced directory; summary has not retransferred or rehashed raw files. Initial cadence is invalid as uniform5s sampling. |
| [P1 vote pressure][vote-profile] | 22 raw files /160483062 bytes locally hash-verified; manifest `raw/SHA256.json`. | Original raw is ignored. Initial meter aborted on decoder-created bytecode; artifact removed and meter-only rerun completed. No repeated CPU capture needed. |
| Fixed A130min | Raw JSONL hash and361 samples recorded; report digest independently recorded below. | Local untracked/ignored source; no hosted attachment or per-expiry causal join. |
| Yellowstone10min | Complete398908-byte prefix /866 records; analyzed rounds23–143, digest below. | Live append-only file later changes; digest names that finite prefix only, not the entire run. No BM oracle data. |

Later successful P1 raw transfer does not close older sparse-session backup gaps.
Failed or partial transfer artifacts are not authoritative replacements for source
recordings. Reports and manifests name preserved source paths; this summary copies
no raw perf, huge maps, credentials, endpoint secrets or process environments.

## 7. Exact last-evidenced sessions, not a fresh liveness assertion

All BM paths below are under `/home/bm/prototype` with executable
`target/release/bm`; run logs are under `/home/bm/.blockmachine/logs/`.
These session boundaries must not be stitched into one uninterrupted performance
or oracle cohort. This docs-only task made no host calls.

| Run / latest evidence boundary | Revision / PID | tmux / run log |
|---|---|---|
| P1 fresh,00:59:50 identity handoff | `7e0679d`,1734615 | `bm-p1-fresh-7e0679d`; `bm-20260913T000520Z.log` |
| A1 fresh, old biased admission | `7e0679d`,2689309 | `bm-a1-7e0679d-fresh`; `bm-20260913T000159Z.log` |
| P1 fixed frontier,02:35:55 identity handoff | `a5769c786ac289a782082e81ac42f92b3ebc80c8`,1767955 | `bm-p1-reuse-a5769c`; `bm-20260913T014632Z.log`; monitor `bm-p1-night-a5769c-p1767955` |
| A1 fixed frontier,04:10 identity and05:02 supplied-identity Yellowstone | same `a5769c7`,2755473 | `bm-a1-a5769c7-reuse`; `bm-20260913T024600Z.log`; monitor `bm-a1-mon-a5769c7-p2755473` |
| P1 native+retirement reuse04:22;05:02 supplied-identity Yellowstone | `521cdab59011d77f48fa49062e3ee1fe7b722673`,1830635 | Exact new run-log/tmux names and executable digest missing from supplied compact handoff. |
| A1 oracle-fix deployment | Operator says deploying integration with `acea77b` fix. | New exact checkout, executable digest, PID/start ticks, log/session and successful resume/cohort evidence **pending**. Do not substitute old PID2755473. |

The latest documented integration target is `32329a29c4ab5b6fc9c675f6402c6256fc03b764`,
Agave pin `63bca54a15bd12de505a11aa6f0f5258356db537`. This report's docs branch
`night/replay-summary` was created directly from that base after verifying the
parent directory. It changes documentation only and does not select a host action.

## 8. PENDING — final live oracle cohort and hold

**Final outcome: not available. Keep this section pending in the interim commit.**
The missing evidence is specific:

1. **Deployment identity and lifecycle:** A1 exact deployed revision and running
   binary, Linux gate result, successful clean-stop/checkpoint/resume timestamps,
   new PID/start ticks, tmux/run log, and any monitor interruption/restart boundary.
2. **Post-fix near-tip cohort:** capture start/end computed slot range and oracle
   floor, initial restored totals, new computed/matched/pending/age-out deltas,
   oldest pending, mismatches/disagreement/cluster-only, root advancement, admission
   continuity and independent reference coverage. Distinguish inherited pending
   history from hashes first computed after deployment and after reaching near tip.
3. **Cohort resolution:** follow the named cohort until its members reconcile or
   its unresolved members actually cross the advancing retention floor. A time
   estimate is not completion:8192 slots at~3.189/s is about43 minutes, but actual
   floor advancement and cohort outcomes own the result. A ten-minute zero-age-out
   window cannot establish eventual coverage for new banks.
4. **Hold and operational cost:** declared gap threshold/duration, actual successful
   sample coverage, skew/gaps/restarts, process continuity, stop/restart outage and
   sustained RSS evidence. Preserve failures and denominator changes explicitly.

Other evidence gaps retained: exact P1 retirement comparison endpoints and session
identity; old sparse raw-perf/final telemetry export completeness; mapping-observer
overhead, unresolved symbols, dependency readiness and allocator ownership. None
is silently satisfied by source sharing, a passing local test or a near-tip gauge.

## Sources, portability and draft validation

Relative links to existing reports are repository-hosted at this draft's base.
Links labelled **local-layout** intentionally cross to the preserved original
worktrees and do not resolve in a fresh GitHub clone. Their relevant measurements
are consolidated above so the summary remains readable without those attachments.
Under `/Users/aniket/Projects/BlockMachine/`, the additional source owners are:

- `prototype-storage-independent-replay/docs/reports/2026-09-13-valid-tip-hold/`:
  `README.md`, `summary.json`, `analyze.py`, `logs/raw.jsonl`,
  `logs/identity-source.json`; raw digest reported by source:
  `2ba7f37f18d4659024471a72ebd492133e44dfb0dc018ed956fa8f99d5ba9fa7`.
- `prototype-night-yellowstone/docs/reports/2026-09-13-yellowstone-supervised-ten-minute.md`;
  raw prefix under the pre-approved temporary directory
  `/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-supervised/leg-001.jsonl`,
  recorded prefix SHA-256
  `96ad0682119231418d57a898cff46ceef339869f90cfb86ac051a4dbb49339fe`.
- `agave-night-verification/entry/benches/reports/2026-09-13-verification-pool.md`
  and companion CSV, committed in benchmark `4c388de4c5`, present at verified clean
  native HEAD63bca54. This benchmark predates the actual-parent correction; its
  proposed complete-height phrasing is superseded by the later shared-tick report.
- `agave-night-svm/svm/tests/call_overhead/README.md`, two dated JSON/raw TXT pairs,
  `summarize.py`, committed in `4ddd002840`; its worktree was clean on inspection.

SHA-256 of those four **source Markdown files**, independently measured by this
docs task, in the same order (raw hashes above are source-reported, not rehashed):

```text
fd68a9bfc31b79a01f2463ff0cd8784eb0d752fa0bacf7395724f3d3c79f9395  valid-tip-hold/README.md
4be4f8f21664aebe879c817cda529312e0bde336f16ccd269a46e8c132f38db0  yellowstone-supervised-ten-minute.md
f5f3332d6eb222529142056e6e506886fb1ca222aa82046c3ca2ad4711fefd19  verification-pool.md
62172154f2ed6141365793c56721a52c630bba1db2211969eeebe88c9f31e31a  call_overhead/README.md
```

Validation scope for this draft: read current tracker and source reports; inspect
the frontier/root-writer/retention implementation and named test locations;
verify base/runtime identity against acea77b; inspect source-worktree provenance;
check documentation diff/links and reported accounting. No Rust gate rerun is
needed for this docs-only change. All test results above belong to their named
source revisions, not a new execution by this summary author.

[fresh]: 2026-09-13-fresh-replay/README.md
[handoff]: 2026-09-13-night-handoff.md
[p1-transition]: 2026-09-13-p1-transition/README.md
[a1-transition]: 2026-09-13-a1-transition/README.md
[frontier-live]: 2026-09-13-frontier-live/README.md
[frontier-fix]: 2026-09-13-replay-frontier-fix.md
[frontier-integration]: 2026-09-13-frontier-integration.md
[oracle]: 2026-09-13-oracle-late-evidence.md
[oracle-integration]: 2026-09-13-oracle-supervisor-integration.md
[native-write]: 2026-09-13-native-account-selection.md
[ticks]: 2026-09-13-shared-tick-validation.md
[combined]: 2026-09-13-native-retirement-integration.md
[retirement]: 2026-09-13-evidence-retirement/README.md
[vote-profile]: 2026-09-13-vote-pressure-profile/README.md
[profile-evidence]: 2026-09-13-p1-a1-night-profiling/EVIDENCE.md
[valid-tip-local]: ../../../prototype-storage-independent-replay/docs/reports/2026-09-13-valid-tip-hold/README.md "Local-layout source; not a GitHub attachment"
[yellowstone-local]: ../../../prototype-night-yellowstone/docs/reports/2026-09-13-yellowstone-supervised-ten-minute.md "Local-layout source; not a GitHub attachment"
[verify-local]: ../../../agave-night-verification/entry/benches/reports/2026-09-13-verification-pool.md "Local-layout native source; not a BM GitHub attachment"
[svm-local]: ../../../agave-night-svm/svm/tests/call_overhead/README.md "Local-layout native source; not a BM GitHub attachment"
