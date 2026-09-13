# Replay night summary — 2026-09-13 UTC

## Executive summary

**A1 on corrected `32329a2` succeeds in bounded sampled near-tip progress, but
later post-cohort oracle coverage fails: twelve additional age-outs by06:36:33.
P1 on older `521cdab` remains far behind.** The earlier05:59:40 zero-new-age-out
diagnostic remains valid at its endpoint, not for the later run. This final night
report supersedes interim0bc8b36 and its staged deployment supplement; the latest
dated correction below supersedes any blanket zero-new-age-out interpretation.
It does not establish **complete oracle coverage, 48-hour acceptance or a promise
to remain near tip indefinitely**.
The near-tip/retention limits were our session's diagnostic criteria, not an
explicit quantitative product gate imposed by the user.

**Latest reverified handoff:** the independent06:20:20–06:35:16 window contains
180 complete rounds/1080 successful observations. A1 gap17→22, max96, median15;
3.169668/s versus provider3.175291/s. P1 gap14231→14539 at2.831308/s. At06:36:33,
A1 accounting is72880=72781 matched+91 age-outs+8 pending; this is12 expirations
above the earlier79 endpoint, not complete oracle coverage. Both exact processes,
clean revisions, executable hashes and growing collectors were reverified.
[Final live identity, measurements and finite collection deadlines](2026-09-13-final-host-handoff.md).

Residual-expiration diagnostic **`2688966acca69a4c793e6466580478f45891fa6e`**
is published on `night/oracle-late-evidence`, with857 tests passed/4 ignored.
It reports bounded per-expiration candidate stake/count/denominator and floors;
it changes no intake or retention. **Not deployed:** healthy A1 remains on the
measured32329a2 runtime. The already-expired tallies cannot be reconstructed by
future diagnostics. [Diagnostic candidate evidence](https://github.com/BlockMachineHQ/prototype/blob/2688966acca69a4c793e6466580478f45891fa6e/docs/reports/2026-09-13-oracle-expiration-diagnostics.md).

**Independent Yellowstone:** 05:49:58.841979–06:05:00.083975 UTC, 182 complete
rounds/**1092 successful observations**, no failed observations in that window.
A1's provider-minus-selected-processed gap was **9→19**, sampled maximum **62**,
median **14**, p95 **46**; advancement **3.183143/s** versus provider **3.196523/s**.
P1 measured **2.725763/s**, gap **13803→14225**: a performance failure, not a process
failure. These are independent provider slot measurements joined to supplied
process identities; Yellowstone does **not** compare bank hashes or establish
BM root/oracle durability. Client-leg rate segments exclude the rotation boundary.
See the [published Yellowstone report][yellowstone].

**Corrected cohort:** the separate A1 observer authenticated the metrics listener,
clean checkout, executable and unchanged PID2822765. At05:59:40, the oracle floor
reached **446620691**, exactly **2000 slot-number positions** beyond cohort start
**446618691**, with **zero observed new-cohort age-outs** and no ambiguous
crossing-age-out interval. Persistent accounting was
**65880 =65788 matched +79 old age-outs +13 pending**. Restored baseline
**55688/55609/67/12** yields **10192 new computed =10179 new matches +13 pending**:
all 12 inherited pending hashes expired before the new-cohort crossing. This
establishes the observed cohort result without recasting old age-outs as failures
of newly computed banks. The13 newer pending hashes prevent a complete-coverage
claim. [Compact source evidence and bucket tables][cohort].

The observer also recorded **16m05s of sampled selected-processed gap<128**,
194/194 samples,05:43:35–05:59:40; maximum125, median18. This is distinct from
Yellowstone's later, tighter distribution. All369 scrapes retained32 frozen banks,
with mismatch/flush/prefetch counters 0. At **06:00:24**, A1 selected **446629067**,
tip **446629074**, gap **7**; the later accounting was 66028=65935+79+14. Do not
mix that handoff's14 pending with the diagnostic endpoint's13. Both processes
were healthy and ongoing in the final supplied handoff; A1 and its original
collector remain running. This docs task made no host calls or runtime changes.

**What changed:** two separate correctness defects were repaired. `a5769c7`
advances committed vote frontier with applied roots, closing a stale
bootstrap+8192 ceiling that suppressed legitimate future-unfrozen gossip.
The early7e0679d A1 recovery was therefore workload-biased. Later fixed A1
demonstrated genuine admission beyond its restored boundary. `acea77b`, included
in deployed32329a2, admits successfully executed selected-lineage late votes
down to the persistent oracle floor rather than the prior root. A deterministic
production-writer negative control failed before the fix; sibling exclusion,
rescan deduplication, floor and terminal-mismatch controls passed afterward.
The deployment gate passed **855 top-level tests, 4 ignored**. The live cohort
provides bounded operational evidence; it does not identify the cause of every
historical expiry. BM's exact-hash >52% gate is not Solana `confirmed` commitment.

**What did not become a speed claim:** native write selection930d26a and
actual-parent tick validation63bca54 share production Agave implementations and
preserve real bootstrap/resume state. Independent native verification/SVM scripts
show isolated fixture benefits, not live Linux/JIT gains or justified pool policy;
native-pool RSS impact remains unknown. Ordered gossip retirement removes the
full scan: local large partial-expiry median**5.359→0.154ms/root**; supplied live
P1 retirement **2.328→0.125ms**, but overall pace **2.171 versus 2.173/s**.
That~2.2ms reduction neither establishes dominance nor proves a lag/retention
feedback cycle solved. P1's main remaining slowdown investigation is externally
owned by the storage lane; **assignment is not evidence that all causes are
storage**. Readiness, unresolved CPU and allocation ownership remain uncertain.

**Operational cost and preservation:** old runs were clean-stopped and
**P1 595.07GiB / A1 579.01GiB reclaimed**, per lifecycle evidence. Fresh verified
bootstrap took about20min per host before self-check. Final A1 checkpoint446618690
was clean05:06:29, resumed05:15:34, first child05:16:27, first root05:16:40:
**10m11s clean-checkpoint→first-root**, excluding unspecified stop-request latency.
Its initial restart gap2005→1755 was catch-up, not uninterrupted near-tip hold.
Historical pcaps/original evidence remain held; no new cleanup is needed here.
Earlier full-map profiling perturbed cadence, and some old raw-perf exports are
incomplete. These limitations remain recorded below rather than erased by the
successful final observation.

## Earlier dated correction — 2026-09-13,06:20:59 UTC

Primary live-read tool output relayed in the operator handoff reports06:20:37
A1 selected446632924/BM gossip tip446632944, **gap20**, and P1
selected446618686/tip446632942, **gap14256**; both frozen32. At06:20:59 A1
**69946 =69848 matched +86 age-outs +12 pending**, floor446624757,
oldest pending446625674, mismatch0/disagreement0. P1
**55784 =55705 +67 +12**, floor446610495, mismatch0.

Against05:59:40's79 age-outs and floor446620691, **seven later age-outs** are
definitely after the new-cohort floor crossing; inherited pending had already
expired. Their exact slots, expiry times and causes are not supplied. This is a
later coverage failure, without rewriting the first2000-position bounded result.
The source is primary tool output, **not a preserved raw fixture** or an independent
read by this docs integrator. **No new provider interval was verified at06:20:**
these later gaps use BM gossip; the15-minute Yellowstone result through06:05
remains valid within its original window. A newly diagnostic candidate is being
prepared, **not deployed**. See the
[latest follow-up](2026-09-13-post-cohort-followup.md) for counter boundaries and
provenance. The earlier dated observations below retain their original numbers.

## Final result matrix and source boundaries

| Question | Established | Remaining limit |
|---|---|---|
| Corrected A1 near tip? | Yellowstone15min: gap9→19/max62;1092/1092 observations successful. Separate local diagnostic16m05s selected gap<128. | Sampled, temporally skewed gauges; no bound on between-scrape spikes or indefinite hold. Published executed-frontier gauge has different semantics and does not pass all-samples<128. |
| New-cohort expiry coverage? | At05:59:40, floor446620691;[446618691,446620691) spans2000 positions; zero new/ambiguous age-outs. Later06:20:59 counter86 versus79: seven post-cohort age-outs. | Later coverage fails; exact expired slots/causes unknown. Not2000 necessarily executed banks;12 pending at latest endpoint. |
| Fidelity? | Local selected-root oracle comparisons; mismatch/flush/prefetch0 throughout369 scrapes; source checks restrict votes to successful native execution on selected ancestry. | Yellowstone provides no bankhash proof; no complete independent same-input Agave replay proof or contiguous lifetime coverage. |
| P1 catches up? | No:521cdab/PID1830635, final independent2.725763/s, gap+422. | Process remains live; no single cause proven. |
| Retirement optimization? | RAM-only controlled benchmark and supplied~2.2ms live stage reduction. | Overall live rate unchanged within supplied comparison; endpoints/normalization of that comparison remain unarchived here. |
| Native sharing/pool research? | Named pinned-source gates and independent native fixtures below. | No live performance/pool-policy gain; RSS impact unknown. |
| Cleanup/memory? | Supplied reclamation; short-window frozen count32 and error-free process observations. | No full allocator/RSS/leak attribution or48h memory bound. Original holdings and old transfer gaps persist. |

## Exact final sessions and restart costs

| Field | A1 corrected final run | P1 continuing older run |
|---|---|---|
| Revision | `32329a29c4ab5b6fc9c675f6402c6256fc03b764` | `521cdab59011d77f48fa49062e3ee1fe7b722673` |
| PID / start ticks | 2822765 /34442445 | 1830635 /45629371 |
| Running/checkout SHA-256 | `e174dcf03ffb31b8b52569f8ba3bbcadff3be7a21a3348bbd7ee26dd87983dd6` | `e0883e0d650d92418f7518d27ad301a79e394ad81a439bbbda2db7b3fa70746b` |
| Runtime tmux | `bm-a1-32329a2-reuse` | `bm-p1-reuse-521cdab` |
| Run log under `/home/bm/.blockmachine/logs/` | `bm-20260913T051218Z.log` | `bm-20260913T042242Z.log` |
| Collector | `bm-a1-mon-32329a2-p2822765`, PID2822799 | `bm-p1-night-521cdab-p1830635`, PID1830668 |
| Checkpoint / clean / resume | 446618690 /05:06:29 /05:15:34 | Reuse04:22 UTC, per earlier handoff |
| First child / first root | 446618691 at05:16:27 /root milestone05:16:40 | — |
| Last evidence | Identity and health reverified06:36UTC; provider window through06:35 | Identity and health reverified06:36UTC; provider window through06:35 |

Both use `/home/bm/prototype/target/release/bm`. A1's clean checkpoint→resume545s,
→first child598s, →first root611s overlap; do not add them. Stop-request/drain/exit
subdivision and gate-duration attribution remain unavailable. A1's first05:16:48–
05:21:48 window4.013/s versus3.179/s gained250 slots; computed/matched+1180/+1180,
pending12→10, old age-outs67→69 balance. These counts are not slot-rate numerators.

| Corrected A1 milestone | Accounting / meaning |
|---|---|
| Restored baseline | 55688 =55609 matched +67 old age-outs +12 pending |
| First new bank | 446618691; first-bank expiry at computed/root446626883, floor446618692 |
| First sampled floor crossing | 05:49:20.449, floor446618717; exact expiry instant not inferred |
| Diagnostic endpoint05:59:40.446 | 65880 =65788 +79 +13; floor446620691; oldest pending446621442 |
| New population through endpoint | 10192 =10179 matches +0 new age-outs +13 pending |
| Later handoff06:00:24.502 | 66028 =65935 +79 +14; floor446620839; gap7, frozen32, mismatch/flush/prefetch0 |

The [compact cohort edition][cohort] preserves all seven progress buckets, event
classification, source-script locations and digest provenance. The source report's
requested-gate phrasing is corrected here to **bounded session diagnostic**.

## Independent provider comparison and probe continuity

| Window | Provider/s | P1/s; gap | A1/s; gap | Evidence |
|---|---:|---|---|---|
| 04:52–05:02, before A1 restart | 3.188767 | 2.918870;12482→12644 | 3.180420;16→21/max67 | [121 rounds/726 successful observations][yellowstone-early]; A1a5769c7/PID2755473, not final32329a2 |
| 05:26:23–05:56:44, includes catch-up | 3.186665 | 2.938944;13384→13833 | 4.001038;1533→48 | [366 rounds/2196 successful observations][yellowstone]; separate within-leg rate segments |
| **05:49:58–06:05:00**, final15min | **3.196523** | **2.725763;13803→14225** | **3.183143;9→19/max62** | **182 rounds/1092 successful observations**, no failed rows; A1median14/p95=46/p99=61 |

| Probe/rotation event | Observed consequence |
|---|---|
| [First TLS probe][probe-first],01:06:33–01:19:52 | Ended after798.640s with `provider_poll_failed`;159 successful rounds then one failed round. Early A1 was admission-biased. No8h completion. |
| [Second probe][probe-second], prefix through03:43 | 4692 successful provider observations,2346 BM HTTP errors; no BM gap can be recovered or filled from another leg. |
| A1 restart observation gap | 68HTTP errors plus49missing-metric rows; successful receipts589.981s apart, returned slot30 lower. Observation loss is not exact downtime; no rate crosses this process boundary. |
| Supervisor rotation05:50:14 | Leg1PID9189 completed normally; leg2PID13793 started. Provider receipt boundary0.869522s, no failed row; exclude boundary from rates rather than subtract different child clocks. |
| Final provider/BM skew | A1~264–656ms; P1~253–655ms. Exporter publication delay unknown; gaps are not exact arrival latency. |
| Final capture state | Leg2 still growing through06:05; no run-end. Nominal8h deadline12:50:15 is a limit, not completed coverage. |

## Highest-value changes, published forks and validation

Native changes are in the **[BlockMachine Agave fork](https://github.com/BlockMachineHQ/agave)**,
not claimed upstream adoption. BM integration is in
**[BlockMachine prototype](https://github.com/BlockMachineHQ/prototype)**.
All final75 Agave patch/lock identities point to63bca54; no dependency changes
were made by this documentation task. Test counts exclude nested subprocess
double-counting. Final32329a2 runtime/tests/build/pins equalacea77b.

| Revision / source | Change or experiment | Validation / limit |
|---|---|---|
| [Agave930d26a; BM2bad2ca][native-write] | Shared existing Bank account-write selector; ordered last-write wins, rollback/fees-only and zero-lamport effects; BM store ownership retained. | Native collector7, BM focused9/provenance5; full844 passed/3 ignored. Loader15 passed; targeted cooperative-panic reproducer not attempted. |
| [BM a5769c7][frontier-fix] | Applied root advances committed vote frontier; fixes bootstrap+8192 future-unfrozen admission loss. | Production negative control failed before fix; replay454/2 ignored; integrated frontier3/wait3 in each mode. No causal speedup claimed. |
| [Agave63bca54; BM9150ab5][ticks] | Same ledger/BM tick helper; actual incomplete manifest/exact-parent heights, native ordering/counter effects and checked advanced-root resume. | Native entry28/ledger335 (3 ignored); immutable BM852/3, replay455/2 plus binary60/1. No guessed bootstrap completeness or format change. |
| [BM cad7ecc][retirement] | Ordered lease retirement keeps all root-slot siblings and final-owner charges; avoids retained-suffix scan. | Local large partial-expiry5.359→0.154ms/root, zero range allocations; full expiry21.438→21.042ms roughly unchanged. Exact-key/lease controls and explicit manual benchmark passed. |
| [395ba27 runtime /521cdab docs][combined] | Combined native tick and retirement integration. | Full853/4; replay456/3, binary60/1; tick9 includes two incidental filter matches. |
| [BM acea77b][oracle] | Selected-lineage late executed oracle votes admitted down to persistent floor, retention8192 unchanged. | Real executed-vote production-writer negative control; sibling exclusion, single rescan crossing, below-floor rejection and typed terminal late mismatch/checkpoint refusal. Full855/4. |
| [BM32329a2 + supervisor d1e3b34][integration] | Final runtime includes above; independent bounded reference supervision. | Oracle28/wait3 per flag mode, provenance5/profiler19/supervisor10; A1 deployment gate855/4. No new Rust gate run by summary author. |
| [Native verification4c388de, published under63bca54][verify-native] | Independent fixed128-entry/2048-transfer benchmark, pool widths1/2/4. PoH119.699→60.138→30.393ms wall; CPU~120ms. |63 timing samples and negative controls; entry25, original bench10. Sequential full batch186.419→47.859ms is not async replay throughput. |
| [Native SVM4ddd002840][svm-native] | Independent256-tx ARM interpreter fixture, singleton versus batches2/4/8/16. Batch16 paired reductions~14% builtin/~7% SBF; cache clone39–42ns/call. |192 positive paired differences, full output equality; integration48/1 ignored. Fetch counts differ; commit/rejection/scheduler boundaries and x86 JIT unmodeled. No new API/pool policy justified. |

Independent native scripts and raw fixture tables take priority over extrapolated
live gains. Verification used Apple C/C++ with thin LTO; SVM disabled native/Rust
LTO after linker incompatibility. Different build conditions preclude comparison.
Additional primary native-pool research supports no policy change while RSS impact
is unknown; no separate measured policy result was supplied.

## Historical lifecycle, performance and evidence preservation

| Finding / source | Durable interpretation |
|---|---|
| [Fresh7e0679d][fresh] | Matching running binary digest on both hosts; gates847 top-level/3 ignored each (851 double-counts four subprocesses). Image/self-check passed; startup1193.405s P1/1225.073s A1. Initial rates3.362/3.604 versus~3.17 tip, shrinking gaps. Different snapshots/hosts/flags are not a controlled pair. |
| [P1 transition][p1-transition] |00:36–00:46 rate2.235 versus3.165, gap2574→3132; execute313.486ms/advanced slot, flush34.913ms, exposed verification join0.181ms. Execution dominates this wall window, not a proven historical cause. |
| [A1 transition][a1-transition] | Initial2.772 versus3.165; execution rises while refault rate falls/direct reclaim stays flat. Later recovery affected by stale ceiling446571164. No measured self-amplifying physical-memory cycle. |
| [Old biased frontier window][frontier-live] | A1 near-tip distance real, but reduced unfrozen admission/zero parking invalidates healthy workload claim. Already-frozen votes and selected-root oracle evidence still count. |
| Fixed A1a5769c7,03:40–04:10 | Original local valid-tip report:361 samples, gap589→21, net568 gained; root beyond checkpoint+8192, eligible parking replenishes, optional refusals0. +10 age-outs old; pending13. Superseded by corrected final evidence for latest state. |
| [P1 vote-pressure profile][vote-profile] | Vote evidence2.191% CPU, reservation0.209%, pool38.758%, unresolved14.137%, sample/process coverage89.264%. Later meter2.894 versus3.164/s, execute214.844ms/slot. Futex/Rayon parking lacks task-readiness/lock-owner attribution. |
| Supplied live retirement comparison |2.328→0.125ms, overall2.171 versus2.173/s. No dominant-gossip or solved-cycle claim; no archived matched endpoints here. P1 remains slow with retirement already integrated. |
| Full-map observer effects | P1~60MiB maps/5s and~350MiB smaps; A1~430k mappings/~1GiB dumps caused38.486/77.194s cadence gaps. Do not repeat as routine monitoring; no observer-free control quantified overhead. |
| [Old sparse exports][profile-evidence] | Root-owned raw-perf SCP failed; initial eight-hour telemetry copies are prefixes, not final sessions. Failed CPU255 recordings rejected; cause unknown. Later transfer successes do not close these older gaps. |
| Later verified transfers | P1 transition1190738928-byte archive/all294 hashes; vote-pressure22 files/160483062 bytes. Large raw remains ignored/local. A1 original raw/manifests remain in misplaced evidence worktree. |
| Cleanup and RSS | Supplied P1595.07GiB/A1579.01GiB reclaimed; historical pcaps/originals held. No new cleanup. Charges, mapped capacity and RSS differ; anonymous growth is not allocator/leak proof. |

## Source ownership, remaining uncertainty and handoff

The [compact corrected-cohort edition][cohort] is newly included because its
original integration report/tables were untracked at inspection. It records their
hashes, independent sampler/analyzer scripts and unchanged original paths.
The immutable [Yellowstone6c0e86e report][yellowstone] and native research links
were verified through GitHub's API. No broken cross-worktree hyperlinks are used.

| Retained local evidence owner under `/Users/aniket/Projects/BlockMachine/` | Evidence not copied into Git by this summary |
|---|---|
| `prototype-night-integration/docs/reports/2026-09-13-corrected-cohort/` | Original README/tables, `samples.jsonl`, `sample.py`, `analyze.py`, `tables.py`, `handoff.py`, `analysis.json`, deployment/identity artifacts and manifest. |
| `prototype-storage-independent-replay/docs/reports/2026-09-13-valid-tip-hold/` | Original prior361-sample report, raw and independent analysis; README SHA-256 `fd68a9bfc31b79a01f2463ff0cd8784eb0d752fa0bacf7395724f3d3c79f9395`. |
| Same worktree's `2026-09-13-fresh-replay/` and `2026-09-13-a1-transition/` | Original misplaced compact/raw bootstrap and transition evidence; existing repository editions link their inventories. |
| `prototype-night-profiling/docs/reports/2026-09-13-p1-a1-night-profiling/` | Full old summaries, raw/partial-transfer holdings and telemetry prefixes. |
| `agave-night-verification/entry/benches/` and `agave-night-svm/svm/tests/call_overhead/` | Independent native benchmark code, scripts and dated raw/CSV/JSON outputs; published source links above. |

**Open:** attribution of the seven later post-cohort age-outs, the13 earlier
diagnostic-endpoint pending hashes and later arrivals (12 pending at06:20:59); sustained
RSS,48h/indefinite hold; P1 catch-up and its unresolved causes; exact live retirement
comparison provenance; older backup completeness and profiler ownership/readiness
limits. Bounded near-tip success remains established; later oracle coverage fails
as recorded in the latest dated correction above.
Existing healthy BM processes remain ongoing in the source handoffs; leave A1
running. This report neither stops a process nor selects a restart/cleanup.

Documentation validation: source reports/tables read, lifecycle/cohort/bucket
arithmetic checked, source Markdown digests recorded, immutable external links
verified, repository links/whitespace reviewed. Only documentation changes belong
to this branch; product gates above are the named source/deployment results.

[cohort]: 2026-09-13-corrected-cohort-summary-evidence.md
[yellowstone]: https://github.com/BlockMachineHQ/prototype/blob/6c0e86e1819f74e0de675207041610044d29325d/docs/reports/2026-09-13-yellowstone-post-restart-thirty-minute.md
[yellowstone-early]: https://github.com/BlockMachineHQ/prototype/blob/6c0e86e1819f74e0de675207041610044d29325d/docs/reports/2026-09-13-yellowstone-supervised-ten-minute.md
[verify-native]: https://github.com/BlockMachineHQ/agave/blob/63bca54a15bd12de505a11aa6f0f5258356db537/entry/benches/reports/2026-09-13-verification-pool.md
[svm-native]: https://github.com/BlockMachineHQ/agave/blob/4ddd002840a5e58af2708a04f0f205e228bc3f0a/svm/tests/call_overhead/README.md
[fresh]: 2026-09-13-fresh-replay/README.md
[p1-transition]: 2026-09-13-p1-transition/README.md
[a1-transition]: 2026-09-13-a1-transition/README.md
[frontier-live]: 2026-09-13-frontier-live/README.md
[frontier-fix]: 2026-09-13-replay-frontier-fix.md
[oracle]: 2026-09-13-oracle-late-evidence.md
[integration]: 2026-09-13-oracle-supervisor-integration.md
[native-write]: 2026-09-13-native-account-selection.md
[ticks]: 2026-09-13-shared-tick-validation.md
[combined]: 2026-09-13-native-retirement-integration.md
[retirement]: 2026-09-13-evidence-retirement/README.md
[vote-profile]: 2026-09-13-vote-pressure-profile/README.md
[profile-evidence]: 2026-09-13-p1-a1-night-profiling/EVIDENCE.md
[probe-first]: 2026-09-13-yellowstone-reference-monitor.md
[probe-second]: 2026-09-13-yellowstone-supervisor-and-leg2.md
