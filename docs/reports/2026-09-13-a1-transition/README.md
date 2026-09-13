# A1 slowdown transition — 2026-09-13 UTC

Compact integration edition of the misplaced monitoring report, copied via
`apply_patch`; the original directory is preserved read-only. Measurements below
come from that agent's observations, not a new host inspection by integration.

## Finding and identity

Replay lost catch-up headroom while completed payload/commitment retention grew.
Execution wall time is the main changing stage; flush-barrier time rises later.
File reclaim/refaults are real, but direct reclaim stays flat, memory PSI is
small, and refault rate falls across the initial loss of headroom. Anonymous RSS
growth is measured without complete allocator-owner attribution: no established
leak or self-amplifying physical-memory cycle.

Later recovery is confounded by a **fixed snapshot+8192 admission boundary**.
Late gossip/commitment contraction must not be called healthy lag-buffer drainage.

- Clean revision `7e0679de99391b611533f61cf8c24039ea894aaf`, A1 PID2689309,
  start ticks32580547; run-log start00:01:59.436226 UTC (`ps` rendered CEST).
- `/proc/2689309/exe` and checkout binary SHA-256:
  `244942410482629e00012cda795109fd6b3d0b6908a0b81776cdbd273e84e571`.
  Identity verification is not a reproducible-build proof.
- tmux `bm-a1-7e0679d-fresh`; log
  `/home/bm/.blockmachine/logs/bm-20260913T000159Z.log`.
- Default ledger/snapshot directories, Jito, metrics loopback9100, shred
  RAM2GiB/2048 slots, read-cache4GiB, fresh snapshot; wait attribution unset.
- Monitoring agent performed A1-only read-only inspection and one authorized
  perf capture; no BM signals/build/pull/configuration changes. Independent
  collector PID2689502 remained managed separately.
- Its local source was d2a4fd4; comparison with7e0679d verified cited ownership/
  cache code unchanged. Feed differences were opt-in wait instrumentation.

## Initial and corrected windows

All timings are counter deltas per advanced slot number, not executed-bank count.
Nested and aggregate worker timings overlap; do not sum them into wall time.

| UTC window | Advanced | Processed/s | Tip/s | Gap | Execute ms/slot | Root ms/slot | Flush ms/slot |
|---|---:|---:|---:|---|---:|---:|---:|
| 00:36:13–00:46:13 | 1663 | 2.772 | 3.165 | 1467→1703 | 242.558 | 76.037 | 37.031 |
| Initial first5min | 778 | 2.593 | 3.167 | 1467→1639 | 265.915 | 76.691 | 37.453 |
| Initial second5min | 885 | 2.950 | 3.163 | 1639→1703 | 222.026 | 75.463 | 36.660 |
| 00:50:45–01:00:45 | 2085 | 3.475 | 3.133 | 1651→1446 | 171.497 | 75.746 | 37.807 |
| Corrected first5min | 1040 | 3.467 | 3.153 | 1651→1557 | 171.589 | 77.173 | 38.061 |
| Corrected second5min | 1045 | 3.483 | 3.113 | 1557→1446 | 171.405 | 74.326 | 37.554 |

Initial feed partition: candidate283.648ms, root76.037ms, maintenance0.911ms,
votes0.194ms, remaining~0.042ms. Candidate selection12.764ms and parent269.043ms
are nested. Slot sanitize6.978, admission2.192, prepare1.306, verify-join0.970,
freeze11.391ms. Root rebase9.588, retire11.353, write submit7.016/adopt5.868ms.
PoH60.582/signatures16.179ms overlap execution. Aggregate SVM call497→438ms,
account load140.518→118.848ms, inner VM245.874→219.445ms, program cache29.035→
23.797ms, JIT12.687→10.649ms between initial halves. Workload differs.

**Cadence deviation:** original121 rows were not uniformly5s. Full smaps at
rows0/60/120 walked~430,000 mappings and produced~1GiB uncompressed; backpressure
caused38.486s/77.194s gaps and catch-up intervals as short as1.521s. Source reads
1.494–6.623s exclude serialization. Non-atomic map walks may perturb BM; no
observer-free control or causal correction exists.

Corrected capture00:50:44.756–01:00:44.757:121 phase9 rows, intervals
4.999392–5.000858s, reads1.563–2.667s, no full smaps/perf, source errors and
observed decreases0, one start identity. This later window does not replace
the missed transition cadence. Metrics precede other sources and are non-atomic.
Corrected feed candidate211.225/root75.746/maintenance0.934/votes0.096ms,
idle0. SVM account load133.772, VM190.280, program cache24.043/JIT10.285ms;
transaction DAG141.622ms is an SVM-work floor, not exact worker-readiness evidence.

## What preceded the slowdown?

Independent15s collector bridge retained00:25–00:37:

| UTC minute | Processed/s | Gap | Execute ms/slot | Flush ms/slot | Cgroup file refaults/s |
|---|---:|---|---:|---:|---:|
| 00:29:08–00:30:08 | 3.779 | 1425→1389 | 164.20 | 23.24 | 7680 |
| 00:30:08–00:31:08 | 3.129 | 1389→1394 | 212.78 | 25.49 | 4862 |
| 00:31:08–00:32:08 | 2.930 | 1394→1404 | 234.61 | 23.99 | 4712 |
| 00:32:08–00:33:08 | 2.797 | 1404→1425 | 247.68 | 27.35 | 4690 |
| 00:33:08–00:34:08 | 3.063 | 1425→1433 | 219.50 | 26.45 | 5309 |
| 00:34:08–00:35:08 | 3.184 | 1433→1433 | 211.53 | 23.05 | 5379 |
| 00:35:08–00:36:08 | 2.680 | 1433→1463 | 267.23 | 25.12 | 5102 |

Gossip0.080→0.188GiB and commitment0.305→0.638GiB rose00:25–00:29 while gap
shrank. Gossip plateaued~0.19GiB before headroom vanished; execution increased
164→213→235→248ms while refault rate fell, direct reclaim stayed flat and
memory PSI avg10 was0 at relevant minute endpoints. Flush rose~23–27→34–41ms
after00:36, following the initial execution slowdown. Later lag-related retention
is observed, but the reverse causal link to slower execution is missing.

## Physical memory, ownership and buffering

| GiB unless stated | Initial start→end | Corrected start→end |
|---|---|---|
| RSS | 47.328→47.616 | 48.439→46.231 |
| Anonymous RSS | 9.564→10.265 | 10.338→10.441 |
| File RSS | 37.764→37.351 | 38.101→35.789 |
| MemAvailable | 48.400→47.667 | 47.619→47.350 |
| Retained reservations | 4.448→4.599 | 4.557→3.883 |
| Commitment | 0.646→0.716 | 0.687→0.225 |
| Gossip | 0.191→0.188 | 0.189→0.059 |
| Status | 0.789→0.795 | 0.791→0.705 |
| Read-cache occupancy | 1.575→1.723 | 1.781→1.962 |
| Delta live / occupied end | 0.468 /0.552 | 0.594 /0.706 |
| Delta mapped capacity | 3.450→3.459 | 3.460→3.726 |
| Complete slots | 1498→1734 | 1686→1472 |
| Process CPU, logical CPUs | 2.907 | 3.277 |
| Process major faults/s | 367 | 529 |
| Cgroup file refaults/s | 5664 | 8098 |
| Memory PSI some/full % | 0.107/0.080 | 0.191/0.142 |

Initial retained peak4.667GiB below8GiB ceiling,6GiB optional admission and7.5GiB
deferral. Selection1.684GiB fixed; banks32/views65/depth31 fixed throughout.
Initial scratch-write reservations+0.090GiB; status fluctuates and is executed
transaction ownership, not a future-gossip buffer. No live-view pin-age census.
Initial mapping walks: base-index residency28.156→25.543→27.196GiB, account
appendvecs9.184→9.570→9.638GiB, delta0.448→0.485→0.507GiB. Anonymous mapping
classes do not identify allocator objects. Native program bytes are outside the
retained budget and lack a live census; charges/capacity/RSS cannot be summed.

Initial minor faults11,061,826, major220,461; cgroup scans5,975,337,
reclaimed4,285,876. Corrected major317,327, file refaults4,858,747,
scans8,020,740/reclaimed6,644,988. Direct reclaim and OOM/kill0 in both;
initial swap/anon-refault0. More file churn coexists with faster replay later.
Cgroup `/user.slice/user-1000.slice/session-233.scope` includes other activity;
process fault counters isolate BM more closely. These do not measure execution
stall time attributable to faults.

Read-cache initial39.4→43.1%, later44.5→49.1% of4GiB, eviction0 in both;
lookup hit fractions~90.1%/88.97%. Native misses/reloads initial4012/3707,
later4773/4343; initial per-slot misses/reloads fall between halves. Native
extraction events are not transaction hit ratios. Parent-stall0, incomplete0–1,
frontier-stall maxima0.230s/0.212s; gauges do not prove exact-parent readiness.
Initial repair requests88164/expired52989/responses30168, inserted/completed3;
targets near ingress, with no per-target age distribution or repair-to-unblock join.

## Admission-boundary confounder, source-backed

At7e0679d `CommitmentTracker` initializes committed frontier to446562972 and
rejects unfrozen slots above frontier+8192. Only `note_committed` advances it;
live root/freeze calls use `note_applied_root`/`note_frozen`, neither updating it.
The only non-test `note_committed` caller is `ReplayHarness::replay`, not live
feed. The run's fixed horizon is **446571164**. The old listener comment claiming
no distance gate disagrees with executable tracker behavior.

| UTC | Tip proxy | Processed | Parked gossip | Cumulative feed vote ns |
|---|---:|---:|---:|---:|
| 00:56:09.757 | 446571162 | 446569629 | 398702 | 1235062574 |
| 00:56:14.757 | 446571180 | 446569641 | 399329 | 1238361139 |
| 00:56:19.757 | 446571195 | 446569655 | 396701 | 1238585758 |
| 01:00:44.757 | 446572018 | 446570572 | 123126 | 1239139830 |

Listener intake58513–60629 votes/minute and heartbeat continue, without new
unsupported-epoch/future50k rejection or shadow-channel drops. Feed vote work
becomes negligible and retained evidence retires, consistent with upper-bound
rejection rather than lost gossip. Exact rejected count was not exposed.
Optional commitment headroom rejects+74071 (306269→380340), peaking+48819
00:53:45–00:54:45 and stopping after the horizon. Entry-cap pressure is measured,
not a proof of physical-memory pressure or causal slowdown.
Recovery exists in the first corrected5min before large parking contraction;
retire11.387→8.216ms between halves, execution~171ms overall. No controlled
memory-feedback-loop demonstration follows. The separate frontier correction
records its deterministic proof in `../2026-09-13-replay-frontier-fix.md`.

## CPU profile, fidelity and handoff

One20s49Hz cpu-clock DWARF8192 capture, setup envelope00:47:23–00:47:46,
PID2689309, remote `/home/bm/.blockmachine/logs/a1-transition-20260913.perf.data`.
2654 samples,41.503MB uncompressed, reported lost0; map scan timed out and two
exiting task opens were ignored. Largest resolved leaf SHA-25614.17%; verification
BM-binary25.55%, feed-binary6.56%, `FrozenBanks::retire`1.17%. Generated `[JIT]`
execution is not automatically JIT compilation; no off-CPU or heap-owner proof.

At01:00:44: **7554 computed=7544 matched+10 pending**, mismatch/unreconciled
age-out/prefetch/flush0. Oldest pending446564026 persists from initial window;
zero age-out does not establish coverage or negate admission loss. Final handoff
rechecked clean7e0679d, executable hash, BM/independent-collector sessions, no
perf, wait flag unset. Bounded1MiB log tail had no ERROR/panicked/fatal. Both
owned collectors ended naturally; BM remained in the original session.

## Evidence and raw location

Full original report, numerical summaries, scripts, raw archives/perf/maps remain
unchanged at
`/Users/aniket/Projects/BlockMachine/prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/`.
The following local-layout links intentionally point outside this Git repository;
they are not GitHub-hosted attachments:

- [Complete report](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/README.md).
- [Artifact sizes and hashes](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/manifest.json).
- [Pinned excerpts/callers](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/source-pinned.txt) and [intake deltas](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/intake.json).
- [Initial summary](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/summary.json) and [corrected summary](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/summary-cadence.json).
- [Initial quality](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/quality.json) and [corrected quality](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/quality-cadence.json).
- [Bridge summary](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/bridge-summary.json), [CPU identity/report](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/identity-perf.txt), [final handoff](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/handoff.txt).

Original `collect.py` captures; `analyze.py`/`details.py`/`bridge.py` reproduce
calculations; `export.py`/`archive.py` export/compress. `raw.jsonl` includes full
mapping dumps, losslessly compressed in `raw.jsonl.gz`; corrected raw omits full
maps. Parsed series are several MB each and remain at source. None of these raw
archives, perf files or full mapping dumps are copied or staged by integration.

Selected SHA-256 provenance from the original manifest (not rehashed here):

| Original artifact | Bytes | SHA-256 |
|---|---:|---|
| raw.jsonl.gz | 44114154 | d99060a4f41518783ae84bfb863eea8dda8e0fa038c06d0dd60accbebd0115c2 |
| raw-cadence.jsonl | 8803749 | d3995e84b69dfe0eb73b79bda58653c78b7a8d4775867273aaa26f7128d39d09 |
| perf.data.gz | 7944211 | 7d63c7ec98d24b58f8bd9c6f211dc4f234f1bf27b71cd5dfa1f4dda5498e48b9 |
| source-pinned.txt | 16977 | 1cdc26387c062b36e39bc513a6bbe915a66c9181d19f5946a50591dd6d1ff9f4 |
| summary.json | 592712 | 2b8ce3bff16c428c42826de2d1fae5f01f24998d66cf35e7d1147f816500e758 |
| summary-cadence.json | 588136 | 9c293f7e03a90f35637b24fccf1c88d293979259d27fcd154501caab52a906b3 |

Uncompressed original raw SHA-256:
`52feed98c22c1bac8fd24f06b94bdc9b51f60ce2a067baa75ebe7f6298be7d1e`.
No tests/gate were run by the evidence agent; integration validation is recorded
separately. Short windows, observer effects, non-atomic exposition and missing
ownership/readiness/repair-age joins leave sustained acceptance open.
