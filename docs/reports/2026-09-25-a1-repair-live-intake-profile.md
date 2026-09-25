# A1 repair/live-intake profile — September 25, 2026

## Runtime and capture identity

Operator reported lower lag and requested profiling the existing A1 run.
Read-only inspection verified clean checkout/branch `experiment/repair-live-intake`
at BM `3abef09b2ccf7f5458fc6b70889456cdf33ff28d`, PID **1051095**, run pane
`0:1.1`. Running and checkout executable SHA-256 both:
`20955255825f8011b879c7b14b59f3f21b033d3c6243d959c4b306ab1cd986c8`.
Agave pin is unchanged at `81df517003e157faf79b712424ba2c58550f4fd6`.

The operator had deployed the experiment before this inspection; this session did
not reconstruct its Linux gate or checkpoint/reopen procedure. Runtime flags:
Jito ingress, gossip `0.0.0.0:8002`, Jito bind `0.0.0.0:8001`, repair 9001,
metrics 9100, RPC 8100, stream 8101, 2,048 shred RAM slots, 2-GiB shred RAM and
4-GiB read cache. Normal ledger/snapshot paths under `/home/bm/.blockmachine`.
Run log: `/home/bm/.blockmachine/logs/bm-20260925T014000Z.log`.

In a separate tmux window, ran from the unchanged checkout:

```text
make profile-report PROFILE_SECONDS=5
make profile PROFILE_MODE=baseline PROFILE_SECONDS=30 PROFILE_DIR=<session>
make profile-export profile-render PROFILE_DIR=<session>
```

Session: `/home/bm/.blockmachine/logs/profile-20260925T023445Z-bm-eu-a1`.
The second bracket ran after the initial export/render finished. Five seconds
was selected because the historical longer switch-stack capture hit its output
bound. All three current perf captures returned zero with no bound-stop and no
loss warning in their perf logs. Export/render succeeded. A tmux request for an
occupied window index failed before starting the second bracket; selecting the
session's next free window succeeded. No bm stop/rebuild/pull occurred.

## Artifacts

Local, checksum-verified copies:

- `../profiles/a1-repair-live-intake-20260925T023445Z.html` (relative to worktree).
- `../profiles/a1-repair-live-intake-20260925T023445Z-summary.json`.

HTML SHA-256: `fcd5c369fae47b572f896cc02f014ad35cdaf54dd8c86eca15ca598f05cd0f32`.
Summary SHA-256: `795df47b79cb24d604679f89bfa6eaa3cc29050a1e081b9a679bef8abb48a1c7`.
Raw evidence, validated export, auxiliary flamegraphs and Perfetto files remain
on A1 in the session directory; rendered report is `report/index.html`.

## Unprofiled bracket: 02:37:18.159–02:37:48.201 UTC

Duration **30.041 s**. Processed-slot gauge advanced **111**, and successful slot
attempts also increased **111**: **3.695 processed slot numbers/s**. Process CPU
averaged **3.154 cores**; **5,814 major faults** occurred.

| Measurement | Result |
|---|---:|
| Repair requests | 16,443; **547.35/s** |
| Verified repair responses | 10,868; 361.77/s |
| Repair inserted shreds | 4,462; 148.53/s |
| Live inserted shreds | 91,966; 3,061.33/s |
| Repair request expirations | 4,064; 135.28/s |
| Completion events, repair / live | **50 / 61** |
| Live share of completion events | **54.95%** |
| Slot execute wall / successful attempt | **116.14 ms** |
| Slot lifecycle stage sum / successful attempt | **138.84 ms** |
| Freeze / sanitation / exposed verify join | 9.10 / 5.48 / 5.04 ms per attempt |
| Feed root / processed advance | **26.67 ms** |
| Feed idle / processed advance | **84.69 ms** |
| Verification PoH / signatures | 50.86 / 14.81 ms per attempt, overlapping execution |

Completion source identifies the completing insertion, not the source of every
shred in a slot. Request, response and expiry populations cross bracket boundaries.
Timer scopes nest or overlap and must not all be added together.

**Lag definitions differ.** The report uses
`max(bm_tip_slot, bm_ingest_live_tip_slot) - bm_replay_shadow_processed_slot`:
**20 → 19** here. Separately published `bm_replay_lag_slots` was **43 → 35**.
The short scheduler envelope sampled processed gap **24 → 4**; four is not the
value of the lag gauge. Do not compare those two series as though interchangeable.

Publication skew is visible: periodically published replay/compute/match counters
increased **128**, versus **111** immediate successful attempts. Use the latter
for slot-lifecycle timing. No mismatch, flush-error or unreconciled-count increase
occurred across this bracket. The initial 5.206-s baseline contained only two
attempts and 4.55 seconds of reported feed idle; it is not a capacity estimate.

## CPU/scheduler profile

Actual CPU sampling span **5.007 s**, **869 samples**, **17.735 sampled CPU-s**.
Scheduler span **5.011 s**, 149 observed thread lifetimes. Collector envelopes
are longer (CPU 16.245 s, scheduler 8.024 s), so their metric deltas are not
identical to the five-second sampled CPU interval.

- Verification: **40.05%** of sampled CPU.
- Transaction handlers: **36.13%**.
- Feed/coordinator shared thread name: **9.44%**.
- `bmRepair`: **0.58%**, excluding separately named helper work.
- Account resolution/loading classification: **8.75%**, overlapping role buckets.
- Handler lifetime: **81.72% sleeping**, **12.37% running**, **3.96% runnable**.
  Unresolved futex waits do not identify removable lock delay or assigned work.

Unresolved CPU leaf weight is **14.04%**; sample/process CPU census ratio is
**0.757**. These limit fine-grained attribution. The capture does not quantify
repair-owned window-lock wait. Memory at the CPU endpoint: **47.31 GiB RSS**,
including **10.47 GiB anonymous** and **36.84 GiB file-backed**; host available
memory **47.74 GiB**. RSS/file cache are not additive pressure measures.

## Earlier same-day observation, not a matched benchmark

Before this deployment, the session sampled A1 `4cd9285` over about 60 seconds at
00:55:49–00:56:50 UTC: **1,581.59 repair requests/s**, completion events
**199 repair / 29 live**, approximately **165.0 ms execute** and **183.7 ms slot
lifecycle per successful attempt**. The current bracket has roughly **65.4% fewer
requests/s**, and live input triggers a greater fraction of completions. This is
consistent with giving live delivery a head start, but workloads, process/cache
state, timings and sample durations differ. It does not isolate causality or prove
sustained throughput/lag improvement. Earlier reported lag gauge range was 35–60;
that must not be compared directly to the current report's processed-gap metric.

## Handoff

At 02:41:22Z reinspection, checkout remained clean, executable digests matched,
same PID was running and no perf process remained. A following metrics scrape:
phase 9, **491,175 computed = 490,570 matched + 595 unreconciled + 10 pending**,
zero mismatch and flush error. Reported lag gauge 45; processed-to-observed-tip
gap 11. Left running. No clean-store reuse or restart was performed or inferred.
