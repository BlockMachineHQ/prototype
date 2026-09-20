# A1/P1 direct-ingress baseline and bounded live validation — 2026-09-20

## Scope and identity

The operator reported fresh `make profile`, `make profile-export` and
`make profile-render` results on both hosts, with the shred stream enabled for
today, then selected bounded live validation. This session inspected existing
artifacts, process identity, localhost metrics, process/cgroup counters and current
run logs read-only. No new perf capture, host mutation, stop, restart, build,
publication or runtime-store operation occurred.

Local BM is clean at `add493d608f695663f11e23068593accc11df8c6` before this
documentation change. Both hosts select Agave
`de2305da6e56195a65a9c2491d07552c413088a2`. Host identities were rechecked at
07:38:51 UTC after the initial 07:30 inspection:

| Field | A1 | P1 |
|---|---|---|
| BM revision | `685e8cc66f60fbaafa0e315c5dc4df42877ce054` | `add493d608f695663f11e23068593accc11df8c6` |
| Worktree | Clean | Clean |
| PID | 2624482 | 180232 |
| tmux run pane | `0:1.1` (`make`, pane PID 2624414) | `0:1.1` (`make`, pane PID 171280) |
| Executable SHA-256 | `7e31f57094047173d94d600d48205f883429cfe70f7532ffe58747fcc19f669c` | `b8e9123ec984e4d6984400802ec9e8138de7ffabf7019c417cdb09d4156f6d2b` |
| Current run log, under `/home/bm/.blockmachine/logs/` | `bm-20260920T055146Z.log` | `bm-20260920T064851Z.log` |
| Existing profile, under the same directory | `profile-20260920T071554Z-bm-eu-a1` | `profile-20260920T071517Z-bm-eu-p1` |

On each host `/proc/<pid>/exe` resolves to
`/home/bm/prototype/target/release/bm`; its digest matches the checkout binary.
Profile manifests name these same PIDs and revisions. A1 includes RA-4A; P1 also
includes owned batch preparation. This observation does not reconstruct their
deployment or Linux gate history.

Both commands use `--ingress jito`, ledger
`/home/bm/.blockmachine/ledger`, snapshot archives
`/home/bm/.blockmachine/snapshots`, and binds `0.0.0.0:8002` (gossip),
`0.0.0.0:8001` (Jito), repair port 9001, `0.0.0.0:9100` (metrics),
`0.0.0.0:8100` (RPC), and `0.0.0.0:8101` (stream).
Shred RAM settings are 2,048 slots / 2,147,483,648 bytes; read cache is
4,294,967,296 bytes. Profile manifests show 14 execution workers on A1,
10 on P1, and four verification workers on each; profiler allowlisted
environment is empty.

A1 logs snapshot-store readiness at slot 448657077 and replay-driver readiness
at 07:06:41. P1 logs checkpoint resume at 448651821 and replay-driver readiness
at 06:50:03. P1's oracle counters therefore include restored history, not just
this PID's work. Running stores remain active; no clean-reuse classification
or checkpoint acceptance is inferred.

## Existing profile baseline

Read `manifest.json` and `report/summary.json` in the directories above.
`export.json`, `report/index.html`, and `report/profile.json` also exist.
Raw captures and derived artifacts remain on their hosts.

These figures use the unprofiled baseline brackets, not CPU-capture envelopes:

| Measurement | A1, 07:15:54.898–07:16:24.948 | P1, 07:15:18.036–07:15:48.102 |
|---|---:|---:|
| Duration, seconds | 30.050 | 30.067 |
| Advanced slots | 189 | 135 |
| Advancement, slots/s | 6.290 | 4.490 |
| Reported lag | 1,071 → 992 | 3,031 → 3,010 |
| Average process CPU cores | 4.586 | 4.409 |
| Execution wall, ms/advanced slot | 79.03 | 128.25 |
| Feed root wall, ms/advanced slot | 36.83 | 45.91 |
| Sanitation wall, ms/advanced slot | 5.09 | 6.30 |
| Verification join tail, ms/advanced slot | 4.72 | 1.13 |
| PoH duration, ms/advanced slot | 51.19 | 56.00 |
| Signature duration, ms/advanced slot | 13.86 | 15.22 |
| Major faults | 13,495 | 17,808 |
| Mismatch / unreconciled increments | 0 / 0 | 0 / 2 |

Scopes overlap/nest and must not be added. Verification work is substantial but
mostly overlaps execution in these brackets. CPU sampling assigns about 35.1%
of A1 and 25.4% of P1 samples to the verification role. Unresolved CPU leaf weight
is about 15.7% / 15.0%; sample-to-process CPU census ratios are 0.914 / 0.925.
P1's later CPU-capture envelope records one additional unreconciled computation.

Different revisions, replay positions, workload, worker counts, memory capacity,
cache residency and faults prevent a controlled A1-versus-P1 speedup claim.
This is a pre-orchestration live baseline, not RA-G or matched-input preparation
performance acceptance.

## Bounded live samples

Seven localhost `/metrics` scrapes per host, approximately 30 seconds apart,
07:39:36–07:42:36 UTC. Each scrape also read `/proc/<pid>/status`.
Both hosts remained phase 9 with zero bank-hash mismatch, flush error and sampled
flush backlog. Direct-ingress tip advanced on both hosts; repair also remained
active. Enabled direct ingress does not imply every replayed slot came from it.

| UTC (approximately) | A1 reported lag | A1 matched / unreconciled / pending | P1 reported lag | P1 matched / unreconciled / pending |
|---|---:|---|---:|---|
| 07:39:36 | 56 | 9,348 / 7 / 29 | 1,419 | 15,747 / 30 / 29 |
| 07:40:06 | 38 | 9,481 / 7 / 30 | 1,367 | 15,914 / 30 / 30 |
| 07:40:36 | 33 | 9,602 / 8 / 29 | 1,347 | 16,053 / 31 / 30 |
| 07:41:06 | 30 | 9,722 / 8 / 29 | 1,323 | 16,196 / 32 / 30 |
| 07:41:36 | 48 | 9,814 / 9 / 28 | 1,303 | 16,328 / 32 / 30 |
| 07:42:06 | 53 | 9,924 / 9 / 29 | 1,303 | 16,447 / 33 / 30 |
| 07:42:36 | 54 | 10,040 / 11 / 27 | 1,284 | 16,587 / 33 / 30 |

Endpoint accounting:

- A1: computed 9,384 → 10,078; matched +692, unreconciled +4, pending −2.
  Executed frontier 448666460 → 448667154, about 3.86 slots/s.
  Direct-ingress tip 448666531 → 448667211; repair requests +44,553.
- P1: computed 15,806 → 16,650; matched +840, unreconciled +3, pending +1.
  Executed frontier 448665082 → 448665926, about 4.69 slots/s.
  Direct-ingress tip 448666536 → 448667197; repair requests +32,161.

Every table row satisfies
`computed = matched + mismatched + computed-unreconciled + computed-pending`.
Scrapes are not atomic snapshots of all emitters: the live tip
gauge updates independently from the periodic feed's lag/frontier gauges. Use the
logged feed window's own tip/frontier pair when calculating synchronized lag.

Sampled retained bytes were 3.70–3.81 GB on A1 and 3.74–3.84 GB on P1 (decimal).
A1 anonymous RSS was 8,489,088–8,622,076 KiB; P1 was
9,766,672–9,931,720 KiB. Total RSS includes large file-backed mappings and is not
the retained-byte budget. The inspected process cgroups showed zero OOM events
and zero CPU throttling. This short window does not prove sustained memory bounds.

## Tip hold and coverage findings from current run logs

Bounded reads of the named current logs (each under 40 MiB) found no `ERROR`
level lines or `panicked at` text at inspection. This is a bounded log check,
not complete mandatory-worker or incident acceptance.

**A1:** the production caught-up message occurred at
07:22:31.309231 UTC, current slot 448662635, proxy tip 448662674, lag 39,
catch-up elapsed 949.607 seconds. `feed.rs` defines the caught-up band as
50 slots. Between that message and 07:43:26.609952, 124 periodic feed samples
had lag 30–57, median 43; 102 were within the band. This establishes about
21 minutes of sampled near-tip tracking with brief excursions beyond the band,
not uninterrupted in-band hold or 48-hour acceptance.

**P1:** no caught-up message in this run at inspection. Synchronized feed windows
07:30:09.273001–07:43:28.106256 show frontier
448662046 → 448666154 and proxy tip 448664402 → 448667411, reducing lag
2,356 → 1,257. Replay advanced 4,108 slots against 3,009 tip slots over
798.833 seconds: approximately 5.14 versus 3.77 slots/s, net gain 1.38 slots/s.
Shorter windows slowed; do not extrapolate a fixed arrival time.

**Coverage:** `Oracle::advance_retention` counts computed slots below the new
floor without a reconciled counterpart, then removes them. Feed logs show the
oldest pending slot crossing that floor at these shared witnesses:

| Oldest pending slot before expiry | A1 increment observed (UTC) | P1 increment observed (UTC) |
|---|---|---|
| 448657162 | 07:34:44.861176 | 07:40:29.879796 |
| 448657274 | 07:35:04.940505 | 07:40:50.876348 |
| 448657570 | 07:36:27.799336 | 07:42:03.897097 |
| 448657738 | 07:37:08.598145 | 07:42:46.246507 |
| 448657894 | 07:37:59.565491 | 07:43:17.153835 |

Each listed transition increments unreconciled by one and advances the floor
past the prior oldest pending slot. This localizes common coverage holes across
the two runs; it does not prove whether missing vote execution, intake, stake
weight, branch identity, or an external input condition caused them. Aggregate
oracle-intake counters continue advancing and cannot resolve those alternatives.

Last synchronized log accounting in this report:

- A1 at 07:43:26: **10,291 = 10,251 matched + 0 mismatched + 12 unreconciled
  + 28 computed pending**; frontier 448667367, lag 39.
- P1 at 07:43:28: **16,878 = 16,815 matched + 0 mismatched + 35 unreconciled
  + 28 computed pending**; frontier 448666154, lag 1,257.

## Planning implications and handoff

Preserve both running legs and today's direct-ingress observation window.
The RA-2/RA-3 admission → priority/completion → reusable-session → RA-4 async
verification → partial-arrival dependency order remains supported. RA-1 root
authority is independently actionable; root maintenance remains material.
Measure ready-work availability and dependency stalls before treating sleeping
workers as removable scheduler overhead. Measure exposed verification join tail
separately from overlapping verification duration.

The shared oracle witnesses support a narrow incident investigation: compare
available per-slot vote execution/intake/threshold evidence for the same exact
slots on both revisions, and explicitly record missing evidence. Age-out
mechanism attribution is complete here; the cause of the missing counterpart
remains open. Do not close oracle coverage from zero mismatches or near-tip speed.

Both processes remain running at the identities above. Sustained tip hold,
independent replay parity, matched-input performance, pressure acceptance,
Linux gate provenance and stop/reopen acceptance are not established by this
inspection. Active state and next actions belong in [STATUS](../../STATUS.md).
