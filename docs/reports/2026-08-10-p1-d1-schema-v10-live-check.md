# P1 and D1 schema-v10 live checkpoint

**Date:** 2026-08-10 UTC  
**Capture:** 2026-08-10 11:36:51 UTC  
**Datasource:** Grafana Cloud `grafanacloud-prom`  
**Window:** instant values at capture plus rolling six-hour changes  
**Code:** `54aea8b`, schema v10, Agave 4.1.2  
**Ingress:** P1 Jito proxy forwarding to P1 loopback and D1 public UDP 8001  
**Policy:** both runs remain unguarded, without swap or automatic restart

## Result

Both exact schema-v10 runs completed cold bootstrap, reached replay phase 9, and
were holding the gossip-vote tip. The dashboard's complete replay-pipeline check
was 1 for both hosts: bm scrape health plus prefilter, sigverify, decode, repair,
verified-vote-listener, and replay heartbeats all advanced. Both bm and Unix-node
Grafana targets returned `up=1` with their intended production/development labels.

The coordinated replay and fidelity query sample was:

| Metric | `bm-eu-d1` | `bm-eu-p1` |
|---|---:|---:|
| Snapshot bank slot | 438,308,557 | 438,276,451 |
| Executed frontier | 438,394,252 | 438,394,254 |
| Oracle-reconciled frontier | 438,394,251 | 438,394,253 |
| Gossip-vote tip | 438,394,255 | 438,394,266 |
| Replay lag | 1 slot | 0 slots |
| Smoothed replay throughput | 2.375 slots/s | 2.386 slots/s |
| Six-hour maximum lag | 6 slots | 8 slots |
| Six-hour maximum frontier stall | 2.028 s | 1.302 s |
| Computed bank hashes | 85,656 | 117,758 |
| Matched / reconciled | 85,651 | 117,753 |
| Explicitly unreconciled | 4 | 4 |
| Pending | 1 | 1 |
| Reconciled mismatches | 0 | 0 |
| Cluster-only / disagreements | 0 / 0 | 0 / 0 |
| Fatal state | 0 | 0 |

Accounting is exact at the sample:

```text
D1: 85,656 computed = 85,651 matched + 4 explicitly unreconciled + 1 pending
P1: 117,758 computed = 117,753 matched + 4 explicitly unreconciled + 1 pending
```

As always, `mismatched=0` means among oracle-reconciled slots on these builds;
the highest exact-match gauge is not a contiguous verification frontier. Slot
gauges have different producers and flush cadences, so the table is a compact
checkpoint rather than one transactionally aligned observation.

## Ingest and repair

P1's observed channel-drop counters and shred prefetch faults remained zero. D1
carried 1,953 sigverify-forward drops and two prefetch faults from its earlier
bootstrap. The operator attributed that bounded event to D1's slow snapshot peer:
the selected source had probed at 12,474 KB/s, versus P1's 147,511 KB/s source,
so D1's live spool lead grew while snapshot bootstrap took longer. Neither D1
counter increased during the rolling six-hour window. Every other exposed D1
channel-drop counter was zero.

At capture, D1 retained 12,663,600 bytes of disk overflow and 1,109,166 resident
shred bytes across a two-slot window; P1 retained no disk overflow and 1,116,384
resident bytes. Pending promotions were zero on both. The current overflow and
historical faults prevent a full-run loss-free D1 claim, but the flat six-hour
counters, tip hold, and short frontier stalls show no current starvation.

Repair had 3,147 verified peers on D1 and 3,146 on P1. The latest target named
five missing shreds on D1 and zero on P1; request, no-peer, signature-verification,
nonce-mismatch, and window-error counters were zero on both. Repair remained live
and neither repair hand-off drop counter increased.

## Store and memory

| Metric | `bm-eu-d1` | `bm-eu-p1` |
|---|---:|---:|
| Delta alive bytes | 1,495,137,726 | 1,794,736,883 |
| Delta occupied slot bytes | 1,876,478,094 | 2,250,099,576 |
| Delta capacity bytes | 4,632,023,630 | 4,914,305,080 |
| Delta segments | 222 | 232 |
| Flush backlog / error | 0 / 0 | 0 / 0 |
| Host available memory | 20,116,381,696 bytes | 19,367,313,408 bytes |
| Anonymous pages | 11,845,320,704 bytes | 12,310,228,992 bytes |
| Page tables | 682,188,800 bytes | 761,065,472 bytes |
| Six-hour anonymous-page change | +1,886,145,530 bytes | +1,628,106,886 bytes |
| Six-hour page-table change | +181,576,752 bytes | +127,793,834 bytes |
| Filesystem available | 463,876,968,448 bytes | 503,071,731,712 bytes |

Both hosts had zero swap and no 24-hour kernel OOM increment. The available
memory and disk runway are substantial, but anonymous pages and page tables were
still rising over the rolling six-hour window. This checkpoint therefore does
not satisfy the stable final-12-hour slope, 48-hour duration, controlled-shutdown,
clean-resume, lag-recovery, or epoch-boundary requirements of Backlog #36.

## Classification

This advances both cold runs from launch-only evidence to live cold-bootstrap,
catch-up, tip-hold, and reconciled-fidelity evidence. It also completes the
viewer-side D1 Alloy acceptance that was the sole remaining part of Backlog #37.
It does not close a replay promotion gate or the 32-GiB memory envelope. D1's
slow-peer bootstrap drops and prefetch faults remain part of the full-run record
even though subsequent steady state is clean.

Dashboards at publication:

- [D1 bm, rolling six hours](https://keenrocket2582.grafana.net/d/bm-substrate?from=now-6h&to=now&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [P1 bm, rolling six hours](https://keenrocket2582.grafana.net/d/bm-substrate?from=now-6h&to=now&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-p1)
- [D1 host, rolling six hours](https://keenrocket2582.grafana.net/d/co4jghl?from=now-6h&to=now&var-instance=bm-eu-d1)
- [P1 host, rolling six hours](https://keenrocket2582.grafana.net/d/co4jghl?from=now-6h&to=now&var-instance=bm-eu-p1)
