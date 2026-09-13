# P1/A1 frontier monitoring — 2026-09-13 02:06:57–02:16:57 UTC

**A1 is near the observed tip, but does not pass at-tip acceptance. P1 is live
and advancing, with improved second-half pace, but is still losing ground.**
Both original processes remained live through the final paired sample; no fatal
was observed. This was read-only host monitoring. All local evidence is in this
directory; no STATUS/CHANGELOG, application, checkout, runtime, or host changes.
Storage/pagefault work and attribution are excluded from this investigation.

## Identity and method

| | P1 | A1 |
|---|---|---|
| Revision | `a5769c786ac289a782082e81ac42f92b3ebc80c8` | `7e0679de99391b611533f61cf8c24039ea894aaf` |
| PID | 1767955 | 2689309 |
| tmux run | `bm-p1-reuse-a5769c` | `bm-a1-7e0679d-fresh` |
| Log under `/home/bm/.blockmachine/logs/` | `bm-20260913T014632Z.log` | `bm-20260913T000159Z.log` |
| Start bank/checkpoint | 446574967, reuse | 446562972, fresh snapshot |
| `BM_REPLAY_WAIT_ATTRIBUTION` | `1` | unset |

Both `/home/bm/prototype` worktrees were clean at every identity sample. Running
`/proc/PID/exe` and `target/release/bm` device/inode identities matched and stayed
unchanged, as did process start ticks. Full flags are in the identity JSON:
Jito ingress, default ledger/snapshot paths, metrics `:9100`, RPC `:8100`, stream
`:8101`, shred RAM 2048 slots/2 GiB, read cache 4 GiB. Execution width 10/14.

Concurrent SSH GETs to `http://127.0.0.1:9100/metrics` at t0/t5/t10; paired host
start skew <=62 ms. Actual 5-minute durations P1 299.744 s / A1 299.686 s;
10-minute durations 599.848 / 599.840 s. Rates use endpoint counter/frontier
deltas and actual host UTC intervals, not smoothed rate gauges. Selected raw
Prometheus series retain exact labels/values; HELP/TYPE and unrelated series are
omitted. `t*-analysis.json` contains deltas and exclusive partitions for all
seven wall scopes. The endpoint is not an atomic bank-state snapshot; periodically
refreshed execution/lag/oracle gauges can trail event-updated processed metrics.

Supplemental bounded health reads used process identity, tmux, final 64 KiB of
the active run log (retaining small tails), and later scalar memory/OOM checks.
No perf attachment, full maps, signals, builds, pulls, store access/reopen, or
remote file creation. Initial probe used wrong port 9090 and failed; corrected
to CLI-declared 9100 before t0. P1's initial tmux target lookup failed and was
corrected for subsequent reads. A1's run pane is blank, so its active log supplied
progress evidence. Fatal-series preservation began at health6; earlier samples
have liveness/correctness and, after t0, bounded log checks rather than a saved
fatal series. Health checks are discrete, not continuous supervision.

## Matched pace

| Window | Host | Processed slots/s | Observed gossip tip/s | Processed gap |
|---|---|---:|---:|---:|
| First 5 min | P1 | 2.432 | 3.166 | 6510 → 6730 |
| First 5 min | A1 | 3.300 | 3.170 | 52 → 13 |
| Second 5 min | P1 | 2.769 | 3.179 | 6730 → 6853 |
| Second 5 min | A1 | 3.028 | 3.172 | 13 → 56 |
| Full 10 min | P1 | **2.601** | **3.172** | **6510 → 6853 (+343)** |
| Full 10 min | A1 | **3.164** | **3.171** | **52 → 56 (+4)** |

A1's final shred-tip-to-processed gap is 50 slots (gossip gap 56, ~18 s at
observed pace), supporting **near-tip distance**, not an at-tip correctness or
unbiased throughput pass. P1's second-half improvement does not establish
catch-up recovery: it still loses 123 slots in that half and 343 overall.

## Frozen, selected, root, and oracle frontiers

| Gauge | P1 t0 → t10 | A1 t0 → t10 |
|---|---:|---:|
| Processed | 446578106 → 446579666 | 446584563 → 446586461 |
| Retained execution (periodic) | 446578055 → 446579603 | 446584519 → 446586421 |
| Cluster confirmed | 446578105 → 446579665 | 446584562 → 446586460 |
| Cluster finalized | 446578074 → 446579634 | 446584531 → 446586429 |
| Applied root lead over finalized | 1 → 1 | 1 → 1 |
| Oracle reconciled frontier | 446578055 → 446579603 | 446584519 → 446586421 |
| Retained frozen banks | 32 → 32 | 32 → 32 |
| Frontier stall seconds | 0.165 → 0.114 | 0.074 → 0.071 |
| Reported execution lag | 6530 → 6885 | 80 → 84 |

Root application is advancing, not frozen. Final gauges imply applied roots
446579635 / 446586430 (finalized + lead, subject to scrape skew); bounded logs
independently show repeated Tower-authorized root application. Oracle frontier is
a highest matched slot, not proof of contiguous coverage.

## Correctness and intake, full 10 minutes

| Evidence | P1 | A1 |
|---|---:|---:|
| Computed hashes | 15172 → 16720 (+1548) | 21536 → 23438 (+1902) |
| Matched | 15151 → 16698 (+1547) | 21507 → 23404 (+1897) |
| Unreconciled age-outs | 9 → 10 (+1) | 18 → 21 (+3) |
| Computed pending | 12 → 12 | 11 → 13 |
| Mismatch / cluster disagreement / cluster-only | 0 throughout | 0 throughout |
| Oracle weighted additions | +265195 | +316825 |
| Oracle already reconciled intake | +1815315 | +2209666 |
| Gossip listener drained | +598486 | +599302 |
| Optional commitment headroom rejects | +596144 | +0 (380340 cumulative) |
| Gossip retained entries | 393216 → 393216 | 0 → 0 |
| Gossip reserved bytes | 201326592 → same | 0 → 0 |
| Commitment owner reserved bytes | 665060352 → same | 10808832 → same |

Listener parse/signature failures, forwarding drops, and listener 50000-slot
too-far-ahead counter remain zero. Unauthorized votes +2327/+2384; unsupported
epoch +13/+5. Those counters are distinct from commitment admission. No new
required-capacity rejection series appeared. Detailed commitment map/intake
gauges and a stale-horizon rejection counter are **not present** at these healthy
endpoints: source emits detailed retention gauges on the evidence-failure path.
Their absence is not a measured zero. No map scan was used to fill the gap.

End accounting: P1 16720 = 16698 matched + 10 aged out + 12 pending;
A1 23438 = 23404 + 21 + 13. Thus coverage is incomplete despite zero mismatches.
Estimated block-cost evidence-mode rejection counters grew +1560/+1897; these
are observed warnings, not newly attributed fatal failures. Flush-error gauge
remained zero; additional error/prefetch scalar samples are preserved from
health6 onward, without storage/pagefault investigation or causal claims.

## Source-checked A1 performance bias

`source-evidence.txt` preserves exact Git-object excerpts for both running
revisions and the commitment fix diff; remote HEAD checks establish provenance.

* A1 `commitment.rs:402–409` rejects slots beyond
  `committed_frontier + 8192` **unless the slot already exists in `frozen`**.
  The applied floor still rejects slots below it, including frozen ones.
* The production root path calls `note_applied_root(target)` (`feed.rs:1594`).
  A1's implementation retires old evidence but does not advance
  `committed_frontier`; `note_committed` is a different path. Consequently its
  bootstrap horizon is 446562972 + 8192 = **446571164**, far below this window.
  P1's integrated fix advances that frontier at applied-root publication.
* Listener `apply_votes` still receives verified gossip, but forwarding requires
  `outcome.counted && !outcome.hash_capped` plus exact-once deduplication. An
  early ceiling rejection returns the default uncounted outcome, so future
  unfrozen gossip does not enter downstream parking. Listener drain counts and
  zero forwarding drops do not demonstrate successful commitment admission.
* It is **incorrect to say no votes can count after the ceiling**. Already-frozen
  voted slots bypass that distance ceiling. The live retained-candidate path
  (`feed.rs:2621–2639`) tallies successful replayed transaction votes before the
  new bank's freeze notification; votes naming existing frozen ancestors can
  still count. Landed vote-account projections separately supply HSF/root state.
* Root writer `observer_root.rs:437–475` sends computed roots and successful
  selected-source-path votes projected onto the rooted interval into the
  persistent oracle. Its moving computed-based retention floor is distinct from
  commitment's stale future ceiling. Observed oracle additions/matches confirm
  this work is still occurring.

A1 therefore performs reduced future-gossip admission/retention work after the
ceiling, visibly consistent with zero gossip parking and ~10.8 MB commitment
reservation versus P1's ~665 MB. **Performance is biased; no unbiased A/B speedup
or at-tip pass is established.** Its near-tip distance does not supply missing
future-gossip admission/retention or complete oracle coverage evidence. The
7e0679d listener comment claiming no replay-distance gate conflicts with its
actual tracker code; the code controls this conclusion.

## Exclusive wall time, full 10 minutes

| Feed exclusive stage | P1 seconds (% feed partition) | A1 seconds (% feed partition) |
|---|---:|---:|
| Candidate | 458.283 (76.37%) | 307.807 (51.32%) |
| Root | 139.754 (23.29%) | 117.188 (19.54%) |
| Idle | 0 (0%) | 172.587 (28.78%) |
| Maintenance | 1.959 (0.33%) | 1.765 (0.29%) |
| Feed votes | 0.000775 | 0.037765 |
| Whole partition | 600.072 | 599.772 |

Slot-scope execute is 378.998/229.380 s, freeze 22.176/22.519 s, sanitize
15.195/9.215 s, verify-join tail 0.739/9.140 s (P1/A1). Each scope is exclusive
internally; nested scopes and concurrent verifier/worker timings are not additive.
Feed-votes time excludes listener-thread tally work and replay/root oracle work.
A1 idle time is observed under the biased workload, not evidence of validated
capacity headroom. Wait-attribution enablement differs; no cross-host wait
equivalence or storage attribution is asserted.

## Operational handoff at 02:16:57 UTC

Both original PIDs, revisions, clean worktrees and executable inodes remain
unchanged and advancing. Final `bm_fatal` series absent, bounded fatal/error log
matches empty, flush error 0. Process-cgroup memory events report OOM/kill 0;
available host memory P1 17350044 KiB / A1 49175624 KiB. Final RSS
23143032 / 48571760 KiB (~22.1 / 46.3 GiB), without residency attribution.
No observed stop/fatal or immediate OOM condition. Existing operator monitors
remain listed in tmux; this collector started no persistent remote monitor.
Both runs were left live. This is a liveness handoff, not clean-store reuse
clearance or correctness/performance acceptance.
