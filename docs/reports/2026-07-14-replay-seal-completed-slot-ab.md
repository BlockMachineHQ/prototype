# Replay-seal completed-slot correction: host A-B-A

> **Correction (2026-07-14):** `bm_replay_prep_worker_ns_total` is elapsed
> prep-worker wall time, not CPU time; the corresponding body and table wording
> below is superseded. The take+harvest reduction was 13.57 ms/slot; 14.48
> ms/slot also includes the 0.91 ms/slot feed-dispatch reduction.
> `bm_replay_svm_load_ns_total`
> is summed account-load callback elapsed time, not a single wall-clock span.
> Raw observations and the original verdict remain unchanged. The subsequent
> worker split/default decision is recorded in the
> [8-GiB A-HD-A](2026-07-14-replay-seal-hd8-ab.md).

- **Date:** 2026-07-14
- **Candidate code:** `656b90a`
- **Base:** `wip@6d92601`
- **Agave:** 4.1.1 fork `bm-4.1-shred-exports@d0c32ce4`
- **Host:** Nuremberg, 12-vCPU AMD EPYC 9645
- **Ingress:** Jito ShredStream loopback `127.0.0.1:8001`
- **Binary SHA-256:** `7f6b779db0c07b4679971d9ddd9856cb50c658fa0dd021b845a7a21db573bdf7`
- **Replay epoch:** 1001

## Verdict

**Bounded host gate: PASS for correctness, repair-gap recovery, clean resume,
and no material throughput regression. T3 net throughput uplift is not
demonstrated.**

The default T3 path sustained 4.117 slots/s for 315 seconds versus inline
controls at 4.175 and 4.156 slots/s. It was 1.2% below the controls' 4.166 mean,
while its SVM account-load wall was 36% higher than their mean in the later
traffic region. T3 removed approximately 14.5 ms/slot of feed-side take plus
harvest work and kept feed dispatch slightly lower, but the off-thread prep work
consumed 224.7 ms/slot of worker CPU at a 65.8% hit rate. The A-B-A does not
support a claim that T3 raises net throughput; it does show no material capacity
loss under the measured traffic variation.

The default path cleared the actual exit criterion: 4.117 / 2.429 = 1.69x the
observed cluster rate while lag stayed above 1,193 slots. Ten-second control
bursts reached 5.7 slots/s and the candidate reached 5.2, but **5 slots/s was not
sustained** and is not claimed.

This gate supports integration into `wip`; it does not authorize promotion to
`main`. P0-2, P0-3, P0-5, P0-7, P0-9, P0-10, the complete core matrix, and the
epoch boundary remain open in `PROGRESS.md`.

## Correctness correction

The post-rebase audit found that T3 could prepare `peek_entries(slot)`, then the
window could accept semantic data mutations before `consume_slot(slot)`. The
executed prepared entries and consumed authoritative record could therefore
refer to different payload sets.

`656b90a` ports Agave's pre-mutation data invariants into `ShredWindow`:

- reject data indexes at or beyond an established `last_index`;
- reject a first `LAST_SHRED_IN_SLOT` below the prior received height;
- reject data/code indexes at Agave's 32,768-shred bounds;
- define completion by non-wrapping `u64` equality,
  `consumed == last_index + 1`;
- ignore coding and in-flight recovery output after completion;
- reject malformed recovered siblings without suppressing final bookkeeping for
  valid recovered shreds already accepted.

Exact duplicate data remains presence-first, as in Agave. This does not add
Agave's duplicate proof/dead-slot machinery; a shorter first-LAST conflict can
still leave an incomplete slot unrepairable (P0-10).

Local verification passed changed-file rustfmt,
`cargo check --workspace --all-targets --locked`, release `bm` build, `bm`
14/14, `bm-replay` 82/82, and `bm-shred` 42/42. Workspace-wide fmt remains red
only on the pre-existing repository drift recorded by the core-rebase audit.

## Baseline handoff

Before the A-B-A, the `b5ea3ca` verified-vote run's aligned final sample at
2026-07-14 01:33:43 UTC had run for approximately 2.5 hours:

- replay `432757884`, lag 1, 2.486 slots/s;
- exact votes: `15,317,227 drained = 14,363,585 applied + 812,873
  out-of-window + 130,607 unauthorized + 10,162 unsupported-epoch + 0
  signature failures + 0 parse failures`;
- exact hash state: `49,267 computed = 49,242 reconciled/matched + 22 explicit
  unreconciled age-outs + 3 pending`, `mismatched=0`, `cluster_only=0`;
- zero replay-buffer drops, repair-insert drops, disk overflow, and prefetch
  faults.

Those mismatch results apply only to oracle-reconciled slots on `b5ea3ca`, on
the cited host/ingress and observed range beginning at `432735705` (P0-1).

The operator sent Ctrl+C to the whole tmux pane rather than only the `bm` PID.
That also terminated the launcher before its final line and left the dirty
marker, so the baseline stop is classified **unclean**, not a clean-pass claim.
The first control reopened the valid generation at durable slot `432757721`,
restored three pending oracle records, replayed the suffix, and then completed a
clean `rc=0` checkpoint. The mistake therefore also exercised valid-generation
unclean recovery before the measured sequence.

## Method

One exact `656b90a` release binary and one persistent store lineage were used for
all runs. The controls set:

```text
REPLAY_PREP_DEPTH=0
REPLAY_HARVEST=inline
REPLAY_DAG_CALC=inline
```

The candidate left all three variables unset: prep depth 16 plus harvest and DAG
workers. Jito and repair remained enabled. Each run followed an induced no-bm
gap, rebuilt the resident ring through repair, and was measured in a 315-second
window with lag above 256. Metrics were scraped every 10 seconds; throughput is
the `bm_replay_slots_total` delta divided by aligned scrape wall time, not an
average of the periodic gauge.

Raw host evidence:

- `/home/sol/logs/bm/seal-control-656b90a-{metrics.prom,log,exit}`
- `/home/sol/logs/bm/seal-candidate-656b90a-{metrics.prom,log,exit}`
- `/home/sol/logs/bm/seal-control2-656b90a-{metrics.prom,log,exit}`
- `/home/sol/logs/bm/vote-soak-final.{prom,timestamp}`
- `/home/sol/logs/bm/core-norpc-metrics.prom`

## A-B-A results

| Metric, 315-second delta | Inline A1 | Default T3 B | Inline A2 |
|---|---:|---:|---:|
| UTC window | 01:44:00-01:49:15 | 01:59:44-02:04:59 | 02:10:56-02:16:11 |
| Slot range | 432758537-432759852 | 432759977-432761274 | 432761909-432763221 |
| Slots | 1,315 | 1,297 | 1,309 |
| **Slots/s** | **4.175** | **4.117** | **4.156** |
| Observed tip slots/s | 2.352 | 2.429 | 2.432 |
| Minimum lag | 286 | 1,193 | 870 |
| Resident complete-slot range | 287-757 | 141-1,005 | 278-973 |
| Entries/slot | 928.6 | 934.6 | 952.6 |
| Transactions/slot | 1,337.2 | 1,312.1 | 1,340.4 |
| SVM execute ms/slot | 439.9 | 502.4 | 458.7 |
| SVM load ms/slot | 140.6 | 213.2 | 173.4 |
| Take/deshred ms/slot | 5.39 | 1.45 | 9.16 |
| Sanitize ms/slot | 10.58 | 11.94 | 12.15 |
| Feed dispatch ms/slot | 18.00 | 17.07 | 17.95 |
| Finalize ms/slot | 7.04 | 9.18 | 7.97 |
| Entry locks ms/slot | 2.98 | 3.63 | 2.77 |
| DAG calculation ms/slot | 5.15 | 4.96 | 4.96 |
| Harvest ms/slot | 15.18 | 4.67 | 9.65 |
| Prep worker CPU ms/slot | 0 | 224.70 | 0 |
| Prep hits / misses / discarded | 0 / 1,315 / 0 | 853 / 444 / 291 | 0 / 1,309 / 0 |

The candidate's 65.8% hit rate includes the initial repair/chain formation
period. Hits became continuous later in the run, but no filtered steady-state
claim is substituted for the aligned primary window.

## Fidelity and liveness

All three full-run deltas reconciled one-for-one:

| Run | Executed delta | Computed delta | Matched delta | Final accounting |
|---|---:|---:|---:|---|
| A1 | 2,129 | 2,129 | 2,129 | `51,235 = 51,210 + 22 + 3` |
| B | 1,812 | 1,812 | 1,812 | `53,051 = 53,026 + 23 + 2` |
| A2 | 2,294 | 2,294 | 2,294 | `55,345 = 55,320 + 24 + 1` |

For every run, reconciled equaled matched plus zero mismatches, `cluster_only=0`,
`bm_fatal=0`, vote-listener drained equaled the sum of all outcomes, replay
buffer drops were zero, repair insert drops were zero, shred overflow was zero,
and prefetch faults were zero. Each run recovered a large parent gap through
repair without the prior zero-subtree confirmation stall.

The mismatch statement is qualified: zero mismatches among oracle-reconciled
slots on code `656b90a`, Nuremberg 12-vCPU AMD EPYC 9645, Jito loopback, epoch
1001, measured slot range `432758537-432763965`. Exact oracle coverage remains
bounded by P0-1.

## Shutdown

- A1: signal to checkpoint 4.96 s; `rc=0`, slot `432759852`.
- B: signal to checkpoint 5.36 s; `rc=0`, slot `432761668`.
- A2: signal to checkpoint 113.42 s; `rc=0`, slot `432763965`.

The A2 delay reproduced the core-rebase audit's known issue: the exit flag is not
checked within a deep `replay_ready_slots` burst, so shutdown is not bounded to
one slot. The final marker was cleanly removed, but this latency remains a P0-9
promotion blocker. It is not hidden by the successful return code.

## Disposition

- Completed-slot immutability blocker: **fixed and host-exercised**.
- Prune/relink vote re-harvest blocker: **locally covered; no host recurrence
  across the repaired A-B-A gaps**.
- T4 `limit_to_load_programs=false`: **host-exercised with exact oracle matches**.
- T3 correctness/no-regression bounded gate: **PASS**.
- T3 sustained net-throughput uplift: **not demonstrated**.
- Sustained 5 slots/s: **not demonstrated**; 5.7 slots/s was a 10-second burst.
- Merge into `wip`: **supported by this bounded gate, pending explicit merge
  action**.
- Promotion to `main`: **blocked by the living `PROGRESS.md` matrix**.
