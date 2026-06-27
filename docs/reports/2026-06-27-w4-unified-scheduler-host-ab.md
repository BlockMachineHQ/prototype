# Mainnet host A/B: W4 unified (dataflow) scheduler vs BSP baseline (2026-06-27)

First host validation of **W4** — the continuous-dataflow execution scheduler
(`lib/replay/src/scheduler.rs`), a faithful port of agave's
`unified-scheduler-logic` Fifo path at bm's entry granularity, replacing the
level-barrier (bulk-synchronous, "BSP") scheduler for intra-slot execution. One
question: **does removing the commit barriers realize more of the true-DAG
parallelism ceiling, and does it stay bit-faithful?**

Short answer: **yes to both.** The dataflow scheduler realizes **~0.76 of the
`dag_ceiling` vs BSP's ~0.52** (zero overlap between the two sample sets), with
`bankhash_mismatched = 0` in both modes across thousands of oracle-reconciled
slots. The level-barrier scheme stranded ~half the available intra-slot
parallelism at its ~50 commit barriers/slot; the dataflow scheduler leaves only
~a quarter on the floor — the idle-core problem, directly measured and halved.

Absolute slots/s came out **similar** (~3.4 vs ~3.9) in this **lighter-congestion**
window because the serial phases (sanitize/commit/finalize) are a large share of
the slot wall and mask the execute-parallelism gain — exactly the Amdahl
interplay the throughput plan predicts (W4 lifts execute parallelism; W3+W5
overlap the serial tax). The traffic-independent signal is the `realized/ceiling`
ratio, and there the win is unambiguous.

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — 12 vCPU / 31 GB RAM.
- **Ingress:** Jito ShredStream (the existing `shredstream` proxy → `127.0.0.1:8001`).
- **Mode:** **resume** the existing on-disk store (no wipe/re-download); W2 read
  cache on (2 GiB). `exec_threads = 10` (12 cores − 2 reserve) in both runs.
- **A/B knob:** `REPLAY_SCHEDULER` env (this PR). `dataflow` (default, W4) vs
  `bsp` (the legacy level-barrier path), selected at startup, logged as
  `replay execution pool ready ... scheduler="…"`.
- **Region:** lighter congestion than the 2026-06-27 jito catch-up run — **~1100–1345
  tx/slot** (vs that run's ~1300–2600), so both schedulers tracked *above* cluster
  pace and lag fell. Times are host UTC.
- **Instrumentation:** a 30 s sampler over each run's `replay feed window` log line
  → `/tmp/{w4,bsp}-sample.log`.

## Fidelity — clean in both modes

```
dataflow:  bankhash_matched 2636 → 4493   bankhash_mismatched = 0
bsp:       bankhash_matched   53 → 1383   bankhash_mismatched = 0
```

The vote oracle reconciled thousands of consecutive post-resume slots with **zero
mismatches** under the dataflow scheduler. Its continuous dispatch + commit-in-
completion-order is byte-identical to agave: tasks are buffered in slot order (so
per-address FIFO queues serialize conflicting writers in slot order) and each
entry is committed **before** it is descheduled (so a dependent reader only ever
observes committed state) — the invariant `driver::apply_writes`' first-/last-
write-wins lattice capture depends on.

## The result (steady-window samples)

| metric | **Dataflow (W4)** | **BSP (baseline)** |
| --- | --- | --- |
| `realized / dag_ceiling` | **~0.76** (0.73–0.80, every sample) | **~0.52** (0.47–0.55, every sample) |
| `realized_parallelism` (`execute_svm_ns/execute_ns`) | ~2.4 | ~2.1 |
| `dag_ceiling` (slot difficulty) | ~3.2 | ~4.0 |
| slots/s | ~3.4–4.1 | ~3.5–4.2 |
| `bankhash_mismatched` | **0** | **0** |
| lag trend | dropping (11334 → 10817) | dropping (7245 → 6737) |
| 1-min load avg (12 cores) | ~8–10 | ~7–8 |

`realized / dag_ceiling` is the scheduler-quality metric: it normalizes for how
much parallelism a slot *offers* (its longest write-conflict chain), isolating how
much the scheduler *realizes*. The two sample sets do not overlap — the lowest
dataflow ratio (0.728) exceeds the highest BSP ratio (0.549) — so the **~1.46×
efficiency gain is clean**, not noise. On equal-ceiling slots that projects to
~0.76 × 4.0 ≈ **3.0** realized parallelism for dataflow vs BSP's ~2.1.

### Per-slot wall (dataflow, representative congested window)

| phase | ~ms/slot | parallel? |
| --- | --- | --- |
| execute (parallel wall) | ~176 | yes (the W4 target) |
| sanitize + sigverify | ~65 | no (W3) |
| finalize | ~20 | no (W5) |
| commit + apply | ~19 | no (W5) |
| prepare | ~6 | no (W5) |
| take_slot (deshred) | ~3 | no (W5) |

Execute is the long pole, but the ~113 ms/slot of serial phases is now the larger
*relative* share in light traffic — which is why the realized-parallelism win on
execute does not translate 1:1 into slots/s here. Heavier slots (more execute
work per slot) shift the balance back toward execute, where W4 helps most.

## Why absolute slots/s looks similar

Three reasons, all expected:

1. **Different slot ranges.** The runs resumed at different checkpoints
   (dataflow 429283836, bsp 429296473 — the dataflow run advanced the checkpoint
   ~12.6k slots first), so each replayed different blocks with different ceilings
   (dataflow ~3.2, bsp ~4.0). The `realized/ceiling` ratio is what cancels this.
2. **Light congestion.** At ~1100–1345 tx/slot the per-slot execute work is small,
   so the fixed serial tax dominates the wall and caps both schemes at a similar
   wall. W4's lever is execute parallelism; its payoff scales with execute's share.
3. **Both already beat cluster pace** here, so both close the gap — this window
   does not stress the scheduler the way the 2026-06-27 congested run
   (~2.25 sl/s, lag growing) did. A congested re-test is the way to show the
   throughput delta starkly; congestion is not controllable on demand.

## Bottom line

W4 lands bit-faithful (`mismatched = 0`) and **directly halves the barrier-stranding
idle-core problem**: realized intra-slot parallelism rises from ~0.52 to ~0.76 of
the true-DAG ceiling. Converting that execute-parallelism gain fully into
end-to-end slots/s now depends on overlapping the serial phases (**W3** verify
overlap, **W5** cross-slot pipeline), per `docs/design/agave-parity-throughput.md`.
The dataflow scheduler is the new default; `REPLAY_SCHEDULER=bsp` reproduces the
baseline.

## Artifacts (on the host)

- tmux sessions `bm` (dataflow, restored + catching up), `shredstream`, `mon`.
- `/tmp/bm-w4.log`, `/tmp/bm-bsp.log` — full bm logs.
- `/tmp/w4-sample.log`, `/tmp/bsp-sample.log` — 30 s sampler time series.
- `/tmp/start-bm-w4.sh`, `/tmp/start-bm-bsp.sh`, `/tmp/{w4,bsp}-sample.sh` — launchers.
- `bm` Prometheus endpoint: `152.53.86.48:9100/metrics`.
</content>
</invoke>
