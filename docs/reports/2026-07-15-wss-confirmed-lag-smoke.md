# 2026-07-15 — WSS confirmed-lag smoke: bm vs mainnet optimistic confirmation

> **Correction (2026-07-15):** this sampled the first cold-start process after
> phase A had reached tip hold; the planned phase-B warm resume ×2 had not run,
> so "phase C" below describes tip-hold behavior, not completion of the ordered
> four-phase pre-boundary soak. Build provenance remains exact for `8d197ba` /
> launch-time tip `8e65c93`; it is not exact-source evidence for the later
> item-28 milestone `3bc4625`.

**Verdict: bm replays each slot a median +0.203 s after the mainnet node
observes optimistic confirmation, with 100 % slot coverage and a 74 %-idle
executor — the pipeline is confirmation-gate-bound (by design), not
shred-ingest- or execution-bound.**

## Provenance

- **Build**: binary built at `8d197ba` (`wip-core-epoch`; code-identical to the
  branch tip `8e65c93` — the merge on top was docs-only), agave 4.1.1 fork
  `bm-4.1-shred-exports @ d0c32ce4`.
- **Run**: the pre-boundary soak (phase C tip hold), `ssh snapshot` host
  (Nuremberg, Debian, 32 GiB), jito ShredStream ingress on loopback `8001`,
  gossip `152.53.86.48:8002`, 8 GiB read cache, `REPLAY_EXEC_THREADS=10`,
  8192-slot / 10 GiB shred RAM ring. Epoch 1002, ~29 h before the 1002→1003
  boundary.
- **Reference feed**: a private Triton (rpcpool.com) mainnet RPC/WSS endpoint
  (tokened URL deliberately not recorded here). bm itself made **zero** RPC
  calls — the probes ran beside it on the same host, reading only bm's
  `/metrics` endpoint and run log.
- **Probes** (all executed on the host, so every timestamp shares one clock):
  1. ~08:53Z, 75 s / 75 samples: WSS `slotSubscribe` + HTTP `getSlot` at
     processed/confirmed/finalized at 1 Hz + bm `/metrics` at 1 Hz. Last
     sample slot 433,031,919.
  2. ~09:00Z, 150 s: **exact per-slot join** — the run log's
     `slot replayed slot=N` lines (µs tracing timestamps) joined on slot
     against WSS `slotsUpdatesSubscribe` `optimisticConfirmation` local
     receive times. Joined range [433,032,864, 433,033,222], n=359.
  3. ~09:05Z, 60.3 s / 150 slots: per-stage decomposition from the cumulative
     `bm_replay_*_ns_total` counters + 1 Hz `gate_waiting`/`buffered_slots`
     gauges.

## Results

### Exact per-slot confirmed lag (probe 2, n=359)

`t(bm "slot replayed") − t(node optimisticConfirmation)`, positive = bm later:

| min | p10 | median | mean | p90 | max |
|---|---|---|---|---|---|
| −0.140 s | +0.122 s | **+0.203 s** | +0.218 s | +0.324 s | +0.684 s |

- bm finished **before** the node's optimistic confirmation on 1/359 slots
  (bm's 52 % latch can trip before the node's ~2/3 aggregation).
- Measurement noise bound: WSS delivery latency + node-clock skew
  (`local recv − node timestamp`) was median **+6 ms**, p90 +20 ms — the
  ±0.2 s signal is real.
- **Coverage total**: zero interior optimistically-confirmed slots that bm
  did not replay inside the window; 2,156 WSS events, no stream errors.
- End-to-end from the node's `firstShredReceived` to bm fully executed:
  median **733 ms** (n=357) — of which the cluster's own confirmation takes
  ~530 ms; bm's tail past the confirmation signal is the ~200 ms above.

### Where the ~200 ms lives (probe 3, 150 slots @ 2.49/s)

| stage | per slot | share of wall |
|---|---|---|
| execute (executor wall time) | 104.4 ms | 26.0 % busy |
| execute_svm (summed across handlers) | 348.2 ms | → 3.3× realized parallelism |
| critical-path DAG (theoretical floor) | 64.1 ms | — |
| feed dispatch | 9.9 ms | 2.5 % |
| prepare + dag_calc + harvest | ~4.4 ms | ~1 % |

`gate_waiting`/`buffered_slots` were 0 in 46/60 samples, never above 1;
`lag_slots` mean 0.23. So the executor idles ~74 % of wall clock (~4×
throughput headroom over cluster rate) and completed slots do not queue:
the ~200 ms decomposes as ~104 ms executing the slot itself (which a
confirmation-gated replayer cannot start before its 52 % latch releases),
~10 ms dispatch, and ~90 ms vote-arrival/latch-timing difference versus the
node's ~2/3 optimistic confirmation (including the feed's 100 ms idle
gate-recheck cadence).

### Gauge-level sanity (probe 1, 75 samples)

| comparison (positive = mainnet ahead) | min | med | max |
|---|---|---|---|
| RPC processed − bm ingest tip | +0 | +5 | +11 |
| RPC confirmed − bm confirmed tip | −1 | +12 | +25 |
| RPC finalized − bm executed | −32 | −19 | −6 |
| bm tip proxy − RPC confirmed | +0 | +1 | +2 |

The +12 median against confirmed is gauge-flush staleness, not lag — the
replay gauges flush at the feed's periodic-log cadence (the CLAUDE.md
async-gauge caveat), which is exactly why probe 2 measures from the log.
The aligned signals agree with probe 2: the gossip **tip proxy tracks RPC
confirmed to within +1 slot** (zero-RPC by design), ingest rides the
processed edge (min +0), and bm runs ~19 slots ahead of finalized.

## Caveats

- bm's "confirmed" is the 52 % duplicate-confirmation latch, not Solana's
  ~2/3 `confirmed` — this is tracking parity, not commitment-level
  equivalence (P0-2 remains open; raw descendant-harvest votes are still an
  execution-unverified input to the latch).
- Point-in-time smoke against one RPC node, mid-epoch traffic; not a soak
  gate. During the window the run held `mismatched=0` (among
  oracle-reconciled slots on this build, P0-1).
- The probe scripts are ephemeral (`/tmp/wss-{smoke,lag}.py`,
  `/tmp/exec-decomp.py` on the host); the method above is sufficient to
  regenerate them (stdlib-only WSS client; join on slot; same-host clocks).
