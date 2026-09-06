# bm-bench capacity — D1 headline run (Yellowstone gRPC + JSON-RPC)

**Date:** 2026-09-06 · **Branch:** `v0.1-capacity-bench @ 6a75b27` (+56b475d)
· **Host:** bm-eu-d1 (12 vCPU EPYC, 31 GiB, no swap; Debian 13) · **Generator:**
operator workstation (macOS, WAN to D1, EU; measured RTT floor ≈ 210 ms) ·
**Runbook:** [capacity-bench](../development/capacity-bench.md)

bm ran from a fresh snapshot (bootstrap to tip ≈ 21 min) and replay stayed
healthy through ~2 h of continuous staircase load (lag 0-8 slots, typically
0-1; RSS ≈ 22.9-23.9 GiB). Serving: `--stream-bind 0.0.0.0:8101`,
`--rpc-bind 0.0.0.0:8100`; metrics scraped per level via ssh tunnel. Every
level held 120-150 s after a 20-25 s settle; the staircase stopped at the
first SLO breach. WAN SLOs (lag p99 1000 ms, unary gRPC/JSON-RPC p99 400 ms)
are calibrated to the measured RTT floor; the floor is quoted everywhere.

## Headline answer — per D1/P1-class host (12 vCPU / 31 GiB), this stack

| profile (what you sell) | capacity | saturation evidence |
|---|---|---|
| slots — gate+root tip bots | **400 clients** | 800: 512/800 live (512-forwarder cap, below) |
| slots-interslot — every-phase indexers | **400 clients** | same 512 cap at 800 |
| accounts-owner — token-index watches | **50 clients** | 100: 2 loud bridge evictions at **81k updates/s, 32.4 MB/s** aggregate |
| unary gRPC pollers @ 2 req/s | **≥ 800 (1600 req/s)** | not reached: p99 flat 188-238 ms through 800 |
| JSON-RPC pollers @ 2 req/s | **700 (1400 req/s, 0 errors)** | 800: p99 tail 903 ms (p50 184) |
| mixed blend 40/10/10/10/15/15 | **200 clients** | 400: 40 owner-subs starved while the rest passed |

Zero evictions in every passing level; replay health unchanged throughout.
Per-level detail (verbatim bench tables): slots = 10/25/50/100/200/400 PASS
with lag p99 168-250 ms then 512/800; interslot = same with p99 184-206 ms;
owner = 25/50 PASS then evictions; mixed = 50/100/200 PASS (lag p99
183-184 ms, grpc p99 220-251, rpc 190-200).

## The 512-subscription ceiling (found, not guessed)

At 800 slot subscribers the bridge registered **800** subscriptions
(`bm_bridge_hub_subscribers=800`) but the plugin started only **512**
forwarders (`bm_stream_subscriptions=512`): each subscription occupies one
`spawn_blocking` thread and the plugin runtime keeps tokio's default
`max_blocking_threads = 512` (fanout/stream/src/runtime.rs). Queued
subscriptions never deliver; their clients saw silence and connection resets
at teardown (29/829 connect attempts reset — listen-backlog pressure at the
800-connect storm). This is an implementation constant of the current
fanout design, not a machine limit: at 400 clients D1 sat at load ≈ 5/12
cores and RSS ≈ 23 GiB. Follow-up (separate decision): parked-thread-per-
subscription does not scale to thousands; the durable fix is a
waker/select-loop fan-out (or raising the blocking cap as a stopgap).

## Post-run incident: the supported stop failed (recorded for the active line)

The end-of-day `make stop` on this healthy, tip-holding, zero-mismatch run
did **not** publish a checkpoint: the root drain timed out after 840 s with
no checkpoint authorization (`frontier_stall_secs=840`, `bankhash_pending=11`,
`applied_root` 23 slots behind the frontier), the feed halted
`replay_fatal=true`, and bm exited 1 leaving the store dirty. All serving
capacity numbers above were collected before this; the store was terminal
and (operator decision) deleted for the mux-fix relaunch. Classification of
the shutdown root-drain timeout belongs to the active line's blocker work,
not this bench branch.

## Product notes for selling this access

- The network floor dominates perceived latency from outside the region:
  unary p50 ≈ 184-219 ms ≈ RTT; at capacity the serving path adds little
  (p99 stayed within ~1.3× of p50 except where noted). Sell region-matched
  endpoints; these latencies are not bm overhead.
- bm currently publishes **two `SLOT_CONFIRMED` events per slot** (the 52%
  gate latch and the freeze-keyed >2/3 cluster confirmation both map to
  `SlotConfirmed`; the latch is removed at S7). Measured re-delivery rate
  ≈ 2-3× unique events (e.g. level-400 slots: 1175 confirmed/s unique
  + 2543 dup/s). Yellowstone consumers written against agave expect one
  confirmation per slot — either document it or pull S7 forward.
- Slow account consumers are terminated loudly (`resource_exhausted`) after
  the 64-batch backlog — by design. A paying-user SLA must state "keep up
  or get dropped," which matches commercial Yellowstone behavior.
- Honest generator caveat: the JSON-RPC 800-pollers p99 tail (903 ms with
  p50 184) may include generator-side scheduling; 700 is the defensible
  number from this workstation.

## Reproduction

Artifacts on the generator: `/tmp/bm-bench-headline/<profile>*/`
(`report.md` + `results.json` per run, including per-level `/metrics`
scrapes of `bm_bridge_*`, `bm_stream_*`, `bm_rpc_*`, replay health).

```bash
D1=grpc://152.53.86.48:8101; DR=http://152.53.86.48:8100; M=http://127.0.0.1:9101   # ssh -N -L 9101:127.0.0.1:9100 bm-eu-d1
bm-bench capacity --grpc-endpoint $D1 --profile slots           --levels 10,25,50,100,200,400,800 --hold-secs 120
bm-bench capacity --grpc-endpoint $D1 --profile slots-interslot --levels 10,25,50,100,200,400,800 --hold-secs 120 --slo-lag-p99-ms 1000
bm-bench capacity --grpc-endpoint $D1 --profile accounts-owner  --levels 10,25,50,100,200,400     --hold-secs 120 --settle-secs 25 --slo-lag-p99-ms 1000
bm-bench capacity --grpc-endpoint $D1 --profile grpc-poll      --levels 25,50,100,200,400,600,800 --hold-secs 120 --slo-grpc-p99-ms 400
bm-bench capacity --grpc-endpoint $D1 --rpc-endpoint $DR --profile rpc-poll --levels 25,50,100,200,400,600,700,800 --hold-secs 120 --slo-rpc-p99-ms 400
bm-bench capacity --grpc-endpoint $D1 --rpc-endpoint $DR --profile mixed    --levels 50,100,200,400 --hold-secs 120 --settle-secs 25 --slo-lag-p99-ms 1000 --slo-grpc-p99-ms 400 --slo-rpc-p99-ms 400
```

bm on D1: tmux `bm-bench-run`, `v0.1-capacity-bench @ 6a75b27`, fresh
`~/.blockmachine-bench/` paths, default Makefile binds/flags (the store
under `~/.blockmachine-bench/ledger` remains clean and reusable after
`make stop`).
