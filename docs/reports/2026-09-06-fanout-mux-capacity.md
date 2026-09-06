# Fan-out mux fix — capacity before/after on D1

**Date:** 2026-09-06 (evening) · **Branch:** `v0.1-capacity-bench @ 0230553`
· **Host:** bm-eu-d1 (12 vCPU, 31 GiB), fresh snapshot bootstrap, replay at tip
(lag 0) and RSS ≈ 23.8 GiB throughout · **Generator:** operator workstation
(WAN, ~210 ms RTT) except where marked localhost · **Baseline:**
[the same-day pre-fix bench](2026-09-06-capacity-bench-d1.md)

The pre-fix bench measured a hard 512-concurrent-subscription ceiling: one
parked `spawn_blocking` thread per subscription against tokio's default
`max_blocking_threads = 512` (bridge registered 800 subscriptions, 512
forwarders started, 288 clients silently starved). The fix
(`0230553`) replaces the forwarders with sharded `crossbeam_channel::Select`
multiplexer pools (`fanout/stream/src/mux.rs`; `available_parallelism`
clamped 1..=8 threads per hub) preserving the backlog/eviction contract
(bounded pending deques at the bridge channel depths, loud
`resource_exhausted`), and bumps both plugin runtimes from
`worker_threads(1)` to the same clamp. Regression tests: 520-stream
subscription beyond the old cap, loud eviction with backlog-first ordering.

## Before → after (largest SLO-clean level)

| profile | before | after | after evidence |
|---|---|---|---|
| slots (gate+root) | 400 (512-thread cap) | **≥ 2400** (ladder top, unbroken) | 2400/2400 live, lag p99 211 ms, 0 evictions, 14.9k upd/s |
| slots-interslot | 400 | **≥ 800** WAN-clean; **1200** localhost-clean | localhost 1200: lag p99 **10 ms** (p50 4, p95 8); WAN 1200 fails on a generator-path tail (below) |
| accounts-owner | 50 | 50 (unchanged — per-client flow bound, by design) | 100 → 17 loud evictions at 74k upd/s |
| unary gRPC @2 rps | ≥ 800 | unchanged (path untouched) | |
| JSON-RPC @2 rps | 700 | unchanged | |
| mixed blend | 200 | **800** (ladder top, unbroken) | 560 subs + 240 pollers, lag p99 298 ms, grpc 199 / rpc 192 ms, 0 evictions, 66k acct upd/s |

Local gate green (41 suites); all pre-fix smoke-contract tests pass unchanged.

## New findings (recorded for follow-up decisions)

1. **Process fd limit was the next ceiling, and it failed the server, not
   the client:** at ~1000 connections the default `ulimit -n 1024` starved
   the replay flush worker — `Too many open files` → replay fatal → dirty
   store → exit 1. The relaunch ran with `ulimit -n 65536` (the `make test`
   precedent) and subsequently held 2400 subscribers cleanly. Product ops
   note: serving hosts must run with a raised nofile limit; an EMFILE in the
   flush worker is a load-driven fatal (fail-closed), not a graceful
   degradation.
2. **Connect-storm resets:** the bench dials every VU simultaneously; at
   1200 simultaneous localhost dials the accept path reset 10.7k attempts
   before 1015 connected. Real arrival patterns are paced; a paced-connect
   bench option and/or listener backlog tuning would measure this properly.
3. **Generator-path tail at high per-client rates:** interslot at 1200 from
   the workstation showed 22 s p99 lag while localhost showed 10 ms — the
   tail is the generator's network path under 1200 concurrent WAN streams,
   not the server. Quoting guidance: WAN numbers are lower bounds;
   localhost (10 ms p99 at 1200 subs) is the serving path's real behavior.
4. **The supported stop failed on the healthy pre-fix run** (recorded in
   the baseline report): root drain timeout, no checkpoint authorization,
   dirty terminal store. Classification belongs to the active line.
5. Ops notes: bm ignores SIGINT during snapshot download (a `make stop`
   900 s timeout elapsed; operator-approved SIGKILL ended it), and snapshot
   bootstrap throughput varied 6.9 → 161 MB/s purely on peer selection —
   re-probing/restarting a slow peer pick is a legitimate move.

## Reproduction

Artifacts: generator `/tmp/bm-mux-hunt/` and `/tmp/bm-mux-hunt/slots2400/`;
D1 `/tmp/interslot-local/` (localhost run). bm on D1: tmux `bm-bench-run`,
`0230553`, `ulimit -n 65536`, fresh `~/.blockmachine-bench/` paths, left
healthy at tip.

```bash
# WAN (workstation): slots 800,1200,1600 → 2400 all PASS; interslot 400,800 PASS, 1200 generator-tail FAIL
bm-bench capacity --grpc-endpoint grpc://152.53.86.48:8101 --profile slots --levels 800,1200,1600,2400 --hold-secs 120 --slo-lag-p99-ms 1000
# localhost (D1): interslot 1200, lag p99 10 ms
./target/release/bm-bench capacity --grpc-endpoint grpc://127.0.0.1:8101 --profile slots-interslot --levels 1200 --hold-secs 90 --slo-lag-p99-ms 1000
```
