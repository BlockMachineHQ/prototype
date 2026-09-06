# Yellowstone / RPC capacity bench runbook

`bm-bench capacity` answers the product question "how many concurrent users
does one bm host hold, for what kind of load" by driving staircase client
levels against a live bm's Yellowstone-shaped gRPC (`:8101`) and JSON-RPC
(`:8100`) surfaces and gating every level on an SLO.

Owner decisions for the initial run (2026-09-06): **bm runs on `bm-eu-d1`**
(explicit operator instruction; D1 is otherwise historical-evidence-only),
the **load generator runs remotely** (the operator workstation → D1), and the
branch is `v0.1-capacity-bench` (instrumented build; bridge/plugin metrics on
`:9100`). The closed historical D1 store at `~/.blockmachine/ledger` is not
touched — bench runs use `~/.blockmachine-bench/`.

## What the bench measures

Profiles (one per run, `--profile`):

| profile | models | dominant cost |
|---|---|---|
| `slots` | tip bots (gate+root only) | per-client fan-out |
| `slots-interslot` | indexers wanting every phase | 4+ events/slot |
| `accounts-owner` | token-index style owner watches | filter eval + MB/s fan-out |
| `accounts-memcmp` | program-state watchers | memcmp cost |
| `accounts-one` | single-account bots | per-client overhead |
| `grpc-poll` | unary GetSlot/GetBlockHeight/GetLatestBlockhash/Ping pollers | unary QPS |
| `rpc-poll` | JSON-RPC getSlot/getLatestBlockhash/getAccountInfo(base64+zstd)/getBalance pollers | HTTP + account reads |
| `mixed` | a plausible paying blend (40/10/10/10/15/15) | all of the above |

SLO per level (defaults, overridable): **zero evictions** (bridge drops slow
clients loudly — an evicted "user" is a broken user), all subscribers live at
snapshot, slot fan-out lag p99 ≤ 500 ms (arrival vs the fleet's first arrival
for that `(slot, status)` — client-relative, no clock assumptions), per-client
slot gap p99 ≤ 4 slots behind the fleet, unary gRPC p99 ≤ 100 ms, JSON-RPC
p99 ≤ 250 ms, poller errors ≤ 0.5%. The staircase stops at the first failing
level (or continues with `--continue-on-fail`); the **largest passing level is
the capacity answer** for that profile.

**WAN calibration:** with a remote generator, the generator↔host RTT is a
floor under every latency metric (measured ~210 ms workstation→EU). For WAN
headline runs use `--slo-lag-p99-ms 1000 --slo-grpc-p99-ms 400
--slo-rpc-p99-ms 400` and quote the measured floor alongside the capacity
number; localhost runs can use the tight defaults.

Evictions are visible from both sides: the client sees
`resource_exhausted` stream ends, and the server's `:9100` exposes
`bm_bridge_hub_evictions_total{hub,reason}`, `bm_bridge_hub_subscribers`,
`bm_stream_*`, `bm_rpc_*` (this branch).

## bm host (D1) — launch

```bash
ssh bm-eu-d1
cd /home/bm/prototype            # v0.1-capacity-bench, gate/build already done
tmux new -s bm-bench-run
LEDGER_DIR=~/.blockmachine-bench/ledger \
SNAPSHOT_DIR=~/.blockmachine-bench/snapshots \
LOGS_DIR=~/.blockmachine-bench/logs \
make run
```

Makefile defaults already bind `0.0.0.0:8100/8101/9100` and use
`--fresh-snapshot` (store-safety default; never touches the closed store).
Bootstrap (gossip join → snapshot discovery → download/extract → replay)
takes hours; the host is benchable once `bm_replay_lag_slots` on `:9100` is
small and stable at tip. Ingress note: D1 replays repair-driven (F1's direct
feed currently terminates elsewhere) — that is the same condition as the
accepted 2026-09-06 A1 canary.

Stop (checkpoint-safe, only when the bench is done):

```bash
make stop    # from the same unchanged checkout
```

## Generator (operator workstation) — run

Build once: `cargo build -p bm-bench --release --locked` in the
`prototype-v0.1-capacity-bench` worktree.

Metrics access (D1 `:9100` is F1-source-only in the firewall): open a tunnel
in another terminal — `ssh -N -L 9100:127.0.0.1:9100 bm-eu-d1` — and point
`--metrics-endpoint http://127.0.0.1:9100`.

```bash
D1_GRPC=grpc://<d1-ip>:8101
D1_RPC=http://<d1-ip>:8100
D1_METRICS=http://127.0.0.1:9100     # via the tunnel

# headline runs, one profile at a time (defaults: 10,25,50,100,200,400,800; 120 s hold)
bm-bench capacity --grpc-endpoint $D1_GRPC --rpc-endpoint $D1_RPC \
  --metrics-endpoint $D1_METRICS --profile slots            --out ./bench/slots
bm-bench capacity --grpc-endpoint $D1_GRPC --rpc-endpoint $D1_RPC \
  --metrics-endpoint $D1_METRICS --profile slots-interslot  --out ./bench/interslot
bm-bench capacity --grpc-endpoint $D1_GRPC --rpc-endpoint $D1_RPC \
  --metrics-endpoint $D1_METRICS --profile accounts-owner   --out ./bench/owner
bm-bench capacity --grpc-endpoint $D1_GRPC --rpc-endpoint $D1_RPC \
  --metrics-endpoint $D1_METRICS --profile rpc-poll         --out ./bench/rpc
bm-bench capacity --grpc-endpoint $D1_GRPC --rpc-endpoint $D1_RPC \
  --metrics-endpoint $D1_METRICS --profile mixed            --out ./bench/mixed
```

Useful knobs: `--levels 10,25,50,100,200` (shorter staircases),
`--hold-secs 300` (longer evidence windows), `--rate 5` (heavier pollers),
`--churn-rate 2` (connect/disconnect storm on top of a profile),
`--continue-on-fail` (full curve past the first SLO breach). Each run writes
`report.md` + `results.json` into `--out/<profile>-<utc-stamp>/`.

Generator honesty: the report's self-check section prints the watchdog's max
scheduler stall and RSS; sustained multi-second stalls or a stall that grows
with level size mean the generator saturated before the host did — lower the
level count or split profiles before quoting numbers. Remember the generator
shares the operator workstation with everything else on it.

## During the run

On D1 (or via the tunnel): watch `:9100` for `bm_bridge_hub_subscribers`,
`bm_bridge_hub_evictions_total`, `bm_stream_slot_updates_total`,
`bm_rpc_requests_total`, and replay health (`bm_replay_lag_slots`,
`bm_replay_executed_frontier`, `bm_tip_slot`). A capacity number is only
sellable if bm's replay health was unchanged while serving it. Host-level:
`vmstat 5`, `ss -s`, and RSS from the run log.

## Evidence

File the results as a dated report under `docs/reports/` (host, revision,
flags, levels table, verdict, telemetry) and reference it from
`CHANGELOG.md`. A durable state change on D1 belongs in `STATUS.md`.
