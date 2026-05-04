# Reconciliation

How we know BlockMachine is in sync with mainnet, and how the system reports it. This is the operational counterpart to `architecture.md`: architecture says how data flows; this says how we prove the flow is producing correct output.

## Why bother

Three failure modes, each silent if you don't look for them:

1. **Liveness silent.** Prefilter discards 100% of incoming shreds because `shred_version` drifted (cluster restart, hard fork). Logs look like "the network went quiet" — same observable as a real network outage.
2. **Drift silent.** Replay falls behind the tip slowly. No single FEC set times out, no individual slot is "missed," but cumulative lag exceeds the buffer window and we eventually start dropping FEC sets we'll never see again.
3. **Correctness silent.** Replay keeps up, FEC sets complete, account writes fire on the bus — but our state diverges from canonical because we got an ALT wrong, applied txs in non-canonical order within a slot, or missed a sysvar update.

A health check that only watches "did we receive bytes" catches (1) and misses (2) and (3). Reconciliation covers all three.

## Sync axes

These are independent. You can be live but laggy, on-fork but stale, keeping up but wrong.

| Axis | Question | Healthy signal | Failure mode |
|---|---|---|---|
| Identity | Are we on the right fork? | `shred_version_snapshot == shred_version_gossip == shred_version_observed` | Hard fork happened; our snapshot is from a dead fork |
| Liveness | Are shreds reaching the SVM? | shred ingress > 0; prefilter discard stable (typically <5%) | Discards spike to ~100% (version drift) or ingress drops to 0 (network/auth) |
| Lag | Are we keeping up? | `cluster_tip - our_replay_slot ≤ 2 slots` at processed commitment | Lag growing monotonically — replay slower than ingress |
| Coverage | Are we missing slots inside the live window? | FEC-set completion ≥99% over a rolling 1000-slot window | Gap detected; no path to recover without repair (M12) or re-snapshot |
| Correctness | Does our state match canonical? | N spot-check accounts agree with `getAccountInfo --commitment processed` | Field diffs — likely ALT bug, sysvar staleness, or within-slot tx-order error |

## Signals

Where each value comes from. Items marked **TODO** are gaps in current code, listed under Action items below.

### Identity
- `shred_version_snapshot` — recompute from snapshot manifest's `genesis_config_hash` ⊕ `hard_forks`. **TODO**: `src/state/snapshot_loader.rs` walks append-vecs but doesn't parse manifest fields.
- `shred_version_gossip` — `cluster_info.my_shred_version()` after IP-echo discovery (`src/gossip.rs:38`).
- `shred_version_observed` — modal value of `Shred::version()` over the last 1000 accepted shreds. **TODO**: prefilter checks but doesn't sample.

### Liveness
- `shreds_received_per_sec` — counter at `EvictingSender<PacketBatch>` produce site (`src/shred/receiver.rs`).
- `prefilter_discard_pct` — `should_discard_shred` reject rate over a 60s window (`src/shred/prefilter.rs`).
- `sigverify_pass_pct` — verified vs. `Meta::set_discard`'d over the same window.
- `fec_set_completion_pct` — completed FEC sets vs. evicted-without-completion. **TODO**: `src/shred/decode.rs` evictions are currently silent regardless of cause.
- `decoded_fec_sets_per_sec` — output rate of `src/shred/decode.rs`.

### Lag
- `our_replay_slot` — max slot for which `replay::feed` invoked `ReplayDriver::execute`.
- `cluster_tip_slot` — gossip-derived from peer ContactInfo, OR `getSlot` if `--reconcile-rpc-url` is set.
- `replay_lag_slots` = `cluster_tip_slot - our_replay_slot`.
- `replay_lag_seconds` ≈ `replay_lag_slots * 0.4` (mainnet target slot time).

### Coverage
- `slots_skipped` — `(slot, fec_set_index)` evicted from the FEC buffer without a data-complete shred ever arriving.
- `slots_fully_unreplayed` — slots where `Update::Slot` fired but zero `Update::Account` writes. Distinguishable from "slot had no writes" only by cross-checking `getBlock` — defer to MS7 correctness, not the live report.

### Correctness (only with `--reconcile-rpc-url`)
- Sample of N accounts (default: 5 well-known program accounts + 5 randomly chosen from accounts touched in the last 200 slots), polled every M slots:
  - Fetch `getAccountInfo --commitment processed`.
  - Compare `{lamports, owner, executable, rent_epoch, data_blake3}` against `AccountStore::get`.
  - Per-field diff count over the sample window.
- `leader_schedule_match_pct` — for the last 100 replayed slots, did `state::leader_schedule` predict the same leader pubkey that the slot's shreds were signed by? Cheap sanity, not a `bank_hash`.

### Subscriber health
- `bus_lag_events` — `tokio::sync::broadcast::error::RecvError::Lagged(_)` aggregated per subscriber inside the gRPC server.
- `active_subscribers` — count.
- `updates_emitted_per_sec` — total bus sends/sec.

## Report shapes

Three entry points, all reading from the same metric registry.

### 1. Periodic log line — every 30s

```
sync_report identity=ok(sv=51713) liveness=ok(shreds=4823/s discard=2.1%) \
  lag=ok(replay=287891245 tip=287891246 Δ=1) \
  coverage=ok(fec=99.4% over 1000) correctness=skip(no rpc url) \
  subs=ok(n=3 lag=0 emit=12471/s)
```

Per-axis state is `ok` / `warn` / `fail`:

| Axis | warn | fail |
|---|---|---|
| Identity | snapshot-vs-gossip mismatch | observed differs from gossip for >60s |
| Liveness | prefilter_discard >10% for 30s | shreds_received_per_sec == 0 for 30s |
| Lag | lag_slots > 4 | lag_slots > 50 (>20s behind) |
| Coverage | fec_completion < 95% over 1000 slots | < 85% over 1000 slots |
| Correctness | any field diff in spot-check | >20% of spot-check accounts diverge |

A `fail` on identity, liveness, or coverage triggers the auto-resnapshot decision (see "Recovery" below). `warn` is logged only.

### 2. gRPC RPC — `GetSyncStatus`

Returns the axis matrix as a proto. Lives alongside the existing `SubscribeReplayInfo` in `src/grpc/server.rs`. Useful for customer liveness probes. Streaming variant emits the same payload at the report cadence; defer until a customer asks.

### 3. One-shot CLI — `--reconcile-against-rpc <url>`

Boots normally, runs for a fixed window (default 200 slots), exits with a printed report:

```
RECONCILIATION REPORT
=====================
Window: slots 287891000..287891200 (200 slots, 80.4s wall)
Identity: shred_version=51713 (snapshot, gossip, observed all match)
Liveness: 4821 shreds/s avg, 2.1% prefilter discard, 99.4% FEC completion
Lag:      avg=1.2 slots, p99=3 slots, max=4
Correctness: 10 accounts sampled, 9 exact, 1 lamport-diff (race at t-2),
             0 owner/data/exec diffs
Verdict: PASS (correctness ≥95% match, no owner/data divergence)
```

This is the artifact `docs/stages.md` MS7 produces. The live periodic report and the one-shot audit are the same computation over different windows.

## Recovery decisions

The report doesn't just describe state; certain `fail` patterns map to recovery actions.

| Fail pattern | Action |
|---|---|
| Identity fail (shred_version drift) | Tear down, re-fetch snapshot, restart pipeline. Pre-fork state is unrecoverable. |
| Liveness fail (zero shreds for 30s) AND identity ok | Likely network/socket issue. Rebind TVU + re-resolve gossip peers; do NOT re-snapshot yet. |
| Coverage fail (>15% FEC loss over 1000 slots) | If sustained for 5 minutes, re-snapshot. Brief spikes are tolerated; the buffer absorbs them. |
| Correctness fail with liveness/lag/coverage all ok | Does NOT trigger re-snapshot. Means the SVM driver is buggy — re-snapshotting won't fix it. Flag the divergence and stop emitting on the bus until a human investigates. Silent wrong is worse than visibly stalled. |

The "stop emitting on correctness fail" choice is opinionated: customers consuming the gRPC stream would rather see a stall they can alarm on than wrong data they trust. If a customer pushes back on this, make it a CLI flag (`--correctness-fail=stall|continue`); default stall.

## Cross-references

- Architecture: `architecture.md` — where in the pipeline each signal originates.
- MS7 gate: `stages.md` row MS7 — the 5-account / 200-slot correctness check is the one-shot reconciliation report.
- Disconnect/snapshot interaction: see this doc plus the conversation around `shred_version`; the auto-resnapshot trigger lives here, the snapshot loader itself in `src/state/snapshot_loader.rs`.

## Action items

In priority order. Items 1–5 are roughly a day, 6–7 another half-day. Total fits inside MS7's slack and can ride along with the Linux-box gate-verification trip.

1. **Snapshot shred_version derivation.** Parse `genesis_config_hash` + `hard_forks` from the manifest in `src/state/snapshot_loader.rs`, recompute, refuse to start on mismatch with gossip-discovered value.
2. **Observed shred_version sampling.** Running modal counter in `src/shred/prefilter.rs` over the last 1000 accepted shreds. Surfaces mid-run drift.
3. **FEC completion counter.** In `src/shred/decode.rs`, distinguish "evicted because complete" from "evicted because timed out / displaced by `MAX_BUFFERED_SETS`."
4. **Bus lag accounting.** `broadcast::Receiver::recv` already returns `Lagged(n)`; aggregate per-subscriber inside the gRPC server.
5. **Metric registry.** A single `Arc<RwLock<Metrics>>` (or `arc_swap::ArcSwap<Metrics>` to match the planned hot-read pattern) holding all the counters above. No prometheus dep until a customer asks.
6. **`--reconcile-against-rpc <url>`.** New CLI flag. Polls RPC for the spot-check sample at report cadence on a tokio task in the existing `grpc::serve` runtime. Reuses `solana-rpc-client` already in the tree.
7. **`GetSyncStatus` gRPC.** Add to `proto/geyser.proto` as a BlockMachine extension (Yellowstone has no equivalent). Land alongside (5).

## Non-goals

- **`bank_hash` equivalent.** v0 explicitly skips canonical hash computation (see `stages.md` "v0 explicit stubs"). Reconciliation does account-by-account against RPC instead. Real `bank_hash` is post-hackathon.
- **Cross-validator agreement.** The report measures us-vs-RPC. It does not validate RPC itself; that's the operator's concern.
- **Continuous archival.** Live reports are log-only. The one-shot reconcile output isn't persisted unless `--reconcile-output <path>` writes it. Time-series customers should subscribe to streaming `GetSyncStatus`.
