# Cold fresh-download + 8 h tip-hold soak (2026-07-15)

> **Gate-list correction (2026-07-15):** synchronized promotion documentation
> gate #10 also remained open. This report exercises the gate-#9 accounting
> format for exact artifact `d0717ec`; it is not an exact-candidate report for
> the later guarded epoch integration. `PASS` below applies to this run's cold
> bootstrap and tip-hold objectives, not completed promotion gates: #3 remained
> partial because the snapshot was trusted rather than verified and hold reported
> lag 1, #4 remained partial because no traffic spikes were injected, and #9
> only exercised the reporting format.

> **Prepend-only update (2026-07-15):** the "Limits" line below stating `main`
> stays unchanged was true at write time. `main` was subsequently
> fast-forwarded to this artifact under an explicit operator override — **not**
> by satisfying the wip→main gate matrix (#1/#2/#5/#8 still open; #3 partial).
> See PROGRESS.md "Promotion gates" and the changelog. The gate qualifications in
> this report are unchanged and remain the true bar.

**Result:** PASS for the cold-bootstrap and multi-hour tip-hold gates. The exact
`wip-core` artifact cold-started from a **wiped disk** — no local store — streamed
a full mainnet snapshot from a gossip-discovered peer, extracted and indexed it,
handed off to replay, caught up to the live tip, and then **held the tip stall-free
for ~7 h** until an 8 h `timeout` cap cleanly SIGINT-stopped it with a persisted
checkpoint and no dirty marker. Zero reconciled mismatches, zero prefetch faults,
zero buffered-slot drops, and zero fatal flags across the entire 27 MB log.

This upgrades the prior evidence for this same binary, which was **warm-resume
only** (see `2026-07-14-safe-core-cleanup-soak.md`). It is **not** the full `wip`→
`main` promotion matrix: no repair-only excursion, no fault-injection matrix, no
epoch-boundary crossing, and the snapshot is trusted, not cryptographically
verified (P0-5).

## Build

- Branch `wip-core` @ `188d8bb` (docs-only on top of implementation/host artifact
  `d0717ec`).
- Remote release binary SHA-256:
  `e4ffaf36de7261a87426189fff89dcc83964115f0871a9ceacbea8d8f4374b15` —
  bit-identical to the warm-soaked artifact.
- Host: `ssh snapshot`, Nuremberg 12-vCPU / 31 GiB, no swap, agave 4.1.1 stack
  (fork `bm-4.1-shred-exports`).
- Ingress: Jito ShredStream loopback (`127.0.0.1:8001`) + UDP repair; gossip on
  `152.53.86.48:8002`; metrics on the default `0.0.0.0:9100`; 512-slot checkpoint.
- Run env: `RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn`,
  `REPLAY_READ_CACHE_BYTES=8589934592` (8 GiB, this host's tuning override — the
  portable default is 4 GiB), `REPLAY_EXEC_THREADS=10`, `SHRED_RAM_SLOTS=8192`,
  `SHRED_RAM_BYTES=10737418240`; the retired prep/scheduler/harvest/DAG selectors
  unset (`scheduler=dataflow harvest=worker dag=worker prep=removed`).
- Cap: `timeout --signal=INT 8h` (graceful SIGINT so the cap fires a clean
  checkpoint, not a kill).

## Cold bootstrap — wiped disk, zero RPC

`~/.blockmachine/core-norpc/` was wiped before launch. `bm` made **zero JSON-RPC
calls** — gossip discovery only.

- `run_start=2026-07-14T08:02:48Z`. Phase 1 discovered peers and began streaming
  the full snapshot (`content_length ≈ 117.4 GB`); the `.tar.zst` never landed on
  disk.
- **Peer-retry churn 08:02 → 15:26.** The download bottleneck is peer upload
  speed: RPC peers do not honour HTTP Range, so a peer that stalled below the
  `SNAPSHOT_MIN_PEER_KBPS=2000` floor was aborted mid-stream and the next-ranked
  peer retried from byte 0 (nothing partial lands to resume from). Several peers
  dipped below floor and were dropped; each retry re-anchored the spool at the
  fresher incremental (`epochs` moved `[1001,1002]` → `[1002]` as the snapshot set
  advanced past the epoch boundary while we retried).
- **Good peer landed 15:26:25**, streaming full `full_slot=432832020` +
  incremental `432879361` (epoch 1002). Extract (decode/land/scatter) overlapped
  the download.
- **Base index built 16:19:05** — `bank_slot=432886663`, `scattered=1,148,794,941`,
  `kept=1,137,714,674`, `append_vecs=484,738`.
- Phase 2 leader schedule from frozen epoch stakes: `epoch=1002`,
  `vote_accounts=6830`, `vote_with_stake=714`, `total_stake=428929402211328408`.
- Phase 3 driver: **bank-hash self-check PASSED** at slot `432886663`
  (`bank_hash=GFgc5DjybR7VgRtqSaXBcttF7G8B2koTETkkS8pKQPDt`) — formula + lattice
  seed verified against the manifest.
- Phase 4/5 hand-off 16:19:13: spool seed harvested `5,378` slots.

Cold-start wall time for the *successful* attempt (good peer → replay hand-off):
15:26 → 16:19, ≈ 53 min of download + streaming extract + 256-shard base index.

## Catch-up and ~7 h tip hold

Replay started from the hand-off backlog (`replay_lag_slots=397` at the first
16:19:24 feed window) and caught up to the cluster tip, then paced it for the rest
of the run:

- At the tip: replay ~2.47 slots/s vs cluster ~2.47 slots/s; `replay_lag_slots`
  held at 1, `catchup_progress_ratio ≈ 0.9999`, `catchup_eta_seconds=0`.
- `frontier_stall_seconds ≈ 0` — the 52 % fork-choice gate released essentially
  every iteration (confirming votes arrive in the next blocks at the tip).
- `window_bytes=0`, `resident_slots` ~1, `prefetch_faults=0`, `insert_dropped=0`,
  `buffered_slots_dropped=0` throughout; COW generations published on the 512-slot
  interval (`durable_frontier = current − ~240`).
- Epoch 1002 for the entire run — the epoch boundary was **not** crossed.

## Clean 8 h-cap auto-stop

- `timeout --signal=INT 8h` fired SIGINT at 23:26:25 (logged `ctrl-c received`);
  the feed drained the last sealed slot, logged
  `store checkpoint persisted (clean exit) bank_slot=432949369`, and the process
  exited with `run_finish=2026-07-14T23:26:37Z`, `rc=124` (`124` = `timeout`
  reached its limit — a **scheduled clean stop**, not a crash). The `meta/`
  directory carried **no `dirty` marker**.

## Whole-run invariants (27 MB log)

- `bankhash_mismatched` — never nonzero.
- `shred_*prefetch_faults` — never nonzero.
- `buffered_slots_dropped` — never nonzero.
- `bm_fatal` / `ERROR` — zero.
- Substantive `WARN` (excluding startup `no_leader`, gossip `cluster_info`, and
  `solana_metrics`) — none.

## Exact final accounting

Terminal feed window (23:26:25):

- `bankhash_computed=62,697 = bankhash_matched/reconciled 62,680 +
  computed_unreconciled 16 + pending 1`; `cluster_only=0`; `mismatched=0`.
- `oracle_reconciled_frontier=432949368`, `durable_frontier=432949127`,
  executed `current_slot=432949369`.
- Replay slot range `432886664 → 432949369` (~62.7 k slots), epoch 1002.

## Dashboard

Grafana (bm-substrate), aligned to the successful bootstrap → auto-stop window
(2026-07-14 16:20 → 23:24 UTC):
<https://keenrocket2582.grafana.net/d/bm-substrate/137abfe?orgId=1&from=2026-07-14T16:20:01.577Z&to=2026-07-14T23:24:52.041Z&timezone=browser&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm&refresh=10s>

## Evidence

Remote logs (preserved on the host):

- `/home/sol/logs/bm/cold-soak-188d8bb.log` (cold start → tip → 8 h-cap clean exit)
- `/home/sol/logs/bm/cold-soak-188d8bb.exit` (`rc=124` auto-stop marker)
- `/tmp/start-cold-soak.sh` (launcher: build guard, cold-start guard, env,
  `SNAPSHOT_MIN_PEER_KBPS=2000`, `timeout --signal=INT 8h`)

## Limits

`mismatched=0` means **among oracle-reconciled slots** on this build, hardware,
and slot range (`432886664 → 432949369`, epoch 1002; P0-1). This soak advances the
`main` promotion matrix only on cold start (trusted, not verified — P0-5),
multi-hour tip hold, and exact-counter reporting. The remaining gates —
deterministic suite in CI, the persistence-step/Nth-write fault-injection matrix,
repair-only recovery after ingress loss, and epoch-boundary hygiene — remain
outstanding, and `main` stays unchanged.
