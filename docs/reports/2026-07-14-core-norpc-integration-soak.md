# wip-core-norpc integration basic soak (2026-07-14)

**Result:** PASS for the basic merge gate. The exact rebased combined build
(Phase-2 crash/oracle containment + the zero-RPC manifest-hook bootstrap) cold-started
from a wiped disk, caught up to the live tip, held tip stall-free, exited clean on
Ctrl+C, and warm-resumed without divergence. This is **not** the full `wip-core`
promotion matrix (no multi-hour hold, no repair-only excursion, no fault-injection
matrix); it is the gate for folding the zero-RPC line into `wip-core`.

## Build

- Branch `wip-core-norpc` @ `ee9b2b2` = `wip-core@8f851fb` + the three rebased
  `wip-norpc` commits (`590ac06` zero-RPC bootstrap, `b360400` lib/rpc + probe
  deletion, `a5bd616` terminal download progress) + `ee9b2b2` integration status
  and a test-only global-epoch reclamation serialization (no production change).
- Remote release SHA-256: `142d1ff01e16263b49c0149b1bd3222d03dfcae472a9f6678c022830f574bc39`.
- Host: `ssh snapshot`, Nuremberg 12-core / 31 GiB, no swap, agave 4.1.1 stack.
- Ingress: Jito ShredStream loopback (`127.0.0.1:8001`) + UDP repair; gossip on
  `152.53.86.48:8002`; metrics on the default `0.0.0.0:9100`; 512-slot checkpoint.
- Local gates before deploy: `cargo test --workspace --locked` (158 passed),
  `cargo build -p bm --release --locked`, focused `--no-deps` clippy on
  bm/bm-snapshot/bm-store, `cargo metadata --locked`, `git diff --check`.

## Cold bootstrap — zero RPC

Fresh network fetch (no local store). `bm` made **zero JSON-RPC calls**:

- Streamed the full snapshot from a gossip-discovered peer (`content_length ≈ 117 GB`,
  ~185 MB/s); the `.tar.zst` never landed on disk.
- The bank manifest was captured mid-stream and handed to the spool, which installed
  the leader schedule from the manifest's frozen epoch stakes — `snapshot_slot=432706687`,
  `snapshot_epoch=1001`, `epochs=[1001, 1002]`, `slot_pubkeys=864000` — and anchored the
  prefilter at the gossip vote-tip proxy. TVU bound on the Jito loopback; no TVU advertised.
- `bm_download_pct` reached 100 for both full and incremental at stream completion.
- `bm_sigverify_no_leader_total` accrued only during the bind-before-manifest startup
  window, then stopped once the manifest map installed.

## Catch-up and tip hold

Store landed at `bank_slot=432708587`; replay drove forward and reached `lag=0`
around slot `432714016`, pacing the cluster:

- At the tip: replay ~2.37–2.43 slots/s vs cluster ~2.33–2.55; `lag` 0–1.
- `frontier_stall_seconds ≈ 0` throughout — the fork-choice gate released every
  iteration (confirming votes arrive in the next blocks at the tip). This is the
  explicit contrast with the earlier Phase-2 Jito run, which started ~8.9k behind
  and confirmation-stalled at `432690360` with stall climbing past 2800 s.
- `mismatched=0`, `computed_unreconciled=0`, `prefetch_faults=0`, `flush_backlog=0`,
  `window_bytes=0`; COW generations published on the 512-slot interval
  (`durable_frontier = current − ~414`).

Throughput note: the W2 base read-cache hit rate sat at ~62% (vs the ~88% warm
record) because the cache was still filling over the short run; replay held tip
regardless. Not a gate blocker; leaves headroom.

## Clean Ctrl+C + warm resume

- Ctrl+C at the tip: the feed drained the last sealed slots, logged
  `store checkpoint persisted (clean exit) bank_slot=432714812`, and exited `rc=0`.
  The `meta/` directory carried **no `dirty` marker** — a clean generation.
- Restart reused the store: it went straight to phase 5 (no gossip/download/extract),
  logged `restored pending bank-hash oracle state pending=5 reconciled_frontier=432714811`,
  resumed at `current_slot=432714812`, and replayed `432714813…` with no bank-hash
  mismatch and no unreconciled age-out. It then re-caught up to the tip at
  ~4.6 slots/s.

## Evidence

Remote logs (preserved on the host):

- `/home/sol/logs/bm/core-norpc-build.log` (build + binary hash)
- `/home/sol/logs/bm/core-norpc-soak.log` (cold start → tip → clean exit → resume)
- `/home/sol/logs/bm/core-norpc-metrics.prom` (30 s scrape archive)
- `/home/sol/logs/bm/core-norpc-soak.exit` (tip-hold + clean-exit markers)

## Limits

Basic gate only. `mismatched=0` means among oracle-reconciled slots on this build
and slot range (`432708588 → 432714812+`, epoch 1001; the epoch boundary is not
crossed). The full `wip-core` promotion gates — multi-hour tip hold through spikes,
repair-only recovery after ingress loss, the persistence-step/Nth-write fault matrix,
and the deterministic suite in CI — remain outstanding.
