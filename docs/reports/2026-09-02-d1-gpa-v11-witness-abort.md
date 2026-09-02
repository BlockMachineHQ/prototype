# D1 GPA schema-v11 witness abort handoff

**Date:** 2026-09-02  
**Revision:** `58152bf` (`fix(snapshot): build owner indexes during merge`)  
**Host:** `bm-eu-d1`  
**Run path:** `/home/bm/bm/gpa-v11-stage-a`  
**Process at handoff:** PID `4136723`

## Purpose

This fresh schema-v11 run validated the extraction-time owner-index locality
fix and then entered the optional `--gpa-seed-cross-check` witness. The witness
runs the legacy unindexed stake/vote owner scan and compares its full live
account map and tombstone set with the new indexed seed. It is acceptance
evidence only; it is not the steady-state GPA query path.

## Launch

The run used the fresh snapshot path, Jito shred ingress, loopback RPC/stream,
and the cross-check flag:

```text
target/release/bm --fresh-snapshot --ingress jito \
  --ledger-dir /home/bm/bm/gpa-v11-stage-a/store/ledger \
  --snapshot-archives-dir /home/bm/bm/gpa-v11-stage-a/store/snapshots \
  --gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 \
  --repair-port 9001 --metrics-bind 0.0.0.0:9100 \
  --rpc-bind 127.0.0.1:8100 --stream-bind 127.0.0.1:8101 \
  --shred-ram-slots 2048 --shred-ram-bytes 2147483648 \
  --read-cache-bytes 4294967296 --gpa-seed-cross-check
```

The streaming-fetch path retained no snapshot archive; the snapshots directory
was 4 KiB at handoff.

## Observations

- Launch began at approximately `2026-09-02T10:27:38Z`.
- Owner-index convergence completed at `2026-09-02T10:43:05Z`.
- The snapshot winner merge completed in 119 seconds.
- Stake owner index: `1,432,111` entries, `Kept`, 21 ms validation.
- Vote owner index: `6,854` entries, `Kept`, 0 ms validation.
- Canonical owner files existed before store open.
- Manifest replay stake cache restored with `1,433,647` captured accounts,
  `1,410,863` stake accounts, `6,851` vote accounts, and zero capture-location
  fallbacks.
- Shred ingest continued around 3.2 slots/s while replay initialization waited
  on the legacy witness. No RPC listener opened; only metrics port `9100` was
  listening.
- No fatal, store/flush failure, cross-check mismatch, or prefetch fault was
  observed. `prefetch_faults` remained zero.

The legacy witness did not emit a progress counter. Physical reads and RSS were
the bounded external progress and risk signals:

| Elapsed | Physical reads | RSS | Notes |
|---|---:|---:|---|
| 3h00m | 1.84 TiB | 22.3 GiB / 71.0% | witness active |
| 4h33m | 2.78 TiB | 24.4 GiB / 77.7% | backlog still growing |
| 4h55m | 3.01 TiB | about 25.0 GiB / 79.9% | no completion marker |

At the final observation the shred window reported about 50,000 incomplete
slots, around 2,000 complete slots, zero promotions, and a 2 GiB resident
window cap. RSS had risen roughly 1.4 GiB/hour as the bootstrap spool grew,
leaving only several hours of estimated memory-envelope runway if that slope
continued.

## Operator decision and disposition

The operator explicitly chose to land Stage B before the clean schema-v11
cycle completed and to abort this witness in favor of a fresh Stage-B run.
The fresh run omits `--gpa-seed-cross-check` so RPC can start after bootstrap.

The next session must:

1. If PID `4136723` is still running, signal it; if the non-polling scan ignores
   `SIGTERM`, use `SIGKILL` as authorized. If it already exited without a clean
   checkpoint, proceed with the same terminal-store disposition.
2. Treat `/home/bm/bm/gpa-v11-stage-a/store` as terminal after interruption;
   never reopen it.
3. Preserve `/home/bm/bm/gpa-v11-stage-a/logs` as this run's evidence and
   delete only `store/` before the fresh run.

The uncompleted indexed-vs-legacy seed equality witness is explicitly forgone
for this run. Local store tests remain the available equality evidence. The
clean schema-v11 exact-match/stop/reopen cycle remains an open acceptance item
and moves to the fresh Stage-B run; this report does not claim that gate passed.
