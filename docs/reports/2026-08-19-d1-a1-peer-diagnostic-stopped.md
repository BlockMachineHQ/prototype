# D1 A1-peer diagnostic stopped on disk projection

- **Date:** 2026-08-19 UTC
- **Host:** `bm-eu-d1`, 12 vCPU, 31 GiB RAM, no swap, 1007 GiB `/`
- **Build:** `snapshot-peer` code state `201923a` (`agave-4.2.1 @ 9069f8c` +
  pinned-peer flags); branch head at launch `ae4bcd0`
- **Binary SHA-256:** `98dd013b3097eca740ab179a54f2d85ef124f9ba1e228e84bcb529b43deeec9d`
- **Authorization:** the concretized 2026-08-19 phase record in `PROGRESS.md`
  under the active 2026-08-18 migration authorization
- **Launched:** 2026-08-19 10:40:00 UTC (tmux `a1-dev-201923a`)
- **Stopped:** 2026-08-19 10:49:34 UTC by operator-side signal per the recorded
  disk-projection stop condition
- **Result:** stopped during full-snapshot streaming extract at ~54.5%; no
  replay; no checkpoint; the fresh-path partial store is preserved and must not
  be reopened

## Timeline

| UTC | Event |
|---|---|
| 10:40:00 | Process start; gossip join; identity `3Bd2eVU9…`; shred version 50093 |
| 10:40:00 | Pinned-peer probe began: `--snapshot-peer 8vBnxc1L8…@152.53.162.73:8897 --snapshot-peer-only`, 1 candidate |
| 10:40:03 | Probe ok: full `snapshot-440149735-9ko9hpAC…`, incremental `440149735-440247335-58MohYnu…`, peers=1 (A1 only) |
| 10:40:04 | Throughput probe 150,243 KB/s; full streaming began (110,014,643,749 bytes) |
| 10:46:25 | F1 shred ingress confirmed live: prefilter tracking cluster tip `440250681 → 440250706` during download |
| 10:47–10:48 | Disk projection measured: extract lands directly under `extracted/db` at ~5× compressed size (~560 MB/s write rate); 212 GiB db at 45.5% → projected ~470–550 GiB final vs 162→153 GiB free |
| 10:49:2x | SIGTERM sent; process remained in graceful-shutdown extract |
| 10:49:34 | SIGKILL; process exited; disk stabilized at 92 GiB free |

## What the run established

1. **Pinned-peer bootstrap works end-to-end in production.** Discovery probed
   exactly one candidate (A1), resolved a compatible full+incremental pair
   deterministically, ranked A1 at ~150 MB/s, and streamed. No
   gossip-discovery fallback was exercised or needed.
2. **F1 Jito ingress is live** (2026-08-19): the spool prefilter tracked the
   cluster tip throughout the download window.
3. **A1 serves current mainnet snapshots and admits D1** on RPC 8897:
   full at slot 440,149,735, incremental through 440,247,335.

## Disk-capacity finding (the stop cause)

A fresh mainnet extract consumes ~5× the compressed archive size, written
directly into the final `extracted/db` (~560 MB/s during streaming extract).
Measured disk state after the stop:

| Path | Size | Status |
|---|---:|---|
| `/home/bm/.blockmachine` | 526 GiB | dirty 2026-08-16 store — never reopened |
| `/home/bm/runs/a1-dev-20260819` | 318 GiB | this run's partial extract — preserved, not reusable |
| `/home/bm/logs` | 9.3 GiB | historical |
| five source checkouts + `/home/bm/src` | ~13 GiB | historical + this run's build tree |
| Free | 92 GiB | — |

Two mainnet extracts (~500 GiB each) cannot coexist on the 1007 GiB disk. The
phase record's pre-launch projection ("hundreds of GB + 10%") was satisfied on
paper at 412 GiB free but was wrong about the extract multiplier; the true
requirement is ~550–600 GiB for a fresh extract beside the retained dirty
store. Any future fresh-snapshot bootstrap on D1 first requires an operator
disk decision (see below). The 2026-08-16 bootstrap fit only because the disk
was then mostly empty.

## Terminal state

- Process: dead (SIGKILL after SIGTERM did not interrupt the extract prompt
  enough with <5 minutes of disk headroom remaining).
- Store: partial, dirty, at the recorded fresh path
  `/home/bm/runs/a1-dev-20260819`; must not be reopened; disposal is an
  operator decision.
- Dirty 2026-08-16 store: untouched at `/home/bm/.blockmachine`.
- Firewall: unchanged; no firewall commands were run.
- Log: `/home/bm/logs/a1-dev-201923a.log` (tee'd copy preserved).
- No mismatched hashes, no replay, no oracle reconciliation occurred.

## Operator decisions requested

1. Disposal of the 318 GiB partial extract at `/home/bm/runs/a1-dev-20260819`
   (failed-run state; deletion frees space but is a D1 state change outside
   this record).
2. Retention versus disposal of the 526 GiB dirty 2026-08-16 store at
   `/home/bm/.blockmachine` — it can never be reopened, and its evidentiary
   value is captured in the 2026-08-16 reports; retaining it blocks every
   future fresh bootstrap on this disk.
3. Whether to relaunch this diagnostic on D1 after cleanup, or move it to a
   host with ≥700 GiB free.

These are decisions, not authorized work.
