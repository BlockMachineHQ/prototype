# Mainnet host run: Jito cold-start on the bounded slab/free-list delta (2026-07-03)

End-to-end host cold-start validating the `wip-storage` line on the Jito
ShredStream ingress path:

1. **Bounded slab/free-list delta** — replaces the append-only mmap delta (which
   grew unbounded → a 419 GB SIGBUS) with class-homogeneous slab segments + a
   sharded free-list index that recycles freed slots in place
   (`docs/design/bounded-slab-delta.md`).
2. **Base-index jump-table account-loss fix** — the `narrow` fix for accounts whose
   8-byte pubkey prefix spans a jump-block boundary
   (`docs/reports/2026-07-03-base-index-jump-table-account-loss.md`).

**Short answer: clean.** Wiped disk → *confirmed-tip, lag=0* replayer in **~20 min
total** (~14m43s bootstrap → store, then ~4m53s to close the gap), then held
`replay_lag_slots = 0` at the tip with **zero bank-hash mismatches** across 16 k+
consecutive slots.

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GiB RAM**, single
  virtual disk (`vda4`), no swap.
- **Ingress:** Jito ShredStream loopback — `jito-shredstream-proxy` forwarding
  mainnet shreds to `127.0.0.1:8001`; `bm --ingress jito --jito-bind 127.0.0.1:8001`,
  `GOSSIP_HOST=152.53.86.48:8002` (8001 is the proxy), gossip up for repair peers +
  `shred_version`.
- **State:** `~/.blockmachine/ledger/{extracted,shreds}` wiped → forces the
  network-fetch + parallel-spool bootstrap. Launched via `/tmp/start-bm-jito.sh` in
  tmux session `bmjito`, redirected to `/tmp/bm-jito.log`.
- **Build:** `wip-storage` @ `0141f28` (`cargo run -p bm --release`).
- **Clocks:** all times UTC.

## Bootstrap timeline

| Phase | Time (UTC) | Δ | Result |
| --- | --- | --- | --- |
| Launched (wiped disk) | 07:44:14 | t0 | |
| Consensus pair discovered | 07:44:35 | +21s | full `430427750`, discovery incremental `430478563`, **25 peers** |
| Full download + extract done, **freshest incremental re-resolved** | 07:55:13 | +10m38s | streamed at ~185 MB/s, extract kept pace (~760 MB/s); freshest incremental `430480163` |
| Base index built | 07:56:51 | +98s | **1,132,361,024 accounts** kept (1,147,233,806 scattered), **476,280 append-vecs**, `bank_slot = 430480163` |
| Store ready | 07:58:53 | | `bank_slot = 430480163`, 1.13 B accounts |
| Bank-hash self-check **PASSED** + hand-off | 07:58:57 | **+14m43s** | `bank_hash = 9gFLzefNVBCFm7TC6UvkKMFKjyn3YSz32btLdVhnMDC5`; spool seed **2,135 slots** |
| Replay caught up (`lag ≤ 50`) | 08:03:51 | **+~20 min** | `catchup_seconds = 293s`, caught at `lag = 30`, peak lag only **675 slots** |

## Steady state

- Held `replay_lag_slots = 0` at the confirmed tip for **1h+**, pacing the cluster
  (`replay_slots_per_sec ≈ 2.5 ≈ tip_slots_per_sec`).
- **`bankhash_mismatched = 0`** across **16,986** oracle-reconciled slots (and
  counting) — the bounded delta and the jump-table `narrow` fix are bit-faithful.
- Repair healthy (3.1 k verified peers, 0 request errors, `frontier_stall_secs ≈ 0`).

## Observability fix prompted by this run

The dashboard flashed **"ETA to tip: ∞ years"** while *caught up at the tip*. Root
cause: `bm_catchup_eta_seconds` (`lib/replay/src/feed.rs`) only zeroed at `lag == 0`,
but "caught up" is `lag <= CAUGHT_UP_LAG_SLOTS` (50). Sitting in the normal
confirmation-gated band behind the live/unconfirmed tip, plus one cluster-faster
interval (`closing_rate ≤ 0`), yielded `+Inf`. Fixed to read `0` anywhere inside the
caught-up band; `+Inf` is reserved for genuinely falling behind. The "Replay slots/s"
HERO panel was also retuned to color on *keeping cluster pace* (green ≥ 2.4) instead
of *closing a cold-start gap* (was green ≥ 3.0), which showed red at a healthy ~2.5.

## Notes

- Total wipe→live (~20 min) is faster than the 2026-06-29 turbine run (~40 min),
  chiefly because the full download landed at ~185 MB/s here vs ~91–94 MB/s there —
  acquisition is download-bound and the extract overlaps it fully.
- Peak catch-up lag was only 675 slots because the freshest-incremental re-resolve
  landed replay ~2 k slots below the tip; the spool seed (2,135 slots) covered most
  of the gap before repair took over.
</content>
</invoke>
