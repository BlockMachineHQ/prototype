# Observer-profile validation on the reference host (sahil)

> Status: **restart path closed by evidence** — leg-3 (Yellowstone loaded)
> and leg-4 (Yellowstone removed by operator decision) were both
> hard-killed at ~90% of accounts-index generation; the kernel's
> `memory.events` for the user slice records `oom_kill 2` (leg-2 + leg-4),
> proving the OOM-killer cause and ruling out Yellowstone. See item 6.
> This is the gate-1 evidence document for the deterministic zero-stake
> no-voting observer profile (docs/design/agave-observer-bank-parity.md,
> "Parity contract").

## Host and binary

- `sahil-server`, 16 vCPU, 64 GB RAM, 2 TB disk (borrowed external host,
  operator-provided 2026-08-31).
- Agave `4.2.1 (src:c4b48df9)` — **upstream**, not the bm fork `3e51643`.
  The fork's only delta is the Bank-free `shred::recover` export, a
  library-surface addition with no validator-behavior effect; recorded as a
  provenance note, not a deviation. Gate-1 may require a fork-rev rebuild
  for the final matched-window runs.
- Launch: `--no-voting --no-xdp --no-port-check`, gossip entrypoints,
  private RPC :8100, Yellowstone geyser :8101 (config `~/yellowstone.json`,
  an external consumer reattaches after restarts), identity
  `TRoVPcwgGaXT8PeuN2KT6t1YFH3nKQEssd7RGgKCgXx`, ledger
  `~/.agave/ledger`, `RUST_LOG="info,solana_metrics=off"`.
- Leg-1 ran 06:14:57Z→15:36Z with `--log -` into a tmux pane (history
  flooded by Yellowstone contact-info replay — per-slot `bank frozen` lines
  unrecoverable for leg 1). Leg-2 relaunched 15:37Z with
  `--log ~/observer/leg2.log` (launcher `~/observer/run-agave-leg2.sh`).

## Empirical profile evidence

1. **Leader-schedule absence (propagation vacuity).** `getLeaderSchedule`
   filtered by the node identity returns `{}` for the current epoch: the
   identity leads zero slots, so `progress_map`'s `is_leader_slot` is
   always false and the propagation precondition is vacuous — the design's
   required empirical check.
2. **No Tower persistence on clean `--no-voting` exit.** After the leg-1
   SIGTERM (clean exit, 15:36:21Z), no `tower.bin` or any tower artifact
   exists in the ledger. Fresh-Tower-per-leg is therefore trivially
   satisfied across clean restarts on this binary; the design's
   "persisted Tower even when not voting" concern does not materialize
   here. Leg-2's boot log captures the tower create path (below).
3. **Processed/confirmed publication (leg 1).** RPC `getSlot` at ~250 ms:
   processed and confirmed advance in lockstep at cluster cadence
   (≈3.4 slots/s during catch-up), finalized trailing 32 slots. The poller
   (`~/observer/slot_transitions.ndjson`, tmux `poll`) records the
   transition sequence including the restart gap.
4. **Restart discipline (leg 2).** Clean stop at 15:36:21Z; relaunch
   15:37:00Z chose a fresh snapshot fetch (463 MB incremental from a
   gossip peer) + full storage rebuild rather than ledger-only catch-up —
   the standard Agave restart path; zero collisions reported throughout
   the rebuild (456,072 storage slots). At 19:13:36Z, ~90% through
   accounts-index generation (417,293/456,072), the process **died without
   any log line** — a hard-kill signature consistent with the OOM killer
   (the same host's morning steady-state RSS was 46.5 GiB of 64 GiB, and
   Yellowstone consumers were attached during index build; kernel logs are
   not readable by this user, so OOM remains the unproven prime
   suspect). The full log is preserved as
   `~/observer/leg2-died-at-index-417k.log`. A leg-3 retry with the same
   launcher started 19:49:09Z and completes unattended; if it dies at the
   same point, the finding stands that **the observer profile's restart
   path does not fit a 64-GB-class host with Yellowstone loaded** — an
   operator-relevant constraint for the matched-window node-tier runs
   (and an independent data point for the design's memory-envelope gate).
5. **No Alpenglow crossing.** The pinned source asserts pre-Alpenglow in
   `handle_votable_bank`; no such failure appeared in any leg.
6. **The restart path is OOM-closed on 64 GB, Yellowstone-independent
   (2026-09-01).** Leg-3 (same launcher, Yellowstone still loaded) was
   stopped by operator decision at 21:46Z during storage rebuild
   (247k/456k slots; log preserved as
   `~/observer/leg3-partial-20260831T2146Z.log`). Leg-4 relaunched 21:49Z
   **without the geyser plugin** (launcher `run-agave-leg4.sh`, log
   `leg4.log`): fresh full-snapshot download (~120 GB), storage rebuild
   completed (445,318 storages, 0 collisions), then accounts-index
   generation died silently at **407,093/445,318 (~91.4%) at 02:56:31Z**
   — the same phase and progress band as leg-2's 417,293/456,072. Host
   memory at the next sample: ~60 GB free, RSS gone. Decisive evidence:
   `/sys/fs/cgroup/user.slice/user-1001.slice/memory.events` shows
   `oom_kill 2` (the two legs), while every user-level `memory.max` is
   `max` (no cgroup limit) — the kills were global kernel OOM decisions
   during index generation, not Yellowstone memory and not a cgroup
   ceiling. Kernel logs remain unreadable for this user; the cgroup
   counter is the authoritative record. Consequence: a fresh-snapshot
   restart of this observer profile does not fit a 64-GB-class host —
   the matched-window reference needs an operator decision (larger host,
   a pre-built ledger leg that never restarts, or a smaller/incremental
   snapshot path). Recorded against design open gate 1.

## Artifacts

- `~/observer/slot_transitions.ndjson` — 250 ms poller trace (processed /
  confirmed / finalized). NOTE: the file was truncated at the leg-2
  launcher (it begins 15:35:49Z); leg-1 rows covering the morning window
  are lost.
- `~/observer/leg2.log` — file-logged leg-2/leg-3 (snapshot fetch, rebuild,
  and the replay-phase evidence once it starts);
  `~/observer/leg2-died-at-index-417k.log` preserves the leg-2 hard kill;
  `~/observer/leg4.log` and `run-agave-leg4.sh` preserve leg-4 (no
  Yellowstone); `~/observer/leg3-partial-20260831T2146Z.log` preserves the
  operator-stopped leg-3.
- `~/observer/run-agave-leg2.sh` — leg-2 launcher (provenance).
- Trace tooling: `lib/parity::trace` (poller normalization, `bank frozen`
  parsing, sequence diff).

## Limitations

- Poll-granularity transitions (250 ms) may miss sub-interval processed
  switches; the per-slot authoritative record is the `bank frozen` log
  line (slot → bank hash), with commitment levels joined from the poller.
- Windows do not overlap the bm-side baseline captured earlier the same
  day (bm window 12:49→13:35Z; reference leg 1 pane-trace lost, leg 2
  boots after 15:37Z), so slot-level bm-vs-reference comparison is
  deferred to the matched-window node-tier runs (Phases 3-5).
- Stake-0 verification is indirect (leader-schedule absence + no vote
  transmission with `--no-voting`); an explicit stake lookup was not
  performed.
