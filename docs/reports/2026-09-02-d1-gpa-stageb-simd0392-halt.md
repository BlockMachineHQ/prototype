# D1 GPA Stage-B fresh run halted by active SIMD-0392

**Date:** 2026-09-02
**Revision:** `7f0638d` (`docs: record GPA Stage B landing`, origin `v0.1-gpa`)
**Host:** `bm-eu-d1`
**Run path:** `/home/bm/bm/gpa-v11-stage-b`
**Log:** `logs/bm-20260902T194546Z.log`
**Process:** PID `4188503`, exited `101` (fail-loud panic)

## Purpose

Execute the operator-approved 2026-09-02 plan: dispose of the aborted Stage-A
witness run, deploy Stage B, and complete the fresh Stage-B validation run plus
the clean schema-v11 cycle before the 2026-09-05 Jito ShredStream shutdown.

## Actions taken

- The Stage-A witness had already exited (`[bm] exited status=137`, explicit
  `SIGKILL`; no OOM in the kernel log; no clean checkpoint). Its `store/`
  (576 GiB) was deleted as terminal; `logs/` preserved per the abort report.
- Source synced to `/home/bm/bm/gpa-v11-stage-b/src` (no `.git`/`target`),
  release-locked build green in 4m34s.
- Launch at `2026-09-02T19:45:46Z` in tmux session `gpa-v11-stage-b`: the
  approved fresh-snapshot command minus `--gpa-seed-cross-check`, loopback
  RPC/stream.
- Run-dir scripts `launch.sh`/`stop.sh` mirror the operator Makefile run/stop
  patterns (exact-binary `SIGINT`, checkpoint verification).

## Bootstrap (all healthy)

- Full snapshot streamed from a gossip peer at 74 MB/s (slower than the
  Stage-A morning peer); ~33 minutes launch to store ready.
- Base index: `1,165,458,026` kept accounts, `451,504`+ append-vecs.
- Owner indexes converged before store open: Stake `Kept`, Vote `Kept`,
  owners 2, pruned 0, 19 ms — the merge-time owner-index build reproduced on
  this run.
- Snapshot store ready at `bank_slot 443785056`; leader schedule epoch 1027;
  phase 3 replay driver init; manifest stake cache restored
  (`1,432,406` captured accounts, zero fallbacks).
- No fatal, prefetch fault, or store failure during bootstrap.

## Halt

At approximately `2026-09-02T20:19:00Z` the process panicked at
`lib/replay/src/driver.rs:813`:

```text
a 4.2.1 reward-semantics feature is active in the snapshot epoch, but bm has
not ported its partitioned-reward adjustment and collector accounting;
refusing instead of reconstructing a different reward plan
```

The guard (`lib/replay/src/features.rs:20`, `active_unported_reward_feature`)
tripped on `relax_post_exec_min_balance_check` — the recorded SIMD-0392 gate.
Feature activation was reconstructed from the snapshot's durable feature
accounts:

- The Stage-A witness snapshot (`bank_slot 443676151`, extracted 10:43Z the
  same day) passed this guard: the feature was then inactive.
- This run's snapshot (`bank_slot 443785056`) reports it active.

**The feature's activation stamp is therefore in `(443676151, 443785056]` —
SIMD-0392 took effect on mainnet between the two runs.** Every future fresh
mainnet snapshot will trip the same guard until the reward-adjustment port
lands. This is the designed fail-closed refusal, not a regression.

Cross-reference: the sibling `v0.1-spec-replay` line hit the same activation
overnight and clean-halted both its runs at the epoch-1027 boundary
(`443664000`); its
[epoch-1027 clean-halt report](2026-09-02-epoch-1027-simd-0392-clean-halt.md)
pins the boundary semantics, landed the partitioned-reward port (`21f4570`),
reclassified the remaining reward guard to `custom_commission_collector`
(absent on mainnet), and live-accepted the epoch-1027 crossing on P1 with
zero mismatch through all 375 partitions. The stage-A snapshot passing this
run's guard while replaying past the boundary is consistent: its snapshot
predated the activation-account stamp, and replay never crossed the boundary
slot.

The epoch-1028 boundary (slot `443808000`) is where the partitioned-reward
semantics take effect for replay; a pre-activation snapshot would replay
correctly only up to that slot, where the boundary machinery would refuse the
unported transition.

## Archive search (read-only)

A pre-activation snapshot archive would unblock the cycle without the port.
bm can consume one directly (`find_archive` in `--snapshot-archives-dir`,
`bin/bm/src/main.rs:228`). No archive exists on any operator resource:

- `bm-eu-d1`: full-disk search, none (streaming fetch never lands an archive;
  the run's snapshots directory is empty).
- `bm-eu-a1`: full-disk search, none; its 533 GiB `.blockmachine` store is a
  pre-v11 extraction (schema-incompatible regardless) and `phase0-capture`
  holds only metrics/decoded-shred captures.
- `bm-eu-f1`: full-disk search, none.

## Disposition

- The 529 GiB store at `gpa-v11-stage-b/store/ledger` has no
  `state.bin`/checkpoint: it is interrupted and terminal under the
  clean-only reuse rule and must not be reopened. Its deletion is a separate
  operator action (not yet performed; 428 GiB remain free).
- `logs/` and the run scripts are preserved as this run's evidence.
- The clean schema-v11 acceptance cycle remains open and is now blocked on
  the SIMD-0392 port (or an operator-provided pre-activation archive).
- Because the port cannot land before 2026-09-05, any future validation run
  also requires a post-Jito ingress source (blocker 7 / INGRESS).

## Immediate consequences for the tracker

- SIMD-0392 moves from Guarded to an active blocker on the critical path of
  every future fresh-snapshot run, GPA or otherwise.
- The unported `custom_commission_collector` extension (COMMISSION row)
  becomes load-bearing at the same epoch boundary and is likely in the same
  port scope; exact scope must be pinned against the Agave 4.2.1 fork before
  estimating.
