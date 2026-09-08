# Retention-Capacity Night: High-Water Deferral, Root-Progress Valve, Host Rotations

## Scope and authorization

Operator-selected all-night session: land the retained-capacity fix from the
2026-09-08 night handoff, run the P1 canary, A1 soak (goal: 30-60 minutes
continuously at tip, "at tip" = the code's caught-up band, lag <= 50 slots per
`CAUGHT_UP_LAG_SLOTS`), D1 writer-checkpoint cycle, with sahil as the read-only
parity reference. Fix-forward on faced failures; parallel lanes; wise peer
rotation (last good peer re-captured on P1; A1 rotated off slow peers under an
explicit operator directive). This report owns the session evidence.

## Revisions (all pushed, full local `make gate` each)

| Rev | Change | Gate |
|---|---|---|
| `a6d520b4` | High-water deferral replaces the near-cap typed fatal in `run_speculative_step`; `BM_MAX_RETAINED_BYTES` env-tunable (default 8 GiB unchanged); `bm_replay_retained_limit` gauge; sustained-wedge fatal (180s: at high water, applied root static, bytes not falling); coordinator regression (shrunken live budget: `apply_root` + retire strictly releases `retained_bytes`; deferral; resume) | 696 |
| `5bc53e0` + `b203e4a` | Root-progress admission: at high water selection continues restricted to children of the vendored-HSF best head (blanket deferral had closed the drain valve — root evidence flows through vote-account states in newly frozen banks). `b203e4a` adds a clippy allow `5bc53e0` alone missed (clippy `-D warnings` on the 9-arg selection signature) | 696 / 697 |
| `ed8c76b` | Admission valve: at high water at most ONE root-progress slot per applied-root advance — b203e4a's unrestricted root-progress admission raced the writer to the cap. Unit tests for the valve contract | 697 |

## Faced failures and diagnoses (chronological)

### 1. a6d520b P1 canary — the blanket-deferral wedge (as designed)

Launch 22:43:57Z (pid 99847), pinned-fast-peer bootstrap not yet used (serving
host 185.189.45.78:8899 saturated: 120 GB streamed+extracted ~73s; watchdog
dropped one 46-KBps peer). Snapshot full `445155823` + incremental `445181832`.
Replay from ~22:52Z: 152 computed = matched, zero mismatch, roots applying.

At 22:59:29Z used crossed the 3/4 soft ceiling (optional intake refused,
`required=false`, the 2026-09-07 headroom machinery working), then crossed the
15/16 high water (8072498695 >= 8053063680). Blanket deferral stopped ALL
execution; `identity_rooted_total` froze at 143; `bm_replay_retained_bytes`
pinned at exactly 8072498695 for minutes; the 180s guard halted typed-fail-closed
at 23:02:09Z:

```text
observer feed failed; checkpoint refused error=frozen retention cannot admit
root-progress work (retained_wedge): banks 33/8191, retained bytes 8072498695,
root Some((445183974, ...))
```

Diagnosis: `observe_bank_roots` (commitment.rs) is fed by vote-account root
states captured through **newly frozen banks** (`select_processed_bank` ->
`shadow.bank_roots` -> `observe_bank_roots`). Stopping execution stopped the
root's evidence; the newest tally sat 729 slots above the applied root;
nothing retired. The quarantine artifact (`fatal-evidence-slot-445183974.txt`,
hot index 0, delta live 51276/tombstones 4549) shows the delta index is NOT
the 8-GiB holder; the unrooted frontier-to-root span is. Preserved at
`/home/bm/fatal-evidence/20260908-wedge-a6d520b-p1/` (store removed after
extraction; P1 hit ENOSPC with three run roots — see rotations).

### 2. b203e4a P1 canary — writer starved at the cap

Launch 23:36:19Z after the peer rotation below; replay ~23:49Z; fatal at
23:50:43Z after ~171 frozen banks:

```text
observer feed failed; checkpoint refused error=observer root validation:
retained account budget exceeded: requested 11315712, used 8587055697,
limit 8589934592
```

Root-progress admission kept admitting best-head children (~11 MB each,
reserved against the hard limit) faster than roots applied, until the writer's
own REQUIRED root-application reservation lost the last bytes. Note: the
`restricted to root-progress` debug line never appeared because the launch
RUST_LOG left `bm_replay::feed` at INFO (fixed in the ed8c76b launches).
Bank-capture correctly refused to claim an incomplete window on the fatal
shutdown. Store removed after evidence extraction (disk pressure); log
preserved at `/home/bm/fatal-evidence/20260908-enosdc-b203e4a-p1p/`.

### 3. b203e4a D1 leg — same race, 98 bytes from the cap

The D1 checkpoint-cycle leg died 23:56:06Z after ~2 min of replay:
`retained account budget exceeded: requested 569028, used 8589934494, limit
8589934592`. Log preserved at `/home/bm/fatal-evidence/20260908-caprace-b203e4a-d1/`;
store removed. (A1's b203e4a bootstrap was stopped before replay under the
operator's slow-peer rotation directive — it never reached this race.)

### Structural reading

During catch-up bm's computed supermajority root trails bm's frontier by the
catch-up lag (vote states in replayed banks reflect cluster roots as of that
slot's cluster time), so the retained budget must hold the whole unrooted
span: ~8-11 MB/slot effective. The 8-GiB default holds only ~800 slots —
below tonight's bootstrap lag (~2,200-2,500 slots), which is why every 8-GiB
leg reaches high water. The valve (ed8c76b) makes that state non-fatal
(parks at high water, root-gated cadence); closing the catch-up needs span
headroom, so A1 soaks with `BM_MAX_RETAINED_BYTES=30064771072` (28 GiB) and
D1 runs its cycle with 16 GiB, both under the operator's recorded env-tunable
decision (default unchanged).

## Peer rotation record

- Fast serving host identified from P1's a6d520b bootstrap:
  `EozXzcbmbvspyRnC7ZUfJ3s977Mhb7JxbojzzR1vfW5R @ 185.189.45.78:8899`
  (probe 58,614 KBps; served 120 GB in ~73s). Used as `--snapshot-peer` (with
  gossip fallback, not `--snapshot-peer-only`) for every rotation below.
- P1's first b203e4a launch drew a 2.97-MB/s stream (~11 h ETA); rotated to
  the pinned peer (188 MB/s) under the operator's rotation directive.
- A1's a6d520b bootstrap (19-23 MB/s, operator-flagged slow pool) was ended
  under the same directive: SIGINT sent first was NOT polled during the
  streaming bootstrap; SIGTERM also masked; a final SIGKILL to the exact
  verified pid ended the never-replayed, never-checkpointed bootstrap partial.
  This signal-masking during streaming bootstrap is a bm shutdown gap worth
  its own fix decision.
- P1 ENOSPC (three concurrent run roots, 0 bytes free at 23:2xZ): freed by
  removing the terminal/superseded stores' `ledger`/`snapshots` after copying
  the wedge quarantine artifact and logs to `/home/bm/fatal-evidence/`; 910 GiB
  free after.

## ed8c76b legs (in flight at report time)

- **P1 canary** (`night-ed8c76b-p1`, default 8-GiB cap): validates the valve —
  expected alive at high water with root-gated cadence, bounded bytes, zero
  mismatch; catch-up closure not expected on 12 vCPU.
- **A1 soak** (`night-ed8c76b-a1`, `BM_MAX_RETAINED_BYTES=28 GiB`, capture +
  debug): the 30-60-minute tip-hold attempt.
- **D1 cycle** (`night-ed8c76b-d1`, 16-GiB cap): fresh -> clean stop ->
  checkpoint verified -> one reopen -> >= 128 new exact matches -> clean stop.

Sahil (pinned Agave 4.2.1 reference, never restarted): getEpochInfo baseline
22:55Z processed 445183815 epoch 1030; used for matched-wall-time commitment
comparisons during the A1 soak.

## Results

(To be finalized at handoff.)
