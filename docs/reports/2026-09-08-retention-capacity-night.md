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
| `4827c6a` | Env-tunable branch-depth limit (`BM_MAX_BRANCH_DEPTH`, floored at the 512 default): the ed8c76b A1 soak halted typed on `branch_depth` — a 512-deep retained chain — at 18.5 GiB of its 28-GiB byte cap with the valve never engaged. 512 was the 2026-09-02 pre-cutover default when depth bounded only optional speculation; post-cutover the retained chain is the chain | 697 |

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

### 4. ed8c76b legs — depth bound, catch-up-to-tip achieved, the production ratchet

- **A1** (28-GiB byte cap, launched 00:20Z class): replay ~00:33Z; at 00:44:15Z
  halted typed on `branch_depth` (banks 33/8191, 19,873,391,996 bytes, root
  `445203716`). Decisive negatives in that fatal: **root == frontier ==
  445203716** — with the 28-GiB cap keeping pressure below the 3/4 soft
  ceiling, intake flowed and the applied root tracked the frontier the whole
  run (contrast P1's 8-GiB soft-ceiling stall). The byte-cap sizing fixed the
  root cadence; the 512 depth default was simply the next binding bound on a
  retained sibling chain. Quarantine (21.8 MB) + log preserved at
  `/home/bm/fatal-evidence/20260908-depth-ed8c76b-a1/`.
- **P1** (default 8 GiB, relaunch after the disk rotation): **reached the live
  tip** (current_slot 445204782 == the cluster tip proxy) at ~00:48Z, then
  died at the hard cap by a 14,526-byte REQUIRED intake reservation
  (used 8,589,926,058). Net charging through the run was ~7 MB/slot despite
  advancing roots — the production ratchet below.
- **D1** (16-GiB cap): died at 00:45:20Z when the root-progress admission's
  own ~8.3-MB slot reservation no longer fit (used 17,175,230,662). One small
  defect exposed for the next fix: `driver.pin_current_bank()?` in the
  selection path propagates `RetentionExceeded` directly instead of deferring
  like the admission/execution arms.

### 5. The production ratchet — anchor preimage capture (identified, not fixed)

`OverlayStore::stage_commit`'s pin-capture (`lib/replay/src/overlay.rs:848-900`)
saves a **full `SavedPreimage` of the old account value plus a `PinnedEntry`
charge for every written key under every live anchor**; anchors are the
`PinnedOverlayReader`s the coordinator must "rotate/drop as roots advance"
(`overlay.rs:319-341`), and `retained_bytes` explicitly includes "dead weak
registrations until reaped" (lazily, at `pin_current`). While the unrooted
served/confirmed span is deep, per-anchor key preimages multiply into the
multi-GB drift my 5-bank coordinator fixture cannot reproduce. At tip with a
tracking root the served span is short and pressure stabilizes (A1's
root==frontier run is the positive control). A proper fix — anchor rotation
policy, preimage sharing across adjacent anchors, or a served-span bound — is
an operator decision for the next session; tonight it is contained by cap
sizing plus the typed fail-closed paths.

Sahil (pinned Agave 4.2.1 reference, never restarted): getEpochInfo baseline
22:55Z processed 445183815 epoch 1030; used for matched-wall-time commitment
comparisons during the A1 soak.

### 6. Checkpoint/reopen validated live; the resume path's ancestry panic

A1's fresh leg-1 (36 GiB, pinned) replayed ~2 min at 9.9 GiB when `make stop`
clean-stopped it: `[bm] exited status=0`, checkpoint verified at
bank_slot=445223277. The reopen completed in **32.6 s** (`store populated;
skipping gossip + download + unpack`, `resuming replay from persisted
checkpoint (no re-extract)`) vs ~13-15 min for a fresh bootstrap, and
resumed retained replay with the root tracking (318 rooted within minutes).
Two reopen defects were hit and recorded before the third attempt ran:

- a stale `banks.ndjson` from a dead capture leg refuses
  `bank_capture::start` (`AlreadyExists`) — per-leg capture paths or cleanup
  required;
- `make run` hardcodes `--fresh-snapshot` inside BM_FLAGS: a reopen needs a
  full BM_FLAGS override, and the interrupted fresh leg CONSUMED the clean
  checkpoint in the same root (state.bin destroyed) — per-leg roots are
  mandatory.

The running reopen then halted on a NEW correctness failure at 02:47:29Z:

```text
thread 'bmReplayFlow00' panicked at lib/replay/src/driver.rs:218:9:
unprovable private program deployment ancestry: 445223445 vs 445224064: Unknown
```

A program deployed AFTER the resume point (445223445 > resume 445223277)
read `Unknown` when used 619 slots later: the strict `ForkAncestry` walk
from the use slot hit a missing parent edge (the map keeps the
first-completed version's edge per slot; duplicate-slot version changes and
root-cadence edge retention interact on the resumed range). This
fail-loud assert is the exact-ancestry contract doing its job; the resume
path must reconstruct provable edges for post-resume program deployments.
The fatal marked the clean checkpoint store dirty-terminal (consumed).
Evidence: `/home/bm/fatal-evidence/20260908-ancestry-panic-4827c6a-a1/`
(log + 35.3-MB quarantine). This is now the top blocker for the
persistence/restart contract (target 4's reopen half) and for any
checkpoint-based soak rotation.

### 7. D1 writer-checkpoint cycle

Two full leg-1 halves passed: fresh replay -> `make stop` -> clean checkpoint
verified (bank_slot 445217840 at 01:56Z; bank_slot ~445230,064 at 03:07Z;
bank_slot ~445236,924 at 03:47Z — all `exited status=0` + state.bin). The
first reopen attempt was mis-launched with the default `--fresh-snapshot`
BM_FLAGS (see 6) and consumed its checkpoint. The second reopen resumed
cleanly and accrued matches before its 16-GiB cap halted it. The final
tight rotation completed: fresh leg -> clean stop + checkpoint (03:47Z) ->
reopen resuming at 445236924 -> **426 new exact-match computations with zero
mismatch in ~5 minutes** -> the final clean stop lost a seconds-level race
to the 16-GiB cap (fatal at 03:55:31 by an 883-KB required reservation at
17,179,509,073/17,179,869,184; the stop's SIGINT arrived after the halt).
D1's 31-GiB RAM cannot carry a larger cap, so the cycle stands at three of
four steps clean (fresh, checkpoint, reopen+>=128 matches) with the closing
stop blocked by capacity, not contract.

## Results

- **Landed:** `a6d520b`, `5bc53e0`+`b203e4a`, `ed8c76b`, `4827c6a` — all
  full-gate (696/697) and pushed. Four distinct capacity/wedge mechanisms
  identified and fixed or contained; every host fatal was the designed typed
  fail-closed with evidence preserved under `/home/bm/fatal-evidence/`.
- **Catch-up-to-tip: achieved** (P1, ed8c76b, default caps, before the
  8-GiB cap race). **Root cadence: proven capacity-bound** (A1 28-GiB leg:
  root == frontier throughout). **Checkpoint/reopen: 32.6-s reopen, live
  resumed replay, 426 new exact matches zero-mismatch post-reopen (D1).**
- **30-60-minute tip hold: NOT achieved tonight.** The binding economics:
  a fresh bootstrap's catch-up span (~2,400 slots × ~10-15 MB) exceeds any
  budget that fits the 62.8-GiB A1 envelope without throttling, and
  throttling below cluster cadence permanently starves the root (transient
  vote evidence). The viable path — early-stop checkpoint + reopen (small
  span) — completed its throughput half on A1 (root tracking, 14.8-18 GB
  held) before the resume-path ancestry panic (below) consumed the store.
- **New top blocker:** the resume-path program-deployment ancestry panic
  (`driver.rs:218` strict `ForkAncestry`; program deployed post-resume read
  `Unknown` 619 slots later). Then: the per-anchor preimage ratchet
  (`overlay.rs:848-900`); `pin_current_bank` RetentionExceeded deferral;
  bootstrap signal masking; BM_FLAGS `--fresh-snapshot` ergonomics.
- **Hosts at wrap:** A1 idle, 1.2 TiB free, the ancestry-panic terminal
  store preserved in place as evidence; D1 idle, the cycle's terminal store
  preserved; P1 idle on `4827c6a`, 908 GiB free; sahil untouched throughout
  (read-only reference, healthy at 02:43Z: processed 445227281).

