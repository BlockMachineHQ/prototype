# P1 native batch delivery deployment — 2026-09-20

## Decision and identity

Operator requested deployment and selected **P1 first**: commit/push the bounded
BM slice, inspect the existing run, stop from the unchanged checkout, pass the
exact-revision Linux gate, and resume the same store only after a verified clean
checkpoint with existing flags. A1's soak was preserved; A1 was not contacted.

- BM deployment: `223b1af90a600ecb06cb7f2324547c1d761acece`, committed and pushed to
  `BlockMachineHQ/prototype:bm-replay-root-cost-experiment`.
- Agave: `58e65ed9f3eec5653d62207b918cb00c2da26b7f`, already published and pinned.
- Implementation/local validation:
  [native delivery report](2026-09-20-ra23-native-batch-delivery.md).
- P1 checkout: `/home/bm/prototype`, clean at the deployment revision when the
  new executable was inspected at 14:01:53Z.

## Before and clean stop

13:48:47Z inspection found P1 clean at documentation head
`658a9c995dcffb6b8be79cf384a779f9036fce56`, with PID **180232** running the unchanged
checkout executable in tmux `0:1.1`. Running and checkout executable SHA-256:

```text
b8e9123ec984e4d6984400802ec9e8138de7ffabf7019c417cdb09d4156f6d2b
```

Old run log: `/home/bm/.blockmachine/logs/bm-20260920T064851Z.log`.
Flags matched Makefile defaults. Direct ingress advanced, phase was 9, mismatch
and flush-error counters were zero. The active store's dirty marker was expected
during mutation; it was not treated as a reusable checkpoint.

Host snapshot: 31 GiB RAM, no swap, about 13 GiB available; disk 597 GiB used,
369 GiB available. No host settings or packages were changed.

Created tmux session `ra23-deploy` and ran `make -C /home/bm/prototype stop` in a
separate login-shell window before pulling or building. Stop evidence:
`/home/bm/.blockmachine/logs/ra23-stop-20260920.txt`, ending `STOP_EXIT=0`.

The runtime persisted checkpoint **448749717** at **13:50:53.728359Z**, exited 0,
and `make stop` verified clean publication. Explicit follow-up checks found:

- no running bm process;
- `state.bin` present, 252,205,284 bytes;
- `meta/resume_checkpoint` present, four bytes;
- `delta/dirty` absent;
- `state.bin.tmp` absent.

The final old feed window at 13:50:46.553504Z reported:

```text
computed 100440 = matched 100062 + unreconciled 341 + computed-pending 37
mismatched 0; cluster-only 0; root 448749717; tip 448750235; lag 518
```

## Linux gate and resume

With no running bm and a clean worktree/store, pulled the checked-out task branch
using `git -C /home/bm/prototype pull --ff-only`, then asserted the exact deployment
SHA. Ran tmux-managed, login-shell `make -C /home/bm/prototype gate`.

Evidence: `/home/bm/.blockmachine/logs/ra23-gate-223b1af-20260920.txt`, ending
**`GATE_EXIT=0`** by the 13:55:32Z inspection. Formatting, all-target workspace
check, warnings-denied Clippy, release workspace tests, release build and profiling
selftests passed. Replay: **460 passed, three existing manual ignores**; shred:
**101 passed**; provenance: **eight passed**.

Rechecked checkout SHA/cleanliness and all clean checkpoint markers, then started
`make -C /home/bm/prototype run` in a login-shell tmux window.

| Handoff field | Value |
|---|---|
| Host | `bm-eu-p1` |
| Revision | `223b1af90a600ecb06cb7f2324547c1d761acece` |
| tmux | Session `ra23-deploy`, window `run`, pane `ra23-deploy:2.1` |
| PID | `389740` |
| Run log | `/home/bm/.blockmachine/logs/bm-20260920T135605Z.log` |
| Ledger | `/home/bm/.blockmachine/ledger` |
| Store | `/home/bm/.blockmachine/ledger/extracted/db` |
| Snapshots | `/home/bm/.blockmachine/snapshots` |

Flags, unchanged from the old run:

```text
--ingress jito
--ledger-dir /home/bm/.blockmachine/ledger
--snapshot-archives-dir /home/bm/.blockmachine/snapshots
--gossip-host 0.0.0.0:8002
--jito-bind 0.0.0.0:8001
--repair-port 9001
--metrics-bind 0.0.0.0:9100
--rpc-bind 0.0.0.0:8100
--stream-bind 0.0.0.0:8101
--shred-ram-slots 2048
--shred-ram-bytes 2147483648
--read-cache-bytes 4294967296
```

New running `/proc/389740/exe` and checkout binary match:

```text
4ac0a06ec345f7738f2b614e925f6b6c66ccf8582dfb8e04e4e289f7d88ea459
```

The run began at 13:56:05Z. Store reopen took **57,726 ms**, with 1,178,649,754
accounts reported. It resumed checkpoint 448749717 without extraction; replay
initialization completed through the subsequent gossip/ingest startup at
13:58:19Z/13:58:25Z. Reopen timing is evidence for this store/cache state, not a
performance comparison with earlier A1 restarts.

## Bounded live validation

The first new feed window, 13:58:36.423600Z, restored the same oracle accounting as
the final old window: matched 100062, computed 100440, unreconciled 341, pending 37.

At **14:01:53.797302Z**:

```text
computed 101161 = matched 100782 + unreconciled 343 + computed-pending 36
mismatched 0; cluster-only 0; confirmed-cluster-pending 0
current/applied slot 448750438; oracle-reconciled frontier 448750438
tip 448752738; lag 2300
```

Thus **720 additional exact matches** were observed, exceeding the bounded 128
match deployment gate. There were **two additional unreconciled age-outs**; this
does not close oracle coverage. Phase 9, zero overlay flush errors and zero shred
prefetch faults were observed. The full new run log through the final inspection
(about 1.66 MB) had no ERROR-level, panic, or process-exit lines.

Direct ingress advanced from 448752102 at 13:59:06Z to 448752598 at 14:01:16Z.
At the latter sample, retained bytes were 4,240,968,868; RSS was 22,692,668 KiB,
host available memory about 20 GiB, and no swap. These are bounded samples, not
sustained memory acceptance.

Lag rose across the stop/build/reopen interval and remained around 2.3k during
this short validation window. The final window reported replay 3.822 slots/s and
tip 3.788 slots/s; a single interval is not sustained catch-up headroom or a
matched-input performance comparison. Estimated-cost diagnostic warnings remain.

## Handoff

A final **14:05:01Z** pulse confirmed the same PID and clean checkout, phase 9,
advancing direct ingress (448753447), lag 2284, and zero mismatch/flush/prefetch
errors. Accounting was **101845 computed = 101463 matched + 348 unreconciled +
34 pending**: 1,401 additional matches and seven additional age-outs relative to
the restored baseline. Coverage attribution remains open.

P1 was left running in the tmux pane above for continued diagnostics. Deployment,
exact-revision Linux gate, clean-store resume and bounded exact-match validation
passed. A1 deployment, sustained performance/resource acceptance, full independent
parity, incident-specific closure and RA-1–RA-4 completion remain open.

Later documentation commits are not a reason to pull or rebuild P1 while this
executable is running. Any subsequent stop must use its unchanged checkout and
existing paths; reuse still requires a newly verified clean checkpoint.
