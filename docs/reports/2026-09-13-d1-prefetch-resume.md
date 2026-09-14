# D1 explicit preparation resume — 2026-09-13

Operator reported completing `make stop` and requested same-store resume with
the preparation and diagnostic settings discussed after read-only root inspection.

## Stop verification

At15:01UTC no bm process remained. `/home/bm/prototype` was clean on
`64731171fa615777ec7bace273a0477c2c78f19f`. The operator's tmux stop output
reported clean checkpoint verification; the run log recorded clean exit at
14:59:52UTC, bank slot446727345, followed by `[bm] exited status=0`.
The database metadata listing contained no dirty or temporary state marker.
Checkpoint `/home/bm/.blockmachine/ledger/extracted/db/state.bin` SHA256:
`69996ad4ce52ebe6ac46a4beacda1cdc5dec48a68b98213408bfddb973ac9ff1`.
Prelaunch binary SHA256:
`4d90b6960c65f783c33a49e2a65e437311036f452926d9c76ea97e288abafa36`.

## Launch

Working directory `/home/bm/prototype`, tmux `bm-base-io-4:3` (`root-prefetch`):

```sh
env PATH=/home/bm/.cargo/bin:$PATH \
  BM_INDEX_PREFETCH_BYTES=134217728 \
  BM_BASE_PREFETCH_BYTES=134217728 \
  BM_REPLAY_WAIT_ATTRIBUTION=1 \
  make run READ_CACHE_BYTES=4026531840
```

An initial detached command window exited without producing a new run log or
bm process; its error output was not retained. Relaunch used a persistent shell
pane and explicit Cargo PATH. `make run` completed its locked release build in
2.55s and started PID1092630 at15:04:26UTC. Log:
`/home/bm/.blockmachine/logs/bm-20260913T150426Z.log`.
Normal ledger, snapshots, ingress and endpoints were retained; no fresh snapshot.
Index128MiB + payload128MiB + account cache3.75GiB total4GiB configured budgets.

## Verification and handoff

Both explicit preparation enable messages logged their134217728-byte budgets.
The process environment independently confirmed all three settings, and argv
confirmed `--read-cache-bytes 4026531840`. Resume restored slot446727345;
driver ready at15:05:50UTC. Executable path is
`/home/bm/prototype/target/release/bm`.

At15:07:05UTC PID1092630 remained live, selected446727475,99 roots applied.
Flush commit/service/hot-handoff/cleanup/lock and barrier/ack timing counters
were emitting. Mismatches0 and flush errors0; inherited oracle age-outs remained21.
These startup observations establish successful resume and active instrumentation,
not a warmed throughput comparison or catch-up acceptance. The run remains live
for the operator's root investigation.
