# A1 completed entry-batch deployment

## Authorization and identity

Operator requested deployment and explicitly approved commit/push, a clean stop,
Linux gate, and same-clean-store resume on A1 with the existing flags. No store
repair/replacement, profiling, or host administration was performed.

- Previous BM: `155bf788f0810e4d2c503e4e634780c80f55d5d1`.
- Published/deployed BM: `ce19d97ebc8a5e6dbe2b89d9ef0527808a4c6ef8`.
- Agave: `c39d0733c7dcb8bb4802f1dedef515177d6c54d7`, unchanged.
- Branch: `bm-replay-root-cost-experiment`.
- Checkout: `/home/bm/prototype`.
- Deployed executable SHA-256:
  `645de0143df31274becb3f4f47db01c578aacefa14ad914d2e667d9e28a6cfe6`.

The [implementation report](2026-09-20-ra3-entry-batch-prerequisite.md) describes
the bounded decoder/feed change and native comparisons. This deployment preserves
batch boundaries; it does not change one-entry sanitation or scheduler delivery.
The local session date is September 20; all runtime timestamps below are the
host-reported **September 19 UTC** observations.

## Stop and Linux gate

At **20:37:03Z**, A1 was clean at `155bf78`; PID 2468582's running executable and
checkout binary both hashed to
`08afcf9e1b5d457497d6f7429385342c272dfc96a177327b3077092a2814fda9`.
Phase was 9, mismatches/flush error zero, frontier 448509067, lag 8364, direct
ingress tip zero. The current log contained no ERROR or panic lines.

Published `ce19d97`, then started unchanged-checkout `make stop` in tmux.
It sent one direct SIGTERM and verified clean publication and exit 0. At
**20:38:57Z**, the store checkpointed at **448509439**. Independent checks found
state.bin (1,717,600,411 bytes) and resume marker present, no dirty or temporary
state file, and no remaining bm process. Stop evidence:
`/home/bm/.blockmachine/logs/ra3-stop-ce19d97.log`.

Final old-leg oracle accounting from the shutdown feed sample:

| Field | Value |
|---|---:|
| Computed | 1,280,406 |
| Matched / reconciled | 1,277,464 |
| Mismatched | 0 |
| Computed unreconciled | 2,917 |
| Computed pending | 25 |
| Confirmed cluster pending / cluster only | 0 / 0 |

Only after clean stop, performed `git pull --ff-only`, verified exact `ce19d97`
and clean worktree, and ran `make gate` in login-shell tmux window `ra3-gate`.
The complete Linux gate passed with **451 replay tests, 3 existing manual
ignores; 101 shred tests**, all workspace checks/tests/build, and both profiling
selftests. No corrective code change or retry was needed. Gate evidence:
`/home/bm/.blockmachine/logs/ra3-gate-ce19d97.log`, ending `RA3_GATE_EXIT=0`.

## Resume and bounded validation

Rechecked revision, worktree, successful gate marker, process absence, and clean
checkpoint markers before starting default `make run` at **20:43:32Z**.

- PID: **2508257**.
- Tmux: window **@16**, name **ra3-run**, observed pane **0:0.1**.
- Log: `/home/bm/.blockmachine/logs/bm-20260919T204332Z.log`.
- DB: `/home/bm/.blockmachine/ledger/extracted/db`.
- Snapshot archive directory: `/home/bm/.blockmachine/snapshots`.
- Running executable: `/home/bm/prototype/target/release/bm`, digest matched
  the gate-built binary.

Verified command line:

```text
--ingress jito
--ledger-dir /home/bm/.blockmachine/ledger
--snapshot-archives-dir /home/bm/.blockmachine/snapshots
--gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
--metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101
--shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

At **20:58:10Z**, checkpoint reopen completed in **877,810 ms**. The next log
confirmed resume at 448509439 without re-extraction. Phase 9 was observed by
21:00:20Z with the prior oracle totals restored exactly. At 21:01:20Z, there were
207 new exact matches; another sample 30 seconds later showed continued progress.

At **21:01:50Z**:

| Field | Value |
|---|---:|
| Phase | 9 |
| Computed | 1,280,765 |
| Matched / reconciled | 1,277,823 |
| New exact matches since checkpoint | 359 |
| Mismatched / cluster disagreements | 0 / 0 |
| Computed unreconciled | 2,918 |
| Computed pending | 24 |
| Confirmed cluster pending / cluster only | 0 / 0 |
| Executed frontier metric | 448509798 |
| Lag metric | 13,202 |
| Observed tip | 448523025 |
| Flush error / backlog / prefetch faults | 0 / 0 / 0 |
| Repair responses since restart | 917,315 |
| Direct-ingress tip | 0 |
| Retained-byte reservations | 4,005,037,679 |
| RSS | 50,526,464 KiB |
| RSS high-water mark | 53,837,740 KiB |

Accounting reconciles: computed = matched + mismatched + unreconciled + pending.
Unreconciled increased by one while pending decreased by one. This does not
establish complete oracle coverage. No nonzero fatal metric, flush failure,
ERROR log line or panic line was observed in the bounded resumed window.

The final feed sample at 21:01:43Z recorded replay EMA 4.46 slots/s versus tip
EMA 3.57 slots/s. Restart/gate/reopen downtime increased lag from about 8.3k to
13.2k. Different input, warmup, and retained/page-cache state preclude any
performance attribution to this boundary-preservation change.

## Handoff

Leave A1 running at **ce19d97**, PID **2508257**, tmux **@16 / ra3-run** with the
above log, paths, and flags. The remote worktree was clean in the final inspection.
Follow-up documentation commits are not a reason to pull into the running checkout.
This is a completed Linux gate and bounded clean-store resume/progress check,
not RA-2/RA-3 closure, sustained performance/memory acceptance, or 48-hour acceptance.
Current remaining scope and next action belong in [STATUS](../../STATUS.md).
