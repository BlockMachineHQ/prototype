# Retained-Bank A1 Diagnostic Soak

Latest handoff (22:00Z): after the separately approved cleanup, A1 passed the full
570-test gate and fresh self-check, then held near tip for over 20 minutes with
advancing exact matches. The verified cb2a9e5 soak remains RUNNING. This is a
diagnostic observation, not S6 or 48-hour acceptance. Initial failure chronology follows.

## Initial Outcome and Operator Decision

**Rotation blocked before pull, gate, or fresh launch.** The old A1 `30c8027`
canary's supported stop hit its 840-second root-drain timeout. bm exited 1;
`make stop` returned nonzero. No checkpoint was published, and its store is now
terminal/dirty. The process has exited; no clearing signal is required.

The operator separately selected **Proceed A1 Diagnostic** after P1's unchanged
`cb2a9e55b1177eec256610f8d0996e0e51c84df0` passed its disk-backed full gate,
fresh self-check, retained execution and clean stop, but failed to reach the
15-minute near-tip target. The A1 decision explicitly waived ONLY that P1
performance prerequisite for a fresh diagnostic on the intended 64-GB host.
It did not waive runtime/parity acceptance, authorize latch removal, cleanup,
reuse, repair, signal escalation, or proceeding after an unsuccessful old stop.

The latter stop condition was reached. The selected new root
`/home/bm/.blockmachine/soak-retained-cb2a9e5` remains absent. No A1 candidate
gate, candidate binary replacement, snapshot acquisition, retained-bank run,
near-tip window, healthy-soak handoff, or 48-hour acceptance occurred.
P1 was not accessed. Only this report was added locally; main's STATUS changes
and the existing uncommitted P1 report were left untouched. Nothing was committed
or pushed by this task.

## Preflight Identity

Required host procedure, both active machine summaries, Makefile, current status,
and relevant old/current lifecycle code were read before host mutations.
The live-source comparisons below use the old revision, not the new candidate.

Initial inspection: **2026-09-06T20:12:49.073457675Z-20:12:49.392888420Z**.

| Item | Observed |
|---|---|
| Host / checkout | `bm-eu-a1`, `/home/bm/prototype` |
| Task branch | `v0.1-spec-replay`, clean worktree |
| HEAD / cached tracking ref | `30c8027b0cae4d4968acf78146c165159256711a` |
| bm PID / parent | `3106072` / `3106070` |
| Process start | 2026-09-06T02:55:34Z by UTC ps |
| Live run pane | `bm-canary-30c8027:1.1`, make PID 3106068 |
| Other pane | `bm-canary-30c8027:2.1`, htop PID 3551245 |
| Historical gate pane | `bm-gate-30c8027:1.1`, dead, exit 0 |
| Executable / process cwd | `/home/bm/prototype/target/release/bm`, `/home/bm/prototype` |
| Process and disk device/inode/size | `65027 / 934040 / 41606200` |
| Existing Cargo | 1.98.1 via `/home/bm/.cargo/bin/cargo`; absent from non-login PATH |

Both executable hashes, rechecked immediately before the stop:
`1c54710fa1b5c93185649ae988102d7ef12fdbe2a5b0869a08b2e60ea1fc97ac`.
Makefile and store source blobs matched the inspected local versions:
`1dd1e3ef3669cccd16134a0badfe75221b8c8189` and
`6b1c88e0c95dd7f6bcfb7b60c711b94781bcbf55`, respectively.

Observed argv used `--fresh-snapshot --ingress jito`, the old isolated ledger
and snapshot paths, default gossip/Jito/repair/metrics/RPC/stream binds, 2048
shred-RAM slots, 2-GiB shred RAM, and 4-GiB read cache. No flags changed.
Old root: `/home/bm/.blockmachine/canary-30c8027`.
Log: `<old-root>/logs/bm-20260906T025535Z.log`, inode 16427035.

Preflight runtime filesystem availability was 818,651,746,304 bytes, about
762.4 GiB. That exceeded the recent conservative 602-GiB fresh-bootstrap estimate
by about 160 GiB before additional growth. `/tmp` had 30,576,734,208 bytes free.
Capacity did not authorize bypassing the later failed-stop condition.

## Pre-Stop Accounting

One bounded metrics request at **20:13:26.466310563Z-20:13:26.635609231Z** used
only `http://127.0.0.1:9100/metrics` (3-second connect, 10-second total,
2-MiB maximum response). Selected metrics:

| Observation | Value |
|---|---:|
| Computed / matched / mismatch | 194021 / 193762 / 0 |
| Computed age-outs / pending / cluster pending | 246 / 13 / 0 |
| Executed / oracle-reconciled frontier | 444880703 / 444880702 |
| Tip / reported lag | 444880727 / 0 |
| Confirmed / finalized tip | 444880723 / 444880691 |
| Unsealed slots / confirmed-chain length | 35 / 511 |
| Flush error / backlog / prefetch faults | 0 / 0 / 0 |
| Direct decode inserted | 134036349 |
| Retained observer banks / scratch bytes | 0 / 0 |

`194021 = 193762 matched + 246 age-outs + 13 pending`. `bm_fatal` was absent.
The independently read tip-minus-executed gap was 24 slots; metric cadences differ.
A two-MiB log tail contained 40 replayed slots and no selected fatal/error/exit
alerts. Last replayed slot was 444880724 at 20:13:26.383704Z. This was advancing,
evidence-degraded replay, not perfect coverage or retained-bank acceptance.
The old confirmed-violation counter includes nonfatal ambiguous-lineage warnings.

Before stop, `delta/dirty` was present (six bytes); `state.bin`, `state.bin.tmp`,
and `meta/resume_checkpoint` were absent: expected active writable state then,
not yet evidence of a terminal run.

## Supported Stop and Diagnosis

After rechecking clean exact HEAD, the sole bm PID, executable path, and both
inodes/hashes, the stop was launched in retained tmux `bm-a1-stop-30c8027` at
**20:14:15.080857364Z**. Its pane PID was 1835023. The old root was verified with
`ls -ld`; absence of the new stop log, including a symlink, was required.

Actual command, from `/home/bm/prototype`:

```bash
tmux new-session -d -s bm-a1-stop-30c8027 -c /home/bm/prototype 'tmux set-option -w -t "$TMUX_PANE" remain-on-exit on && exec env PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin make stop LEDGER_DIR=/home/bm/.blockmachine/canary-30c8027/ledger LOGS_DIR=/home/bm/.blockmachine/canary-30c8027/logs > /home/bm/.blockmachine/canary-30c8027/rotation-stop-cb2a9e5.log 2>&1'
```

The Makefile sent one SIGINT directly to bm and waited without escalation.
No signal was sent to the pipeline or to tmux. Timeline, all UTC on September 6:

| Time | Evidence |
|---|---|
| 20:14:15.803247 | Main received the process signal |
| 20:14:16.051945 | Root drain began: frontier 444880882, applied root 444880847, budget 840 s |
| 20:16:34 and 20:19:51 | Vote counters unchanged; no `bmVoteListener` thread; feed sleeping in root loop |
| 20:28:16.094516 | Root drain timed out at the same frontier/root |
| 20:28:16.531272 | Main refused checkpoint authorization: `replay_fatal=true` |
| 20:28:17.644533 | Fatal replay/store halt, exiting nonzero |
| By 20:28:23.573038 | Run log ended with `[bm] exited status=1` |
| By 20:28:39.469997 | Stop log ended with missing-successful-exit error |

Both sampled vote-listener observations had heartbeat 572102, drained 60537917,
applied 13129521. Finalized tip remained 444880847 and unsealed slots 35.
The runtime log did not advance between drain entry and timeout.

This matches the old shutdown-ordering race: `30c8027:bin/bm/src/vote_listener.rs:139`
continues only while `!exit || draining`, but the signal sets exit before
`30c8027:lib/replay/src/feed.rs:1816` sets draining. The observed roughly 249-ms
signal-to-drain-log gap allowed the listener to retire before roots could advance.
The exact listener exit instant was not instrumented. No workaround was attempted;
the candidate's lifetime-based listener fix was not running on this old leg.

The old finish path still queued a checkpoint after setting the timeout fatal
flag, hence the log's `feed_exit=Some(CleanCheckpointQueued)`. That label is NOT
clean-stop evidence: main's fatal gate refused publication. No state file or
resume marker exists. The nonzero exit is the root-drain failure, not a captured
bank-hash divergence or a 900-second wrapper timeout.

Final feed accounting at 20:28:16.105912Z:
`194200 = 193940 matched + 0 mismatch + 246 age-outs + 14 pending`.
Oldest pending 444872730; oracle frontier 444880881. Its reported tip/lag had
stopped updating during shutdown and must not be treated as current cluster lag.

## Initial Handoff and Evidence

Final check: **20:30:26.445123805Z-20:30:26.576086605Z**.

- A1 checkout remains clean at the OLD exact SHA; cached tracking was not refreshed.
- Disk executable remains the same old inode/hash. No pull, gate, or build occurred.
- No bm/cargo/make/rustc process remains. Old run and stop panes retained exit 2
  (Make's status); bm's own recorded exit is 1. The existing htop pane remains.
- Old canary store is terminal/dirty: six-byte dirty marker present, state/tmp/
  resume-checkpoint files absent. It must not be reopened, repaired, moved, or deleted.
- Its extracted-directory top-level listing contained only `db/`; no separate
  transaction artifact was located by this bounded inspection. Logs own this incident.
- New `soak-retained-cb2a9e5` root remains absent. No new runtime was launched.
- Earlier DEFAULT ledger still has its old 134,898,768-byte state file and resume
  marker with unchanged metadata, no dirty marker; it also is not selected for reuse.
- Disk available: 818,637,082,624 bytes. No old-store or tmpfs cleanup occurred.

Stop log: `<old-root>/rotation-stop-cb2a9e5.log`, inode 16427040, 202 bytes,
SHA-256 `1e188d249ecbf1086e3fd8170a8abe4fa218d984a25f08c08ddff800220a9592`.
Runtime log final size: 6,791,143,353 bytes, same inode 16427035. Agent log
inspection used bounded tails (at most two MiB); no repeated full-log scan or
account-store scan was performed. The supported Makefile did its normal exit check.
SSH used BatchMode, ConnectTimeout=10, StrictHostKeyChecking=yes, UpdateHostKeys=no.
No secrets, administration, package/configuration changes, non-default endpoint
requests, or artifact copies occurred.

**At that handoff:** bounded read-only inspection and operator handoff only.
The successful-old-stop prerequisite failed. A new operator decision is needed
before pulling/gating/launching the fresh candidate from this now-idle host while
preserving the terminal store. No clearing signal is needed, and no automatic
stop, restart, watchdog, or follow-on rollout was installed. Main owns STATUS,
CHANGELOG, documentation commits, and the next rollout decision.

## New Cleanup Decision and Execution

The operator confirmed **Cleanup And Fresh** for ONLY `<old-root>/ledger` and
`<old-root>/snapshots` after idle/path/evidence checks. This superseded their prior
cleanup prohibition, not that of any other dirty store/test tmp or future new run.
At 21:04:11Z the checkout was clean 30c8027, no bm/build/test process. Targets were
real directories at the exact literal paths, inodes 16421802/16421803, no nested mounts.
Old logs were regular files outside those targets, with unchanged inode/size/mtime.
The pinned writer targets `extracted/fatal-evidence-slot-*.txt` and hidden sibling
temporary files. A depth-four inventory, pruning account/index/delta/shred storage,
found no fatal/quarantine artifact or unknown evidence location. Snapshots was empty.
No artifact move or `preserved-evidence` directory was needed.

After repeating the guards, retained tmux `bm-a1-cleanup-30c8027` ran:
```bash
rm -rf -- /home/bm/.blockmachine/canary-30c8027/ledger /home/bm/.blockmachine/canary-30c8027/snapshots
```
Cleanup ran **21:06:14.902036934Z-21:06:54.504368266Z**, exit 0; targets absent,
log inode/size/mtime unchanged. Disk available rose 818,624,712,704 -> 1,388,186,099,712
bytes. Rest of old root, default ledger, htop/tmux and unrelated tmp were preserved.
Audit: `<old-root>/cleanup-evidence-cb2a9e5.log`, SHA-256
`d8dbfacd6731792abe173524bd5671f3fedeb3b864f7aeceb0d8ef43dd02ea12`.

## Candidate Gate and Fresh Launch

After cleanup and an idle/clean recheck: `git -C /home/bm/prototype pull --ff-only origin v0.1-spec-replay`.
Required HEAD **cb2a9e55b1177eec256610f8d0996e0e51c84df0**, clean worktree. Parent `ls`
and absence checks preceded creating `/home/bm/.blockmachine/soak-retained-cb2a9e5`
with `ledger,snapshots,logs,tmp` children. Below, `<new-root>` names that exact root.

`bm-a1-gate-cb2a9e5` started 21:07:56Z; `<new-root>/gate.log` ended
**21:08:58.608426473Z**, retained exit 0. Format/check/Clippy, **570 top-level release
tests**, and final workspace release build passed. Assertions/concurrency/pins unchanged;
no skips, two intentional loader subprocess passes excluded from the sum. Existing
Cargo 1.98.1. Gate log SHA-256:
`2de6b43c841cac569e38e51072b0ea844ba1dd577fbbdc7afb19aee36db39875`.

After clean exact-HEAD/no-process/empty-child checks, disk available 1,385,265,803,264
bytes, fresh launch **21:11:04Z**: session `bm-a1-soak-cb2a9e5`, pane PID **1840099**,
bm PID **1840105**, parent **1840103**, UTC ps start 21:11:03Z. Cwd `/home/bm/prototype`,
executable `/home/bm/prototype/target/release/bm`. Pre-launch disk identity matched
/proc after launch and at 21:54:18Z: device/inode **65027/934252**,
**41,895,032 bytes**, SHA-256:
`c1a43f9e2381dd46ee5fb461d7ed219b03e1ffc34f0a9a6d1e216e8b6f08d5db`.
Run log: `<new-root>/logs/bm-20260906T211104Z.log`, inode **16426972**.

Actual gate/run commands below ran from `/home/bm/prototype` in retained tmux:
```bash
env TMPDIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/tmp PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin make gate
env TMPDIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/tmp PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin RUST_LOG=info,bm_replay::driver=debug,bm_replay::observer=debug make run LEDGER_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/ledger SNAPSHOT_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/snapshots LOGS_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/logs
```
Argv: `--fresh-snapshot --ingress jito`, selected paths, gossip :8002, Jito :8001,
repair 9001, metrics :9100, RPC/stream :8100/:8101 (all-interface binds); 2048 slots, 2-GiB shred RAM, 4-GiB cache.
F1/default gossip discovery remained selected; no provider or network/config change.

## Bootstrap and Near-Tip Window

Full/incremental extraction completed; merge finished 21:25:07Z. Store ready
**21:25:12.778463Z**: 1,163,353,523 accounts, slot **444893887**. Self-check PASSED
**21:25:28.670097Z**, spool seed 2,380. First observed matching window (21:25:40Z):
18 computed, 17 matched, one pending; not a timestamp of the first individual match.
Reported lag reached 6 at 21:29:40Z, then zero at 21:30:40Z.

| UTC / source | Computed | Matched | Mismatch | Age-outs | Pending | Lag | Spec executed |
|---|---:|---:|---:|---:|---:|---:|---:|
| 21:26:12 metrics | 176 | 175 | 0 | 0 | 1 | 476 | 20 |
| 21:30:40 metrics | 1481 | 1479 | 0 | 0 | 2 | 0 | 77 |
| 21:50:43 metrics | 5291 | 5287 | 0 | 0 | 4 | 0 | 80 |
| 21:52:03 metrics | 5547 | 5543 | 0 | 0 | 4 | 0 | 80 |
| 22:00:15 metrics | 7107 | 7100 | 0 | 0 | 7 | 0 | 80 |

All 24 samples had exact computed = matched + mismatch + age-outs + pending.
Near-tip window **21:30:40.992070098Z-21:50:43.120626565Z**: **20m02s**, 21 samples,
lag 0-3, **3,808 additional exact matches**. Independent tip-minus-executed gauges
differed by up to 24 slots (different emission cadences); bounded feed logs also
showed near-tip progress. Diagnostic target met, not continuous/per-transition parity proof.
No fatal, mismatch, prefetch/flush error, buffered drop, or selected runtime panic/
channel error was observed. Speculative failure/skip series absent, not emitted zeroes;
hash-agree 45. Observer registry reached three banks during catch-up; near-tip max
two, 5,507,416 scratch bytes, 38 unsealed slots. No retained-budget pressure was shown.
Retirement-ledger entries and ambiguous-lineage warnings are not fatal bank counts;
the confirmed-violation metric includes those nonfatal warnings in this source.

At 21:52Z canonical votes: 3,701,672 successful, 31,189 executed-failed/other;
other named failures absent. Direct decode 5,664,598, prefilter packets 11,324,428.
Oldest pending 444894666 was an old hole, not just the head: coverage remains incomplete.
Confirmed/finalized tips were 444899436/444899399, executed 444899433, oracle
frontier 444899432, processed 444899437. These watermarks are not serving parity.

## Resource Evidence and Running Handoff

The 20-second 21:38Z sample: 2.68 CPU cores, 301.6 major faults/s, 20.69 MiB/s reads,
88.81% W2 hits, SVM loads 20.04% of SVM time. Eleven startup speculative freezes in
one two-MiB slice took 248-698 ms end-to-end, not isolated compiler CPU. At 21:52Z
RSS/anonymous/HWM: 49,211,804/8,431,348/53,500,164 KiB; no swap/new OOM (counter 2).
MemAvailable 52,148,752 KiB. Bootstrap reclaim occurred; focused replay direct
scan/steal increased by 694/533 pages, with memory PSI avg10/60 zero in that sample.
No arbitrary RSS ceiling was applied. This is not a root-stall/64-GB envelope proof.
Log size was 249,737,190 bytes at 21:52Z; disk available 816,893,939,712 bytes.

Final **22:00:15Z**: exact clean cb2a9e5, matching process/disk identity, live replay
through 444900994, no selected alerts in a 256-KiB tail. New store has the expected
active dirty marker, no checkpoint/resume/tmp publication; not terminal merely for
being writable, not reusable. Deleted targets remain absent, old logs/default-ledger
metadata unchanged; P1/unrelated tmp/worktrees untouched. New-root evidence:
`gate.log`, `soak-observations.log`, `soak-minute-samples.log`, `soak-performance.log`,
and run log. Read-only sampler `bm-a1-observe-cb2a9e5` completed 24 samples, exit 0;
no bm signal/restart. **The healthy soak stays running indefinitely.**

Next permitted action is bounded read-only observation; do not pull/gate/build or
replace this checkout while bm runs. No automatic stop/restart/watchdog is installed.
Only when a later task selects ending this run, recheck identity and use:
```bash
env TMPDIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/tmp PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin make -C /home/bm/prototype stop LEDGER_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/ledger LOGS_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/logs
```
That command was NOT executed for this new run. Any new fatal/interrupted store
stays closed: the cleanup decision covered ONLY the old 30c8027 paths.
P1's tip-hold criterion remains waived for this diagnostic only. No independent
reference, S6/S7/S8, STRAND resolution, fresh/resume pair, or 48-hour pass is claimed.
Main owns STATUS/CHANGELOG and commits; only this uncommitted report was updated.
