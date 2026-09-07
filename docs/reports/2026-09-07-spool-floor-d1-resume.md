# Spool-Floor D1 Resume

## Outcome

**The selected resume and narrow spool-floor fix diagnostic passed.** D1 passed
the unchanged full 691-test gate, reopened the exact selected checkpoint without
snapshot acquisition, advanced beyond the old seed/gap, obtained 2,460 new exact
matches, executed retained banks, advanced real roots, and clean-stopped at
`444982387`. The final accounting was `2,466 computed = 2,460 matched + 6 pending`,
zero mismatch/age-out. The run and supported stop both exited 0; the new checkpoint
is clean-closed, preserved and not reopened again.

**The 15-minute near-tip functional target did not pass.** The leg began over
21,000 slots behind and continued advancing slower than cluster cadence. After
roughly 15 minutes of measured replay, lag had widened rather than closed. The
lane ended this bounded diagnostic and tested clean publication instead of
waiting indefinitely with negative catch-up. This was an explicit operational
deviation from the requested near-tip sequence, not its 180-second execution-stall
stop condition, a new fatal, an RSS-limit stop, or a waiver/claim of full acceptance.

Final verification at `2026-09-07T07:08:59.810095757Z`: no bm/build process;
clean exact `f3240d72628d0cc9b167e5dea3ddbe111925a693` checkout and unchanged
gated executable; 436,546,871,296 disk bytes available. No S6/S7/S8 or 64-GB-class
acceptance is claimed. No source changes, commits, P1/A1/Sahil access or further
reopen occurred in this lane.

## Scope and Input

The operator explicitly selected one reopen of the complete clean seed checkpoint
from the [83f1c93 D1 canary](2026-09-07-prelatch-d1-canary.md), despite that leg's
failure to advance. This new decision supersedes its earlier no-resume handoff
only for the compatible filter-only fix `f3240d72628d0cc9b167e5dea3ddbe111925a693`.
`STATUS.md` records the exact selected path, slot and state hash. It is not general
cross-revision reuse or permission to reopen a subsequently failed store.

Selected complete ledger:

```text
/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/ledger
```

Seed slot: `444979922`. Selected state SHA-256:
`d99a1ec1df4cb778964301f1a7f19a66617a94cedaeb0568655c515d965a020c`.

This assignment accesses D1 only. It owns this report, not local source changes,
status/changelog, commits, P1, A1 or Sahil. The targets are at least 128 new exact
matches within two hours, then 15 minutes near tip with actual root/retained-bank
progress and supported clean stop. A new fatal ends the diagnostic immediately;
a renewed stall longer than 180 seconds with actual input flow returns bounded
evidence rather than waiting for hours. No strict capture/S6 pass is claimed.

Run-root abbreviations used below:

```text
R=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1
L=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/resume-f3240d7
```

`R/ledger`, `R/snapshots`, and disk-backed `R/tmp` retain their selected roles.
Only the new `L` and `L/logs` were created after parent listing and absent-path/
symlink checks. New gate, run and stop evidence belongs under `L`; the earlier
gate/run/stop logs and preserved checkpoint evidence are not overwritten.

## Preflight

Read-only D1 preflight ran at `2026-09-07T06:44:13.851037861Z` through
`06:44:14.263907071Z` as `bm@bm-eu-d1`:

- `/home/bm/prototype` was clean `v0.1-spec-replay` at
  `83f1c937a8e0b44047ea86722bdcd8df51ad4f54`; no bm/build process was present.
- Prior supported stop pane retained exit 0. State file device/inode was
  `65027/785394`, size 40,357,476, mtime `05:08:39.067931610Z`, and its exact hash
  matched the selected input. The four-byte resume marker was intact; dirty and
  temporary-state markers were absent.
- Bootstrap status-cache and manifest hashes still matched the prior report.
- Old executable was unchanged: device/inode `65027/689844`, 43,334,088 bytes,
  SHA-256 `0de612a7efcf6bab6e78738f16a3256bd40a13eabf2b9a70fb6c30af1c950a23`.
- Disk available was 442,048,765,952 bytes; MemAvailable 30,612,037,632 bytes;
  `/tmp` used 1,909,080,064 bytes; no swap; cumulative OOM count 2.

The full candidate SHA was resolved locally before host mutation. Review of the
diff found the filter-bound `fetch_max` to `store` change and additional periodic
admission diagnostics; the feed/repair/window changes are regression tests.
Cargo.toml, Cargo.lock, Makefile, store, snapshot, binary initialization, driver
and status-cache code were unchanged. The [fix report](2026-09-07-spool-floor-fix.md)
owns the reproduced cause and local validation; this report owns the live result.

## Deployment and Gate

After repeat no-process, clean-HEAD and selected-checkpoint checks:

```bash
git -C /home/bm/prototype pull --ff-only origin f3240d72628d0cc9b167e5dea3ddbe111925a693
```

This fast-forwarded `83f1c93` to the exact requested SHA without merging unrelated
capacity-bench work. Pulling by SHA leaves the local tracking ref stale, so status
reported `ahead 1`; HEAD itself was verified exact and the worktree clean.
The compatibility diff was checked again on D1 before the gate.

Gate began at approximately `06:45:18Z`, retained tmux
`bm-d1-gate-resume-f3240d7`, pane `%9`, PID `4028636`, cwd `/home/bm/prototype`.
The command used `TMPDIR=R/tmp`, existing Cargo PATH
`/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin`, `ulimit -n 65536`, and the
unchanged full `make gate`, with direct redirection to new `L/gate.log`.
No test selection, concurrency, assertion, dependency or resource-default change
was made.

The gate retained exit 0 and completed by log mtime `06:46:47.894137935Z`.
Formatting, all-target check (9.64 seconds), Clippy (7.25 seconds), 691 top-level
tests and final release build (7.50 seconds) passed. The raw result sum was 693,
including the two intentional loader subprocess tests; failures/ignored were
zero. Gate log inode 11336488, size 64,544, SHA-256
`0facb7c702356d5bd22070a39c8fc01b8fda8a06c9edff1658dca84e369612c1`.
`L/gate-result.txt` preserves stage/count checks and the still-unchanged selected
state hash after the gate.

Preservation before gate:

- `L/preflight.txt`, `L/pull.log`, `L/candidate-source.txt`.
- `L/candidate-code.diff`, SHA-256
  `7be28410871c7b1251ccae6a8616074a8e8310579341792b1e638ad8a849a1ca`.
- `L/source-f3240d7.tar`, SHA-256
  `9af7655f1646105dd3208ac9a8e8c945e8313603013aeb44fee8e838177c50b2`.

## Resume Launch

The one selected reopen began at `2026-09-07T06:48:51Z` in retained tmux
`bm-d1-prelatch-resume-f3240d7`, pane `%10`, pane PID `4032025`. bm PID `4032033`,
parent `4032031`, has ps start time `06:48:50Z` and cwd `/home/bm/prototype`.
Its separate log is `L/logs/bm-20260907T064851Z.log`, inode 11336693.

Immediately before launch, exact clean HEAD, gate exit 0, no-process state,
canonical paths, empty new logs directory, selected checkpoint SHA-256 and
nonempty resume/absent dirty/tmp markers were checked again. The Makefile's
`BM_FLAGS` was overridden only to remove `--fresh-snapshot`; actual `/proc` argv:

```text
target/release/bm --ingress jito
--ledger-dir /home/bm/.blockmachine/canary-prelatch-83f1c93-d1/ledger
--snapshot-archives-dir /home/bm/.blockmachine/canary-prelatch-83f1c93-d1/snapshots
--gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
--metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101
--shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

`make run` received `LEDGER_DIR=R/ledger`, `SNAPSHOT_DIR=R/snapshots` and
`LOGS_DIR=L/logs`. The launch used disk-backed `TMPDIR=R/tmp`, the existing Cargo
PATH, nofile 65,536, and `RUST_LOG=info,bm_replay::driver=debug`. No capture flag,
peer override or resource/bind default change was added.

Gated disk binary and live `/proc/4032033/exe` matched device/inode
`65027/689841`, 43,334,696 bytes, mtime `06:46:47.786131154Z`, SHA-256
`8de6651dd825ccedc217878594abab149a773442f942da2a84b03618def7639c`.
Live nofile soft/hard limits were 65,536 and `/proc` explicitly lacked
`--fresh-snapshot`. Identity evidence is in `L/launch-baseline.txt` and
`L/run-identity.txt`.

The store opened at the selected seed, with 1,163,053,463 accounts. At
`06:49:27.592856Z` the runtime explicitly logged:

```text
resuming replay from persisted checkpoint (no re-extract) resume_slot=444979922
```

The generic `phase 1: snapshot acquisition` label was still emitted on entry;
it does not describe a download on this path. The observed startup instead used
the existing extraction and checkpoint, with no discovery/download/extract log.
Actual replay/root/stop outcome is recorded below.

## Live Progress

The old first-bank stall cleared on this selected input: replay passed the seed
and former gap `444979936`, exact matches increased, retained work executed, and
the effective admission root advanced. At `06:51:15.918163Z`, the new diagnostic
explicitly showed the correct admission root `444979922` instead of a higher
spool floor. Later samples advanced that root with replay.

| UTC Sample | Computed | Matched | Mismatch | Age-Outs | Pending | Frontier | Lag | Retained Executed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 06:51:16 | 23 | 22 | 0 | 0 | 1 | 444979944 | 21,508 | 20 |
| 06:52:26 | 173 | 172 | 0 | 0 | 1 | 444980094 | 21,592 | 66 |
| 06:53:39 | 342 | 341 | 0 | 0 | 1 | 444980263 | 21,647 | 111 |
| 06:55:13 | 568 | 567 | 0 | 0 | 1 | 444980489 | 21,710 | 177 |
| 06:56:53 | 836 | 835 | 0 | 0 | 1 | 444980757 | 21,767 | 247 |
| 06:58:34 | 1,108 | 1,107 | 0 | 0 | 1 | 444981029 | 21,814 | 323 |
| 07:00:03 | 1,348 | 1,345 | 0 | 0 | 3 | 444981269 | 21,865 | 385 |
| 07:01:55 | 1,625 | 1,621 | 0 | 0 | 4 | 444981546 | 21,946 | 465 |
| 07:03:32 | 1,859 | 1,855 | 0 | 0 | 4 | 444981780 | 21,998 | 539 |
| 07:04:51 | 2,098 | 2,093 | 0 | 0 | 5 | 444982019 | 22,011 | 604 |
| 07:05:59 | 2,295 | 2,289 | 0 | 0 | 6 | 444982216 | 22,042 | 655 |
| Pre-stop, 07:06:59 | 2,461 | 2,454 | 0 | 0 | 7 | 444982382 | 22,071 | 701 |
| Final feed, 07:07:20.239281 | 2,466 | 2,460 | 0 | 0 | 6 | 444982387 | 22,134 | Not sampled |

Rows satisfy exact computed accounting. The prior checkpoint had zero matches,
so **at least 128 new exact matches were proven by 06:52:26Z**, under four minutes
after launch and well within the two-hour target. At 07:00:03Z, retained hash
agreement count was 385; no mismatch/age-out, prefetch fault or overlay flush
error was emitted. The latest sampled effective root was `444981237`, with a
32-slot finalized lag. No strict capture was enabled or compared.

Catch-up was not keeping pace in this window: logged replay rate rose to roughly
2.7-2.8 slots/s while the cluster advanced around 3.2 slots/s. The selected seed
was already more than 21,000 slots behind by startup. This is advancing replay,
not a repeated 180-second execution stall. The 15-minute near-tip window never
started. No configuration/resource change or acceptance waiver was applied.

At the last normal feed sample, replay rate was 2.673 slots/s versus tip rate
3.169, `catchup_eta_seconds=inf`, `gate_waiting=false`, and frontier stall time
0.00015 seconds. Direct decode and repair continued: 2,091,757 direct insertions
and 1,783,614 repair insertions by pre-stop. The repair nonce-mismatch counter was
39,711; the diagnostic does not attribute each rejection. There was no repeated
seed/gap stall, and the first repair gap moved with the advancing frontier.

Before stop, retained execution and hash-agreement counters were both 701, with
about 4.92 GB of charged observer scratch. The root gap closed during drain;
no post-drain retained-execution metrics scrape is claimed. The six final pending hashes are
not perfect oracle coverage: oldest unreconciled remained `444981174`. Zero
mismatch/age-out is therefore not a gap-free or independent-reference result.

## Stop and Checkpoint

The exact clean source, live PID `4032033`, cwd/argv, executable inode/SHA-256
and separate log path were reverified. The new retained tmux session
`bm-d1-stop-resume-f3240d7`, pane `%11`, PID `4067394`, cwd `/home/bm/prototype`,
ran the supported command with the **same selected ledger and this leg's log dir**:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  make stop LEDGER_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/ledger \
  LOGS_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/resume-f3240d7/logs
```

The stop log began at `07:06:59.933794872Z`; the unchanged recipe issued its
single direct SIGINT with a 900-second wait. bm acknowledged the signal at
`07:07:00.605141Z`. The root drain began at `07:07:00.653975Z` with frontier
`444982387` and applied root `444982355`, a real 32-slot gap, not the earlier
seed-only no-op drain. The final feed summary was emitted at `07:07:20.239281Z`.
Checkpoint publication succeeded at **`07:07:22.790664Z`**, bank slot
**`444982387`**, followed by bm exit 0 and supported stop exit 0. No timeout,
pipeline signal, additional signal, or escalation occurred.

New state identity:

- Path: `R/ledger/extracted/db/state.bin`.
- Device/inode: `65027/783382`; size: 66,007,850 bytes.
- Mtime: `2026-09-07T07:07:22.707697510Z`.
- SHA-256: `e0a85d102a7ec1a0b8d7ee2a25a02737e8b268d94f525811544dada51df77757`.
- Four-byte resume marker present, unchanged inode `33618439`. Its old mtime is
  expected for the marker's presence-only contract, not a checkpoint generation.
- `delta/dirty` and `state.bin.tmp` absent.

The final applied root reached the fixed frontier before publication. This
validates the selected old-to-new diagnostic reopen and an advanced clean stop,
not another reopen of this newly published state. The one selected reopen is
consumed; no subsequent reopen or cross-revision selection is implicit.

## Preserved Evidence

`L/terminal-evidence/` holds byte-compared copies of the new `state.bin` and
recursive `meta/`, the final bounded tail, marker/artifact inventory and bounded
error scan. The complete original ledger remains in place. No fatal/quarantine/
panic artifact was found in the bounded extracted-state scan. A bounded scan of
the completed run log found no ERROR, `Error:`, fatal-replay or panic line.
Runtime mismatch/age-out/prefetch/flush counters were zero in captured samples;
no `bm_fatal` series was observed, which is absence rather than an emitted zero.

New gate/run/stop logs are separate from the earlier evidence. Final run log:
`L/logs/bm-20260907T064851Z.log`, inode 11336693, 122,588,906 bytes, mtime
`07:07:30.940214707Z`. Stop log: inode 11336731, 223 bytes, mtime
`07:07:32.136289850Z`. Full source archive, code diff, preflight/launch/stop/final
identity snapshots and timestamped raw metrics remain under `L`.

| Evidence | SHA-256 |
|---|---|
| Running/gated executable | `8de6651dd825ccedc217878594abab149a773442f942da2a84b03618def7639c` |
| `L/gate.log` | `0facb7c702356d5bd22070a39c8fc01b8fda8a06c9edff1658dca84e369612c1` |
| `L/logs/bm-20260907T064851Z.log` | `87cdad714ad624e2d0841bca4fe47778db9a454549bf059089644e678366ad77` |
| `L/stop.log` | `addce3d03d8cbe86bec542ef4d46376cbb4ed6865c2c7fb81705810e2157a0d9` |
| `L/metrics-before-stop.prom` | `6ebb3d9cf55728be293884988a406eca6ba3283d303cd7242e4e409dd726bba9` |
| `L/final-verification.txt` | `cc98a3ac4375344b0def0fa67ac7b1d7a3636a9d3b055f64cae404b6ee932603` |
| New `R/ledger/extracted/db/state.bin` | `e0a85d102a7ec1a0b8d7ee2a25a02737e8b268d94f525811544dada51df77757` |

The original seed-only state copy remains under `R/terminal-evidence/state.bin`
with selected hash `d99a1ec1df4cb778964301f1a7f19a66617a94cedaeb0568655c515d965a020c`.
Original `R/gate.log`, `R/stop.log` and the `044517Z` run log hashes still match
the prior report. Bootstrap status-cache and manifest hashes also remain unchanged.
The live ledger now contains the advanced checkpoint, not the old selected hash.

Final D1 is idle with gate/run/stop panes dead and retained at exit 0; unrelated
user panes remain intact. `/tmp` usage is unchanged at 1,909,080,064 bytes, with
14,917,763,072 available. MemAvailable is 30,436,052,992 bytes, swap zero,
cumulative OOM count still 2. No observation, restart or recovery loop remains.
Primary owns the unresolved catch-up/near-tip decision and any further run.

## Safety Boundary

All SSH calls use BatchMode, ConnectTimeout 10, ServerAliveInterval 10,
ServerAliveCountMax 2, strict host-key checking, and disabled host-key updates.
Long gate/run/stop operations use retained tmux and bounded SSH observations.
There is no pipeline/tmux signaling, escalation, host configuration change,
credential dump, source edit or automatic recovery loop in this lane.
