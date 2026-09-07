# Pre-Latch D1 Canary

## Outcome

**Fresh canary blocked before any post-snapshot execution.** The exact candidate
passed D1's unchanged full gate (688 top-level tests plus release build), acquired
and initialized the real mainnet snapshot/status inputs, and passed bank-hash
self-check. Its frontier then stayed at `444979922` for approximately 395 seconds,
with zero exact matches or post-snapshot replay. The 15-minute near-tip target
never began; retained descendants and root advancement were not demonstrated.

The failed diagnostic was ended through the supported stop rather than left
accumulating lag. Both run and stop exited 0 and published a clean checkpoint at
the same seed slot. **No new fatal occurred, and no resume was attempted:** the
fresh-leg progress prerequisite for the conditional resume was not met. The full
new ledger remains preserved, clean-closed and not reopened. The stall cause is
unattributed; no source fix, configuration change, or retry was made.

Final D1 check: `2026-09-07T05:10:18.612487941Z`, clean exact candidate checkout,
unchanged gated executable, no bm/build process, 442,027,847,680 disk bytes
available. This is a Linux-gate and fresh-bootstrap pass, **not a functional
replay, retained-descendant, clean-resume, near-tip, or 64-GB acceptance pass**.

## Scope

The operator explicitly selected D1 for the functional 32-GB-class fresh canary
of `83f1c937a8e0b44047ea86722bdcd8df51ad4f54`, followed, only after a successful
clean stop, by a diagnostic resume of that same new compatible checkpoint and
unchanged candidate. The local 688-test gate was reported passed before this
assignment. This lane must independently pass D1's full unchanged gate before
launch; it does not own P1, A1, Sahil, local product edits, status/changelog, or
commits. No strict capture or S6/S7/S8 acceptance is claimed.

The fresh-leg target is 15 minutes near tip with advancing exact matches,
retained-descendant execution and roots, without mismatch, computed age-out,
prefetch or flush error. The conditional resume target is at least 128 new exact
matches within two hours, followed by another supported clean stop. A new fatal
ends the flow immediately for evidence handoff, not source repair or dirty reuse.

The preceding [preparation report](2026-09-07-prelatch-host-preparation.md) is
unchanged historical evidence. This report owns subsequent D1 actions.

## Identity and Paths

- Host: `bm@bm-eu-d1`; checkout `/home/bm/prototype`.
- Preflight: `2026-09-07T04:41:08.018569321Z` through `04:41:08.125972198Z`.
- Initial checkout: clean `v0.1-capacity-bench`,
  `0230553b002d5925ef09609af96ab7e04a8f99e9`; no local `v0.1-spec-replay` branch.
- No bm/cargo/make/rustc/bm-bench process at preflight. Prior stop pane retained
  exit 0. Existing user shells and capacity-run panes were left alone.
- Old executable: device/inode `65027/689797`, 42,039,056 bytes,
  mtime `2026-09-06T18:27:20.392345607Z`, SHA-256
  `03de60702e41351624a7fc2a3a8673fe7026b51c0370cf394ae259c0f361852d`.
- Initial disk available: 1,010,909,642,752 bytes; MemAvailable:
  30,685,212,672 bytes; no swap; OOM count 2. `/tmp` used 1,909,080,064 bytes.

Run root, abbreviated `R` below:

```text
/home/bm/.blockmachine/canary-prelatch-83f1c93-d1
```

Parent `ls`, absent-root and absent-symlink checks preceded creation of `R` and
its `ledger`, `snapshots`, `logs`, and `tmp` children. `R/tmp` has the same disk
filesystem identity as `/home/bm`, distinct from the `/tmp` tmpfs. No historical
store or preparation evidence was reopened, copied into the fresh ledger, or
deleted by this assignment.

## Checkout and Gate

The candidate full SHA was first resolved locally with
`git rev-parse 83f1c93^{commit}`. After repeat clean/no-process/old-binary checks:

```bash
git -C /home/bm/prototype fetch origin
# Required origin/v0.1-spec-replay to equal the exact approved full SHA.
git -C /home/bm/prototype switch -c v0.1-spec-replay --track origin/v0.1-spec-replay
```

The absent task branch was created directly at the exact candidate; there was
no unrelated capacity-bench merge or forced branch replacement. Local
`v0.1-capacity-bench` remained at `0230553`. Clean exact candidate HEAD was
verified after switching. Outputs are retained in `R/fetch.log`, `R/switch.log`,
`R/preflight.txt`, and `R/candidate-source.txt`.

`git archive --format=tar HEAD` preserved `R/source-83f1c93.tar`, SHA-256
`2fb4e5e5999a5cb0673641f6932d92e18f5aa1c87167936eecba1dfc788df235`.
Candidate Makefile SHA-256:
`8dfc9a1a895961ea85e959a66471590cfb4b30ebe5ad7b8d0773cc09541176fc`.
Cargo.lock SHA-256:
`3ebc0c27f978cd92806b01754ca575d3e9222a9ddfe9960427429c4cb095c3ec`.

Gate started `2026-09-07T04:41:59.211107191Z` in retained tmux
`bm-d1-gate-prelatch-83f1c93`, pane `%6`, PID `4021638`, cwd
`/home/bm/prototype`. Output redirects directly to `R/gate.log` without tee:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  bash -c 'ulimit -n 65536 && date -u --iso-8601=ns && make gate'
```

No assertions, concurrency, test selection, dependency pins, Makefile flags,
or source files were changed.

The gate completed successfully at approximately `04:43:35.937376410Z`
(log mtime), retained exit 0. Formatting, all-target check (14.14 seconds),
Clippy (11.59 seconds), **688 top-level tests**, and the final workspace release
build (6.33 seconds) passed. The raw result sum is 690 because it includes two
intentional loader subprocess tests, each with 336 filtered-out tests inside
the 337-test replay suite. Zero failures or ignored tests occurred. The existing
`proc-macro-error2` future-compatibility warning remained.

`R/gate.log`: inode 784681, 65,411 bytes, SHA-256
`7b8bf49c2529666419046a3973987b234cb44142e2b3b0bc8ae7ae80988fa9cc`.
Stage summaries and the count check are retained in `R/gate-result.txt`.

## Fresh Launch

The fresh canary started at `04:45:17Z` in retained tmux
`bm-d1-prelatch-83f1c93`, pane `%7`, pane PID `4025884`. bm PID `4025892`,
parent `4025890`, has ps start time `04:45:16Z` and cwd `/home/bm/prototype`.
Its log is `R/logs/bm-20260907T044517Z.log`, inode 785297.

Before launch, the exact clean HEAD, successful gate pane, no-process state,
empty ledger/snapshot/log children, canonical non-symlink paths, and disk
availability were rechecked. Disk available after gate was 1,007,007,539,200
bytes. The launch command, from `/home/bm/prototype`, was:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  RUST_LOG=info,bm_replay::driver=debug,bm_replay::observer=debug \
  bash -c 'ulimit -n 65536 && exec make run LEDGER_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/ledger SNAPSHOT_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/snapshots LOGS_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/logs'
```

Both gated disk executable and live `/proc/4025892/exe` matched device/inode
`65027/689844`, 43,334,088 bytes, mtime `04:43:35.845370611Z`, SHA-256
`0de612a7efcf6bab6e78738f16a3256bd40a13eabf2b9a70fb6c30af1c950a23`.
The live nofile soft/hard limits were 65,536. The run command's Cargo freshness
check completed without recompiling or changing this identity.

Actual `/proc` argv retained `--fresh-snapshot --ingress jito`, the three named
run paths, default gossip/Jito/repair/metrics/RPC/stream binds, 2,048 shred RAM
slots, 2,147,483,648 shred RAM bytes, and 4,294,967,296 read-cache bytes. No strict
capture or endpoint override was enabled. Full argv and executable identity are
preserved in `R/run-identity.txt`; pre-launch checks are in `R/launch-baseline.txt`.

At `04:45:17.808711Z` the process entered fresh network snapshot acquisition
using the default gossip entrypoints, and discovered shred version 50093.

## Bootstrap

The initial discovery selected full snapshot slot `444955709`, hash
`31iMNNfYA4ZB5CUwz1xTvYxXnXZAjBtyE39Gasv2JDVr`, with an initially advertised
incremental at `444977522`. At `04:46:08.706480Z`, the normal peer selection chose
`B2rZnGU6xLmFZPKbxxWFzmnhf33Z3m2cCjB6BfoaAG5i`, `45.139.132.38:8899`, attempt
1 of 28, for streaming full extraction. Compressed full throughput was roughly
166-170 MB/s; no full compressed archive was retained on disk by this path.

After full extraction, normal runtime discovery re-resolved the freshest
incremental to **`444979922`**, not the initially advertised slot. At
`04:58:13.331715Z`, it streamed from
`mtvx7X5aPHw2ob37c7YMSczppjhnAhpDyuBHBX72F5k`, `185.26.8.25:8899`, with
content length 472,217,911. No operator peer override, download restart, or source
change caused this refresh.

| Event | UTC | Evidence |
|---|---|---|
| Incremental extraction finished, phase B began | 04:58:33.263753 | Per-shard sort/dedup/base-index log |
| Base index built | 05:00:34.236174 | 1,170,799,125 scattered; 1,163,053,463 kept; 448,429 appendvecs |
| Snapshot store ready | 05:00:45.676675 | Seed slot 444979922, 1,163,053,463 accounts |
| Leader schedule initialization | 05:00:46.465323 | After mandatory bootstrap status/SlotHistory validation in this candidate |
| Replay driver initialization | 05:00:46.648164 | Phase 3 log |
| Bank-hash self-check PASSED | 05:02:00.755843 | Formula and lattice seed verified against manifest |
| Spool seed harvested | 05:02:02.967272 | 2,835 seeded slots |

Self-check hash at `444979922`:
`MQdx8YkZV4cMLc9x94wZreucmYvZ9hd3Ag83xD5EeGe`.

The new identity-bound `ledger/extracted/db/bootstrap-status-cache-v1.bin` was
persisted before readiness, inode 785317, 17,164,312 bytes, mtime
`05:00:43.150013831Z`. Its hash and the actual persisted manifest/stake-capture
hashes are retained in `R/evidence-sha256.txt`. Entering leader-schedule/driver
initialization and passing self-check show these mandatory inputs were consumed
on real mainnet bootstrap; this does not validate subsequent replay or restart.

## First-Bank Stall

| Sample | Computed | Matched | Mismatch | Age-Outs | Pending | Frontier | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|
| First feed summary, 05:02:12.976214Z | 1 | 0 | 0 | 0 | 1 | 444979922 | 887 |
| 05:03:13.246872Z | 1 | 0 | 0 | 0 | 1 | 444979922 | 1,076 |
| 05:04:43.668281Z | 1 | 0 | 0 | 0 | 1 | 444979922 | 1,359 |
| 05:06:04.079984Z | 1 | 0 | 0 | 0 | 1 | 444979922 | 1,613 |
| Pre-stop, 05:08:35.030118Z | 1 | 0 | 0 | 0 | 1 | 444979922 | 2,085 |
| Final feed summary, 05:08:37.951753Z | 1 | 0 | 0 | 0 | 1 | 444979922 | 2,094 |

Every row satisfies `computed = matched + mismatch + computed age-outs + pending`.
The one computed/pending hash is the snapshot seed, not a post-bootstrap replay
result. Each summary reported zero slots/transactions executed and staged writes.

The signature stayed constant: `gate_waiting=true`, `heaviest_child_stake=0`,
threshold `227496493274502752`, heaviest tip `444979935`, first gap `444979936`,
and 121 harvest-window entries. Completed buffered slots grew from 878 to 2,083;
the final cluster tip was `444982016`. This establishes a bounded first-bank
stall, not proof that it could never recover.

The log repeatedly warned:

```text
shadow selection refused: missing bank vote statistics
candidate=(444979922, MQdx8YkZV4cMLc9x94wZreucmYvZ9hd3Ag83xD5EeGe)
```

Before stop, direct decode had inserted 2,955,212 shreds and completed 4,032
slots. Repair had sent 580,910 requests, recorded 529,579 expired requests,
389,109 nonce mismatches, 34,307 responses and 2,190 insertions. Its first target
remained `444979936`. These are diagnostic correlations, not attribution of the
stall to repair or the shadow warning. Verified vote-listener applied count was 1.

Observer pending banks increased to 1,730, with 779,858,520 charged scratch bytes
and maximum branch depth 0. Speculative execution/hash/failure series were absent,
not emitted zeroes; no retained descendant execution was observed. A targeted
boolean presence check confirmed `BM_SPECULATIVE_EXEC` was unset, not disabled.
No other process environment was dumped. The initial root and frontier remained
equal; no root advancement was demonstrated.

All captured replay samples emitted zero mismatch, computed age-out, prefetch
fault and overlay flush error. No `bm_fatal` series was observed; absent is not
an emitted zero. The full final 2.8-MB run log was also checked for ERROR, `Error:`,
fatal-replay and panic lines under a bounded read; none were found. The inherited
dynamic-fee-governor warning is not a new fatal. RSS at 05:06:07Z was 20,885,280
KiB, anonymous 4,195,896 KiB, swap zero. No RSS ceiling or resource stop was used.

## Supported Stop

After repeat exact clean HEAD, live PID/argv, executable inode/hash and log-path
checks, tmux `bm-d1-stop-prelatch-83f1c93`, pane `%8`, PID `4026843`, cwd
`/home/bm/prototype`, ran:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  make stop LEDGER_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/ledger \
  LOGS_DIR=/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/logs
```

The stop log began `05:08:36.708594058Z`; the Makefile issued its single direct
SIGINT with the unchanged 900-second timeout. bm acknowledged the signal at
`05:08:37.276696Z`. Root drain began with both frontier and applied root already
at `444979922`; there was no post-seed root advance to drain. Checkpoint publication
succeeded at **`05:08:39.127460Z`**, followed by bm exit 0 and stop exit 0.
No pipeline signal, timeout, escalation, or second stop occurred.

- `state.bin`: inode 785394, 40,357,476 bytes, mtime
  `05:08:39.067931610Z`, nonempty.
- Resume marker: inode 33618439, four bytes, mtime `05:08:39.119934879Z`.
- `delta/dirty` and `state.bin.tmp`: absent.
- Final run log: inode 785297, 2,833,315 bytes, mtime `05:08:45.676346996Z`.
- Run, gate and stop panes: all dead and retained, exit 0.

The checkpoint and entire ledger are clean-closed and preserved. The fresh
functional gate failed, so the conditional resume was not entered. Publication
alone is not evidence that the new checkpoint can resume and add exact matches.
No attempt to reopen, repair, delete, replace, or migrate this state was made.

## Evidence and Handoff

Full source, gate/run/stop logs, bounded bootstrap/replay tails, timestamped raw
metrics and preflight/launch/stop/final identity samples remain under `R`.
`R/terminal-evidence/` additionally holds byte-compared copies of `state.bin`,
the bootstrap status-cache sidecar and recursive `meta/`, plus the final tail,
marker/artifact inventory and error scan. The bounded extracted-state artifact
scan found no fatal/quarantine/panic sidecar. Original files remain in place.

| Evidence | SHA-256 |
|---|---|
| Gated/running executable | `0de612a7efcf6bab6e78738f16a3256bd40a13eabf2b9a70fb6c30af1c950a23` |
| `R/gate.log` | `7b8bf49c2529666419046a3973987b234cb44142e2b3b0bc8ae7ae80988fa9cc` |
| `R/logs/bm-20260907T044517Z.log` | `83174d5972781fddd6e543ffdfe33878bab1b3323b1297f4fb23756a852318f4` |
| `R/stop.log` | `802f9d02cb8f35c0954f6318020c9443d17d0b340b1c6352f7f3cd7035ebe852` |
| `R/metrics-before-stop.prom` | `7bd2bf5f785550d35c2044299c4281c08586ce03e2558c7d56e2b659b6017223` |
| `R/final-verification.txt` | `1f01968de3de45ae265862f7f6a97ccc2d4639f5ada37523569c288915733a0e` |
| `ledger/extracted/db/state.bin` | `d99a1ec1df4cb778964301f1a7f19a66617a94cedaeb0568655c515d965a020c` |
| `ledger/extracted/db/bootstrap-status-cache-v1.bin` | `391c9d2b4ddf076388035db78eb8c9493b9b51e13dfa7e845980237cfa897069` |
| `ledger/extracted/db/manifest.bin` | `da13053191c841b5e8249b7132f83bf92b7b6cc89a503e878cac2f6fa372afa5` |
| `ledger/extracted/db/stake-capture.bin` | `663cdb97a863891aa4096ad90edbb7f81d164253574d5f688de2dd0a2591ce44` |

Final D1 source and executable are unchanged from launch; the old capacity-bench
branch remains at `0230553`. No bm/cargo/make/rustc/bm-bench process survives.
Existing user `yello-diff` shells and historical evidence remain untouched.
`/tmp` usage stayed 1,909,080,064 bytes, with 14,917,763,072 available.
MemAvailable was 30,559,625,216 bytes; swap zero and cumulative OOM count still 2.

Primary owns diagnosis of the first-bank/retained-parent/repair evidence and any
new candidate or checkpoint decision. No automatic restart or observation loop
is left running. No P1, A1 or Sahil access occurred in this assignment; no local
product, status/changelog or preparation-report edit, commit, or push was made.

## Connection Discipline

All host access in this assignment is D1-only, with:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

Long gate/run/stop commands use retained tmux; SSH is only used for bounded
launch and observation. No tmux/pipeline signaling, escalation, package/service,
firewall, SSH configuration, swap, page-cache, credential, or environment-dump
operation is authorized or performed by this lane.
