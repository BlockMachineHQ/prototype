# Pending Metadata A1 Diagnostic

## Outcome

**The fresh leg passed the old 900-record failure-length threshold and remains
running, but the near-tip diagnostic criterion did not pass.** A1 passed the
unchanged 693-test gate/release build and fresh mainnet self-check on exact
**b331899d2746daed8826ecef2001bcfc01b0a94e**. At the final 09:16:24Z verification,
`4757 computed = 4751 matched + 6 pending`, zero mismatch/age-out, with 4,756
canonical replay records and 1,333 retained executions/hash agreements.

Across 84 replay slices spanning **21m04s**, reported lag stayed **582-772 slots**,
independent tip-minus-frontier gauges **588-788**. Roots and matches advanced,
with no observed new fatal, prefetch fault or flush error, but no sustained net
catch-up. The run is left intact in **bm-a1-prelatch-b331899**, PID **3565749**,
without a fixed stop deadline, retry or restart controller.

The specifically authorized obsolete `cb2a9e5` ledger/snapshots cleanup completed
with preservation and checksum verification. The failed `f3240d7` store/quarantine
and historical default ledger/fatal artifacts remain untouched; checksums were
reverified at 09:12:58Z. No old state was reused. There is **no near-tip, S6,
independent-reference, clean-resume pair or 48-hour acceptance pass**.

## Scope And Identity

This is the operator's A1-only fresh diagnostic for the reproduced pending
metadata assertion. The [fix report](2026-09-07-pending-metadata-fix.md) owns local
reproduction and validation; the [previous A1 report](2026-09-07-prelatch-a1-diagnostic.md)
owns the failed old candidate and earlier supported baseline stop. Neither old
store is a bootstrap input to this leg.

The operator selected removal of ONLY
`/home/bm/.blockmachine/soak-retained-cb2a9e5/{ledger,snapshots}` after preservation,
then fresh `/home/bm/.blockmachine/prelatch-b331899-a1/{ledger,snapshots,logs,tmp}`.
The next runtime target is advancing beyond the former 900-record failure,
actual roots and retained execution, then at least 20 minutes near tip if
possible. Healthy replay is not stopped merely for a fixed deadline. New fatal
state is preserved without retry; non-closing lag is a performance limitation,
not a near-tip pass or authority to change runtime settings.

Read before mutation: current STATUS/CLAUDE, host procedure, both active machine
summaries, prior A1/fix reports, exact observer patch and both added tests, plus
the already inspected main/store/Makefile lifecycle. The candidate diff confirms
main, store, Makefile, Cargo.toml and Cargo.lock unchanged. Runtime changes are
the narrow pending-metadata adoption checks in observer; the driver changes are
two tests, including 12 real-conflict negative cases.

Only `bm@bm-eu-a1` was accessed. All SSH calls use BatchMode, ConnectTimeout 10,
ServerAliveInterval 10, ServerAliveCountMax 2, strict host-key checking and disabled
host-key updates, with tool limits at most 45 seconds. Long operations run in
retained tmux. Remote shell file tools are necessary for host evidence; no source
editing, host administration, secrets, endpoint overrides, P1/D1/Sahil/F1 access,
commit or STATUS/CHANGELOG edit belongs to this lane. Only this new report is
edited locally; primary owns status, changelog and commits.

## Idle Preflight

At **08:26:33Z**, A1 had no bm/cargo/rustc/make workload. `/home/bm/prototype`
was clean `v0.1-spec-replay` at
`f3240d72628d0cc9b167e5dea3ddbe111925a693`; its retained run pane had Make exit 2,
its sampler exit 7, and no process survived the prior fatal. Disk binary was
unchanged device/inode `65027/934305`, 43,038,344 bytes, SHA-256
`96eedbce933c423f28a1e2dea48d4beb367d9167a75fbd3c2d90d8bfd19b0b14`.

Old `cb2a9e5` run/stop panes remained dead, exit 0. Rechecking its state gave
the expected clean-closed slot **445006631**, state SHA-256
`aa29679f1a1338b697a170920b8aa0ef8e4e4129f13024551d226b14293baca1`, state inode
`16427273`, 355,666,013 bytes; resume marker present, dirty/tmp state absent.
The old stop log again verified bm exit 0 and checkpoint publication.

All target ancestors were real canonical paths, owned by bm, without symlinks.
The filesystem is `/dev/vda3` ext4, device 65027, mounted at `/`; no nested mount
was present under either deletion target. Initial available disk was
237,635,362,816 bytes, MemAvailable 62,653,689,856 bytes, no swap. `/tmp` tmpfs
used 3,135,803,392 bytes and was not cleaned.

## Preservation And Cleanup

Evidence root, abbreviated `E`:

```text
/home/bm/.blockmachine/soak-retained-cb2a9e5/cleanup-b331899
```

Parent listing, absent-target/symlink checks preceded creation of `E`,
`E/checkpoint-metadata` and `E/failure-artifacts`. Retained preservation tmux
`bm-a1-preserve-cb2-b331899`, pane `%12`, PID `3562632`, ran
**08:28:43.019310Z-08:29:15.569463Z**, exit 0.

Preserved byte-compared copies outside deletion targets:

- `state.bin`, 355,666,013 bytes; `manifest.bin`, 189,647,505 bytes.
- `stake-capture.bin`, 415,617,304 bytes; `stake-capture.capable`, 12 bytes.
- Recursive `meta/`, including schema/resume/bank-slot markers and the
  2,635,717-byte epoch artifact.
- Existing old source archive, preflight binary identity and stop evidence remain
  under the old root's `rotation-f3240d7`; their identity is recorded in `E`.
- Old root logs remain outside the data deletion paths and were hashed before
  and after cleanup. No old log was deleted or overwritten.

These retained metadata files are **evidence only**, not a complete reusable
store after account data deletion. `checkpoint-sha256.txt` covers all copies.
The 466,497-entry `data-before.tsv` records path, device, inode, owner/group,
size, allocated blocks, mtime and type. Symlink/foreign-owner rejection and
fatal/quarantine/panic/core artifact scans inside the two targets were empty.
No unknown evidence path required guessed disposition.

Protected checksums included the entire completed `f3240d7` log, both quarantine
copies, the historical default state file and all nine default-ledger fatal
artifacts, including **fatal-evidence-slot-444595963.txt**. Their hashes passed
again after deletion. The failed candidate's six-byte dirty marker and absent
state file were left unchanged; none of its account data was touched.

| Exact Deleted Path | Device/Inode | Allocated Bytes |
|---|---|---:|
| `/home/bm/.blockmachine/soak-retained-cb2a9e5/ledger` | 65027/16427044 | 570,225,131,520 |
| `/home/bm/.blockmachine/soak-retained-cb2a9e5/snapshots` | 65027/16427045 | 4,096 |

Retained tmux `bm-a1-cleanup-cb2-b331899`, pane `%13`, PID `3562764`, rechecked
idle exact source/binary, canonical ownership/inodes, no nested mounts,
checkpoint copies, all preservation checksums and the complete unchanged
inventory. Only then did it execute:

```bash
rm -rf --one-file-system -- \
  /home/bm/.blockmachine/soak-retained-cb2a9e5/ledger \
  /home/bm/.blockmachine/soak-retained-cb2a9e5/snapshots
```

Deletion ran **08:31:14.699812Z-08:31:31.874506Z**. Both targets were verified
absent. Disk available rose **236,534,214,656 -> 806,759,317,504 bytes**.
The complete checksum recheck ended **08:31:36.666387Z**, retained exit 0.
No wildcard wipe, pipeline signal, escalation, unrelated tmp cleanup, default
ledger deletion, failed-state deletion/reopen or store repair occurred.

| Cleanup Evidence | SHA-256 |
|---|---|
| `E/cleanup.log` | `118f5a42c1991f636422d02c9087034fdab66a7570f2307ed51120f382ed0a61` |
| `E/data-before.tsv` | `82d3dbbed7ba1f8ee3348476e4877487e8aad868f645bd851a8dddfa5c4cb62f` |
| `E/checkpoint-sha256.txt` | `0f57df1abd5d7e7c9dab8fd8256b2b0cc8f3fb4890cc4a3c8fdabfdb26b21f71` |
| `E/protected-sha256.txt` | `43622fb5df36ea6a652b4cb11f59f606f84e4eb29f05aa6cc824e5264e6d53ac` |

## Candidate Deployment

New root, abbreviated `R`:

```text
/home/bm/.blockmachine/prelatch-b331899-a1
```

After cleanup success and repeat idle/source checks, parent `ls`, canonical path,
absent-target/symlink and headroom checks preceded creating the four empty
children. `R/tmp` is disk-backed ext4, device 65027, not `/tmp` tmpfs. Available
disk was 806,759,190,528 bytes, about 751 GiB, roughly 151 GiB above the conservative
600-GiB fresh estimate before gate/runtime growth.

The exact pinned pull was:

```bash
timeout 35s git -C /home/bm/prototype pull --ff-only origin \
  b331899d2746daed8826ecef2001bcfc01b0a94e
```

At **08:32:26.376214Z**, clean HEAD matched the selected SHA, tree
`22345a1a0c95365bf5d54363d97662cc599fe393`. Pull by SHA left the cached tracking
ref stale (`ahead 4`), not a runtime/source difference. `R/pull.log`,
`preflight.txt`, `candidate-source.txt` and `source-b331899.tar` preserve identity.
No later origin revision was substituted.

Agave remains pinned to `3e516432e5d4029c16ee88c59a9bda02e997cb5a`; Cargo.toml,
Cargo.lock, Makefile, main and store diffs against `f3240d7` were empty.
Candidate observer/driver Git blobs are
`c9882a62bb967364347fd1c41101e6d4cb470aab` and
`e46390f4ec0a0ec09269636f6b9adbda2c944db0`.

Gate: retained tmux `bm-a1-gate-b331899`, pane `%14`, PID `3562913`, cwd
`/home/bm/prototype`, direct output `R/gate.log`. Command uses existing Cargo PATH
`/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin`, `TMPDIR=R/tmp`, nofile 65,536,
and unchanged full `make gate`; no test selection, assertion, concurrency,
dependency, feature or Makefile changes.

### Gate Result

The first and only gate completed at **08:33:24.510190Z**, retained exit 0.
All five unchanged stages passed: formatting, locked all-target check, strict
Clippy, release workspace tests and release workspace build. There were **693
top-level passes**, zero failures/ignored; the raw 695 includes two intentional
one-test loader subprocesses and is not the top-level total. The new 340-test
replay suite includes the two pending-metadata regressions. The final release
build took 5.59 seconds. No gate retry, skipped suite or fixture cleanup occurred.

Gate log: inode `22282687`, 64,454 bytes, SHA-256
`0339e485d92923fcdd9c4ce5d16573d41643be40dcaa707e09ffc9a249672048`.
`R/gate-result.txt` preserves exact stage/test counts and binary identity. Existing
toolchain remains Rust/Cargo 1.98.1; the inherited proc-macro-error2 future
compatibility warning was nonfatal. Disk available after gate was 803,669,299,200
bytes; `/tmp` usage remained unchanged.

## Fresh Launch

Clean exact source, successful gate, idle workload, canonical paths and empty
ledger/snapshots/logs were rechecked. Retained tmux **bm-a1-prelatch-b331899**,
pane `%15`, launcher PID `3565743`, cwd `/home/bm/prototype`, launched at
**08:35:10Z** with:

```bash
ulimit -n 65536
env TZ=UTC TMPDIR=/home/bm/.blockmachine/prelatch-b331899-a1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  RUST_LOG=info,bm_replay::driver=debug,bm_replay::observer=debug \
  make run \
  LEDGER_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/ledger \
  SNAPSHOT_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/snapshots \
  LOGS_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/logs
```

bm PID **3565749**, parent `3565747`, UTC ps start **08:35:09Z**, cwd
`/home/bm/prototype`. Gated disk and `/proc/3565749/exe` matched device/inode
**65027/934379**, size **43,038,400**, mtime **08:33:24.418184019Z**, SHA-256:

```text
df793fa699a3e170f2f03cec67e933f8c579744637daa15220eb2e383969eee7
```

Actual argv retained `--fresh-snapshot --ingress jito`, the new paths, default
gossip `0.0.0.0:8002`, Jito `0.0.0.0:8001`, repair `9001`, metrics
`0.0.0.0:9100`, RPC/stream `0.0.0.0:8100`/`:8101`, **2,048 shred slots,
2,147,483,648 shred RAM bytes and 4,294,967,296 read-cache bytes**. Both nofile
limits were 65,536. Targeted environment inspection confirmed selected RUST_LOG
and disk TMPDIR; no speculative-disable or test skip/thread override appeared.
No reference capture or matched-input declaration was enabled.

Run log: `R/logs/bm-20260907T083510Z.log`, inode **22282692**. Source/process
identity is preserved in `launch-baseline.txt` and `run-identity.txt`.

Read-only retained sampler **bm-a1-sample-b331899**, pane `%16`, PID `3565877`,
started at approximately 08:36:10Z. It writes timestamped full loopback metrics,
process CPU/major faults/I/O/syscalls, memory/PSI/disk and bounded one-MiB log tails
under `R/samples` every 15 seconds, at most 360 iterations. It preserves a final
tail/resources on a failed metrics request and exits on observed failure. It
cannot signal, restart, build, change settings or repair bm; it is an evidence
collector, not a liveness/restart watchdog. Runtime has no fixed stop deadline.

## Bootstrap And Live Result

Default gossip selected full slot **444955709**, hash
`31iMNNfYA4ZB5CUwz1xTvYxXnXZAjBtyE39Gasv2JDVr`, initially paired with
incremental `445021126`. Normal runtime discovery refreshed the incremental
after the full download to **445023426**, from discovered peer
`Cm3pNKwc8d5LUhgUMdkyyFTcYnLgwS9zR6kyx5u7gUxY`, `64.130.47.151:8899`.
No operator peer override or reference-matched input selection occurred.

| Event | UTC / Evidence |
|---|---|
| Freshest incremental streaming | 08:47:28.822443Z, slot 445023426 |
| Sort/dedup/index phase began | 08:47:36.543300Z |
| Base index built | 08:49:18.852061Z; 1,163,470,139 accounts, 490,326 appendvecs |
| Snapshot store ready | 08:49:30.909285Z |
| Self-check passed | 08:50:15.269720Z |
| Spool seed harvested | 08:50:16.961714Z, 2,582 slots |
| First post-snapshot replay | 08:50:18.783373Z, slot 445023427 |
| First sampled count above 900 | 08:55:12Z, 901 canonical records/matches |

Self-check hash at 445023426:
`8rhZ7BfWyb9iWrZacBWZVRsVwae4JJKezitzdvaandCh`. Real mandatory bootstrap
status/protocol inputs were consumed before initialization/replay. Status sidecar:
inode `22282757`, 17,199,206 bytes, SHA-256
`b959a0f6f7fb59c688fabf9dbcbe279c3ffddab8bab818b55b9fb1080ad8359c`.
Manifest: inode `22282756`, 189,500,546 bytes, SHA-256
`1a26c3ae03d1319729d22dcd9f41e8419ad7639a3e0c9d8e53ba6b1d00e01766`.
`bootstrap-first-4MiB.log` and `bootstrap-identity.txt` preserve the evidence.

### Accounting And Roots

Every complete slice in `handoff-slice-summary.txt` satisfies exact computed
accounting. These are metrics samples, not independent reference transitions:

| UTC | Canonical | Computed | Matched | Pending | Executed Gauge | Finalized Gauge | Lag | Gauge Gap | Retained / Agree |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 08:50:38 | 63 | 64 | 63 | 1 | 445023489 | 445023462 | 587 | 593 | 17 / 17 |
| 08:55:12 | 901 | 902 | 901 | 1 | 445024327 | 445024303 | 617 | 623 | 256 / 256 |
| 09:05:06 | 2762 | 2763 | 2761 | 2 | 445026188 | 445026169 | 614 | 636 | 780 / 780 |
| 09:11:42 | 3852 | 3853 | 3850 | 3 | 445027282 | 445027268 | 772 | 788 | 1083 / 1083 |
| Handoff 09:11:46 | 3881 | 3882 | 3878 | 4 | 445027311 | 445027281 | 770 | 772 | 1086 / 1086 |

All rows have zero emitted mismatch and computed age-out. The 84-slice window
**08:50:38Z-09:11:42Z** added 3,787 matches and 3,789 canonical records. Slot
numbers are not execution counts: skipped slots appear later in this leg.
The old failure-length threshold was exceeded on a new input without recurrence;
there is no new live counter proving the exact historical late-completion
interleaving occurred. The deterministic regression owns that reproduction.

At handoff, oracle frontier was `445027310`, oldest pending **445026094** and
cluster pending zero. Some pending state is now an older hole, not only the head;
zero mismatch is not perfect oracle coverage. The last slice summary precedes
the separate handoff scrape, explaining its three versus four pending values.

Real root evidence and rooted writes advanced throughout, not only seed state:
the finalized gauge progressed above the bootstrap root, actual flush-commit
counter reached **3,851**, and prefilter admission root was **445027275** at
09:11:44.963112Z. Handoff unsealed slots/finalized lag were **32**, flush backlog
and error zero. Gauges have different emission cadences: an updated finalized
gauge can exceed an older periodic executed gauge transiently; that alone is not
an off-frontier root. The independently sampled tip/frontier gaps corroborate
the sustained lag without pretending these gauges are a joint atomic snapshot.

Direct decode insertions reached **4,622,403**, repair insertions **18,756**.
No selected fatal/panic or retention-admission-pause line appeared in bounded
live tails or the explicitly retained performance log interval. All 84 complete
replay slices emitted zero prefetch faults and flush errors. `bm_fatal` and
speculative failure/disagreement series were absent, not emitted zeroes.

### Near-Tip Limitation

The 20-minute **near-tip** clock never began. The observed window exceeded
21 minutes of real replay, but reported lag ranged 582-772 and widened overall.
This is not a fresh-bootstrap failure, renewed 900-record panic, root stall,
execution wedge, OOM, or near-tip pass. The leg remains advancing and nonfatal;
it was not stopped or restarted to hide the performance limitation.

## Measured Costs

The principal performance interval is **08:55:13.008744Z-09:05:06.934702Z**,
**593.925958 seconds**, using preserved metrics and `/proc` snapshots. It is
separate from the subsequent heavy-block slice and thread-CPU interval below.

| Observation | Measured Result |
|---|---|
| Canonical / tip slot advancement | 1,861 / 1,874, approximately 3.1334 / 3.1553 slots/s |
| Additional exact matches | 1,860 |
| Retained executions | 524 |
| Process CPU | 241,212 ticks at 100 Hz, approximately **4.06 CPU cores** |
| Process major faults | +178,362, approximately **300.31/s** |
| Process read bytes | +12,514,680,832, approximately **20.09 MiB/s** |
| Read / write syscall counters | +0 / +262,824; writes approximately **442.52/s** |
| W2 hit / miss increments | 15,463,462 / 2,126,495, **87.91% hits** |
| SVM load / SVM profiled time | 94.923 / 547.935 s, **17.32% load fraction** |
| Direct scan / steal | +504 / +479 pages |
| Memory PSI some/full avg10 | Zero at both endpoints, not proof of zero pressure between them |
| Cumulative OOM / swap | Still 2 / zero |

The combination of major faults/read bytes with zero `syscr` growth is consistent
with file-backed mmap reads, not an absence of account I/O. It does not by itself
prove disk saturation. No CPU-wide saturation or memory-envelope exhaustion was
demonstrated in this interval.

Canonical profiled means per slot: take **12.62 ms**, prepare **1.62 ms**,
sanitize/verify **5.83 ms**, execute **112.34 ms**, finalize **12.52 ms**, harvest
**93.30 ms**, oracle **0.19 ms**, scratch promotion **27.58 ms**, housekeeping
**3.12 ms**. These are emitted profile fields, not an additive CPU budget;
harvest includes worker work and other stages can use parallel handlers.

The corresponding exact runtime-log byte interval, offsets **34,920,942 through
104,857,519**, was read once with bounded `dd`, retaining selected events in
`performance-window-events.txt`. Its **524 logged retained steps** match the
metric delta: minimum **147 ms**, median **384 ms**, p95 **679 ms**, maximum
**1,105 ms**, mean **409.345 ms**, sum **214.497 seconds**. This is approximately
**36.12% of the measured interval** in logged retained-step wall time.

The exact source schedules a synchronous retained turn after four canonical
steps (`feed.rs:3203-3219`), and also on Wait. The timer starts after selection
and covers scoped execution plus freeze/selection/publication work. Thus retained
turn cost is a concrete serial throughput expenditure worth primary investigation,
not an isolated compiler/SVM CPU measurement or proof that one optimization will
close lag. No scheduling, cache, logging or speculative-disable flag was changed.

A separate later four-MiB heavy slice contained 25 retained steps, median **563
ms**, p95 **845 ms**, maximum **1,005 ms**, mean **568.52 ms**. The 09:06:11 feed
summary reported only 2.243 replay slots/s versus 3.201 tip slots/s, with the gate
not waiting; lag subsequently rose toward 770. This shows variable step cost,
not justification to extrapolate one quiet interval to sustained catch-up.

The separate **08:58:37.369418Z-09:00:29.410817Z** thread-CPU sample found the
largest measured thread increments at `bmReplayFeed` (3,871 ticks, approximately
0.35 core), `bmReplayHarvest` (3,314, approximately 0.30 core), then four
`bmReplayVerify0`-named threads (3,287/2,940/2,934/2,921 ticks; kernel names can be
truncated). Raw thread samples are preserved. The initial inline reducer had a
syntax error and produced an empty output; its corrected reduction is separate
`thread-cpu-deltas-checked.txt`. No bm operation or source change resulted.

### Memory And Disk

At 09:11:46Z, RSS/HWM/anonymous were **49,332,848 / 50,466,408 / 9,857,348 KiB**;
MemAvailable **50,600,776 KiB**, no swap, OOM counter still 2, memory PSI avg10/60
zero. The 84 replay slices observed **4,406,383,235-5,351,281,672 charged retained
bytes**, reported depth **0-8**, pending bank gauge **0-1**. These metrics do not
count all process anonymous RAM or prove all retained-ancestry dimensions.
Large branch-local epoch/reward fixtures and indefinite root-stall memory remain
unproven on the 64-GB host. No arbitrary RSS ceiling was applied.

Available disk was 220,304,760,832 bytes during indexing, 233,969,893,376 at the
handoff identity sample. The active log had reached 157,088,354 bytes at that
sample. `/tmp` usage was still 3,135,803,392 bytes. The authorized old-store
cleanup was sufficient; no further capacity deletion or administrative action
was needed or performed.

## Running Handoff

**Leave the advancing diagnostic running pending primary's performance decision.**
It has not met the near-tip criterion. Exact clean candidate, live executable
hash/inode, nofile 65,536, named paths, flags and retained run session are recorded
above. The gate pane is dead, exit 0; run pane `%15` and sampler `%16` remain live.
The sampler has a finite 360-slice horizon around 10:07Z, not a bm stop deadline.
No automatic restart, recovery, liveness-control loop or scheduled bm stop exists.

Final **09:16:24Z** verification rechecked clean exact HEAD, the sole bm PID,
both executable hashes and live panes. Replay reached **445028186**, finalized
gauge **445028171**, reported lag **758**, independent gauge gap **770**.
Accounting was **4757 = 4751 matched + 6 pending**, zero mismatch/age-out,
prefetch fault or flush error/backlog, and 1,333 retained executions/agreements.
Oldest pending remained **445026094**, so coverage gaps persist. Disk available
was **233,908,301,824 bytes**. No new selected fatal/panic line appeared in the
bounded tail. This follow-up extends the live handoff, not the closed 84-slice
summary or a near-tip claim. Local report whitespace validation passed.

The new store has its expected active six-byte dirty marker (inode `22803721`)
and no state/tmp/resume publication. It is **active writable state**, not yet a
clean checkpoint or terminal merely because the dirty marker is present. No new
fatal artifact was found at the runtime's extracted-root artifact location.

Next safe actions are bounded observation and primary-owned investigation of the
measured costs/coverage. **Do not pull, gate, rebuild or replace this checkout
while PID 3565749 runs.** If a later task selects ending it, reverify source,
process, executable and log identity and use the same unchanged checkout:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/prelatch-b331899-a1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  make -C /home/bm/prototype stop \
  LEDGER_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/ledger \
  LOGS_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/logs
```

This stop was **not executed**. No checkpoint reuse is selected. A future fatal
terminates the leg without retry; a timeout never authorizes pipeline signaling
or escalation. Any later cleanup requires its own exact path/disposition decision;
the current deletion approval was exhausted on the two obsolete `cb2a9e5` children.

## Evidence

`R/samples` preserves 15-second raw slices and bounded tails. `early-slice-summary.txt`
and `handoff-slice-summary.txt` preserve exact per-slice accounting; the latter
and `handoff-slice-extrema.txt` close the 84-slice observation window, not the run.
`passed-900.prom/.tail`, bootstrap evidence, performance interval/events, thread
samples, `handoff.prom/.tail`, `handoff-identity.txt` and `preservation-final.txt`
are retained. `evidence.sha256` passed complete verification. Active log and
continuing sampler files are not represented as immutable final-run digests.

| Evidence | SHA-256 |
|---|---|
| Candidate source archive | `36f2fb4ab9529447aab29af9f558f464c24c4e92efbca060fe29fd8638107954` |
| Handoff metrics | `6ba99ef38beb03e885dbf980825e8be39edc12475bd9ce1080c8bf5108a146d4` |
| Handoff bounded tail | `b417901f33b5df812b6af4986d635da1ba93b2e6a01817c099f2d61849f8bcb4` |
| Handoff identity | `eb71496d5419992b88383b34aa4409563377674d58a983cccb7d9ce23afe691a` |
| Performance raw summary | `c9ad680b7872e95feef36e4b1d7f29d072396a5609b517d818f75364be2f08d7` |
| Performance log interval events | `2dd319b75d9ca169a62bda8d99d1fed81091664147a3b6f52c37e4f1896be580` |
| 84-slice replay summary | `f2ea3ad8b6c56cdf3e88ff706cfabb26e7b5a6a7cc3ecbaae4538877e390be9f` |

At **09:12:58.876704Z**, all preserved old metadata, old logs, failed candidate
log/quarantine and historical default state/fatal artifact checksums passed again.
The two deleted paths remained absent; failed `f3240d7` dirty/no-checkpoint state
remained unchanged. No failed store was reopened, repaired or partially deleted.
Primary owns STATUS/CHANGELOG, commits and the next runtime/performance decision.
