# Observer Root P1 Canary

## Outcome

The exact `dd409f66b0429867db60fbc58337df3686015610` Linux gate passed all
730 top-level tests and the release workspace build. Its fresh P1 canary then
**failed** at 2026-09-07T16:31:14Z with:

```text
bank-state integration: required frozen-bank confirmation evidence exceeded capacity
```

The failure occurred after canonical slot `445109563`, approximately nine minutes
after first canonical replay. Terminal oracle accounting was
**890 computed = 887 matched + 3 pending**, zero mismatch and zero age-out.
Fresh bootstrap/status initialization, self-check, more than 128 exact matches,
root advancement, identity-qualified evidence emission, and the optional capture
producer were exercised. These do not turn the fatal canary into acceptance.

bm exited 1; `make run` and its retained pane exited 2. The store is
**terminal/dirty, with no checkpoint and no reuse authorization**. Capture has a
valid nonvacuous prefix but correctly omits `end` after the fatal; it is not a
complete transition window. No reference was compared. S6/S7/S8 remain open.

At final verification, 16:38:56Z, P1 was idle with the clean source checkout still
at the exact candidate. No restart, reopen, repair, cleanup, stop signal, or
automatic retry was performed. The process had already exited when the fatal
was observed, so there was no live process for a supported `make stop`.

## Scope And Identity

The operator selected P1 only, an exact-SHA gate followed by a fresh bounded
capture-enabled canary, default F1/gossip inputs, 4-GiB read cache, 2-GiB shred
RAM and 2,048 shred slots. The requested observation target was at least 128
exact matches and useful new-path coverage, with 15 minutes near tip if possible
and an absolute maximum of 30 minutes after first replay. A no-post-seed-execution
condition over 180 seconds with flowing inputs would require evidence and a
supported stop. Neither the 30-minute bound nor that no-execution condition was
reached: the fatal terminated this leg first.

Only `bm@bm-eu-p1` was accessed. A1, D1, and all other hosts were not inspected or
modified. Production `ObserverRootWriter` remains disabled: main/feed do not
acquire its capability. Its isolated writer tests are gate evidence, not live
observer-selected persistence. No product source, dependency, configuration,
`STATUS.md`, or `CHANGELOG.md` edit, commit, or push was made. This report is the
only local repository edit in this lane.

Before execution, current status/policy, host procedure, both active machine
summaries, the [preparation report](2026-09-07-observer-root-preparation.md),
Makefile, main bootstrap/shutdown, capture producer/bridge, store lifecycle,
and relevant emitting code were inspected. Earlier P1 evidence remained intact.

| Item | Identity |
|---|---|
| Host and checkout | `bm-eu-p1`, `/home/bm/prototype` |
| Branch | `v0.1-spec-replay` |
| Preflight HEAD | `8ac2764a49527eb54076184dd96b2acd271ca85b` |
| Gated/run HEAD | `dd409f66b0429867db60fbc58337df3686015610` |
| Git tree | `7b5726fa68f988b2ff5bf5d1a410fecf814b4c8d` |
| Unchanged Agave pin | `3e516432e5d4029c16ee88c59a9bda02e997cb5a` |
| Runtime executable | `/home/bm/prototype/target/release/bm` |
| Executable SHA-256 | `e04a6c7d10e5d4d7510176bba02ec31c8fab29a4fc051b202a56d94d9f3e67bd` |
| Executable device/inode, size | `65027/941098`, 43,600,360 bytes |
| Executable mtime | `2026-09-07T16:00:48.379726548Z` |

The full candidate SHA was resolved locally first. At 15:56:50Z, P1 was idle and
clean at `8ac2764`, with thirteen dead retained panes and the expected old binary
digest `b89a2ca3fde2b7289e90854e6589ff9b200a64ed8abdb127d9ed47c5194cc2e5`.
Available disk was 958,152,097,792 bytes, approximately 892 GiB.

Parent `ls`, canonical-path and symlink checks, mountinfo inspection, and absence
checks preceded creation of:

```text
/home/bm/.blockmachine/root-prep-dd409f6-p1
    ledger/
    snapshots/
    logs/
    tmp/
    capture/
```

The paths are bm-owned on the existing ext4 root filesystem, with no nested
mounts. No old/default store was selected. The new run/session names were unused.
The 850-GiB launch-capacity check passed; no cleanup was necessary. The unchanged
old HEAD/worktree, no-workload scan, old executable digest, path/resource facts,
and 44 prior gate-evidence checksums were preserved in `preflight.log`.

## Fetch And Gate

All SSH calls used short connections with:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

SSH tool limits were 45 seconds; longer waits occurred locally between separate
polls. Long-running work was retained in tmux. Remote filesystem inspection and
generated evidence capture used shell tools because the specialized filesystem
tools are local-only. Log reads were bounded; full logs stayed on P1.

The existing task branch was advanced by exact SHA, not a moving origin head:

```bash
timeout 30s git -C /home/bm/prototype fetch origin dd409f66b0429867db60fbc58337df3686015610
git -C /home/bm/prototype merge --ff-only dd409f66b0429867db60fbc58337df3686015610
```

FETCH_HEAD was checked before merging; exact HEAD and clean worktree were checked
afterward and inside the gate shell. `Cargo.toml`, `Cargo.lock`, `Makefile`, and
`bank_capture.rs` were verified unchanged from `8ac2764`. Their hashes are in
`source-after-fetch.log`. The SHA-only fetch left the old local tracking ref
unchanged, hence `[ahead 2]` in status; porcelain worktree output was empty.

Gate session: `bm-p1-root-prep-dd409f6-gate`, pane `%13`, shell PID `3477939`,
cwd `/home/bm/prototype`, `remain-on-exit on`. The gate ran
15:58:42Z-16:00:48Z and retained exit 0, with full output in `gate.log`:

```bash
export PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export TMPDIR=/home/bm/.blockmachine/root-prep-dd409f6-p1/tmp
make gate
```

`RUST_TEST_THREADS`, `RUST_TEST_SKIP`, and `MAKEFLAGS` were unset. No assertion,
concurrency, feature, or test-selection override was used. The unchanged Makefile
set test `nofile` to 65,536. Toolchain was Rust/Cargo 1.98.0, compiler commit
`88d9e12ae178fab0fb5cc050a94da85685d449ea`, LLVM 22.1.8, Linux x86-64.

| Step | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed, 16.47 seconds |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed, 17.39 seconds |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | Passed; test compilation 49.04 seconds |
| `cargo build --workspace --release --locked` | Passed, 8.49 seconds |

Actual top-level totals: **370 replay + 110 shred + 43 binary + 207 other = 730**,
zero failed/ignored/measured tests. All thirteen isolated root-writer tests are
included in replay, not added again. Two intentional loader subprocess passes
with 369 filtered tests are separately checked and excluded from 730. All three
source-provenance tests passed. The existing proc-macro-error2 future-compatibility
warning remained nonfatal. No gate retry was needed; `git diff --check` passed.

## Fresh Run

After another exact-source, no-workload, gated-binary digest, empty selected
directory, no-symlink/mount, unused-port, and capacity check, the fresh run launched
at 16:02:34Z in session `bm-p1-root-prep-dd409f6`, pane `%14`, shell PID `3483775`.
The shell exported the same PATH/TMPDIR and set `ulimit -n 65536` before:

```bash
make run \
  LEDGER_DIR=/home/bm/.blockmachine/root-prep-dd409f6-p1/ledger \
  SNAPSHOT_DIR=/home/bm/.blockmachine/root-prep-dd409f6-p1/snapshots \
  LOGS_DIR=/home/bm/.blockmachine/root-prep-dd409f6-p1/logs \
  SHRED_RAM_SLOTS=2048 SHRED_RAM_BYTES=2147483648 READ_CACHE_BYTES=4294967296 \
  EXTRA_FLAGS='--bank-capture /home/bm/.blockmachine/root-prep-dd409f6-p1/capture/bm.ndjson --bank-capture-revision dd409f66b0429867db60fbc58337df3686015610 --bank-capture-window p1-root-prep-dd409f6-diagnostic'
```

`BM_FLAGS` was not overridden: `--fresh-snapshot`, default `--ingress jito`,
gossip `0.0.0.0:8002`, Jito `0.0.0.0:8001`, repair 9001, metrics 9100, RPC 8100
and stream 8101 were present. No alternate endpoint, voting, reference trace,
or root-writer activation was added.

bm PID was `3483788`, parent `3483786`. At 16:03:08Z, `/proc/3483788/exe` and
the gated on-disk executable matched in inode, size, mtime and SHA-256. Actual
argv, cwd and soft/hard descriptor limits of 65,536 are in `running-identity.log`.
The runtime log is `logs/bm-20260907T160235Z.log`; `launcher.log` also preserves
the wrapper output and exit status. Existing stores and logs were untouched.

## Bootstrap And Progress

Gossip initially selected full snapshot `445055734`, hash
`Enesjcg1J2nTwJ5umHCQFRabigJQ6MHJ8qiCaE6iRP4h`, and incremental `445105770`.
The normal fetch flow refreshed the incremental after full extraction and
actually consumed `445108670`, from peer
`Cm3pNKwc8d5LUhgUMdkyyFTcYnLgwS9zR6kyx5u7gUxY`, `64.130.47.151:8899`.
This was runtime discovery, not an agent endpoint override. Compressed archives
were streamed rather than retained on disk; no compressed-file SHA is claimed.

| Event | UTC Time / Evidence |
|---|---|
| Snapshot store ready | 16:20:49.223968Z, slot `445108670`, 1,163,810,709 accounts |
| Bank-hash self-check passed | 16:22:10.461392Z, hash `5jBcdkLTFg359ymFKQoAhLNf9t2AXA9BSkrsWGYPi6AM` |
| Replay driver ready | 16:22:10.620710Z, epoch 1030, read cache 4,294,967,296 bytes |
| Capture started | 16:22:10.626914Z, after bootstrap bank publication |
| First canonical replay | 16:22:14.561703Z, slot `445108671`, 1,238 entries / 1,180 transactions |
| Fatal after canonical `445109563` | 16:31:14.050069Z |

The mandatory status-cache load/checksum, snapshot SlotHistory validation,
branch status initialization, and blockhash-age initialization precede the
observed driver-ready/capture/replay stages in the unchanged production caller.
This is successful traversal of that mandatory path, not a separate status-pass
log message. The 21,193,852-byte pristine sidecar remains intact at
`ledger/extracted/db/bootstrap-status-cache-v1.bin`, SHA-256
`5f9b5eae4541fe46f72419d30947edea07f4d299c77e5b937e54979f40f3a568`.
Its header slot/bank hash also matches the capture's initial identity.

First canonical execution occurred about 85 seconds after store readiness, so
the 180-second no-post-seed-execution stop condition did not fire. The announced
30-minute post-first-replay deadline was 16:52:14Z, well after this fatal.

| Observation | Computed | Matched | Pending | Age-Out | Mismatch | Frontier | Root Tip | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 16:23:10 scrape | 72 | 71 | 1 | 0 | 0 | 445108741 | 445108721 | 967 |
| 16:27:22 scrape | 500 | 499 | 1 | 0 | 0 | 445109173 | 445109148 | 1,351 |
| 16:30:21 scrape | 798 | 796 | 2 | 0 | 0 | 445109471 | 445109452 | 1,599 |
| 16:31:14 final feed log | 890 | 887 | 3 | 0 | 0 | 445109563 | See durable boundary below | 1,704 |

Each oracle row satisfies exact computed accounting. Root tip names the emitted
cluster-finalized metric, not an independent reference. The fatal artifact and
main exit report the durable bank boundary `445109529`; unrooted writes above it
remain dirty, not a checkpoint. Final oracle-reconciled frontier was `445109561`.

At the last successful scrape, identity evidence emitted 811 computed/canonical
identities, 779 rooted identities, 33 retained identities, and 78 retained
executions. Counters have different emission cadences; they are not added to
oracle accounting. Duplicate-dumped, orphaned and overcost identities were zero
in that scrape. Direct decoded ingress advanced throughout bootstrap/replay;
no live duplicate replacement/dump is claimed merely from packet duplicates.
Prefetch faults and overlay flush error were zero in all retained live samples.

The match-count target passed, but lag grew and the leg lasted only about nine
minutes after first canonical replay. The 15-minute near-tip criterion did not
pass; this 32-GB diagnostic is not the 64-GB acceptance bar.

## Fatal Classification

`apply_cluster_roots` in `lib/replay/src/feed.rs` refused root work because
`CommitmentTracker::evidence_failed()` was sticky true. In the pinned candidate,
`observe_vote` can set it when evidence for an already-frozen slot encounters
the `1 << 19` intake-entry cap, a 512-byte intake reservation failure, or a
per-slot tally reservation failure. The emitted message does not distinguish
those branches; the exact exhausted counter/budget was not established here.
No source fix, cap increase, replay retry, or guessed attribution was attempted.

This is a bank-state/evidence-capacity fatal, **not an oracle bank-hash mismatch**
and not an observed kernel OOM. The later generic worker/root-drain shutdown
messages follow fatal propagation and do not establish a separately attributed
input-worker failure. Main recorded `feed_exit=Some(Fatal)`,
`shutdown_failed=true`, `replay_fatal=true`, refused checkpoint publication,
and exited 1. Its wrapper finished at 16:31:20Z with `make_run_exit=2`.

The 37,656,665-byte quarantine is preserved at:

```text
/home/bm/.blockmachine/root-prep-dd409f6-p1/ledger/extracted/fatal-evidence-slot-445109563.txt
```

Its header records durable bank `445109529`, current slot `445109563`, and
`fatal_tx=none-captured`. At final inspection, `db/delta/dirty` existed;
`db/state.bin`, `db/state.bin.tmp`, and `db/meta/resume_checkpoint` were absent.
The entire failed store remains in place, closed and forbidden for reuse.

## Capture Classification

Capture path: `capture/bm.ndjson`, 361,452 bytes. Its producer identity is:

```text
revision:  dd409f66b0429867db60fbc58337df3686015610
run_id:    bm-1788798130.626024051-3483788
window_id: p1-root-prep-dd409f6-diagnostic
initial:   processed = confirmed = slot 445108670,
           bank hash 5jBcdkLTFg359ymFKQoAhLNf9t2AXA9BSkrsWGYPi6AM
```

A read-only, single-file Python JSON validation checked field/schema types,
duplicate JSON keys, the exact revision/run/window provenance, initial identity
against the bootstrap sidecar header, 32-byte base58 bank hashes, contiguous
sequence numbers, actual per-commitment identity changes, timestamp syntax,
nonvacuity, and newline termination. It did not compare the file to itself or
to another trace and did not require monotonically increasing slots.

The result is **valid prefix, incomplete window**: 1,767 transitions, comprising
889 processed and 878 confirmed, sequence `1..1767`. There are 1,768 complete
newline-terminated JSON rows including `begin`. Expected `end` sequence `1768`
is absent. The last processed identity is slot `445109563`, hash
`8ch1nWdBdpDWVS7eGTu2MJoRtLtrd6fGYnAGDgEuh8xk`; last confirmed is `445109560`,
hash `DU26EbSD9VqxSVZhgmAv7LGj2noFqVyP92249G16Qtvg`.

Main explicitly aborted capture after the replay fatal, and the producer logged
`bank capture aborted; end omitted`. No earlier independent capture I/O or
sequence failure was observed. This missing end is a consequence of the failed
replay/store outcome, not a bank-hash mismatch and not permission to claim a
completed capture. The diagnostic window label asserts no matched input/reference
barrier. **No paired S6 claim is made.** Details are in `capture-validation.json`.

## Evidence And Handoff

All evidence is under `/home/bm/.blockmachine/root-prep-dd409f6-p1`.
`SHA256SUMS` covers 51 preserved artifacts, including all root-level gate/run
observations, metrics snapshots, capture validation, runtime log, capture,
quarantine and pristine bootstrap sidecar. All 51 checks passed; all 44 prior
P1 gate-evidence checks passed again. The manifest's own verification output is
in `checksum-verification.log`, outside the manifest to avoid self-reference.

| Artifact | SHA-256 |
|---|---|
| `SHA256SUMS` | `a18d826eddfc4d4bbdf49580e12073ef2f890bfe5512f51b036600a7f0ed3db5` |
| `gate.log` | `0fa99a0ad1ee542d5eb233d6a134b0e808d79a2d84a428ace1a00ab1dfad2d37` |
| `logs/bm-20260907T160235Z.log` | `ffa6924088d263640325721afd3a57f3fcba2fb24006ac742fa1d28280d11fdb` |
| `capture/bm.ndjson` | `861029f604a31b92a88134b336778f746e58b06720f15cdb992f04b54b4f2b04` |
| `capture-validation.json` | `028d296768927987d2ccc2402369731c9838f0b1c2f829e7164ba3379814b0bf` |
| `ledger/extracted/fatal-evidence-slot-445109563.txt` | `56029dab20b01f8b24785a184ea647781d2491d2636898402f2ce47dbae9d3fd` |
| `final-replay-accounting.log` | `f1260920f22e7035b5c1016e2be52a3f5ab651b15fd40699fb21ade5d83408d4` |
| `final-verification.log` | `b5825d98207e17b5d2a35bfc5f62b3916543a71d396347e0a27f42c425bf52da` |

The exact gate test executable digests, startup process/argv, bootstrap timeline,
first replay, terminal identity/markers, bounded terminal tail, and individual
metrics samples remain in their named sibling evidence files. No full ledger
scan, deletion, or store reopening was needed for this classification.

Final resource inspection found 386,613,633,024 disk bytes available, no swap,
unchanged `/tmp` usage of 95,145,984 bytes, and cumulative kernel OOM count still
2. Old/default stores, old test fixtures and all prior P1 logs were preserved.
The new failed store and its capture/quarantine also remain untouched.

P1 is idle at clean source `dd409f6`; gate pane `%13` retains exit 0 and runtime
pane `%14` retains exit 2. There is no queued restart, stop, cleanup, or resume.
The next blocker is the live confirmation-evidence capacity fatal, with its
precise saturation branch still unclassified. The root writer remains disabled
in production, the canary failed, no clean checkpoint exists, and full S6 remains
open.
