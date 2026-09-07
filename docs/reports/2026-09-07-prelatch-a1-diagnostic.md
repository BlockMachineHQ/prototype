# Pre-Latch A1 Diagnostic

## Outcome

**The fresh diagnostic failed and A1 is idle.** Exact candidate
`f3240d72628d0cc9b167e5dea3ddbe111925a693` passed the unchanged full host gate
(691 top-level tests and release build), fresh mainnet initialization and bank-hash
self-check, then panicked at `observer.rs:718` during canonical advancement at
07:43:15Z. The assertion compared absent retained metadata (`None`) against the
validated prior canonical bank at `445010425`, after replay of `445010426`.

The supervised failure preserved quarantine evidence and exited bm status 1,
without checkpoint authorization. The new store is **terminal/dirty, closed and
not retried**. Last complete feed accounting was `876 = 873 matched + 3 pending`,
zero mismatch/age-out; this predates the panic and is not a terminal oracle total.
The completed log contains 900 canonical `slot replayed` records and 279 retained
freeze records. At least 246 retained hash agreements were measured before exit.
Lag widened from about 760 to 875 slots; the 20-minute near-tip window never began.

The old `cb2a9e5` baseline clean-stopped at `445006631` at 07:18:46Z. Its complete
store/logs and the historical default ledger remain preserved, not selected for
reuse. Final preservation checks at 07:49:08Z found the exact clean candidate and
unchanged gated binary, no bm/build workload, and 237,639,548,928 disk bytes free.

This is the explicitly selected **fresh A1 diagnostic**, despite D1's failed
near-tip target, not S6 parity or 48-hour acceptance. No matched reference inputs
or logical capture barriers were agreed, so bank capture is not enabled. The
legacy latch remains enabled. Large branch-local RAM fixtures do not prove the
64-GB production envelope.

## Scope And Sources

The operator assigned A1 only, supported stop of the unchanged old leg, exact
candidate deployment, the full 691-test gate and release build, fresh named paths,
default F1/gossip inputs, and at least 20 minutes of near-tip observation with
advancing exact matches, real root evidence and retained execution. A healthy run
may remain running in retained tmux; no fixed-duration stop is selected.

This lane owns only this local report. Primary owns STATUS, CHANGELOG and commits.
Concurrent source/docs work was left untouched. No P1, D1, Sahil or F1 access,
source edit, commit, package/service/firewall change, credential inspection,
page-cache clearing, swap change, cleanup or failed-store retry was performed.

Read before mutation: current STATUS/CLAUDE, host procedure, both active machine
summaries, old A1 report, integration/preparation reports, D1 fresh/resume and P1
gate reports, and the current pinned-observer report. Runtime inspection covered
exact old/new main initialization/shutdown, feed drain callers, unchanged store
publication/refusal and Makefile run/stop/gate recipes. New initialization requires
actual bootstrap status/protocol identity and checkpoint extensions; no old-state
migration or fallback was selected.

All SSH calls use ConnectTimeout 10, ServerAliveInterval 10 and
ServerAliveCountMax 2. Subsequent calls also explicitly set BatchMode, strict host
key checking and disabled host-key updates. Long stop/gate/run work uses retained
tmux; SSH calls remain short. Shell file tools are necessary for remote evidence,
which the local filesystem tools cannot access. Runtime tails are bounded rather
than repeatedly scanning the multi-GB old log.

## Baseline Identity

Read-only preflight began at **07:16:35Z**, followed by preserved evidence at
**07:17:54Z**, as `bm@bm-eu-a1`:

| Item | Verified Value |
|---|---|
| Checkout | `/home/bm/prototype`, clean `v0.1-spec-replay` |
| Old HEAD | `cb2a9e55b1177eec256610f8d0996e0e51c84df0` |
| Run / pane / bm PID | `bm-a1-soak-cb2a9e5` / `%6` / `1840105` |
| Process parent / start | `1840103` / 2026-09-06 21:11:03Z |
| Process cwd and executable | `/home/bm/prototype`, `target/release/bm` |
| Disk and live device/inode | `65027/934252` |
| Binary size / mtime | 41,895,032 bytes / 2026-09-06 21:08:58.512420658Z |
| Disk and live SHA-256 | `c1a43f9e2381dd46ee5fb461d7ed219b03e1ffc34f0a9a6d1e216e8b6f08d5db` |
| Old root | `/home/bm/.blockmachine/soak-retained-cb2a9e5` |
| Old run log | `logs/bm-20260906T211104Z.log`, inode `16426972` |

Old argv retained fresh snapshot, Jito/F1 ingress, exact old ledger/snapshot paths,
default gossip/repair/API/metrics binds, 2,048 shred RAM slots, 2-GiB shred RAM and
4-GiB read cache. Its historical process had nofile soft 1,024 / hard 524,288;
this was not silently described as the new leg's selected 65,536 limit.

Old/new Makefile blob is `1dd1e3ef3669cccd16134a0badfe75221b8c8189`; old/new
store blob is `6b1c88e0c95dd7f6bcfb7b60c711b94781bcbf55`. Old main blob is
`62e1e2475da8f1da31dbc4fc182467cf83b4e3a0`, new main
`d2716289ed207771dca24b83b55dd1690e6b8a38`. Remote hashes matched inspected source.

### Pre-Stop Accounting

The bounded loopback metrics scrape at 07:17:54Z recorded:

| Metric | Value |
|---|---:|
| Computed / matched / mismatch | 112,575 / 112,429 / 0 |
| Computed age-outs / computed pending / cluster pending | 137 / 9 / 0 |
| Executed / oracle frontier | 445006500 / 445006499 |
| Tip / reported lag | 445006523 / 0 |
| Finalized tip | 445006487 |
| Retained execution / hash agreement | 80 / 45 |
| Prefetch fault / flush error / flush backlog | 0 / 0 / 0 |
| Oldest unreconciled | 444999782 |

Exact accounting: `112575 = 112429 + 137 + 9`. Tip minus executed was 23 slots;
those gauges have different emission cadences from reported lag. This baseline
was advancing but had incomplete oracle coverage, not perfect acceptance.

RSS/HWM/anonymous were 48,339,536 / 53,500,164 / 16,336,308 KiB, MemAvailable
44,428,201,984 bytes, no swap. Cumulative `oom_kill` remained 2. Memory PSI
some/full avg10 were both 0.09. Runtime disk available was 810,940,952,576 bytes;
the unrelated `/tmp` tmpfs used 3,135,803,392 bytes and was not cleaned.

Evidence directory, created after exact parent and absence/symlink checks:
`<old-root>/rotation-f3240d7`. It preserves preflight, a timestamped full metrics
scrape, a two-MiB pre-stop tail and the old tracked source archive.

## Supported Baseline Stop

Immediately before signaling, clean exact HEAD, sole PID, cwd/executable, both
inodes/hashes and Makefile-selected latest log were rechecked. New retained tmux
`bm-a1-stop-cb2a9e5-for-f3240d7`, pane `%8`, PID `3538428`, started at
**07:18:28Z** from the unchanged `/home/bm/prototype` checkout:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  make stop \
  LEDGER_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/ledger \
  LOGS_DIR=/home/bm/.blockmachine/soak-retained-cb2a9e5/logs
```

Output is `<old-root>/rotation-f3240d7/stop.log`, outside the runtime logs
directory. The Makefile issued one direct SIGINT, with its unchanged 900-second
timeout. No pipeline/tmux signal, additional signal or escalation occurred.

At **07:18:28.971960Z**, root drain began with frontier `445006631`, applied root
`445006593`, a real 38-slot gap, and 840-second internal budget. Final feed at
**07:18:40.620237Z** recorded `112706 = 112559 matched + 137 age-outs + 10 pending`,
zero mismatch. Its shutdown tip/lag had stopped updating and is not a current
cluster-lag sample.

Publication succeeded at **07:18:46.628326Z**, slot **445006631**. By 07:19:13Z,
both old run and supported stop were complete, stop pane retained exit 0, bm exit
0 was present, and no bm process survived. The full old store remains in place:

| Checkpoint Item | Identity |
|---|---|
| State | `ledger/extracted/db/state.bin` |
| Device/inode / size | `65027/16427273` / 355,666,013 bytes |
| State mtime | 2026-09-07 07:18:46.216443933Z |
| State SHA-256 | `aa29679f1a1338b697a170920b8aa0ef8e4e4129f13024551d226b14293baca1` |
| Resume marker | `65027/21760813`, four bytes, 07:18:46.620468046Z |
| Dirty / temporary state | Both absent |
| Stop-log SHA-256 | `fb0dbb2c24490c40c689bf0fb8bb6f5b043a0a528a01ad41ec1adac9df826515` |

The historical default ledger's state and resume-marker inode/size/mtime remained
unchanged (`65027/933505`, 134,898,768 bytes; `65027/16421785`, four bytes).
Neither closed store is selected for reuse. `closed-checkpoint.txt` and a bounded
`after-stop.tail` preserve the result. No cleanup was needed.

## Candidate Deployment

New root, abbreviated `R` below:

```text
/home/bm/.blockmachine/prelatch-f3240d7-a1
```

Parent `ls`, canonical path, absent target/symlink, mount and disk checks preceded
creation of `R/{ledger,snapshots,logs,tmp}`. All are new, bm-owned directories on
`/dev/vda3` ext4; `R/tmp` has the same device as `/home/bm`, not `/tmp` tmpfs.
After old checkpoint publication, 810,579,419,136 bytes were available, roughly
755 GiB, leaving about 155 GiB above the conservative 600-GiB fresh estimate.

After repeat idle/clean-old-HEAD/stop-success guards, the exact pull was:

```bash
timeout 40s git -C /home/bm/prototype pull --ff-only origin \
  f3240d72628d0cc9b167e5dea3ddbe111925a693
```

It fast-forwarded to the exact selected candidate, not a later docs-only origin
tip. At 07:20:00Z the worktree was clean, HEAD exact, tree
`2569a1228208ff4f5a8d7bf9074fc2f269f7595b`. Pulling by SHA left the cached
tracking ref stale (`ahead 3`); this is not an uncommitted runtime difference.

| File | SHA-256 |
|---|---|
| Cargo.toml | `45ea4d06e18da715d6a5223edec90c08e7a445596edbd55e0fa127190b8a6a3b` |
| Cargo.lock | `3ebc0c27f978cd92806b01754ca575d3e9222a9ddfe9960427429c4cb095c3ec` |
| Makefile | `8dfc9a1a895961ea85e959a66471590cfb4b30ebe5ad7b8d0773cc09541176fc` |

Agave remains pinned to `3e516432e5d4029c16ee88c59a9bda02e997cb5a`. `R/pull.log`,
`preflight.txt`, `candidate-source.txt` and `source-f3240d7.tar` preserve identity.

Gate session: `bm-a1-gate-prelatch-f3240d7`, pane `%9`, PID `3539243`, retained
on exit, cwd `/home/bm/prototype`, output `R/gate.log`. It uses existing Cargo
PATH, `TMPDIR=R/tmp`, nofile 65,536 and unchanged `make gate`. No concurrency,
assertion, test selection, dependency, feature or Makefile override was applied.

### Full Gate Result

The first and only gate ran **07:20:01.040993Z-07:21:25.185942Z**, retained exit 0.
Existing toolchain: `rustc 1.98.1 (48a229cea 2026-09-01)` and
`cargo 1.98.1 (797e8a9bc 2026-08-05)`. A1's toolchain/binary digest differs from
the P1/D1 1.98.0 build; no cross-host binary-byte identity is claimed.

| Unchanged Makefile Stage | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed, 12.37 s |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed, 10.77 s |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | 691 top-level passes; zero failures/ignored |
| `cargo build --workspace --release --locked` | Passed, 5.83 s |

The raw result sum was 693, including the two intentional one-test loader
subprocesses with 337 filtered tests each. They are excluded from the 691 total,
not evidence of a partial workspace gate. The existing proc-macro-error2 future
compatibility warning remained nonfatal. No gate retry or fixture cleanup occurred.

Gate log: inode `21761009`, 65,395 bytes, SHA-256
`0b2ce19df1928cc78a24afc78b05f1b7ac36eda12626f31eac43fb24ddded26d`.
`R/gate-result.txt` preserves stage summaries, count checks and binary identity.
After gate, disk availability was 807,096,758,272 bytes; `/tmp` usage was unchanged.

## Fresh Launch

After clean exact HEAD, gate success, no-workload, canonical path and empty
ledger/snapshots/logs checks, the new run launched at **07:22:39Z**. Tmux
`bm-a1-prelatch-f3240d7`, pane `%10`, launcher PID `3543376`, cwd
`/home/bm/prototype`, retained on exit, executed:

```bash
ulimit -n 65536
env TZ=UTC TMPDIR=/home/bm/.blockmachine/prelatch-f3240d7-a1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  RUST_LOG=info,bm_replay::driver=debug,bm_replay::observer=debug \
  make run \
  LEDGER_DIR=/home/bm/.blockmachine/prelatch-f3240d7-a1/ledger \
  SNAPSHOT_DIR=/home/bm/.blockmachine/prelatch-f3240d7-a1/snapshots \
  LOGS_DIR=/home/bm/.blockmachine/prelatch-f3240d7-a1/logs
```

bm PID **3543382**, parent `3543380`, UTC ps start 07:22:38Z. Both gated disk
and live `/proc/3543382/exe` matched device/inode **65027/934305**, 43,038,344
bytes, mtime **07:21:25.097936482Z**, SHA-256:

```text
96eedbce933c423f28a1e2dea48d4beb367d9167a75fbd3c2d90d8bfd19b0b14
```

Actual argv retained `--fresh-snapshot --ingress jito`, the three selected paths,
gossip `0.0.0.0:8002`, Jito `0.0.0.0:8001`, repair port `9001`, metrics
`0.0.0.0:9100`, RPC/stream `0.0.0.0:8100`/`:8101`, 2,048 shred RAM slots,
2,147,483,648 shred RAM bytes and 4,294,967,296 read-cache bytes. Both live nofile
limits were 65,536. Targeted environment inspection confirmed selected RUST_LOG
and TMPDIR, with no speculative-disable or test-thread/skip override. No capture,
peer override or other non-default endpoint was added.

Log: `R/logs/bm-20260907T072239Z.log`, inode `21761211`. `launch-baseline.txt`
and `run-identity.txt` preserve launch identity. Cargo's normal freshness check
did not replace the gated executable.

## Bootstrap And Replay

Default gossip selected full slot **444955709**, hash
`31iMNNfYA4ZB5CUwz1xTvYxXnXZAjBtyE39Gasv2JDVr`, and initially incremental
`445007326`. Normal streaming acquisition refreshed the incremental after the
full to **445009526**, from discovered peer
`AYmnzRqjdnDckxgXXzCHeZjXKoSbY7Lg6YiErfibSckY`, `185.191.117.10:8899`.
This was runtime selection, not an operator endpoint/input override. No completed
compressed archive or reference-matched snapshot pair is claimed.

| Event | UTC / Evidence |
|---|---|
| Fresh incremental streaming | 07:34:39.333981Z, 650,446,190 compressed bytes |
| Sort/dedup/index phase began | 07:34:46.309518Z |
| Base index built | 07:36:40.946502Z; 1,163,450,619 accounts, 476,436 appendvecs |
| Snapshot store ready | 07:36:53.290603Z, slot 445009526 |
| Bank-hash self-check passed | 07:37:39.537787Z |
| Spool seed harvested | 07:37:41.394437Z, 2,518 slots |
| First post-snapshot `slot replayed` | 07:37:43.099953Z, slot 445009527 |

Self-check hash: `BWhxs6c8QPZGPLdHFnQmAh2po1mh6z5cunJ3Dw1gPC1J`.
Mandatory bootstrap inputs were consumed before replay. The persisted status
sidecar is 21,450,670 bytes, inode `21761230`, SHA-256
`9dcf79b8f781dff5043b7f5e218221694c4ce94e86eaa23f833eb8083f6cb53a`.
Manifest is 189,507,810 bytes, inode `21761224`, SHA-256
`ee2fdb0b330f1a1e68987f9464babcf28c42b8752177fa972022039bb5fcf09a`.
`bootstrap-first-4MiB.log` and `bootstrap-identity.txt` preserve these observations.

The first ad hoc replay sample at 07:38:11Z showed 35 computed, 34 matched, one
pending, 27 retained executions/hash agreements, and finalized tip `445009552`.
Minute samples then showed:

| UTC | Computed | Matched | Pending | Executed | Finalized Tip | Reported Lag | Tip Minus Executed | Retained / Agree |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 07:38:35 | 123 | 122 | 1 | 445009648 | 445009624 | 768 | 779 | 45 / 45 |
| 07:39:35 | 284 | 282 | 2 | 445009809 | 445009784 | 799 | 807 | 97 / 97 |
| 07:40:35 | 444 | 441 | 3 | 445009969 | 445009940 | 833 | 837 | 152 / 152 |
| 07:41:35 | 621 | 618 | 3 | 445010146 | 445010116 | 845 | 848 | 199 / 199 |
| 07:42:36 | 784 | 781 | 3 | 445010309 | 445010277 | 872 | 872 | 246 / 246 |

All complete replay samples satisfy exact accounting, with zero emitted mismatch,
computed age-out, prefetch fault and flush error/backlog. Fatal and speculative
failure/disagreement series were absent in these pre-failure samples, not emitted
zeroes. Metrics cadence did not capture the later fatal gauge before process exit.
The independently read tip/frontier gaps corroborate the lag trend despite their
different emission cadences. This is not an independent-reference measurement.

Real root progress occurred, rather than seed-only no-op rooting: finalized tip
advanced above the snapshot, the admission root advanced (445009633 at
07:38:39Z), and the fatal artifact/log later recorded durable bank slot
445010397. At the last minute sample, unsealed slots/finalized lag were 32,
direct decode insertions 2,701,304 and repair insertions 14,249.

The last complete feed summary at **07:43:06.287308Z** was
`876 = 873 matched + 0 mismatch + 0 age-outs + 3 pending`, executed `445010401`,
oracle frontier `445010400`, oldest pending `445009798`, reported lag **875**.
Replay rate was 2.9827 slots/s versus tip 3.1457, `catchup_eta_seconds=inf`, and
`gate_waiting=false`. Coverage was incomplete and catch-up was not closing. This
summary predates the panic by about ten seconds; terminal oracle totals were not
published and must not be inferred from replay-log counts.

## Fatal Failure

After `slot replayed` for **445010426** at 07:43:15.784576Z and scratch promotion,
the feed panicked at exact candidate `lib/replay/src/observer.rs:718:17`:

```text
assertion `left == right` failed: canonical identity conflicts with retained metadata
  left: None
 right: Some(CompletedSlotVersion {
   slot: 445010425,
   version_tag: 4wm4j4QSzifBp75B5iUDCwYmkUy7zutZMC7z1yQuFFaD,
   parent_slot: 445010424,
   parent_block_id: 59mHjoA76kJKM3C8ZLCJN6ThiAAJA64m4zPYjmQJDpq9,
   block_id: CTnBTqKgVMabqMxAaR7BWnvrPtEfyYGh8bc86hsgGTMK
 })
```

This is **missing retained metadata**, not observed disagreement between two
validated protocol identities. The exact source's `note_completion` admits a
pending candidate without metadata (`observer.rs:576-584`); `advance_canonical`
asserts that a matching slot/version candidate already has the prior canonical
metadata (`699-722`), through `feed.rs:3115`. This identifies the failing seam,
not a reproduced complete scheduling history or an authorized fix. No backtrace
was enabled and no failing-state reopen was used for diagnosis.

| UTC | Failure Evidence |
|---|---|
| 07:43:15.865402 | Feed caught panic and began preserving fatal evidence |
| 07:43:16.110394 | Quarantine artifact written, 27,629,412 bytes |
| 07:43:17.560118 | Main observed typed fatal feed exit |
| 07:43:17.565230 | Checkpoint authorization refused; `replay_fatal=true` |
| 07:43:18.895557 | Fatal halt, durable bank slot 445010397 |
| By 07:43:23.793079 | Run log recorded `[bm] exited status=1` |
| 07:45:59 inspection | Process gone; failure reported immediately upon discovery |

The run pane is dead, retained with Make status 2. The read-only minute sampler
`bm-a1-sample-prelatch-f3240d7`, pane `%11`, PID `3543511`, ended with curl status
7 when the metrics endpoint disappeared. Its final `20260907T074336Z.prom` is a
timestamp-only failed request, not a metrics sample. The sampler had a 90-iteration
maximum, made no bm control decisions, and is no longer running. Bounded agent
polling left about 2m44s between fatal logging and discovery; no real-time alert
delivery is claimed. No stop command or signal was issued to this failed leg.

The final completed log contains **900 canonical replay records**, first
445009527 through last 445010426, and **279 retained freeze records**. These
counts are execution evidence, not 900/279 independent oracle matches or proof
that the interrupted final canonical operation completed all publication steps.

## Resource And Cost Evidence

At 07:42:36Z, RSS/HWM/anonymous were **49,178,260 / 49,593,536 / 8,886,880 KiB**,
MemAvailable **51,288,800 KiB**, and swap zero. Charged observer scratch ranged
4,627,029,421-5,201,078,051 bytes in the five minute replay samples (ad hoc
07:42:15 sample: 5,371,549,721). This charge is not total process anonymous RAM.
No retained-budget stall or giant-state/epoch/root-stall envelope was demonstrated.

Across the **60.095-second resource interval, 07:41:36.054Z-07:42:36.149Z**:

- Process CPU advanced 23,347 ticks at 100 Hz: approximately **3.89 CPU cores**.
- Process major faults advanced 16,860: approximately **280.6 faults/s**.
- Process read bytes advanced 1,132,519,424: approximately **17.97 MiB/s**.
- Direct scan/steal counters were unchanged; memory PSI some/full avg10 were zero
  at both endpoints. Earlier bootstrap reclaim occurred; cumulative OOM stayed 2.
- Corresponding metrics advanced 163 canonical slots and 47 retained executions.
  W2 hits were 1,556,117 versus 266,912 misses, approximately **85.36% hits**.
  SVM load time was 9.260 s of 56.802 s SVM time, approximately **16.30%**.
- Profiled per-canonical-slot means were take 13.59 ms, prepare 1.73 ms,
  sanitize/verify 7.33 ms, execute 139.88 ms, finalize 13.14 ms, harvest 80.37 ms,
  scratch promotion 30.28 ms and housekeeping 3.85 ms. These are emitted stage
  counters, not an additive CPU budget or a complete attribution of lost throughput.

A bounded final four-MiB log slice contains 34 retained freeze timings:
**224-588 ms**, median **389 ms**, mean **407.47 ms**. The source timer starts
after candidate selection and covers scoped retained execution and subsequent
freeze/selection/publication work; it is not isolated compiler/SVM CPU and does
not include all speculative discovery overhead. These observations identify
material step costs, not a proven explanation or remediation for the lag/fatal.

Disk available reached 225,718,624,256 bytes during index construction, then
237,705,281,536 at the last minute replay sample and 237,639,548,928 after evidence
preservation. `/tmp` usage stayed 3,135,803,392 bytes. No RSS ceiling, resource
override, cache clearing, cleanup or OOM-driven retry was applied. The short
failed run cannot establish the intended 64-GB memory envelope.

## Preserved State

The complete failed ledger remains at `R/ledger`. Six-byte `delta/dirty` exists
(inode `22282505`); `state.bin`, `state.bin.tmp` and `meta/resume_checkpoint` are
absent. This is terminal failure, not a reusable checkpoint at the durable slot.

Quarantine artifact:

```text
R/ledger/extracted/fatal-evidence-slot-445010426.txt
```

It has inode `21761239`, size **27,629,412**, mtime **07:43:16.076614988Z**;
header records `bank_slot=445010397`, `current_slot=445010426`,
`fatal_tx=none-captured`. A byte-compared copy also exists outside the ledger at
`R/terminal-evidence/fatal-evidence-slot-445010426.txt`. No account-store scan or
attempt to repair/reconstruct the checkpoint was performed.

| Evidence | SHA-256 |
|---|---|
| Quarantine original and copy | `6ee9892ad744b559c81c8cfa43e08a50595108449f5ed931eecf4a61dcf3ace6` |
| Complete 34,366,290-byte runtime log | `330a84eb6b4129ec07476bc23123e4e1845ae2916fea4f40cde09c859e2b511c` |
| Final four-MiB tail | `c9462c1dd4ff1e0344bf415882b447c600ff7d504c69a58bf94ef39d91b0298c` |
| Candidate source archive | `9af7655f1646105dd3208ac9a8e8c945e8313603013aeb44fee8e838177c50b2` |

`R/samples` retains timestamped metrics, process/I/O/memory/disk observations and
bounded tails. `R/terminal-evidence` retains final identity/marker checks,
quarantine copy/header, last feed accounting, minute summary, alert extraction,
cost calculations and an evidence checksum manifest. A one-time scan capped at
64 MiB covered the completed 34.4-MB log for alerts; no other fatal family or
prefetch/flush error was found there. Pre-fatal metric zeros do not erase the
observed terminal panic.

The old clean checkpoint's SHA-256 was reverified unchanged at 07:49:08Z.
Old run log remains inode `16426972`, 4,472,416,017 bytes, final mtime
07:18:59.597243Z. Default ledger metadata is unchanged. All three stores and
prior evidence remain in place; nothing was deleted, moved or reopened.

## Handoff

**A1 is idle, not soaking.** Exact clean `f3240d7`, unchanged gated binary;
gate pane exit 0, failed run pane Make exit 2 / bm exit 1, sampler exit 7, old
baseline run and supported stop exit 0. Existing unrelated user panes remain.
There is no restart, watchdog, cleanup or follow-on launch queued.

Final read-only verification at **07:52:54Z** rechecked this identity, no-workload
state and terminal markers. The complete evidence checksum manifest passed;
disk available was 237,639,122,944 bytes. Local report whitespace validation
passed. Concurrent files, STATUS/CHANGELOG and source remained untouched by this lane.

Next safe action is primary-owned source diagnosis and a deterministic regression
for pending retained metadata during canonical advancement, followed by an explicit
new candidate/fresh-path decision and gate. Keep this terminal store closed; no
retry, cross-revision reopen or default-ledger reuse is selected. Further fresh
bootstrap cannot fit the conservative 600-GiB estimate in current free space
without a separately recorded capacity/disposition decision.

The near-tip target, healthy retained-tmux handoff, independent reference, S6/S7/S8,
clean-resume pair and 48-hour acceptance did not pass. Primary owns the resulting
STATUS/CHANGELOG update and any next operational decision. This lane changed only
this report locally and made no source change or commit.
