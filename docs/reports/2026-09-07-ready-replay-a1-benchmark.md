# Ready Replay A1 Benchmark

## Outcome

**The selected clean reopen and performance diagnostic completed successfully;
the benchmark remains running.** The unchanged `b331899` run clean-stopped at **445035827**,
bank hash **9nXFkj3SN2EP7caUReZVaGfzFtBZXhpR1dQuUfERCM2B**, and published a clean
checkpoint. Exact **8ac2764a49527eb54076184dd96b2acd271ca85b** passed A1's full
694-test gate and release build, then reopened that same ledger at 10:01:14Z.
The runtime explicitly skipped download/unpack and restored the selected
checkpoint. The new-match threshold passed by 10:03:47Z, and a measured ready
window closed 610 slots of lag while reducing retained-step wall share from
36.12% to 16.10%.

The **20m03s near-tip observation** completed with 80 samples, reported lag
**2-13 slots**, independent gauge gaps **3-42**, 3,768 additional matches and
continuing roots, without observed fatal, mismatch, prefetch fault or flush error.
Near-tip retained wall share was **41.01%**, not the ready-window 16.10%: Wait
work remains independent. No second stop was issued to improve the result.

At the **10:53:30Z** running handoff, accounting was
**23914 = 23873 matched + 24 age-outs + 17 pending**, with 11,516 new canonical
records, 2,182 retained executions/hash agreements and reported lag 4. Coverage
is incomplete, including post-checkpoint age-outs. This is a successful
performance diagnostic, **not S6, independent-reference, gap-free oracle,
64-GB stall-envelope or 48-hour acceptance**.

## Scope And Sources

The operator and current STATUS explicitly selected supported stop of the live
unchanged `b331899` leg, followed by **one compatible reopen of its resulting
clean checkpoint** on the cadence-only candidate. This is not permission to use
the failed `f3240d7` store, historical default ledger, a dirty checkpoint, a future
root-writer candidate, or another unselected checkpoint. No cleanup is needed.

The [prior A1 report](2026-09-07-pending-metadata-a1-diagnostic.md) owns the fresh
baseline and 36.12% retained-step cost. The
[cadence report](2026-09-07-ready-replay-budget.md) owns the narrow patch and
694-test local validation. Exact code diff changes only `lib/replay/src/feed.rs`
at runtime: input polling still yields after four canonical banks, but the
opportunistic retained turn runs after four such ready batches. Wait, pressure
and root-drain paths remain independent. Main/store/driver/status-cache, Makefile,
Cargo.toml and Cargo.lock are unchanged between the two candidates.

Current STATUS, host policy, active machine summaries and relevant lifecycle,
checkpoint and cadence code/tests were inspected. The earlier interrupted
dispatch performed read-only preflight, not a stop or launch. The actual stop,
checkpoint selection and deployment chronology follows.

This lane accesses A1 only and edits only this new report locally. No source,
other-host, credential, host configuration, endpoint override, cleanup, commit,
STATUS or CHANGELOG operation is performed. All SSH calls use BatchMode,
ConnectTimeout 10, ServerAliveInterval 10, ServerAliveCountMax 2, strict host-key
checking and disabled host-key updates, with tool limits at most 45 seconds.
Long stop/gate/run tasks use retained tmux. Remote shell file tools are needed
because local filesystem tools cannot read A1.

Path abbreviations:

```text
B=/home/bm/.blockmachine/prelatch-b331899-a1
L=/home/bm/.blockmachine/prelatch-b331899-a1/cadence-8ac2764
```

`B/ledger` remains the selected complete ledger; `B/snapshots` remains its archive
directory. `L/logs` and `L/tmp` are new benchmark paths. Parent listing, canonical
path, absent-target/symlink checks preceded creation of `L`, `logs`, `tmp` and
`checkpoint-before`. TMPDIR is ext4 disk-backed, not the `/tmp` tmpfs.

## Baseline Preflight

At **09:53:53Z**, the sole bm PID **3565749** was still the exact old leg in
`bm-a1-prelatch-b331899`, pane `%15`, parent `3565747`, start 08:35:09Z.
Checkout `/home/bm/prototype` was clean at
`b331899d2746daed8826ecef2001bcfc01b0a94e`; cached tracking `ahead 4` was stale
tracking, not foreign source. Disk and `/proc` executable matched device/inode
**65027/934379**, 43,038,400 bytes, SHA-256
`df793fa699a3e170f2f03cec67e933f8c579744637daa15220eb2e383969eee7`.

The timestamped **09:54:58Z** pre-stop scrape recorded:

| Observation | Value |
|---|---:|
| Computed / matched / mismatch | 12,214 / 12,201 / 0 |
| Computed age-outs / pending | 3 / 10 |
| Executed / finalized gauges | 445035643 / 445035620 |
| Reported lag / tip | 617 / 445036269 |
| Retained execution / hash agreement | 3389 / 3389 |
| Prefetch fault / flush error / flush backlog | 0 / 0 / 0 |

Exact accounting: `12214 = 12201 + 3 + 10`. The three age-outs are baseline
coverage loss, not a clean-coverage claim or a new fatal. At 09:53:53Z the prior
sample had two age-outs; the increase was not hidden. Bounded tails contained no
selected fatal/panic/error. Reported lag and independent gauge gap differ by
emission cadence; roots and exact matches continued advancing.

RSS/HWM/anonymous were 47,873,024 / 50,466,408 / 10,819,732 KiB, MemAvailable
49,370,972 KiB, no swap, OOM counter still 2. Disk available was 233,120,329,728
bytes. `/tmp` used 3,135,803,392 bytes and was left unchanged.

Before stop, six-byte `delta/dirty` existed; `state.bin`, `state.bin.tmp` and
`meta/resume_checkpoint` were absent, the expected active writable state. The
old log was `B/logs/bm-20260907T083510Z.log`, inode `22282692`.
`L/preflight.txt`, `before-stop.prom` and a four-MiB `before-stop.tail` preserve
the observation before ending the baseline.

## Supported Stop And Selected Checkpoint

After repeating exact clean source, sole PID, both executable inodes/hashes and
Makefile-selected old log checks, retained tmux
**bm-a1-stop-b331899-for-8ac2764**, pane `%17`, PID `3810473`, began at
**09:55:44.689226Z**, cwd `/home/bm/prototype`:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/prelatch-b331899-a1/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  make stop \
  LEDGER_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/ledger \
  LOGS_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/logs
```

Output is **L/stop-b331899.log**, outside the old runtime logs directory. The
Makefile issued one direct SIGINT with its unchanged 900-second wrapper timeout.
No pipeline/tmux signal or escalation occurred.

Root drain began at **09:55:45.749712Z**, fixed frontier **445035827**, applied
root **445035795**, a real **32-slot gap**, with an 840-second internal budget.
Retained descendants continued executing during drain. Final feed summary at
**09:56:03.100337Z** recorded:

```text
12398 computed = 12385 matched + 0 mismatch + 3 age-outs + 10 pending
oracle frontier = 445035826
oldest pending = 445028040
```

Publication succeeded at **09:56:05.670448Z**, slot **445035827**, then bm and
supported stop both exited **0**. By **09:56:35Z** no bm survived. The old
read-only sampler subsequently ended with curl status 7 because the metrics
endpoint disappeared; this is not bm failure. It was dead before the new launch,
so it cannot mix benchmark metrics into the old sample stream.

Selected checkpoint identity, recorded **before pull or reopen**:

| Item | Exact Identity |
|---|---|
| State path | `B/ledger/extracted/db/state.bin` |
| Device/inode / size | `65027/22804398` / 99,642,870 bytes |
| State mtime | 2026-09-07 09:56:05.581458888Z |
| State SHA-256 | `1391f5a8506e57b69c5c7281f00eb524fb17dd61de52c64c0888ae64d4eda392` |
| Slot / parent slot | 445035827 / 445035826 |
| Bank hash | `9nXFkj3SN2EP7caUReZVaGfzFtBZXhpR1dQuUfERCM2B` |
| Protocol block ID | `2GKtMhijJVmAg1UcyYW5JMo4bFvwdbDT5PziLdbSg4kF` |
| Resume marker | `65027/22804472`, four bytes, 09:56:05.665463950Z |
| Dirty / temporary state | Both absent |

`L/checkpoint-before` preserves byte-compared `state.bin` and recursive `meta/`
copies. A bounded read-only decoder of the inspected fixed-header/bincode layout
cross-checked slot/header, checkpoint bank-hash chain and `executed_root_v1` bank
identity on that copy. It did not open or mutate the store and does not substitute
for runtime's complete checksum/restore validation. The decoded bank-hash hex is
`8286d72e738f6ffc1f1744c30cfc80e7fd00f84db0bfd3c4324be0d64078fc6c`.

Bootstrap status and manifest hashes remained the same as the fresh baseline:
`b959a0f6f7fb59c688fabf9dbcbe279c3ffddab8bab818b55b9fb1080ad8359c` and
`1a26c3ae03d1319729d22dcd9f41e8419ad7639a3e0c9d8e53ba6b1d00e01766`.
The complete ledger remains in place; its clean checkpoint is the sole selected
input. No failed/default store is involved.

## Exact Candidate And Gate

After idle/clean-source/stop-success and selected state-hash checks:

```bash
timeout 35s git -C /home/bm/prototype pull --ff-only origin \
  8ac2764a49527eb54076184dd96b2acd271ca85b
```

At **09:59:11.450669Z**, HEAD was exact and clean, tree
`a15409b9aefa089982438f30b59f50f40eb4bccc`. Cached tracking now said `ahead 5`;
no future origin head or parallel root-writer changes were deployed. Remote
compatibility checks confirmed only `feed.rs` changed under `lib`/`bin`; its
blob is `3219eb3015dc71200f8ff887fca6f4afa6247811`. Dependency pins, mandatory
checkpoint sections and schema are unchanged.

Retained gate **bm-a1-gate-cadence-8ac2764**, pane `%18`, PID `3811845`, ran
**09:59:12Z-10:00:10.952270Z**, exit **0**, with `TMPDIR=L/tmp`, existing Cargo
PATH and nofile 65,536. The unchanged full gate passed formatting, locked
all-target check, strict Clippy, **694 top-level release tests**, and workspace
release build. Raw 696 includes two intentional one-test loader subprocesses.
Zero failures/ignored; no thread/assertion/test selection changes or gate retry.
Existing Rust/Cargo 1.98.1 and nonfatal proc-macro-error2 warning remained.

Gate log: inode `22804491`, 64,540 bytes, SHA-256
`2ea47943d2515b890777847edb50a727e99be5ded419327ad379aadc6f07d949`.
`candidate-source.txt`, `source-8ac2764.tar`, `pull.log` and `gate-result.txt`
preserve identity and validation. The selected state hash was reverified
unchanged after gate and immediately before launch.

## One Selected Reopen

Launch: **10:01:14Z**, retained tmux **bm-a1-cadence-8ac2764**, pane `%19`, launcher
PID `3814706`, cwd `/home/bm/prototype`. bm PID **3814712**, parent `3814710`, UTC
ps start **10:01:13Z**. Build and live executable matched device/inode
**65027/934453**, **43,038,512 bytes**, mtime **10:00:10.872265240Z**, SHA-256:

```text
6fa69de2c2510d9f3abbef5448f04aefc2b5e8aee733ed289662a48cdfe1b959
```

The actual `make run` explicitly overrode BM_FLAGS only to omit
`--fresh-snapshot`; resolved argv was:

```text
target/release/bm --ingress jito
--ledger-dir /home/bm/.blockmachine/prelatch-b331899-a1/ledger
--snapshot-archives-dir /home/bm/.blockmachine/prelatch-b331899-a1/snapshots
--gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
--metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101
--shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

`LEDGER_DIR=B/ledger`, `SNAPSHOT_DIR=B/snapshots`, **LOGS_DIR=L/logs**.
Environment remained `RUST_LOG=info,bm_replay::driver=debug,bm_replay::observer=debug`,
disk TMPDIR `L/tmp`, existing Cargo PATH, nofile soft/hard **65,536**. No capture,
endpoint, ingress, cache, repair or speculation-disable change was applied.

Separate log: **L/logs/bm-20260907T100114Z.log**, inode **22804497**.
At **10:02:12.763448Z**, runtime logged populated store at **445035827**,
**skipping gossip + download + unpack**, after a 58,088-ms store open. At
**10:02:13.575474Z**, it explicitly logged **resuming replay from persisted
checkpoint (no re-extract)**. The generic earlier `phase 1: snapshot acquisition`
label does not describe a network transfer on this restore path.

`L/run-identity.txt` and `launch-baseline.txt` preserve actual argv and identity.
Read-only retained sampler **bm-a1-sample-cadence-8ac2764**, pane `%20`, PID
`3814782`, writes 15-second metrics/resource/I/O and bounded one-MiB tails under
`L/samples`, up to 360 iterations. It exits on metrics failure/observed error,
preserving the final tail, and cannot signal, restart, build or repair bm.
There is no liveness/restart controller or scheduled benchmark stop.

## Post-Resume Progress

First post-checkpoint `slot replayed`: **10:02:52.411030Z**, slot **445035828**.
`restore-first-4MiB.log` and `restore-evidence.txt` preserve the literal restore
path and first execution. The normal cold-start gossip/repair setup still runs;
there was no snapshot discovery/download/extraction for the selected ledger.

At **10:03:47Z**, the stored slice had **12,600 computed / 12,586 matched /
3 age-outs / 11 pending**, with **202 new canonical records**. Matches were
201 above the closed checkpoint's 12,385. Allowing all ten inherited pending
hashes to match gives a conservative **191 genuinely post-checkpoint matches**,
already above the 128 target, 2m33s after launch. Do not label every counter
increment a new-slot match without accounting for those inherited pending hashes.

The oracle totals resume from the checkpoint; canonical/speculative execution
counters are process-local. Exact accounting remained intact. During the early
window additional old hashes aged out as the frontier crossed their retention
floor. This is inherited coverage loss, not mismatch, a perfectly covered resume,
or permission to erase counters. Newly executed banks can also leave pending
holes; coverage is reported separately from throughput.

## Ready-Window Comparison

The measured new window is **10:05:03.819134Z-10:15:12.956280Z**,
**609.137146 seconds**, while still catching up. The original 36.12% baseline is
the prior report's **08:55:13.008744Z-09:05:06.934702Z**, 593.925958 seconds.
Both are observed A1 ready-replay windows with the same resource/logging defaults,
not the same block sequence or a controlled independent-reference experiment.

| Observation | b331899 Baseline | 8ac2764 Resume |
|---|---:|---:|
| Canonical records advanced | 1,861 | 2,541 |
| Tip gauge advanced | 1,874 | 1,931 |
| Actual canonical rate | 3.1334 slots/s | 4.1715 slots/s |
| Actual tip rate | 3.1553 slots/s | 3.1701 slots/s |
| Net catch-up | -13 slots | **+610 slots** |
| Retained executions | 524 | 236 |
| Retained timer sum | 214.497 s | 98.098 s |
| Retained wall share | **36.1151%** | **16.1044%** |
| Mean retained step | 409.345 ms | 415.669 ms |
| Median / p95 retained step | 384 / 679 ms | 379 / 727 ms |
| Min / max retained step | 147 / 1,105 ms | 179 / 1,003 ms |

The improvement is fewer synchronous retained turns, not cheaper individual
retained execution or disabled speculation. Actual 236 retained steps per 2,541
canonical records exceeds the pure one-in-sixteen count because Wait/other
retained turns remain independent. Near-tip Wait-heavy behavior is not represented
by this ready-window percentage and must not inherit it automatically.

The new metric window has **2,531 additional matches**, computed age-outs
**5 -> 10**, pending **10 -> 15**. Reported lag fell **1810 -> 1198**; separately
emitted tip-minus-executed gauges fell **1831 -> 1221**, corroborating 610 slots
of catch-up despite cadence differences. Finalized gauge advanced **2,540 slots**,
with 32 unsealed slots and zero flush error/backlog at both endpoints. The gate
was not waiting at either endpoint.

The corresponding exact log byte interval **19,094,064 through 115,786,298**
was read once with bounded `dd`. Its 236 complete retained-freeze records match
the metric delta. `performance-ready-events.txt` retains those records and feed
summaries; `performance-ready-retained.txt` records timing statistics. The source
timer includes scoped execution and subsequent freeze/selection/publication after
candidate selection, not isolated SVM/compiler CPU or all speculative discovery.
This is measured serial wall expenditure, not S6 transition capture.

### Resources And Stage Costs

| New Ready Window | Measured Value |
|---|---:|
| Process CPU | +270,331 ticks at 100 Hz, **4.44 cores** |
| Process major faults | +217,241, **356.64/s** |
| Process read bytes | +14,444,371,968, **22.61 MiB/s** |
| Read / write syscall increments | 0 / 355,091, writes **582.94/s** |
| W2 hit / miss increments | 18,512,351 / 2,485,415, **88.16% hit** |
| SVM load / SVM profiled time | 147.821 / 794.027 s, **18.62% load fraction** |
| Direct scan / steal increments | 1,408 / 1,398 pages |
| Swap / cumulative OOM | Zero / unchanged at 2 |

Canonical profiled per-slot means: take **13.13 ms**, prepare **1.59 ms**,
sanitize/verify **6.29 ms**, execute **113.06 ms**, finalize **12.44 ms**, harvest
**79.48 ms**, oracle **0.25 ms**, scratch promotion **28.22 ms**, housekeeping
**3.69 ms**. Canonical execute/retained-step costs stayed broadly similar to the
baseline; reduced redundant work is consistent with the throughput improvement.
These are separate profile fields, not an additive CPU budget or a claim that
all residual costs have been attributed. No status-cache cost was guessed from
an absent dedicated timer.

RSS changed **54,101,464 -> 50,526,540 KiB**, HWM **54,156,892 KiB**, anonymous
**8,104,956 -> 9,684,104 KiB**, MemAvailable **52,266,848 -> 50,458,560 KiB**.
Charged retained bytes were **4,840,456,775 -> 5,169,361,539**; observed endpoint
depth was 0, pending-bank gauge 17 -> 0. These gauges do not count every retained
bank-state allocation or establish the 64-GB giant-state/stall envelope. Memory
PSI some/full avg10 was zero at both endpoints, with nonzero cumulative pressure
between them. No arbitrary RSS stop, cache clearing or resource-default change
was applied.

## Near-Tip Observation

First single-digit lag sample: **10:29:10.445892Z**, after real catch-up from
roughly 1,900 slots behind following the stop/build/reopen interval. The selected
observation ended at **10:49:13.345637Z**, **20m02.900s**, normally rounded here
to **20m03s**. All **80** captured slices satisfy exact computed accounting.

| Observation | Start | End |
|---|---:|---:|
| Computed | 19,298 | 23,075 |
| Matched | 19,268 | 23,036 |
| Computed age-outs | 12 | 20 |
| Computed pending | 18 | 19 |
| New-leg canonical records | 6,900 | 10,677 |
| Executed gauge | 445042727 | 445046508 |
| Finalized gauge | 445042711 | 445046500 |
| Reported lag | 6 | 5 |
| Independently sampled tip minus executed | 19 | 34 |
| Retained executions / hash agreements | 655 / 655 | 1930 / 1930 |

Across the window, reported lag ranged **2-13**, separate gauge gaps **3-42**,
unsealed slots **30-34**, charged retained bytes **4,549,471,209-4,965,721,827**,
reported depth **0-2**, and pending-bank gauge 0. Mismatch, prefetch fault and
flush error were emitted zero in every slice. Fatal and speculative failure/
disagreement series were absent, not emitted zeroes. Selected complete log
intervals and bounded live tails contained no fatal/panic or retention-pause line.

The window added **3,768 matches**, **3,777 canonical records**, and **1,275
retained executions/hash agreements**. Numeric slots advanced differently because
skipped slots are not replay records and root/gauge emission is asynchronous.
These are timestamped samples with advancing execution, not continuous
per-transition reference capture or proof that no brief lag excursion occurred
between samples.

### Declared Cadences

At exact `8ac2764`, feed metric/log emission is rate-limited by a **10-second**
`LOG_CADENCE` and occurs on feed progress/forced finish. The tip estimator polls
every **100 ms**, publishing `bm_tip_slot` when a supported estimate exists.
The benchmark samples every approximately **15 seconds**. Root/flush metrics
also update on their own execution/publication paths. Thus a newer tip/root can
be compared with an older executed gauge in one scrape. Both raw gap and reported
lag are retained; no fixed offset, interpolation or timestamp clipping was used
to manufacture a near-tip result. This is a bm gossip-tip diagnostic, not an
independent observer reference.

### Wait-Path Cost

The exact near-window log byte interval **240,132,951 through 384,062,024**
contains **1,275** complete retained freeze records, matching the counter delta.
Their timers total **493.328 seconds**, minimum **125 ms**, median **365 ms**,
p95 **631 ms**, maximum **1,000 ms**, mean **386.924 ms**. Against the
1,202.996-second resource interval this is **41.0083% wall share**.

This is intentionally reported separately from the ready-replay reduction.
At tip, input/confirmation Wait turns perform retained work independently of the
one-in-sixteen ready budget. More retained work occurs while canonical progress
is constrained by arriving blocks/confirmation, yet this window held near tip.
The ready-window 16.10% must not be advertised as a universal steady-state cost.
The benchmark does not establish observer-only/post-latch throughput.

Near-window aggregate CPU was approximately **3.94 cores**, process major faults
**254.34/s**, read traffic **17.11 MiB/s**, write syscalls **450.93/s**, with no
read-syscall increment. RSS changed **46,503,268 -> 49,140,384 KiB**, anonymous
**9,169,016 -> 9,541,164 KiB**, MemAvailable **50,784,740 -> 50,734,844 KiB**;
HWM stayed **54,156,892 KiB**, swap zero, OOM counter 2. Direct scan/steal grew
only 256/228 pages. No resource cap, cache clearing or cleanup was applied.

## Coverage Limits

The clean checkpoint already contained **3 age-outs and 10 pending computed
hashes**. At near-window end, total age-outs were **20**; even if every inherited
pending hash aged out, at least **7 post-checkpoint computed hashes** also aged
out. At handoff, age-outs reached **24**, proving at least **11** post-checkpoint
age-outs. This is not merely inherited historical loss.

Matches continued advancing throughout, so no full matched-counter starvation
was observed. Neither the cadence change nor resume is causally attributed as
the source of the coverage holes by this benchmark. Zero mismatch is not
gap-free correctness or a substitute for the unclosed source-journal/shared-input
S6 gate. No acceptance counters were reset, hidden or waived by this lane.

## Running Handoff

**Leave the advancing benchmark running.** At **10:53:30.809867Z**, the checkout
was clean exact `8ac2764`, the sole PID **3814712** retained its original start
time, and both disk/live hashes and inode **65027/934453** still matched the
gated binary. Run session **bm-a1-cadence-8ac2764**, pane `%19`, and read-only
sampler `%20` remained live; gate pane `%18` and old baseline stop pane `%17`
are dead, exit 0. The finite 360-slice sampler expires around 11:34Z; it is not
a bm stop deadline or a restart controller.

Latest handoff snapshot:

| Observation | Value |
|---|---:|
| Computed / matched / age-outs / pending | 23,914 / 23,873 / 24 / 17 |
| New-leg canonical records | 11,516 |
| Retained executions / hash agreements | 2,182 / 2,182 |
| Executed / oracle frontier | 445047347 / 445047346 |
| Finalized gauge / admission root | 445047324 / 445047317 |
| Reported lag / separate gauge gap | 4 / 14 |
| Oldest pending | 445040186 |
| Unsealed slots / flush backlog / flush error | 32 / 0 / 0 |
| Direct decode / repair insertions | 6,190,297 / 1,276,836 |
| Actual flush-commit counter | 11,493 |

The admission-root log is timestamped **10:53:28.656681Z**. Observer retirement
ledger count 8,192 is a bounded retirement ledger, not 8,192 fatal banks. The
reported charged retained bytes were 4,631,569,541; absent failure series are not
converted into emitted zeroes. No mismatched or failed store was retried.

RSS/HWM/anonymous at the handoff identity check were **49,249,440 / 54,156,892 /
9,725,232 KiB**, MemAvailable **50,591,068 KiB**, no swap, OOM still 2, memory
PSI avg10/60/300 zero. Available disk was **229,334,872,064 bytes**. `/tmp` usage
remained exactly **3,135,803,392 bytes**. This does not prove giant RAM state,
epoch/reward transitions or an indefinite root-stall envelope on 64 GB.

Current store classification: **active writable**. Its six-byte dirty marker
is present (inode `22804537`, first mutation 10:03:03.262680Z), `state.bin.tmp`
is absent, and the prior state/resume-marker files remain with their old metadata.
Those surviving clean-checkpoint files do **not** make the now-mutated store
reusable while dirty. No new fatal artifact was found in the runtime artifact
location. The one selected reopen is consumed; no further reopen is selected.

Final read-only verification at **11:00:01Z** again found clean exact `8ac2764`,
the same sole PID/start/executable identity and both live panes. Accounting had
advanced to **25130 = 25089 matched + 25 age-outs + 16 pending**, with **12,732**
new canonical records and **2,445** retained executions/hash agreements. Executed
and finalized gauges were **445048563 / 445048561**, reported lag **7**, separate
gauge gap **35**; mismatch/prefetch/flush-error remained zero and the bounded
tail had no selected fatal/panic. Disk available was **229,264,211,968 bytes**.
This extends the running handoff, not the closed near-tip/performance windows.
Local report whitespace validation passed; concurrent primary source work was
left untouched and was not deployed to A1.

No second stop was issued. Do not pull, gate, rebuild or replace the checkout
while this PID runs. If a later task selects ending it, reverify exact source,
process, executable and log, then use the unchanged checkout and **this leg's
separate logs directory**:

```bash
env TZ=UTC TMPDIR=/home/bm/.blockmachine/prelatch-b331899-a1/cadence-8ac2764/tmp \
  PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  make -C /home/bm/prototype stop \
  LEDGER_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/ledger \
  LOGS_DIR=/home/bm/.blockmachine/prelatch-b331899-a1/cadence-8ac2764/logs
```

That command is a handoff instruction, **not an executed second stop**. A fatal
or unsuccessful stop ends reuse eligibility; never signal the pipeline, escalate
timeout, extract/repair into a failed store, or automatically restart. Primary
owns any next runtime/coverage decision and STATUS/CHANGELOG/commits.

## Preserved Evidence

The complete failed `f3240d7` store and quarantine, historical default ledger and
its nine fatal artifacts, old baseline log, and checkpoint-before copies remain
preserved. Their selected checksums passed again at **10:55:30.093633Z**.
Previously deleted `cb2a9e5` ledger/snapshots remain absent; no cleanup occurred
in this benchmark lane. The default/failing stores were never opened by bm here.

`L/samples` retains 15-second raw metrics, CPU/I/O/memory/disk evidence and bounded
tails. Static restore/stop/checkpoint/gate evidence, ready-window events/resources,
near-tip start/end/summary/extrema/events, and handoff artifacts remain under `L`.
The complete `L/evidence.sha256` verification passed. The active log is not
represented as an immutable final-run checksum.

| Static Evidence | SHA-256 |
|---|---|
| Source archive | `6399f0a3a9478cc5d2c21e8958f8526f96353dd5512b75beb1b7dc8831907709` |
| Old completed baseline log | `99653952eb9be6aa11aa656e5523e4e46677d5fdddd5dd7f734827eec7032901` |
| Ready-window resources/counters | `bab3a37e96ecab0cf18a63b33e867e7f651c34adb4154731dc5e321e070a8197` |
| Ready-window events | `690600ad8f152d2a1f3ade2144b22240adf7798e82985ba8ac799b9c0b1bb818` |
| Near-tip summary | `5eae1d72dafdd93b1996cf4458651ce6c2a938c2b1d470ecfb6dea5ba8f4f8ac` |
| Near-tip events | `cb072867ab6b7680d27849e90836028d1b32cd66df60f1640c952386bcc0b664` |
| Near-tip end metrics | `c9670d40f1b80fd21cba503c4741cbebe7add38d5521ce313055403914aaf3b0` |
| Handoff metrics | `704f032f309ff14ca7d5f542bf76d34e71bb3c245d4a281d4489b489e6e70155` |
| Handoff identity | `6c194f601d76022aa337a1c1e696db5ea2fedc8111c7ba82f2bd90b458f1e510` |

This lane made no source change, commit, other-host operation or status/changelog
edit. The prior reports remain separate chronology. Performance-diagnostic
success does not close oracle coverage, reference capture, S6/S7/S8 or 48-hour
acceptance.
