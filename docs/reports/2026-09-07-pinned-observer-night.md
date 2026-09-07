# Pinned Observer Night: Sahil Reference Lane

## Status

In progress, last bounded identity/progress check **01:30:31 UTC**. The same
source-instrumented validator is alive and the full archive download is **42.1%**
complete. A separate
bounded input preserver is running; no completed archives exist yet.
**No surviving bootstrap, strict transition capture, shared
A1 input window, parity pass, or S6/S7/S8 acceptance is claimed.** The producer
is deliberately an incomplete resolver source journal, not a strict trace.
Subsequent sections will record the terminal result or live handoff.

## Scope And Isolation

The operator explicitly authorized implementation and host execution for the
all-night pre-latch prerequisite lane, including necessary cleanup after
evidence preservation. This agent owns sahil and new files under `ops/observer/`
plus this report only. No bm `lib/`/`bin/`, other agents' files, `STATUS.md`, or
`CHANGELOG.md` edits; no commits, pushes, A1/P1/D1 operations, packages, services,
firewall, swap, page-cache clearing or reboot.

The required `STATUS.md`, `CLAUDE.md`, host procedure, both active machine
summaries, observer profile, Phase-0 capture/classification reports, and
September-3 minimal-index follow-up were read before host mutation. The
historical evidence is not a surviving-bootstrap proof for today's profile.

Owned root: `/home/aniket/observer/pre-latch-20260907`, with fresh `src`, `build`,
`ledger`, `accounts`, `index`, `snapshots`, `tower`, `logs`, `capture` children.
Parent directory listing, canonical parent path, absent target and absent
symlink checks preceded creation. No pre-existing state is reused.

## Preflight

Fresh read-only sample began **2026-09-06 23:43:07 UTC**; the operator's session
date and this report are September 7. Host wall time is reported explicitly;
the host's local directory timestamps use a different timezone.

| Item | Observation |
|---|---|
| SSH/host/user/home | `sahil` / `sahil-server` / `aniket` / `/home/aniket` |
| Existing Agave checkout | Clean detached `c4b48df969a9e4f121e14a389bd7bec34c752507` at `/home/aniket/agave`; unchanged |
| Historical installed binary | `~/.cargo/bin/agave-validator`, `4.2.1 (src:c4b48df9; feat:21b0d33a, client:Agave)`; unchanged |
| Historical binary SHA-256 | `ad9eb17456a782a59b4b1eca87a49f64ec0389e7fda61db9449acbf80c8d2160` |
| Active work | No Agave, cargo, rustc or tmux sessions |
| RAM | Total `67429814272`, available `66170724352` bytes; no swap |
| Disk | Available `1054879809536` bytes on `/home/aniket` filesystem |
| Ports | 8899/8900 and 8001-8032 free; TCP 8101 has an unidentified listener and is not touched |
| Toolchain | Existing Rust 1.96.1 active; 1.97.1 and 1.98.0 also installed; pin requests 1.96.1 |
| Build prerequisites | Existing clang, cmake, protoc, pkg-config, tmux; OpenSSL 3.5.7 and libudev 257 |
| Current user-slice OOM counters | All zero at preflight; host-wide `/proc/vmstat` later sampled historical `oom_kill 6` |

Only allowlisted launcher flag values were extracted from
`/home/aniket/run-agave.sh` and `s-run-agave.sh`: identity path, no-voting/no-XDP/
no-port-check, gossip port/range, and five public mainnet gossip entrypoints.
Neither full launcher, environment, service configuration nor identity-keypair
contents were printed. A public-key CLI attempt found `solana-keygen` absent;
no additional binary/package was built or installed. Startup instrumentation
will obtain the actual public identity from Agave's own loaded identity.

Existing `/home/aniket/.agave` state is unclassified, preserved and not selected
for reuse. No destructive cleanup has been necessary so far.

## Source And Producer

Both `Cargo.toml` and `Cargo.lock` name
`https://github.com/BlockMachineHQ/agave.git` at
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`. A local Cargo checkout was verified
at that exact revision, then cloned into approved temporary scratch for manual
`apply_patch` edits. The remote owned `src` was independently fetched from the
named public repository with `--depth 1` and checked out detached at the pin.
The historical upstream checkout was not used as runtime source or modified.

Source artifact: [`agave-resolver-journal-v1.patch`](../../ops/observer/agave-resolver-journal-v1.patch).
SHA-256: `80d70bc49aae8a40a4c8554c98805bc1a3341c20ef0724ce7346d1c5f9392c63`.
Remote copy: `capture/agave-resolver-journal-v1.patch`. It passed `git apply
--check` against clean exact source, then `git apply` and `git diff --check`.
No dependency manifests, pins or lockfile changed in the Agave source patch.
The executable is always described as **pin plus this instrumentation**, never
as an unmodified pinned validator. The completed build's binary digest is
`4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb`,
also recorded in `capture/binary.sha256`.

Reviewed pinned source: `rpc/src/rpc.rs::bank`, all optimistic-pointer
assignment sites and their tests, `runtime/src/commitment.rs`, cache-service
callers, BankForks insert/remove/root/prune paths, Bank hash freeze/rehash,
validator startup/join, pinned CLI/cache parsing, snapshot download selection,
and admin exit implementation.

The producer records actual resolver inputs at source mutations, including
cache slot publication, fork insertion/removal/root replacement, mutable bank
hashes, and confirmed notification/freeze/root pointer assignments. Initial
processed resolution includes the pinned root fallback. Initial state is
captured under source read locks before commitment/optimistic consumer startup.
The shared synchronous writer assigns global source sequence numbers, preserves
repeated events and fails loudly on I/O failure. It does not sample RPC or
infer processed selection from freeze order.

**Unclosed gate:** separate RPC cache/forks lock acquisitions, outer batched
BankForks write guards, and cross-source hook ordering are not a proven joint
served-bank linearization. No common initial state/input window or logical end
barrier is agreed with A1. Therefore the artifact uses `journal_begin` and
`source_mutation`, declares `resolver_source_mutations_incomplete` and
`matched_window:false`, and never emits strict `begin`/`transition`/`end`.
Even a normal joined shutdown records `strict_complete:false`. It is not
valid input for a passing `lib/parity/src/trace.rs` comparison.

The initial launch used the reproducible-incomplete-producer fallback. The
continuation below investigated actual source visibility rather than accepting
that fallback as the finished prerequisite. Full source-lock/visibility
instrumentation and matched logical begin/end semantics remain work, not
acceptance claims. The
[`ops/observer/README.md`](../../ops/observer/README.md) owns hook details and
remaining negative-test requirements.

## Build And Validation

Local checks passed: standalone Rust writer tests (three: concurrent global
sequence, repeated/returning event preservation without strict tags, surfaced
writer failure), shell syntax for the three scripts, Python AST syntax and
patch whitespace. These are producer primitive/syntax checks, not integrated
Agave transition-semantic tests. Stable rustfmt warned that upstream's nightly
format settings were ignored; only the new standalone module was formatted.

Build began approximately **23:51:25 UTC** in retained tmux
`observer-build-20260907`, pane launcher PID `148747`, cargo PID `148783`.
Invocation from owned `src`:

```sh
bash /home/aniket/observer/pre-latch-20260907/capture/build-sahil.sh
# The script executes:
cargo +1.96.1 build --locked --release --package agave-validator --bin agave-validator --jobs 3
```

`CARGO_TARGET_DIR=/home/aniket/observer/pre-latch-20260907/build`,
`CARGO_BUILD_JOBS=3`; existing Cargo cache/toolchain, no package installation.
Build log: `logs/build.log`; starting identity/resource evidence:
`capture/build-start.txt`; completion artifacts: `capture/build.exit`,
`build-finished.txt`, `binary.sha256`, `binary-version.txt`, `binary-help.txt`.
There is no automatic build or bootstrap retry.

At **23:55:16 UTC** the build was progressing through runtime/RocksDB and
dependencies, no failure observed, available RAM `65296433152` bytes, disk
`1053269422080` bytes, zero memory PSI, and unchanged user-slice OOM counters.
Sample: `capture/sample-20260906T235516.txt`.

The build **passed, exit 0, in 14m34s**, with completion artifact timestamp
**2026-09-07 00:05:58 UTC**. Reported version is
`agave-validator 4.2.1 (src:3e516432; feat:21b0d33a, client:Agave)`; that version
string alone does not identify the additional instrumentation. The intended
flags also passed built-binary CLI parsing with `--help` before actual launch
(`capture/profile-cli-help.txt`). The Agave manifest/lockfile diff stayed empty.

## Live Leg

The one fresh leg launched at **00:07:58 UTC**, exact Agave PID **198241**,
launcher PID **198212**, retained tmux **`observer-reference-20260907`**.
The direct `/proc/198241/exe` path is
`/home/aniket/observer/pre-latch-20260907/build/release/agave-validator`, and
its SHA-256 matched the build digest at 00:09:50. The completed build pane is
also retained, dead with status 0; it is not a running compiler or validator.

Actual launch and evidence commands:

```sh
ssh sahil 'tmux new-session -d -s observer-reference-20260907 -c /home/aniket/observer/pre-latch-20260907 "bash /home/aniket/observer/pre-latch-20260907/capture/run-sahil.sh"'
ssh sahil 'tmux set-option -t observer-reference-20260907 remain-on-exit on'
ssh sahil 'bash /home/aniket/observer/pre-latch-20260907/capture/sample-sahil.sh'
ssh sahil 'sha256sum /proc/198241/exe'
```

Exact argv/start accounting: `capture/run-start.txt`. Standalone validator log:
`logs/validator.log`; launcher output: `logs/launcher.log`; source journal when
initial banks become available: `capture/resolver-source.ndjson`. No journal
exists yet during archive download, so even initial profile evidence is pending.

Default gossip discovered thousands of nodes, adopted shred version **50093**,
and obtained mainnet genesis hash
`5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d`. Several discovered RPC peers
returned HTTP 403 and were excluded by Agave itself; no endpoint override or
agent restart was performed. At **00:09:15 UTC**, Agave selected snapshot target
**444925295** and began downloading the full archive from its default-discovered
peer `191.44.100.13:8899`:

`snapshot-444855671-5xN4RoFm5Zr4WZNcjKBBidz1rmLWJbEZturhintLYFS3.tar.zst`

Advertised length: **119940923745 bytes**. At **00:09:46 UTC**, **433694200
bytes (0.4%)** were downloaded, with recent throughput about **13-15 MB/s**.
This is a selected in-flight input, not a completed/preserved archive or proven
initial bank. Its incremental companion has not yet been downloaded or hashed.
At this rate the full download alone takes hours; the index rebuild and catch-up
still follow. No source change or second bootstrap is being used to bypass it.

At 00:09:50, process RSS was **620192 KiB**, available RAM **65411227648 bytes**,
disk **1051629600768 bytes**, memory PSI zero, and OOM counters unchanged.
RPC 8899/8900 were not yet up; 8101 remained unchanged. This is normal download
progress, not a surviving index build or tip-readiness claim.

At **00:26:35 UTC**, download reached **12005089512 bytes (10.0%)**. At 00:26:37,
RSS was **678760 KiB**, available RAM **65422798848 bytes**, disk
**1040089694208 bytes**, memory PSI zero and no new OOM. Five-minute bounded
samples are retained. A redundant final sample in the same second correctly
refused to overwrite its predecessor; the helper was adjusted to nanosecond
filenames. No validator operation or evidence overwrite resulted.

## Launch Profile

The intended one-shot launcher is
[`run-sahil.sh`](../../ops/observer/run-sahil.sh), transferred into owned
`capture`. Its exact argv is persisted by the script before launching. The
supplied minimal-cache, no-voting, no-XDP, no-trace/no-snapshot-production,
50-million-shred ledger-retention profile is unchanged. RPC is private loopback
8899 with two RPC threads and one blocking thread; no full RPC, plugins,
transaction history or secondary account indexes. All runtime directories and
Tower are isolated. Port 8101 is not in the selected range.

Existing identity path: `/home/aniket/.config/solana/id.json` (regular, mode
600; content not read by the agent). Explicit synthetic vote public key:
`G45Lc4adCDjsCnd8CQhsyEt4MhTDqgLHSV1oZBuSPx2P`, deterministic base58 of SHA-256
of ASCII `BlockMachine observer pre-latch 2026-09-07 synthetic vote account v1`.
This is only a public key, not a generated signing key. Startup checks require
its actual account to be absent, current-epoch vote/node stake zero, and zero
leader slots for the real identity. Those checks remain pending bootstrap.

Entrypoints are the five allowlisted launcher addresses
`entrypoint[2-5].mainnet-beta.solana.com:8001` and
`entrypoint.mainnet-beta.solana.com:8001`. Gossip port 8002 and dynamic range
8001-8032 match those launchers. `--no-port-check` is retained from that
profile, not a firewall change. No credential-bearing supplemental RPC is used.

## Inputs And Coordination

Default gossip chooses the actual full/incremental snapshot peer and archives.
`preserve-inputs.py` preserves completed identity-named archives as hard links
under `capture/inputs` and streams their SHA-256 manifests. Join those manifests
to the actual restore log before declaring which initial bank was consumed.
Do not delete these retained inputs as ordinary runtime snapshot cleanup.

**A1 coordination required:** agree the same retained full/incremental archives
and actual initial bank, then a common logical input window and drain barrier.
No A1 operation or cross-host archive transfer has been performed here; only
approved source/patch/evidence files move between this workspace and the named
sahil root. Independently chosen snapshots or wall-clock overlap cannot satisfy
the strict comparison. No timestamp clipping or common-prefix matching is
authorized as a substitute.

## Stop Discipline

No stop has been issued. Inspect `capture/validator.pid`, `/proc/PID/exe`, its
digest, current cmdline and retained session against this root before any stop.
Never signal the launcher shell or tmux pipeline, replace its executable, or
reuse failed/interrupted state. Do not infer clean Agave shutdown from an
exit-zero code alone.

Pinned-source limitation: the supported local admin `exit --force` requests
validator exit but also contains a default five-second internal hard-exit
fallback after backpressure drain; SIGINT/SIGTERM are not registered as graceful
validator-exit handlers in the inspected run path. A safe concrete stop decision
must account for that behavior rather than treating a blind signal as a
checkpoint-producing stop. No escalation, signal-handler patch or system
configuration change was introduced for this build.

## Resumed Inspection And Preservation

After the cancelled SSH task, all host calls used `ConnectTimeout=10`,
`ServerAliveInterval=10`, `ServerAliveCountMax=2`, and a 45-second tool limit.
At **01:08:23 UTC**, the exact Agave PID, launcher, executable digest, source
pin and journal patch digest still matched the live-leg identities above.
The build pane remained dead, exit 0; no cargo/rustc process was running.

PID **202939**, parent 1, was identified from its actual argv as the prior task's
bounded sampler: twelve iterations of `sleep 300; sample-sahil.sh`, breaking on
`validator.exit`, followed by one final sample. Its start was approximately
**00:58:18 UTC**, so its normal horizon is approximately 01:58Z. Its child at
01:08Z was sleep PID 203837, not the older 203374. No duplicate sampler was
launched, and neither process was signalled.

| UTC | Full Download | Validator RSS | Available RAM | Available Disk |
|---|---|---|---|---|
| 01:08:46 | 37,455,278,328 bytes, 31.2% | 679,424 KiB | 65,328,480,256 bytes | 1,014,642,892,800 bytes |
| 01:25:27 | 47,866,377,224 bytes, 39.9% | 678,480 KiB | 65,265,975,296 bytes | 1,004,238,704,640 bytes |

These samples are retained in `capture/sample-20260907T010846.*.txt` and
`sample-20260907T012527.*.txt`. Memory PSI stayed zero, direct scan/steal counters
did not advance, host-wide `oom_kill` stayed at 6, and user-slice OOM counters
stayed zero. At 01:25Z I/O PSI `some/full avg10` was 0.32, not zero. Recent
transfer rates varied substantially, roughly 6-17 MB/s; the original 13 MB/s
estimate is not a guaranteed finish time. RPC 8899/8900 and the journal were
still absent. This is healthy download progress only, not index-build survival.

At **01:30:31 UTC**, the final bounded check again matched `/proc/198241/exe`
to the original binary digest and source pin. The original journal patch passed
reverse application checking against the live source without modifying it, and
the source manifest/lockfile diff remained empty. Agave RSS was **677,984 KiB**;
the latest log record (01:30:28Z) had **50,438,197,520 bytes, 42.1%** downloaded.
The original sampler and new archive watcher were both alive. There was still
no validator/watcher exit marker, journal, or completed retained input.

The pin's downloader uses `tmp-<archive>` until success and then renames to the
identity-named completed path (`download-utils/src/lib.rs` and its locked
`solana-file-download 3.1.4` implementation). Only that temporary full archive
was present at 01:25Z; the incremental companion and all archive digests remain
pending. No partial file was labeled complete or supplied to A1.

`preserve-inputs.py` was hardened locally and installed as the **new**
`capture/preserve-inputs-v2.py`, preserving the original helper. It pins all
completed files before hashing, can finish a retained link after source cleanup,
validates existing manifest metadata, refuses symlinks/inode conflicts, uses a
nonblocking exclusive lock, and atomically publishes complete manifests without
overwriting existing evidence. Eight local regression tests passed, including
duplicate-watcher refusal, changed archives, failed publication, and source
cleanup during hashing.

After exact executable and destination checks, the evidence-only watcher started
at **01:21:00 UTC**, tmux **`observer-inputs-20260907`**, launcher **205077**,
Python **205091**, with `--watch-seconds 43200`. It performs a preservation pass
every 60 seconds between hashes, terminates after a validator-exit marker or its
approximately **13:21Z** horizon, and allows an in-flight hash to finish. It
does not sample resources, stop/restart Agave, or build anything. Polling cannot
preserve a completed file deleted before the next pass; this is not a lossless
file-event recorder. `capture/inputs` was correctly empty at 01:25Z.

Watcher evidence: `capture/input-watch-v2-start.txt`,
`logs/input-preservation-v2.log`, eventual `capture/input-watch-v2.exit` and
`input-watch-v2-finished.txt`. Helper SHA-256:
`a75f601b8b555344e6501b085f1ed13bf42e51357c90a0d65dee304500329326`.
Launcher SHA-256:
`e10d3b303d119199b39a7edb1c593b5df6730bb4fd7723e5a7498a3b2a97344b`.
Both were verified after transfer. Actual launch was:

```sh
tmux new-session -d -s observer-inputs-20260907 \
  -c /home/aniket/observer/pre-latch-20260907 \
  'bash /home/aniket/observer/pre-latch-20260907/capture/watch-inputs-sahil.sh'
tmux set-option -t observer-inputs-20260907 remain-on-exit on
```

## Source Visibility Counterexample

The resumed audit found a concrete obstacle to claiming that current mutation
hooks define one joint served-bank stream. In pinned `rpc.rs::bank`, processed
reads the cache slot, **releases that read guard**, then acquires BankForks.
During that gap:

1. The RPC has read slot 1, which currently resolves to bank 1.
2. The cache publishes slot 2; a new resolver now returns bank 2.
3. BankForks purges bank 1; a new resolver still returns bank 2.
4. The original RPC looks up its old slot 1 and returns root bank 0.

Joint selected states were `1 -> 2 -> 2`, never 0, yet a real resolver invocation
can return 0. Merely ordering method journals cannot make that resolver jointly
linearizable or represent all its possible served outcomes as current-state
transitions. This is a deterministic allowed interleaving, **not an observed
live purge incident on sahil**.

Outer visibility boundaries also matter: `ReplayStage::clear_unrooted_banks`
holds one BankForks write guard across `dump_slots`, which invokes `remove`
multiple times; root/prune paths similarly retain an outer guard. An intermediate
method journal need not represent a separately readable state. Calling a new
joint read/snapshot helper directly inside the existing forks/hash/optimistic
write hooks can reacquire its own non-reentrant lock and deadlock. A global
journal mutex acquired *after* those mutations does not repair either problem.
Moving a common fence outside both RPC reads and all relevant outer mutation
guards would constrain pinned read interleavings and needs a full lock-order
audit; it is not a harmless journal-format correction.

`ops/observer/test-visibility.py` extracts the two actual methods from Git objects
at the full pin, adds only a deterministic between-read scheduling seam, and
compiles them against explicit minimal test doubles and real Rust `RwLock`s.
**Four source-method/lock regressions passed on Rust 1.96.1**. Extracted method
SHA-256 values were:

- `rpc.rs::bank`: `398df9da18cb9a7f3cb298697c59c092417e50cfea0d8b6d7c72da01207c3229`.
- `commitment.rs::slot_with_commitment`: `1e2e266cf3104ed91a9832ac210dbdb124ef363d4b984421ce4204089610ca13`.

The first harness compile failed because the test doubles omitted `type Slot =
u64`; that scaffolding was corrected before the passing runs. This is not an
integrated Agave/Bank test or proof of complete capture.

The separate **test-only**, unapplied-to-sahil patch
`ops/observer/agave-resolver-visibility-tests.patch` adds three integrated cases:
the stale-cache fallback, same-slot replacement with a different frozen hash,
and batched BankForks removal. SHA-256:
`11398727e2e083c40448fe4c67d61bf49b15aa4e83a63fea417e65913d95e1a4`.
It passed `git apply --check --cached` against the pinned RPC index and reverse
checking against the locally patched scratch tree. Dependency manifests and
lockfile stayed unchanged. Its local command was:

```sh
CARGO_TARGET_DIR=/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/pinned-observer-20260907/visibility-test-build \
  cargo +1.96.1 test --locked --offline --package solana-rpc --lib observer_visibility --jobs 3
```

That integrated run **did not compile or execute**: `aho-corasick v0.7.18` was
absent from the local offline cache. No remote build/test, dependency change,
or package installation followed. Shell syntax, patch checks, the eight archive
tests and four extracted-method tests passed. The test patch is not advertised
as a deployed correction or a passing integrated gate.

The unchanged journal module's three standalone writer tests were also rerun
with Rust 1.96.1 and passed: global sequencing, repeated/returning source events
without strict tags, and surfaced writer failure. These do not repair or prove
source visibility. Other agents' concurrent bm changes were left untouched.

## Remaining Handoff Gaps

No safe complete capture correction was established in this continuation. The
blocker is now explicit: decide how the independent-reference contract handles
the pin's non-joint in-flight processed reads, then implement and validate actual
outer-guard visibility and hash ordering. A request log alone would be
request-dependent, not a lossless source-transition stream; an atomic replacement
resolver would be a semantic adaptation requiring evidence, not the untouched
pin. Neither was silently substituted. Journal v1 and its intentionally incomplete
tags remain unchanged, and the live source/executable were not patched or rebuilt.

Matched barriers remain separately absent: completed full/incremental digests,
the actual restored initial bank and profile checks, primary-owned A1 selection
of those same inputs, a common logical input-window identity, and an input-close
plus consumer-drain barrier on both producers. Current commitment aggregation
can coalesce before publication and exits on its exit flag; validator shutdown
is not proof that all source input messages were drained. No A1 access or guessed
window ID was used. There is no strict capture, matched window or S6/S7/S8 pass.

The validator remains running because a test-only patch does not justify losing
its ongoing download. **No stop or destructive cleanup occurred.** If a later
validated correction justifies ending this leg after archive/evidence retention,
the source-supported bounded request is the exact same executable with
`--ledger /home/aniket/observer/pre-latch-20260907/ledger exit --force --no-wait-for-exit`,
followed by short independent identity/exit checks, not a signal or a long SSH
wait. This command was **not run**. `--force` skips the restart-window check;
it does not remove the server's fastboot wait, backpressure wait, or default
five-second `std::process::exit(0)` fallback. A client-side timeout environment
change would not reconfigure that already-running server. Even exit zero can
therefore mean hard exit: preserve and classify that leg as interrupted unless
joined/drained completion is independently proved; do not reuse it as acceptance
state or escalate a timeout.
