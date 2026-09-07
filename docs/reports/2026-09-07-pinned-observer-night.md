# Pinned Observer Night: Sahil Reference Lane

## Status

In progress, last bounded post-cleanup resource/RPC sample **13:02:52 UTC**.
The explicitly selected capacity cleanup completed: **only the two hard-link
names of unused full 444855671 were removed**, with a measured free-space gain
of **119,940,648,960 bytes**. Its SHA manifest/logs and all names/data/manifests
of the actual selected full/incremental pair remain preserved. The input
preserver alone received its authorized SIGTERM and exited 143; the validator
and its launcher were not signalled, stopped or restarted.
The original validator remains healthy within native RPC tolerance, in epoch
1030 with 32-slot processed/finalized separation and no new OOM. Post-check disk
availability is **186.68 GB, 92% used**; current RSS is about **33.64 GiB** and
available RAM about **42.66 GiB**. Lifetime peak RSS remains **54.32 GiB**.
Disk growth still needs observation. The journal remains semantically incomplete;
**no matched A1 window, strict parity or S6/S7/S8 pass is claimed**.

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

## 04:43Z Download Reset Diagnosis

The operator reported that the same PID had written about 152 GB while its
current download showed only about 32 GB. The immediate bounded inspection
confirmed the cause from the **3.84-MB validator log**, completed archive names,
and the preservation manifest. No ledger contents were scanned, no full archive
was rehashed or decompressed, and no endpoint override or additional download
was initiated by the agent. Relevant log boundaries and archive/binary identity
are preserved in `capture/bootstrap-reselection-20260907.txt`; resource evidence
is in `capture/sample-20260907T044318.*.txt`.

### Causal Sequence

1. **03:39:16.528Z:** the original full archive at slot **444855671** completed
   successfully from `191.44.100.13:8899`: **119,940,923,745 bytes** in
   **12,601.193 seconds**, approximately 3h30m and 9.52 MB/s overall.
2. **03:39:16.919Z-03:39:28.978Z:** the preselected incremental
   `incremental-snapshot-444855671-444925295-7on3cQDumYo4UWpAk9gsHyat99YQ8JaXA8jrjjkur63z`
   returned **404 for both `.tar.zst` and `.tar.lz4`**, on the original peer and
   five alternatives. Agave excluded those peers. Each alternative explicitly
   logged that the full archive already existed and skipped downloading it.
3. **03:39:30.993Z:** after exhausting that candidate batch, discovery selected
   new target **444964918**. The old full was outside the local-age policy.
4. **03:39:39.239Z:** Agave began a **different** full archive, base **444955709**,
   from `37.142.120.102:8899`, advertised length **119,944,097,780 bytes**:
   `snapshot-444955709-31iMNNfYA4ZB5CUwz1xTvYxXnXZAjBtyE39Gasv2JDVr.tar.zst`.

Thus the reported 152-GB process-write total is consistent with the completed
119.94-GB first archive plus approximately 32 GB of the second. It is **not** a
counter reset, a restarted process, or evidence that the first full failed.
No slow-download-abort, snapshot CRC/checksum failure, or snapshot unpack attempt
appeared in the relevant log scan; the earlier unpack messages were genesis only.
The concrete failure is the selected incremental's unavailability after the
multi-hour full transfer. Peer retention/expiry is consistent with this evidence,
but the remote servers' reason for those 404s was not independently established.

Pinned `validator/src/bootstrap.rs::download_snapshots` retains the selected
full/incremental tuple while downloading the full, then requests that exact
incremental. It does not refresh the incremental immediately after the long full
transfer. `should_use_local_snapshot` compares the local highest archive slot
with the selected target minus the default **2,500 slots**. The first full was
69,624 slots behind its selected incremental; the second full is 9,209 slots
behind its selected incremental. Neither full alone satisfies that automatic
fallback test. This explains both reuse of the first full during same-tuple
retries and the new full fetch after discovery selected a different tuple.

### Retained Input

The first full is preserved at:

```text
/home/aniket/observer/pre-latch-20260907/capture/inputs/snapshot-444855671-5xN4RoFm5Zr4WZNcjKBBidz1rmLWJbEZturhintLYFS3.tar.zst
```

Its adjacent `.json` manifest was published at **03:42:22.554Z** with SHA-256:
`b22245ed42e3117069ec82058aa9e288cd4b816df3a9af2888904d3b56d42328`.
The manifest length is **119,940,923,745 bytes**. Inspection found the retained
and original completed paths on the same device/inode (**65028 / 4050339**),
link count **2**, with size and mtime matching the manifest. The helper therefore
did preserve the completed first input before normal retention can remove it.
There is no completed incremental or incremental manifest.

This full archive is available for primary-owned matched-input planning **without
another network fetch of that full**. Byte hashing and successful HTTP completion
are not decompression or snapshot-bank verification. Neither node has been shown
here to restore this input, and no shared initial-bank or A1 acceptance claim is
made. No archive was transferred to another host.

### Current Decision And Readiness

At **04:40:52Z**, PID **198241** still matched the original executable path and
SHA-256 `4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb`.
At **04:43:18Z**, it had been alive **4h35m20s**, RSS **454,336 KiB**. The latest
download record (04:43:17Z) was **42,333,455,416 bytes, 35.3%**, of the second
full. Available RAM was **65,617,240,064 bytes**, available disk
**889,836,146,688 bytes**, current memory PSI zero, host `oom_kill` still **6**,
and user-slice OOM counters still zero. Historical direct-reclaim counters did
advance since 01:25Z; this is not a claim of zero pressure over the whole gap.
RPC 8899/8900 remained absent. The watcher remained alive as PID **205091** in
`observer-inputs-20260907`; no duplicate watcher or sampler was installed.

**Decision:** leave this already-progressing second full transfer intact for now,
preserve it on completion, and do not blame or override a peer merely because
the old incremental was absent across six peers. At its overall mean of about
11.1 MB/s, roughly 77.6 GB remained, approximately another 1h57m or **06:40Z**;
recent six-second rates varied about 2.4-24.4 MB/s, so this is conditional, not a
finish promise. Incremental acquisition, extraction, index build and catch-up
are excluded from that estimate. The same stale-incremental failure can recur.

A further 404-driven full reselection is **not** to be counted as healthy
bootstrap or accepted as an indefinite strategy. The supported way to bypass
that chooser loop, without changing source, is a deliberate new leg on fresh
runtime paths with an explicitly selected retained full (and matching incremental
only if actually available) and **`--no-snapshot-fetch`**. The pin's CLI and
bootstrap source support local-snapshot startup with that flag. It requires a
stop/relaunch; there is no hot change made to the current selected download.
The fresher second full would reduce catch-up versus the retained first full.
This alternative was source-checked, **not executed or automatically scheduled**.
The existing input watcher only preserves files; it cannot prevent Agave retries.

No stop, signal, state reuse, cleanup, source/executable change, build, or other
host operation occurred. Any deliberate rotation still uses the exact supported
admin request recorded above and must account for its server-side default
five-second hard-exit fallback; exit zero alone does not prove joined completion.
Preserve/classify the interrupted leg and use fresh paths, never reopen it as
acceptance state.

**Bootstrap is not ready:** one full is byte-hashed and retained, another is
in flight, and the selected incremental/restore/profile/index/replay steps remain
unproved. Strict source capture separately requires the operator's semantic
decision about non-joint RPC reads and validated source visibility plus matched
barriers. Journal tags and the strict parser remain unchanged; no S6 pass.

## Local-Full Rotation Authorization And Preparation

The primary relayed an explicit operator-authorized decision to end repeated
obsolete-incremental/full reselection: once the second full completes and is
preserved/verified, start the **same binary** in fresh
`local-full-leg-2/{ledger,accounts,index,snapshots,tower,logs,capture}` with only
that local full and no snapshot fetch. Do not interrupt a healthy in-flight
second full merely to use the older one. If the old process is already unpacking,
indexing or replaying, stop this change and reevaluate keeping that healthy leg.
The authorized stop preference is callable admin exit with its hard-exit behavior;
only if admin is unavailable is one direct SIGTERM to the exactly reverified
Agave PID authorized as an **intentional interrupted bootstrap**, never a clean
checkpoint. No pipeline signal, escalation, old-state reuse or rebuild.

At **05:43:28Z**, the original PID/start/argv and `/proc/198241/exe` digest matched.
The second full was **89,480,500,560 bytes, 74.6%**; only the older full and its
manifest were retained. At **05:52:32Z**, it reached **96,315,852,384 bytes, 80.3%**,
leaving **23,628,245,396 bytes**. Recent rates increased to about 16-19 MB/s,
but completion still depends on network throughput. RSS was **454,452 KiB**,
available RAM **65,589,297,152 bytes**, available disk **835,844,153,344 bytes**,
memory PSI zero, host OOM count **6**, and user-slice OOM counts zero. RPC remained
absent. `capture/sample-20260907T055232.*.txt` preserves this sample.

The local admin socket exists and is owned by this exact Agave process. A bounded
read-only JSON-RPC batch at approximately **05:49Z** returned:

```json
{"pid":198241,"startTime":{"secs_since_epoch":1788739678,"nanos_since_epoch":830502969},"startProgress":{"DownloadingSnapshot":{"rpc_addr":"37.142.120.102:8899","slot":444955709}}}
```

This positively establishes download-only state and admin availability at that
sample, not permission to skip a fresh phase check immediately before a stop.
The old bounded sampler PID 202939 was absent; archive watcher PID 205091 was
still running. Both old helpers use fixed original-root paths, not the proposed
leg-2 children. No duplicate monitor was installed.

Pinned source was checked at `ledger/src/bank_forks_utils.rs::get_snapshots_to_load`
and `try_load_bank_forks_from_snapshot`: the incremental is optional and `None`
is passed to archive restoration when absent. `UseSnapshotArchivesAtStartup::Always`
forces archive extraction, bypassing fastboot state. The fresh snapshot directory
will contain exactly one full, eliminating accidental local incremental choice.
The flags `--no-snapshot-fetch --no-incremental-snapshots` disable snapshot
acquisition; ordinary default-gossip genesis discovery remains enabled.

Two new helpers were written with `apply_patch`, validated and transferred into
the original owned `capture` directory without changing any running script:

- `prepare-local-full.py`, SHA-256
  `40c690cac03acd51d6bd0a5769a768286827c12d80b84c7a3b8bb65f55c62a30`:
  requires the exact completed 119,944,097,780-byte second full and its retained
  manifest, rehashes bytes, then creates the fresh leg, hard-links the archive,
  copies `source-manifest.json`, and records `selected-input.json`. Refuses an
  existing leg, wrong digest, symlink, missing manifest or unexpected snapshot.
- `run-local-full-sahil.sh`, SHA-256
  `ebbf81c2123768dc1cea443575ca487eeefa09e7b90a11c7ba39787dfd60da31`:
  preserves minimal index/caches/no-voting and uses the three local-archive flags
  above. It refuses a live validator, missing original exit marker, changed input
  or nonempty runtime paths, and writes only new-leg logs/markers/journal. It
  never stops, retries or silently falls back to another input.

Five local preparation regressions passed, including wrong-hash refusal before
directory creation, absent manifest, existing state, incremental contamination,
and symlink rejection. Shell syntax passed. At **05:50:13Z**, the exact built
binary accepted the full candidate argv with `--help`; output is retained at
`capture/local-full-profile-help.txt` (23,539 bytes). Both transferred script
digests matched locally. No compilation or live source/executable mutation occurred.

At this preparation checkpoint, **no stop, signal or launch occurred** and the
new leg directory is deliberately absent: its completed second full/manifest
gate has not passed. A bounded observation window of at most 25 further minutes
was selected at approximately 05:53Z, not an indefinite SSH wait or automatic
restart controller. Strict source visibility semantics are outside this rotation
and remain unresolved; the journal remains incomplete regardless of bootstrap.

## Rotation Stopped: Original Leg Entered Restore

The bounded observation continued through **06:18:26Z**: the same process and
admin start time still matched, admin reported `DownloadingSnapshot(444955709)`,
and the full was **95.3%** complete with about 5.66 GB remaining. Given that
near-completion state, one additional observation window ending by **06:34Z**
was selected. All SSH calls remained individually bounded; waits were local,
not waiting SSH sessions. No delayed stop/rotation controller was installed.

The subsequent evidence changed the applicable action:

1. **06:27:54.477Z:** the second full completed, exactly **119,944,097,780 bytes**
   in **10,095.400 seconds** (2h48m15s).
2. Its old selected incremental `444955709 -> 444964918` returned 404 in both
   formats on two peers. At **06:27:57.878Z**, discovery selected **444996926**.
3. **06:28:07.072Z:** Agave explicitly logged **"Full snapshot archive already
   exists locally. Skipping download"** for base **444955709**. There was no
   third full transfer. It fetched the newly selected **581,626,399-byte**
   incremental from default-discovered `103.88.233.21:8899` in **34.771 seconds**,
   completing at **06:28:41.843Z**.
4. **06:28:41.867Z:** `snapshot_bank_utils` explicitly logged loading the bank
   from the second full and that incremental under the original
   `snapshots/remote` directory. By **06:29:41Z**, read-only admin reported
   **`LoadingLedger`** and storage reconstruction had reached **15,755 slots**,
   with **zero collisions**.

**Decision:** stop the rotation work and keep the original progressing reference,
under the operator's explicit healthy-bootstrap exception. The input hash gate
for the proposed new leg had not completed before this restore began. There was
no justification for interrupting useful restore to force an older full-only
initial bank. `local-full-leg-2` remains absent, and neither preparation nor
normal launch mode was executed. The new flags were only CLI-tested, **not
applied to the running validator**. The original store is active bootstrap,
not an intentionally interrupted or reusable-checkpoint leg.

### Selected Pair Preserved

Both actual restore inputs are hard-linked under the original `capture/inputs`
directory, alongside the preserved first full. Each selected archive has link
count 2 and a completed adjacent `.json` manifest; no manifest was overwritten.

| Input | Bytes | SHA-256 | Manifest UTC |
|---|---|---|---|
| Full 444955709 | 119,944,097,780 | `0c8f8c3672442ca6e99646f9d7713c1c314ea5489ef79888fdc3d0a90bed17b8` | 06:30:53.277Z |
| Incremental 444955709 -> 444996926 | 581,626,399 | `fe2faddd7deda126d73fc36d7defee3a4c28def4b056cc6efc14298e1562ef74` | 06:31:53.714Z |

The selected filenames, joined directly to the actual loader log, are:

```text
snapshot-444955709-31iMNNfYA4ZB5CUwz1xTvYxXnXZAjBtyE39Gasv2JDVr.tar.zst
incremental-snapshot-444955709-444996926-1Ju2Y4reoS7d3kHgETxzBVivnaUJkwWhqVYsVLGpsk2.tar.zst
```

Source and retained paths share device **65028**, with full inode **4050395**
and incremental inode **4050417**. These are independently retained byte-identity
inputs for primary-owned matched-input planning; no cross-host transfer was
performed. The loader's selected target is **444996926**, but an actual restored
initial bank/hash/profile is not yet proved by this extraction sample.

### Live Handoff

At **06:33:31Z**, the exact original binary digest was reverified, PID **198241**
was alive for **6h25m33s**, and storage reconstruction advanced through **81,471
slots at 06:33:30Z** (82,040 at 06:33:32Z), still **zero collisions**. This count
is snapshot-storage reconstruction, **not replayed banks or proof that the
accounts index has finished**. RSS was **1,329,640 KiB**, available RAM
**64,713,113,600 bytes**, available disk **713,296,044,032 bytes**, memory PSI zero,
host OOM count still **6**, and user-slice OOM counters zero. Extraction is
I/O-heavy: I/O PSI `some/full avg10` was **42.42 / 42.21** while reconstruction
continued advancing. No new OOM, fatal, or collision was observed in this sample.
The initial missing RocksDB `CURRENT` diagnostic was followed by successful
blockstore opening in 137 ms, not a terminal open failure.

Evidence: `capture/local-full-keep-healthy-20260907.txt` records the completion,
reselection, exact loader paths, both manifests, archive identity and executable
identity; `capture/sample-20260907T063331.*.txt` records live resources/progress.
The original sampler remains expired. The original archive watcher remains
bounded and fixed to the original root; no new monitoring/restart loop was added.
All 13 local observer Python tests (8 preservation + 5 new preparation) passed,
as did scoped shell syntax and whitespace checks.

No stop, SIGTERM, cleanup, old-state reopen, new run ID, source/binary rebuild,
parser change, other-host operation or commit occurred. Storage extraction,
accounts-index generation/completion, initial zero-stake profile assertions,
catch-up and sustained health still require observation. Strict capture remains
incomplete pending the separate source-visibility semantic decision and matched
logical barriers; **no S6/S7/S8 pass** follows from this successful acquisition.

## 07:26Z Minimal-Index Bootstrap Survived

This continuation was bounded read-only observation on sahil, using individually
limited SSH calls and localhost RPC. The original PID **198241**, launcher,
tmux session and exact pin-plus-journal executable remained unchanged; the
binary SHA-256 matched again at **07:26:51Z**. No helper/source edits, deployment,
stop, restart, cleanup, other-host operation or commit was performed. The
original input watcher was still alive; the earlier resource sampler remained
expired, and no unbounded sampling loop was installed.

### Completion Evidence

Startup analysis read at most the first **8 MiB** of the live validator log,
not the ledger. The index percentage below counts snapshot storage slots, not
accounts, replayed banks or memory consumption.

| UTC | Observed Milestone |
|---|---|
| 06:53:25.507 | Full snapshot untar completed, 1,480.5 seconds |
| 06:53:45.623 | Incremental untar completed, 18.3 seconds |
| 06:57:05.898 | Index scan reached 426,202 / 467,373 storage slots, **91.19%** |
| 06:57:26.410 | Index scan reported **all slots processed, 100%** |
| 07:04:32.043 | **Building accounts index... Done**, 646.384 seconds including post-scan work |
| 07:05:03.199 | Snapshot bank verification completed and bank **444996926** froze |
| 07:05:04.325 | **Validator initialized** |
| 07:06:03.895 | First observed post-snapshot freeze, **444996927** |
| 07:06:10.755 | First observed advancing local root, **444996927** |

Thus this leg passed beyond the historical roughly-91% failure band, completed
the whole index build, and reached live replay/RPC without restarting. It is not
merely an extraction-progress or percentage extrapolation. The runtime logged
successful bank verification; no additional verifier or protocol modification
was introduced by this observation.

The actual restored initial bank is now known, not just selected from filenames:
slot **444996926**, bank hash
**`5e3jVNAH1ksrXahB2DZxJcZVXS2EicURLJSAEiKw7mw8`**. It matches the journal's
initial processed, confirmed and root identities and the previously preserved
full/incremental loader paths. The snapshot archive hashes and SHA-256 digests
remain distinct from this bank hash.

### Initial Profile And Journal

The journal started at approximately **07:05:03.492Z**, run ID
`sahil-198241-1788764703492045717`, with these actual initial epoch-**1030** facts:

- Identity: `TRoVPcwgGaXT8PeuN2KT6t1YFH3nKQEssd7RGgKCgXx`, independently returned
  by localhost `getIdentity`.
- Synthetic vote account: `G45Lc4adCDjsCnd8CQhsyEt4MhTDqgLHSV1oZBuSPx2P`, absent.
- Node stake **0**, vote-account epoch stake **0**, cached leader slots **0**,
  and **`voting_disabled:true`**. Startup also logged `voting disabled`; the
  owned Tower directory remained empty when inspected.

The startup assertions therefore passed on the real restored bank. This proves
the initial profile in epoch 1030, not continuous account/schedule checks across
future epochs or packet-level vote-propagation measurement. INFO lines containing
`voting` are not used as evidence of transmitted votes.

A bounded **8,388,608-byte** journal prefix contained **36,211 consecutive source
rows**, sequences **1..36211**, with a consistent run ID and no malformed complete
row or cache-slot decrease. Counts: 6,055 bank freezes, 6,054 cache publications,
6,003 confirmed-pointer assignments, 6,055 fork insertions, 6,020 removals and
6,024 root mutations. The fixed byte boundary cut 227 bytes into the next row;
those trailing bytes were excluded from this diagnostic, **not dropped from the
producer's retained file**. Prefix digest:
`a5db602da74188ba98948941f4499d5835a5fbe285e0d9cda285d518ec1b0dd2`.
`capture/journal-prefix-8mib-20260907.json` preserves the bounded check.

This is evidence of an active, sequence-consistent source journal and monotone
cache progress during this catch-up prefix. It does **not** establish joint RPC
visibility, complete transition semantics or a drained window. The header still
declares `resolver_source_mutations_incomplete` and `matched_window:false`.
No raw row was relabeled, no strict parser was weakened, and the prior visibility
counterexample is not an operator gate approval.

### Catch-Up And Memory

Localhost **127.0.0.1:8899** was listening and responded to minimal RPC. The batch
reads below are diagnostic observations, not an atomic commitment capture.

| UTC | Processed | Confirmed | Finalized | `getHealth` Slots Behind |
|---|---|---|---|---|
| 07:18:18 | 445001669 | 445001669 | 445001637 | 4,929 |
| 07:20:49 | 445002692 | 445002691 | 445002660 | 4,387 |
| 07:26:51 | 445004868 | 445004868 | 445004836 | 3,342 |

Over **513 seconds**, processed and finalized each advanced **3,199 slots**,
approximately **6.24 slots/s**. The reported deficit closed by **1,587 slots**,
approximately **3.09 slots/s** net. Processed minus finalized was **32 slots**
in all three batches. This is slot-number advancement, not a count of executed
non-skipped blocks. At the measured net rate, another approximately 18 minutes
would close the last sampled deficit, but that is conditional, not a tip-arrival
promise. `getHealth` still returned **-32005 / Node is behind**, not `ok`.

Pinned `rpc_health.rs::check` defines this deficit as the latest observed
optimistically confirmed slot in local Blockstore minus the locally replayed
optimistic-bank slot. It is a useful cluster-relative estimate, not an external
RPC measurement of the absolute head. The optional `getMaxShredInsertSlot` and
`getMaxRetransmitSlot` probes returned **method not found** on this deliberately
minimal RPC profile; no service or flag was enabled to obtain them.

| UTC | RSS KiB | Anonymous KiB | File-Backed KiB | Available RAM Bytes |
|---|---|---|---|---|
| 07:16:39 | 42,349,228 | 16,228,012 | 26,121,216 | 46,656,815,104 |
| 07:20:49 | 44,005,576 | 18,792,024 | 25,213,552 | 44,139,134,976 |
| 07:26:51 | 41,610,148 | 17,133,368 | 24,476,780 | 45,894,701,056 |

`VmHWM` stayed **56,963,464 KiB / 54.32 GiB**, about **86.5%** of physical RAM,
across these samples. Its precise timestamp and anonymous-memory component at
the peak were not sampled. Current RSS was **39.68 GiB / 63.2%** of RAM, including
**16.34 GiB anonymous** and **23.34 GiB file-backed**; available RAM was **42.74 GiB**.
The much larger `VmPeak` is virtual address space, not physical RSS. No memory
limit, swap, page-cache operation or other host tuning was changed.

The host-wide OOM counter remained **6**, with all user-slice OOM counters **0**.
Current memory PSI was zero; cumulative faults/direct reclaim did advance, so
this is not a claim of zero reclaim throughout startup. At the final sample,
I/O PSI `some/full avg10` was **7.78 / 4.77**. Available disk was
**191,674,228,736 bytes**, filesystem **91% used**, down from 201.68 GB at the
first sample. Disk growth/headroom remains an operational watchpoint; no
archives or stores were removed.

**Conclusion:** the exact minimal-index/cache profile survived this particular
64-GB-class fresh bootstrap and reached frozen banks, roots and usable RPC.
Tip hold, the sustained/stalled memory envelope and long-running health remain
unproved. The selected inputs remain preserved, but the operator reports A1's
current fresh default bootstrap uses independent inputs; there is **no matched
A1 initial window**. No A1 access or S6/S7/S8 acceptance occurred.

`capture/runtime-ready-20260907T072651.*.txt` preserves exact identity, completion
milestones, the initial journal/profile, resources and final RPC response. This
continuation edited only this report and created bounded evidence under the
owned capture directory; all staged local-full helpers remain unused.

## 10:05Z Read-Only Tip Health And Disk Runway

The same original PID **198241**, launcher **198212**, exact executable digest
`4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb`, and minimal
index/cache/no-voting/50M-ledger argv were reverified at **09:54:09Z**. SSH calls
remained capped at 45 seconds. Only localhost RPC, owned-root directory sizes,
selected metadata, bounded log suffixes and process/resource counters were read;
there was no home-wide scan or other-host access. Only this report and new owned
capture evidence were written. No source, dependency, configuration, process,
archive or runtime-store modification occurred.

### Tip And Observer Profile

| UTC | Processed | Confirmed | Finalized | Native Health |
|---|---|---|---|---|
| 09:54:09 | 445036117 | 445036116 | 445036085 | `ok` |
| 10:00:29 | 445037310 | 445037310 | 445037278 | `ok` |
| 10:05:15 | 445038209 | 445038208 | 445038177 | `ok` |

Finalized advanced **2,092 slots in 666 seconds**, approximately **3.14 slots/s**.
Processed minus finalized was **32 slots** throughout these samples. The pin's
default health tolerance is **128 slots** against locally observed optimistic
confirmation, so `ok` means caught up within that tolerance, **not an independently
measured zero-slot deficit**. These are three bounded observations, not a dense
continuous tip-hold acceptance window.

Epoch remained **1030**, the epoch covered by the recorded initial stake/schedule
assertions. At **09:56:11Z**, the live `getLeaderSchedule` query filtered to the
actual identity returned `{}`; `getVoteAccounts` filtered to the synthetic vote
key returned `{"current":[],"delinquent":[]}`. `getIdentity` still matched
`TRoVPcwgGaXT8PeuN2KT6t1YFH3nKQEssd7RGgKCgXx`, and the owned Tower directory was
empty. These corroborate the zero-stake/no-leader profile in the same epoch.
The attempted narrow `getAccountInfo` probe returned method-not-found on the
minimal RPC profile: generic account absence was **not freshly reverified**,
and no API was enabled to obtain it. The original epoch-stake/profile assertions
remain evidence for epoch 1030, not future epochs or packet-level propagation.

At **10:05:15Z**, `/proc` reported RSS **35,904,060 KiB / 34.24 GiB**, anonymous
RSS **17,229,512 KiB / 16.43 GiB**, and file-backed RSS **18,674,548 KiB**.
Available RAM was **45,842,558,976 bytes / 42.69 GiB**. `VmHWM` remained
**56,963,464 KiB / 54.32 GiB**. Host OOM count remained **6**, user-slice OOM
counters **0**. Memory PSI was zero in the 09:54 and 10:00 samples. This extends
observed runtime survival, not the worst-case/stalled memory-envelope proof.

### Owned Disk Attribution

Each directory scan used `timeout 30s du -x -B1 --max-depth=1` on **only**
`/home/aniket/observer/pre-latch-20260907`. Scans completed in about 1-2 seconds.
The first and third scans encountered account-file paths that vanished during traversal;
the third returned status 1 for one vanished file, while the middle scan returned
0. Therefore these are non-atomic live allocated-size samples, not exact frozen
filesystem accounting. No ledger/account file contents were read.

| Owned Child | 09:56:11 Allocated Bytes | 10:05:14 Allocated Bytes | Approximate 543-Second Change |
|---|---|---|---|
| `ledger` | 65,478,201,344 | 68,942,647,296 | **+3.464 GB**, 22.97 GB/h |
| `index` | 110,772,510,720 | 111,057,854,464 | +0.285 GB, 1.89 GB/h |
| `accounts` | 506,260,729,856 | 506,278,432,768 | approximately +17.7 MB, subject to live-unlink noise |
| `capture` | 240,522,506,240 | 240,524,906,496 | +2.4 MB |
| `logs` | 161,669,120 | 169,304,064 | +7.6 MB |
| Whole owned root | 925,893,324,800 | 929,670,852,608 | **+3.778 GB**, 25.04 GB/h |

The other children were stable: build 2,656,772,096 bytes, source 40,914,944,
Tower 4,096, and snapshots 12,288 in this `du` accounting. **Hard links are counted
once:** the three retained archive inodes were charged to `capture`, so the small
`snapshots` row does not mean the actual snapshot files are absent. Do not add
independent per-path sizes and double-count the same archive allocation.

The ledger accounts for approximately **92%** of the sampled owned-root growth;
the account store is approximately flat in this interval. This attribution does
not assign every byte of the earlier multi-hour filesystem decline, for which
matching per-child baselines were not captured.

The source journal grew from **54,755,255 to 57,691,119 bytes** over 666 seconds,
about **15.87 MB/h**, and retained its original run ID and incomplete semantics.
The validator log was **169,252,656 bytes** at the last sample. Neither explains
multi-GB/hour disk consumption; most `capture` space is immutable snapshot input.

### Why The Ledger Still Grows

Startup logged `BlockstoreCleanupService has started with max shred limit 50000000`.
At **10:00:47.219Z**, the active service reported **27,899,232 alive data shreds**
in slots `[444996927, 445037365]`, only **55.8%** of that threshold. At 09:57:57Z
it had reported 27,470,048. The configured threshold had not yet required a purge;
the recent bounded log suffix showed no terminal cleanup/space failure.

Pinned `ledger/src/blockstore_cleanup_service.rs` counts entries in live
`ShredData` SST files. It considers automatic cleanup after more than 512 roots
of advancement, with a ten-second check interval, and uses asynchronous
compaction-filter reclamation. **50M data shreds is not a 50-GB or hard-byte cap**
on the whole ledger, and it does not cap accounts, the disk index, snapshots or
the journal. Physical space reclamation can lag. No flag or cleanup command was
changed or invoked to alter this behavior.

### Conditional Runway And Cleanup Proposal

At **10:05:14Z**, filesystem available space was **125,140,504,576 bytes**, **94%
used**. It had been 191,674,228,736 bytes at 07:26:51Z: a net decline of **66.53 GB
over 9,503 seconds**, approximately **25.20 GB/h**. At that sustained rate the
remaining space would last about **5.0 hours**, to approximately **15:03Z**.
The latest 10:00:28-10:05:14 interval consumed 3.376 GB at **42.49 GB/h**, giving
about **2.95 hours**, approximately **13:02Z**, if that burst persisted. The
preceding shorter window had slowed to 5.52 GB/h. Thus these are **conditional
linear projections**, not a reliable exhaustion timestamp; ledger retention and
compaction may change the trajectory. There was no observed ENOSPC or immediate
failure, but the headroom risk is actionable on an unattended run.

**Proposal only, for primary/operator selection:** retire the first, unused full
archive **444855671**, not the actual bootstrap inputs. Both existing names have
device/inode **65028 / 4050339**, link count **2**, payload size **119,940,923,745
bytes**, and **234,259,672 allocated 512-byte blocks**. Removing both links could
reclaim approximately **119,940,952,064 bytes**, once no open reference retains
the inode. Removing only one hard link will not reclaim that space.

The exact proposed removal set is **only**:

```text
/home/aniket/observer/pre-latch-20260907/snapshots/remote/snapshot-444855671-5xN4RoFm5Zr4WZNcjKBBidz1rmLWJbEZturhintLYFS3.tar.zst
/home/aniket/observer/pre-latch-20260907/capture/inputs/snapshot-444855671-5xN4RoFm5Zr4WZNcjKBBidz1rmLWJbEZturhintLYFS3.tar.zst
```

Preserve its adjacent `.json` manifest, original download/selection logs and
recorded SHA-256 **`b22245ed42e3117069ec82058aa9e288cd4b816df3a9af2888904d3b56d42328`**.
This would retire that first attempt as a future reusable input, retaining its
provenance only. **The selected full 444955709, incremental 444996926, both their
original and retained names/manifests, every active runtime-store path, and the
source journal MUST remain untouched.** Recheck exact identities/link counts,
current loader provenance and any open references before an approved deletion;
any discrepancy stops that cleanup. Verify actual reclaimed space afterward,
without deleting additional paths to force a target.

The existing input preserver was reidentified as Python PID **205091**, launcher
**205077**, running the original 12-hour command started at 01:21Z, with natural
horizon approximately **13:21Z**. It was neither stopped nor duplicated. An
approved cleanup must first coordinate with this helper: wait for its natural
exit **only if measured runway permits**, or obtain explicit approval to end
only that exact preserver before removing the two links. Otherwise it can race
with unlinking/relink the retained path or fail a scan. The aggressive runway
projection precedes 13:21Z, so waiting for that clock time is not automatically
safe. **Do not stop/signal the healthy validator or its launcher for this cleanup.**

No deletion, process stop, helper change or configuration change was executed
under this read-only task. Samples are retained as
`capture/disk-health-20260907T100028.*.txt` and
`capture/disk-health-20260907T100514.*.txt`. Native health readiness and the
corroborated same-epoch profile do not close the independent source-visibility
contract or matched-input/window barriers; **no S6/S7/S8 pass** is claimed.

## 13:00Z Authorized Unused-Full Retirement

The operator explicitly selected execution of the two-name capacity decision,
also recorded in `STATUS.md`'s reference-capacity paragraph before this action.
Scope was ONLY the unused first full **444855671** at the two exact paths listed
in the proposal above. Its SHA manifest/logs, the actual selected full **444955709**
and incremental **444996926** with all original/retained names and manifests,
all active stores, and the live source journal were excluded from deletion.
If the verified preserver was still running, one direct SIGTERM to its Python
PID was authorized, without signalling its launcher, tmux or the validator and
without escalation. Primary owns STATUS/CHANGELOG/commit updates.

### Preflight And Execution

At **12:44:38Z**, the original validator PID **198241**, executable digest and
argv still matched. The exact preserver remained live as Python PID **205091**,
parent **205077**, executable **`/usr/bin/python3.13`**, cwd the owned run root,
and argv `python3 -B .../capture/preserve-inputs-v2.py --watch-seconds 43200`.
Its script and launcher digests still matched the recorded v2 identities.

Formal preflight began **12:59:19.944Z**. It verified canonical non-symlink owned
directories, regular file types and uid/gid **1001/1001**. Both target names had
device/inode **65028 / 4050339**, link count **2**, size **119,940,923,745 bytes**,
mtime_ns **1788752356522191545**, and **234,259,672 allocated 512-byte blocks**.
These agreed with the existing manifest's size, inode, nanosecond mtime and
payload SHA-256 **`b22245ed42e3117069ec82058aa9e288cd4b816df3a9af2888904d3b56d42328`**.
The original completed preserver hash was trusted because metadata was unchanged;
no 119-GB rehash, validator write pause or global filesystem sync was performed.

The bounded startup-log prefix contained one actual full-archive loader line,
selecting **444955709 + 444996926**, not the first full. File-descriptor access
and memory-map metadata were checked for the validator and live helper. Exact-path
`fuser -v` checks found **no open references** (exit 1, empty stdout/stderr);
no matching inode appeared in their maps. No account-store directory traversal
or account/ledger content scan was performed. Open-reference and full protected
inventory checks were repeated after the helper exited, before unlinking.

**12:59:35.915Z:** the helper's PID, PPID, uid, executable, cwd, argv and process
start ticks were rechecked against preflight. A Linux pidfd bound the signal to
that exact Python process: **one `SIGTERM` to PID 205091 only**. It exited without
escalation; its unchanged shell wrapper wrote **143** to
`capture/input-watch-v2.exit` and **12:59:35Z** to
`capture/input-watch-v2-finished.txt`, then exited naturally. The retained
`observer-inputs-20260907` pane is dead with status 143. No launcher or tmux
pipeline was signalled. The 2,065-byte preserver log remains unchanged, and no
temporary `.manifest-*` files existed before or after. The preserver was not
restarted and will not resume at its former 13:21 horizon.

**13:00:07.965Z:** the final unlink intent/inventory was persisted after confirming
no remaining preserver/launcher or replacement preserver, acquiring the original
preserver's advisory lock, and repeating open-reference, path, manifest and
validator-health checks. Both targets were rechecked immediately before mutation.
**13:00:08Z:** only these two literal operations executed, with no wildcard:

```python
os.unlink('/home/aniket/observer/pre-latch-20260907/snapshots/remote/snapshot-444855671-5xN4RoFm5Zr4WZNcjKBBidz1rmLWJbEZturhintLYFS3.tar.zst')
os.unlink('/home/aniket/observer/pre-latch-20260907/capture/inputs/snapshot-444855671-5xN4RoFm5Zr4WZNcjKBBidz1rmLWJbEZturhintLYFS3.tar.zst')
```

Between them, the remaining target was verified to have the same inode and link
count **1**. Afterward, both names were absent, and the helper remained absent.
No other archive or directory was removed.

### Measured Outcome And Preservation

| Measurement | Bytes |
|---|---:|
| Available immediately before the two unlinks | 67,054,985,216 |
| Available immediately afterward | 186,995,634,176 |
| **Measured net free-space gain** | **119,940,648,960** |
| Target inode allocation from `stat` | 119,940,952,064 |
| Difference, measured gain below inode allocation | **303,104** |

This is net free-space change on a live writing filesystem, not isolated byte
accounting. The small difference was recorded; **no additional path was deleted
to make the numbers match**. At the later **13:02:50Z** sample, available space
was **186,682,933,248 bytes**, filesystem **92% used**, while normal runtime
writes continued.

The four protected selected-archive names retained exactly their before-inventory
metadata: full inode **4050395**, incremental inode **4050417**, device **65028**,
each with two links, original size/blocks/mtime/ownership/mode. Their recorded
payload hashes remain respectively **`0c8f8c3672442ca6e99646f9d7713c1c314ea5489ef79888fdc3d0a90bed17b8`**
and **`fe2faddd7deda126d73fc36d7defee3a4c28def4b056cc6efc14298e1562ef74`**.
No protected archive payload was rewritten or rehashed during this operation.
All three JSON manifests were small-file rehashed and matched byte-for-byte
before/after, including the retired input's preserved provenance:

| Manifest | SHA-256 Of Manifest File, Before = After |
|---|---|
| Retired full 444855671 | `91290dadd4a55571f170fdb05f7e8a46ede16cea0ab07277459a459143aa8c4a` |
| Selected full 444955709 | `2770a5e7632e678299109ecd63e0512ee9d8b0e225d210f84b199775460affa7` |
| Selected incremental 444996926 | `5726c67f79c94fccaceec6139e794de36a7cd7837b2a10caac070b946a45bf27` |

The retired full is no longer an available future input; its manifest is retained
historical provenance, not a claim that its `retained` file still exists. The
actual bootstrap pair remains available. The journal retained inode **4033016**,
ownership/mode, initial-header hash and run ID; its size advanced from
**103,941,509 to 104,156,758 bytes** across the formal inventory checks. Validator
and launcher log identities were preserved with nondecreasing sizes.

### Healthy Reference And Command Evidence

At **13:02:52Z**, the original PID **198241** and launcher **198212** remained
alive in `observer-reference-20260907`, with the unchanged exact binary and argv.
Localhost RPC returned **`getHealth: ok`**, processed/confirmed **445071862**,
finalized **445071830**, depth **32**, epoch **1030**. Health was also `ok` before
and immediately after unlinking. This remains native 128-slot health tolerance,
not a separately measured zero-slot deficit.

The post-cleanup sample showed RSS approximately **35,272,724 KiB / 33.64 GiB**,
anonymous RSS **16,882,660 KiB**, available RAM **45,805,572,096 bytes**, unchanged
RSS high-water mark **56,963,464 KiB**, zero current memory PSI, host OOM count
still **6**, and user-slice OOM counters **0**. Replay and root advancement
continued. No validator signal/stop/restart, active ledger/accounts/index cleanup,
runtime configuration, package, dependency, source or executable change occurred.

A one-off command artifact was prepared in approved local scratch with
`apply_patch`, syntax-checked, transferred into the owned capture directory and
digest-verified; it is not a validator-source change or installed restart loop:
`capture/retire-unused-full-20260907.py`, SHA-256
**`81a86d25703b028b2384ed35456d17543b263d6851cff9a89ce0569a92f4b763`**.
Actual execution on sahil used these separate bounded calls:

```sh
timeout 35s python3 -B /home/aniket/observer/pre-latch-20260907/capture/retire-unused-full-20260907.py preflight
timeout 35s python3 -B /home/aniket/observer/pre-latch-20260907/capture/retire-unused-full-20260907.py stop-helper
timeout 35s python3 -B /home/aniket/observer/pre-latch-20260907/capture/retire-unused-full-20260907.py unlink
```

Every SSH call used the existing 10-second connect/keepalive options and a
45-second tool cap; no operation timed out. These are executed-command evidence,
**not instructions to rerun the retired action**. Full inventories, process
fingerprints, open-reference checks, health responses, intent and results are in
`capture/unused-full-retirement-20260907.{preflight,stop-requested,stop-helper,unlink-intent,unlink}.json`.
The post-cleanup resource/log sample is
`capture/sample-20260907T130250.959362722.txt`; helper terminal files and tmux pane
remain retained. No path/process discrepancy occurred. No further cleanup,
other-host action, STATUS/CHANGELOG edit or commit was performed by this lane.
Strict source visibility and matched-window semantics remain incomplete;
**no S6/S7/S8 pass** is implied by capacity recovery.
