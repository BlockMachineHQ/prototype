# Pinned Sahil Observer

This directory owns the 2026-09-07 reference lane only. Operational results,
identities, actual commands and current blockers are in
[`2026-09-07-pinned-observer-night.md`](../../docs/reports/2026-09-07-pinned-observer-night.md).
Nothing here authorizes another host, state reuse, or a latch change.

## Source Identity

Base: `https://github.com/BlockMachineHQ/agave.git` at
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`, plus
`agave-resolver-journal-v1.patch`. This is an **instrumented derivative**, not
the unmodified pin or the historical upstream `c4b48df` validator. The patch
changes no dependency manifests, lockfile, consensus thresholds, selection
algorithms or vote propagation. It adds synchronous diagnostic I/O and a
zero-stake startup assertion; those have timing/failure effects.

Apply only to a clean checkout of that full pin using `git apply --check`, then
`git apply`. `build-sahil.sh` builds just `agave-validator`, locked, with the
already installed Rust 1.96.1 and three jobs. It does not install packages or
alter the historical checkout. Runtime paths live exclusively under
`/home/aniket/observer/pre-latch-20260907`. `run-sahil.sh` refuses populated
runtime directories, existing run markers, occupied required ports and a
binary digest mismatch. The retained tmux pane is not a restart mechanism.

## Producer Contract

**Strict processed/confirmed parity capture is not implemented or claimed.**
The producer deliberately cannot satisfy the commitment-bank capture contract
owned by the production [BM producer and tests](../../bin/bm/src/bank_capture.rs)
and [bridge collection tests](../../lib/bridge/tests/banks.rs): it writes
`journal_begin` and `source_mutation`, never strict `begin`, `transition`, or
`end`. A normal joined shutdown adds `validator_joined` with
`strict_complete:false`, not a completion assertion. No converter to a strict
trace is provided. The former parity parser tooling has been removed; the actual
BM native Bank capture producer remains. See the
[adapter contract](../../lib/bridge/ADAPTER.md#capture-producer).

At initialization, before RPC/optimistic/commitment consumer startup, the patch
holds BankForks, the cache and the optimistic pointer read locks and records:

- The actual processed resolver result, including root fallback.
- The actual confirmed pointer, root, cache slot, and all current bank identities.
- Current-epoch node/vote stake, vote-account presence, actual cached leader
  schedule membership and the no-voting setting. Any nonzero stake, leader slot,
  present synthetic account, or voting-enabled configuration fails closed.

Hooks record every runtime cache replacement (Tower and Alpenglow), BankForks
insert/remove/root mutation, bank hash freeze/rehash, and all three optimistic
pointer assignment sites (confirmation, pending freeze, root replacement).
The cache hook is after Agave's own aggregation coalescing: those are actual
cache publications, not dropped capture events. Bank IDs distinguish local
replacements and hash updates; they are not cross-node protocol identities.

Each hook serializes its actual values under the existing source lock and
synchronously writes through one mutex-protected, globally sequenced file.
There is no capture channel, bounded queue, dropping or event deduplication.
Write failure aborts loudly. Initial data is synced; event writes reach the OS
without a userspace buffer; successful join syncs the file. A crash/power loss
can still truncate evidence, and no surviving prefix claims completeness.

## Unclosed Semantics

The journal is useful reproducible input evidence, not a freeze inventory
relabeled as selected banks. It does **not** prove a lossless served-transition
stream:

- `rpc.rs::bank` reads the processed cache slot and BankForks in separate lock
  acquisitions. An in-flight RPC can combine an old cache read with newer forks.
- A BankForks write guard may span multiple method calls. Method-level hooks
  see states that are not separately readable until that outer guard releases.
- Global sequence is journal-mutex acquisition order across source families,
  not an established joint resolver linearization order. Hash/fork mutations
  can race before their respective hooks acquire the journal mutex.
- BankForks destruction is not a served replacement event. Capture does not
  record its final `banks.clear()`; normal shutdown does not declare a logical
  input-window drain.
- Startup checks cover the initial epoch only. A sustained cross-epoch profile
  requires additional actual stake/schedule evidence.
- Independently bootstrapped nodes do not share an initial state or an input
  window just because their wall clocks overlap. The journal declares
  `matched_window:false` and has no invented shared window ID.

Closing the gate requires reviewed source-lock/visibility instrumentation,
negative tests for batched removals, fallback, replacements and concurrent
cache/fork/hash changes, plus an agreed common initial state and logical end
barrier with the A1 producer. Do not timestamp-clip or search a common prefix
to manufacture this barrier.

### Reproducible Visibility Blocker

`test-visibility.py` extracts the actual `bank()` and commitment-dispatch methods
from Git objects at the full pin, checks checkout identity, and compiles four
deterministic lock regressions with Rust 1.96.1. It inserts only a test scheduling
seam between the resolver's cache and forks reads. The surrounding types are
explicit test doubles, not a compiled Agave runtime or producer acceptance.

The stale-read regression has joint processed states `1 -> 2 -> 2`, but the
in-flight pinned resolver returns root `0` after slot `1` is purged. A single
joint-state stream is therefore not a complete record of all possible served
results. Merely taking all source read locks inside current mutation hooks also
self-deadlocks on the source write guard. An outer visibility fence would need
reviewed placement around both reads and every relevant outer mutation guard,
not journal relabeling; it would constrain the pinned resolver's interleavings.

`agave-resolver-visibility-tests.patch` adds three integrated RPC/Bank regressions
to the pin (also compatible with journal v1), with a `cfg(test)`-only scheduling
seam. It is a **test patch, not a capture correction**. Its integrated Cargo test
run has not passed; the report records the exact dependency failure. It is not
applied to sahil's live source. No strict producer or trace converter was added.

```sh
python3 -B ops/observer/test-visibility.py --agave /path/to/exact-pin --scratch /existing/scratch
# In a non-live, isolated Agave test checkout after applying the test patch:
cargo +1.96.1 test --locked --package solana-rpc --lib observer_visibility --jobs 3
```

## Evidence Helpers

`sample-sahil.sh` creates one bounded, nonsecret process/resource/log sample.
It does not poll indefinitely, stop a process, or restart anything.
`preserve-inputs.py` hard-links all completed, identity-named archives from the
default snapshot directories into `capture/inputs` before streaming SHA-256 hashes.
The hard links protect chosen inputs from ordinary archive retention without
duplicating their disk allocation. Hashing detects byte identity, not protocol
validity. Archive manifests must be joined with the validator's snapshot
selection/restore log before naming the actual initial input.

It finishes unmanifested retained links even after the source name is removed,
checks existing manifest metadata, refuses symlinks/inode conflicts, and publishes
manifests atomically without overwriting evidence. `--link-only` does not claim a
verified digest. `--watch-seconds` is limited to 12 hours, uses one nonblocking
file lock, checks every 60 seconds between preservation passes, and stops after
a validator-exit marker or the deadline. An already-started hash is allowed to
finish. This polling helper is not a lossless file-event recorder or a validator
watchdog. A completed file deleted before a pass can still be missed.

`watch-inputs-sahil.sh` checks the exact live executable before starting one such
watch in its own retained tmux pane. The remote v2 helper is installed under a
new name; the original helper and live validator source/binary remain unchanged.
Eight preservation regressions run with:

```sh
python3 -B -m unittest discover -s ops/observer -p test_preserve_inputs.py -v
```

No old `.agave` data is selected for reuse. Necessary cleanup requires exact
classification and evidence preservation even under this task's operator
authority. Do not interrupt tmux pipelines or blindly escalate a failed stop.

## Local-Full Leg 2

The original reference entered snapshot restore before rotation was eligible.
These helpers are **staged, not executed**; do not use the earlier preparation
plan to interrupt healthy bootstrap. The report owns the keep-healthy decision
and actual input pair.

The operator selected a one-shot fresh local-full bootstrap to end the obsolete
incremental/full-reselection cycle. `prepare-local-full.py` accepts **only** the
completed, retained full at slot 444955709 and its existing SHA-256 manifest.
It rehashes the archive before creating `local-full-leg-2`, hard-links it into
that leg's otherwise-empty snapshot directory, and copies the original manifest
without changing it. Missing/mismatched inputs or an existing leg refuse; there
is no automatic selection of the older full. Run the potentially lengthy hash
in a retained tmux pane, not a waiting SSH command.

`run-local-full-sahil.sh --check-profile` only checks CLI parsing with the exact
built binary. Normal invocation refuses a running validator, absent old-leg exit
marker, changed input metadata, extra snapshot files or populated runtime paths.
It uses `--no-snapshot-fetch --no-incremental-snapshots` and
`--use-snapshot-archives-at-startup always`, with the original minimal index,
caches, no-voting profile and unchanged journal binary. `bank_forks_utils` accepts
an absent incremental; the single supplied full is the only local candidate.

Neither helper stops a process, waits for downloads, nor retries a leg. Before
rotating, independently recheck the old PID/executable/start and actual admin
phase. An old leg already unpacking/indexing/replaying blocks this change and
requires reevaluating whether to keep it. The current action decision prefers
admin exit (including its hard-exit semantics); only if admin is unavailable does
it authorize one directly targeted SIGTERM as an intentional interrupted
bootstrap. No pipeline signal or escalation is allowed. Preserve/classify the old
leg; do not treat exit zero as clean completion.

All new outputs are beneath `local-full-leg-2`. The old sampler and input watcher
remain fixed to the original root and do not monitor or modify the new paths.
The new process gets a fresh journal run ID; capture remains incomplete, not S6.
Five preparation regressions run with `python3 -B -m unittest discover -s
ops/observer -p test_local_full.py -v`.
