# Core-BPF and Snapshot Admission Imports

## Paired Identity

Operator-approved local continuation on 2026-09-09. No host, running executable,
store reuse or original-worktree edits occurred.

- bm base: `5aa75af5b9a00972096e5a31ba8fa1de4e5bd018`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested integration diff and has the above base as its parent.
- Agave base: `47e42d3d47ba25766ac04046246e62fab591553b`.
- Agave Core-BPF extraction: `079520136f`.
- Agave archive extraction / consumed pin:
  `1eec90b0590d7d995d1dd32e99e1a87238d1b645`, `bm-4.2.1-runtime-exports`.

## Shared Core-BPF Boundary

Public runtime Core-BPF APIs expose AccountReader, checked source/target types,
native error/arithmetic and Program/ProgramData synthesis. Bank implements lookup
through its original fixed-root reader, and its synthesis methods delegate with
the original rent calculation and slot. External readers must treat backing I/O
failures as fatal, not absent accounts. Native validation/error order, authority
handling, prefunding policy, serialized metadata, zero padding and full ELF bytes
are preserved. Existing build-hash argument ordering and metadata-only/all-zero
buffer panic behavior are not corrected by this extraction.

bm imports those types/functions, preserving MigrationStoreReader's fatal error
policy and driver deploy/cache/capitalization/write order. Two thin Rent adapters
now use `minimum_balance(space).max(1)`, matching Bank. The old copy used the
uncapped Rent result. Zero-rent construction therefore changes from zero-lamport
accounts to live one-lamport accounts, an explicit parity correction. Normal-rent
bytes and existing real-ELF boundary/restart behavior remain covered.

## Shared Archive Boundary

Agave's exported visit_snapshot_archive and native filesystem unpacker share one
visit_archive loop: path/entry-kind checks, filename allowlist, cumulative apparent
and stored-header accounting, admitted entry counts, and pinned tar sparse-map
interpretation. Native destination handling, permissions, file creation and drain
remain native. The visitor accepts a decompressed Read stream and callback; unread
file content is drained after callback success, and consumer/read failures stop
with the native error context. Earlier side effects are not rolled back.

Native admission limits remain inclusive: 64 TiB apparent, 4 TiB stored header
payload and 5,000,000 admitted entries. These do not bound extension records or
all effective reader bytes: PAX overrides can change reader_size without changing
charged header sizes. Sparse readers yield logical bytes including zero holes.
The API documents these distinctions and exposes all three lengths. Duplicate
names and leading-zero names remain admissible at this native layer; version
contents, snapshot identity, required files and accounts hashes are consumer work.

## bm Hardening and Restrictions

bm replaces its manual admission loop with the visitor after zstd decoding. It
requires one supported version (UTF-8, trimmed, at most eight bytes, native version
parser), one numeric-matching manifest and one status cache. Native-invalid extra
files, Continuous entries, links and malformed names now fail instead of being
silently ignored. Valid GNU sparse entries within the consumer envelope are read
through native logical interpretation. The early shared-Arc manifest hook and
extract metrics remain; no extraction success is returned before final validation.

The Vec-based consumer now has an explicit **512 MiB logical per-entry limit**
for AV, manifest and status payloads. reader_size is checked before fallible
reservation; exact read plus a one-byte stack probe prevents unbounded read_to_end
growth. This deliberately refuses native-valid larger files until file-streaming
ingestion exists. It is not a global RAM bound: the eight-item queue, metadata and
tar extension handling have separate ownership and limits.

Duplicate storage slots within an archive are rejected before a second send.
The single scatter consumer also rejects overlap across the full/incremental
pair, and create_new landing prevents replacing an existing file behind locator
rows. Numeric aliases cannot overwrite first bytes. Duplicate pubkeys within one
valid storage still use later-record wins.

**Cross-archive qualification:** native reconstructs each archive's storage map
separately and replaces an overlapping full slot wholesale with the incremental
slot. bm does not implement that remapping/replacement and now refuses overlap
instead of incorrectly merging it. Native-generated incrementals use storage
slots above their base; no live archive compatibility validation was performed.

Failure is not rollback: previously queued AVs may land and rows may flush after
a later feeder error. The producer closes and joins scatter, preserves scatter
error precedence, and checks feeder success before final ready-stamp publication.
The early spool seed may already have been delivered. Existing broad retries and
partial-directory cleanup, signal cancellation and seed revalidation remain open.

## Dependency and Source Review

All 75 Agave patch and lock sources move coherently. agave-snapshots becomes an
explicit workspace/consumer dependency with agave-unstable-api; the package was
already locked. There are no package additions, version/checksum changes or
checkpoint schema changes. Source provenance includes the shared Core-BPF bodies
and native Bank delegation, rather than treating imports as duplicated algorithms.
Independent source reviews found no introduced defects but did not rerun tests.

## Validation Commands

Native commands ran in `/Users/aniket/Projects/BlockMachine/agave-4.2.1-runtime-exports`:

```sh
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test -p solana-runtime --locked --lib bank::builtins::core_bpf_migration
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo check -p solana-runtime --locked --lib --no-default-features --features agave-unstable-api
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test -p solana-runtime --locked --test core_bpf_exports --no-default-features --features agave-unstable-api
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test -p agave-snapshots --features agave-unstable-api --locked
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo check -p agave-snapshots --features agave-unstable-api --locked --all-targets
```

Results: 49 original Core-BPF tests, 7 external Core-BPF tests, 32 snapshot unit
tests and 1 external snapshot test passed. Normal library checks passed. A separate
temporary consumer of the same Core-BPF tests passed all seven with runtime's only
feature agave-unstable-api, independently of native self-dev feature unification.
It used an offline-generated separate lockfile, not the bm lock; the native tests
above used the repository lock. No Linux/io-uring extraction execution occurred.

bm commands ran in `/Users/aniket/Projects/BlockMachine/prototype-v0.1-agave-runtime-imports`:

```sh
cargo test -p bm-replay --lib core_bpf_migration --locked
cargo test -p bm-parity --test source_provenance --locked
cargo test -p bm --bin bm integrated_boundary_replay_restart_is_deterministic --locked
cargo test --locked -p bm-snapshot
cargo clippy -p bm-replay --lib --tests --locked -- -D warnings
time make gate
git diff --check
```

Focused results: 8 Core-BPF tests (all four original plus four added), 4 provenance
tests, 1 retained real-ELF boundary/restart test, and 59 snapshot tests (43 unit,
16 integration) passed. Snapshot fixtures cover version grammar, early hook/final
failure, duplicate paths/slots and cross-archive overlap, no-overwrite landing,
PAX lengths, sparse content, bounded allocation, read/sink failure and required
incremental bundle replacement without fallback.

Full gate passed in 2m48.71s: formatting, all-target check, warnings-denied Clippy,
724 top-level release tests including 379 replay, and release build. Two nested
subprocess tests are excluded from the count. No ignored tests or gate failures.

Intermediate native sparse-fixture compilation failed because GnuSparseHeader
has neither new nor clone; fixture construction was corrected with mem::swap.
The first bm snapshot attempt preceded the workspace dependency addition and
stopped before compilation; the retry passed. Existing stable-rustfmt nightly
option warnings and proc-macro-error2 future warning remain nonfatal. Invocation
LTO/archive-tool overrides are local only, not committed configuration.

## Remaining Gates

This closes shared checked-input/admission ownership, the zero-rent synthesis
difference and named unsafe archive-consumer paths. It does not authenticate the
downloaded or extracted snapshot, implement native cross-archive replacement,
provide global bounded-memory extraction, fix retry/cancellation policy, or prove
historical STRAND/restart incidents resolved. Remaining epoch/gossip/transaction
admission fixes, cache/scheduler work and independent/live acceptance stay open.
A1 was neither inspected nor modified.
