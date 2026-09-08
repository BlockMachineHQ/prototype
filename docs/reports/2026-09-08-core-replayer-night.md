# Core replayer night: local candidate and host evidence

## Identity and scope

- Base bm: clean `40356b1fd6e3b7f10915093b17a9798ff0f3d060`.
- Agave: `3e516432e5d4029c16ee88c59a9bda02e997cb5a`, verified local Cargo checkout;
  tracked source clean, only Cargo's untracked `.cargo-ok` present.
- Runtime timestamps in this report use observed UTC (2026-09-08), rather than
  the session environment's calendar date.
- Operator selected core behavioral parity, verbatim checks for retained source,
  separate RPC visibility gate, parallel host lanes, and gate-green commit/push.
- No dependency pins, checkpoint formats, services or ingress endpoints changed.

## Implemented and reproduced

The production rolling-root test previously retained rooted views 32 through
157 despite a 32-bank inventory. Scratch charges rose from 21,840,445 to
33,029,373 bytes over 64 applications. Descendants strongly owned the old root
chain; replacing only the root record did not redirect them.

The fix shares immutable account deltas while rebuilding descendant metadata
parent-first against the durable root. Exact parent identity/hash and ownership
are authenticated. Raw stake state is reconstructed and recaptured against the
new baseline, preserving owner-history quirks and epoch state. Frozen snapshots
and ObserverForks handles are refreshed incrementally; external readers retain
their original immutable chains. Errors or panics after durable mutation poison
the writer and prohibit checkpoint publication.

The 128-root test passes with 32 banks, depth 31, and reclamation after old
reader release. Its 8-MiB transition-headroom constraint failed before incremental
registry replacement and passes afterward. Partial replacement followed by
capacity failure refuses checkpointing. Exact continuation, siblings, deletes,
stake history, rewards and clean reopen are covered locally.

ForkAncestry now walks a strictly decreasing path bounded by the edge inventory,
not 512 iterations. Tests cover 511/512/513/619 hops and malformed/missing edges.
This closes a concrete false-Unknown mechanism; it does not uniquely attribute
the historical 619-slot-separated deployment incident.

Pinned `blockstore_processor::get_first_error`, `execute_batch` and
`confirm_slot_entries` propagate outer processing and sanitation errors. bm's
former filtering/skipping did not. The candidate now rejects invalid banks
before freeze/publication while retaining processed instruction failure and
FeesOnly fee/rollback/status semantics. Tests cover missing payer, stale hash,
invalid compute budget, AlreadyProcessed, instruction failure, FeesOnly, missing
ALT and invalid ALT index with one/four handlers.

Completed errors have panic/shared-failure > transaction-rejection > retention
precedence. Transaction errors use first-observed completion order, corresponding
to the pinned unified scheduler, not a claim of Rayon's input-order reduction.
Post-rollback shared flush checks cover successful, rejected and refused attempts.
ALT evidence includes bank/block/version/parent identity and exact transaction
bytes in structured warnings. It is diagnostic log evidence, not a new fsynced
artifact, and cannot populate an unrelated sibling's first-fatal capture.

## Validation

- `cargo test -p bm-parity --release --locked`: passed (57 package tests,
  including three source-provenance tests).
- Final replay suite in the full gate: 365 passed.
- bm binary suite: 43 passed.
- `make gate`: passed formatting, locked all-target check/Clippy, complete release
  workspace tests and release build.
- First full gate failed two boundary tests because their successful streams
  included already-processed transactions. Fixtures were corrected, preserving
  dedicated exact-rejection probes against snapshot and reopened checkpoints.
- Existing negative panic-supervision tests emitted expected subprocess panic
  diagnostics; the gate succeeded. Existing proc-macro-error2 future-compatibility
  warning remains; dependency identity was not changed.

Local release synthetic rebase medians: one-voter replacement pass 0.265 ms at
32 banks and 1.175 ms at 128; distinct-key stake reconstruction 0.218/2.457 ms.
The latter touches 496/8,128 cumulative keys. This confirms depth-sensitive cost,
not mainnet speed. No live retention or throughput pass is claimed here.

## Host preflight and A1 disposition

Read-only samples 18:14-18:16 UTC found P1 `ab39725`, A1/D1 `73cc49f`, clean
and idle, with 907.28/673.53/933.35 GiB available respectively. Sahil's original
PID 198241 remained healthy on its pinned instrumented binary, SHA-256
`4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb`, epoch 1031.
Processed/finalized advanced 166 slots between samples with a 32-slot gap.
Free space was about 164.46 GiB; reference mutation was not selected.

Operator approved `A1-DEFAULT-PARTIAL-EXTRACT-RETIREMENT`: only default
`/home/bm/.blockmachine/ledger/extracted/{db,rows}` after exact checks and verified
evidence preservation. Both `tower-73cc49f-a1` and `night-4827c6a-a1` terminal
stores are excluded, as are shreds/logs and other state. A second explicit decision
allowed preserving the nested stake capture as an independent verified copy
before removing its original name with db.

Evidence root:
`/home/bm/fatal-evidence/20260908T213339Z-a1-default-partial-extract-retirement`.

| Artifact | SHA-256 |
|---|---|
| stake-capture.bin.tmp (67,104,432 bytes) | f3b4a3209e2a271220514d58e49e36aa62e53bc2d8efab9e467af57fc2556076 |
| bm-20260907T214139Z.log | e5f5a421bec06abc85c10c6681fa685c7aacda876c5373a805121acf2a714f5d |
| evidence.sha256 | 473aa4c0d51c5c42f40bba6c7355ffba3c26d49654933d3a621f954d0b144819 |

Independent SSH verification checked manifest, original hashes and byte equality.
Stake copy inode 1172760 differs from source 934880 (device 65027). Metadata,
component inventory, executable digest and checkout reflog were preserved. The
failed log identifies the default launch and exit 1; historical checkout 8357d8c
is supported by reflog, not an exact historical executable attestation.

No deletion occurred. Unprivileged process mapping inspection was incomplete;
the separately authorized exact `sudo -n /usr/bin/lsof -nP -Fpf +D .../db +D
.../rows` check failed because `/usr/bin/lsof` is absent. No substitute privileged
operation or package installation was attempted. Last measured free space after
evidence copies: 723,122,962,432 bytes. A1 fresh launch remains capacity-blocked.

## Remaining proof

Source provenance covers retained/adapted bodies, not every execution adapter.
No independent Agave Bank differential or strict reference transition run was
completed. Sahil's journal remains non-strict. Historical STRAND payer/rent and
oracle starvation attribution, active mainnet retention/throughput, long-program
restart, guarded commission support and 48-hour acceptance remain open. Root
publication still needs allocation headroom and fails closed on exhaustion.
