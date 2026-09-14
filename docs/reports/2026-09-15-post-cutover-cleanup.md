# Post-cutover workspace cleanup — 2026-09-15

## Source and scope

Base: `92497a66e0491cff098276575e59d5e6fdd66f64`, including genesis acquisition
`3f55afb` and error/fallback fix `92497a6`. Initial worktree was clean. This report
describes the cleanup committed with it, validated locally on Darwin. No remote
host, live process or runtime store was operated.

## Resulting ownership

- `bm-store`: unchanged low-level account records, base/delta, I/O and persistence.
- `bm-acc-seam`: external account backend, Bank-local views, old readers, budgeting,
  root receipts and native snapshot/checkpoint integration. APIs include
  `checkpoint_root`, `resume_checkpoint` and `resume_checkpoint_checked`.
- Replay: `execution`, `driver`, `feed`, `live`, `policy`, `bridge`, `ingress`,
  `gossip`, `metrics`, private `notifications`, and `live_tests`. BM types no
  longer distinguish an alternate native engine. `JoinedCheckpoint` retains
  the joined-only authorization boundary.
- Executable: `bootstrap.rs`, preserving automatic genesis acquisition.
- Snapshot: `acquisition::{Bootstrap, unpack, fetch_and_unpack}` over the shared
  discovery/download/archive/scatter/merge pipeline and production Bank restore.

Deleted directories: `experiments/`, `lib/carve/`, `lib/parity/`, old
`lib/native-store/`. Removed the old snapshot manifest/stake/status reconstruction
modules and exclusive verification/sidecar APIs, fixture transfer-proof machinery,
orphaned shred vote tally, offline tools, fixtures and unused test-directory sweep.
The obsolete experiment target cache was also cleaned locally (4.7 GiB); this is
build-artifact reclamation, not source reduction.

## Coverage decisions

| Suite | Decision and reason |
|---|---|
| Backend experiment | 12 cases retained under acc-seam: view isolation, exact identities, root writes, bounded retention, budgets, old readers and failure poisoning |
| Registry experiment | 2 retained in a separate allocator-instrumented binary: real allocation reclamation and oversized-record refusal |
| Snapshot experiment | 17 cases consolidated into 12 production-attachment tests; short continuations, inventory renames and budget cases merged into stronger existing fixtures |
| Replay experiment | 15 retained under `lib/replay/tests/execution.rs`, using the public production API instead of source inclusion |
| Acc-seam application/root receipt | 2 retained: clean application refusal and ordered root receipt/account batch lifetimes |
| Old snapshot reconstruction | Retired; unique corruption, status generation, identity, lifecycle lock, failure-preservation and tombstone assertions now exercise production acquisition |
| Parity runtime/HSF | Removed upstream algorithm rechecks and synthetic fixtures with no BM integration boundary |
| Shred tally/differentials | Removed together after confirming no production callers remain |
| Carve/parity offline parsers/tools | Removed with their exclusive tests and fixtures; no replacement harness |
| Standalone bank-capture harness | Removed parser coupling; useful JSON/ordering/regression assertions merged into existing executable producer test |
| Replay, shred, bridge/fanout | Retained current admission, exact lifetime, duplicate repair, scheduler fencing, publication and shutdown tests |

The snapshot tests retain full/incremental continuation through slot 145, repeated
checkpoint/reopen and independently restored AccountsDb controls. Allocation
instrumentation remains isolated. Poisoning, dirty refusal and old-reader tests
were not weakened to make the consolidation pass.

## Operator interfaces and checking

`--native-view-bytes` / `NATIVE_VIEW_BYTES` becomes `--account-view-bytes` /
`ACCOUNT_VIEW_BYTES`, still 4,294,967,296 bytes by default. Old CLI spelling is
rejected; the retired environment spelling is not consumed. Parsing enforces
the existing positive-budget requirement. CLI precedence/environment tests run
in isolated subprocesses.

Four metric families change from `bm_native_*` to `bm_replay_*`:
`executed_slots_total`, `applied_root_slot`, `published_slot`, `checkpoint_success`.
Dashboard revision 27 and active consumers use these names. Yellowstone selects
the exact `commitment="processed"` publication series, rejects malformed/duplicate
samples, and does not fall back to a retired metric. Profiler missing measurements
remain unavailable rather than becoming zero oracle evidence. Historical analysis
and dated evidence are not reinterpreted as current measurements.

Source checking now lives in `ops/check-source-provenance.py` and
`ops/agave-source-manifest.txt`, invoked by `make provenance` and the ordinary gate.
It checks production Cargo resolution, immutable source/checkout identity and 52
committed plus actual working-source blob hashes. Four regression tests cover
identity/manifest/resolution/source drift. It does not duplicate Agave algorithms.

## Compatibility audit

Agave remains `ff6499c63276476a4a4d378132b67b5897243e77`. The complete Cargo patch
section is byte-for-byte unchanged. All 912 surviving external package identities
(name/version/source/checksum) are unchanged, with no additions. External removals
are `protosol 9.0.1`, `prost 0.11.9`, and `prost-derive 0.11.9`; the gossip
conformance-only dependency edge disappears. Local package count changes also
include the seam rename and two deleted tooling crates. Thirty-nine unused root
workspace dependency declarations were removed. Production normal/build feature
inspection found no `dev-context-only-utils` leakage.

Checkpoint implementation is identical after explicit source API/type renames.
Preserved values include `bm-native-checkpoint-v1`, `native_bank_v1`,
`native_status_v1`, `native_genesis_v1`, `native_identity_v1`, and the application
marker `bm_native_checks_v1` with payload `b"1"`. Identity tuple/72-byte validation,
section encoding, snapshot version, clean validation ordering and dirty-session
transition are unchanged. Low-level `lib/store` is byte-for-byte unchanged.

The entire bootstrap implementation matches the base after explicit naming
substitution; `genesis_test.rs` is byte-for-byte unchanged. No protocol threshold,
runtime policy, storage format or resource default changes are claimed or intended.

## Actual local validation

Initial integration attempts failed while manifests still referenced removed paths;
after workspace integration the moved replay test exposed a private `bank_forks`
access. It was fixed using public root/exact-identity access, without expanding
production API. No failing behavior assertion was weakened.

| Check | Result |
|---|---|
| Offline workspace metadata / locked all-target check | Passed after integration |
| Scoped formatting, final workspace formatting and diff checks | Passed |
| `cargo test -p bm-acc-seam --release --locked` | 28 passed |
| Replay execution integration target | 15 passed |
| `cargo test -p bm-snapshot --release --locked` | 23 passed |
| Affected replay/bin/shred/bridge/RPC/stream release tests | Passed |
| `python3 -B ops/check-source-provenance.py` | Exact pin and 52 source blobs passed |
| Provenance Python regressions | 4 passed |
| Profiler Python suite / capture and analyzer self-tests | 23 passed / both passed |
| Yellowstone supervisor Python suite | 10 passed |
| Isolated Yellowstone Rust suite | 6 unit + 2 CLI passed |
| Dashboard `--check --promql` | 129 queries, 99 emitter-backed families; layout/regeneration passed |
| **`make gate`** | **368 passed, 2 ignored; formatting, provenance, all-target check, strict Clippy and production release build passed** |

Gate totals: executable 44/1 ignored; acc-seam 28; bridge 29; metrics 2; RPC 10;
replay 70; shred 93; snapshot 23; store 54/1 ignored; stream 15. The ignored
entries are the signal subprocess fixture and manual disk benchmark. The build
emits an existing dependency future-incompatibility notice for `proc-macro-error2`;
it does not fail the gate.

## Measured reduction

Physical Rust lines, including comments/blanks and all relocated/new files, across
`bin`, `lib`, `fanout`, `experiments`:

| Category | Before | After | Reduction |
|---|---:|---:|---:|
| Rust total | 54,253 | 44,400 | **9,853 (18.16%)** |
| Non-test source remainder | 30,556 | 25,104 | 5,452 |
| Tests/support | 23,697 | 19,296 | 4,401 |
| Snapshot/backend/replay plus experiment | 20,324 | 16,030 | 4,294 |
| Root + experiment lockfiles | 20,450 | 11,316 | 9,134 |
| Parity JSON/NDJSON fixture data | 3,721 | 0 | 3,721 |

Rust file count falls 117 → 88. Test classification includes whole test/support
files and formatted `cfg(test)` modules/items; it is an approximation of ownership,
not compiler reachability. Diagnostic non-test code counts in the non-test remainder.
Physical totals are exact; lockfile/fixture rows are separate, not Rust savings.
The snapshot/backend/replay comparison includes experiments to avoid miscounting
test relocation as deletion. Generated dashboard and documentation changes are
outside these source counts.

## Residual references and limits

No active source/manifest/tool dependency on the deleted directories remains.
Native persistence keys, upstream identifiers, independent AccountsDb controls and
`bm_votelistener_native_send_dropped_total` (the actual Agave-listener handoff) remain
intentional. Historical reports/archive and explicitly superseded design history
retain original revision names. Current source maps point to current owners.

No cleanup dependency blocker remains. This local cleanup does not establish
Linux/live cutover, sustained catch-up, 32-GB serving RSS or network-bootstrap
timing acceptance; those existing gates remain open.
