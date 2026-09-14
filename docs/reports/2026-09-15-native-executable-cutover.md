# Native executable and Agave selection/checks cutover

## Scope and identity

Operator approved native-only executable bootstrap/replay/checkpoint wiring,
legacy replay deletion and Agave-owned selection/checks. The explicit oracle
decision was to **adopt native checks**, retiring the separate BM executed-vote
verification and pending-evidence persistence contract. Parallel implementation
and review agents were explicitly approved. Agave publication was explicitly
approved; validation was performed on uncommitted BM source changes over
`16d144af807ff71bbd20b8d20334476df6d35465`.

Published Agave sequence on `bm-4.2.1-storage-boundary`:

| Commit | Change |
|---|---|
| `ec2e84ffc60ae2306fb96065b4f03ff60d0b8fac` | Production-shared aggregation/confirmation, selection capture and native checks entrypoints |
| `0f4aee9e39a44050428ccd48a057623bd76ba448` | Native snapshot block identity visibility |
| `26dfdfeb411c978e7e6619e2605732702e5dae48` | Production landed duplicate confirmation helpers |
| `ff6499c63276476a4a4d378132b67b5897243e77` | Native decoder schedule/hard-fork/stake metadata with production-shared reconstruction |

Cargo and provenance resolve the last exact revision. No local path override is
the delivered dependency identity. All 749 baseline registry package identities
and checksums are preserved. The 70 new registry identities are reachable through
the new core dependency; feature-expanded edges include Chrono serde, Futures
compatibility and Tokio-util compatibility. No existing registry version upgrade
was required.

## Ownership and seam

Agave owns Bank execution/verification, local Tower state, HSF selection,
progress-derived lockout checks, commitment aggregation, vote correlation,
optimistic verification and duplicate state transitions. Production Agave callers
use the same extracted helpers/public entrypoints that BM calls. BM does not
carry a relocated copy of its old oracle or higher-of-root policy.

BM owns actual account persistence and bounded external views, original-shred
transport/spooling, bootstrap acquisition, application workers and fanout pins.
Local Tower eviction selects a root; highest supermajority root remains distinct
pruning/commitment input. No voting or validator service is instantiated.

**Deviation from the initial dependency-light extraction proposal:** confirmed
local compilation showed the existing core library is reusable. The integration
accepts its build dependency graph instead of extracting a second complete Tower
and ProgressMap package. Runtime allocation/RSS is not inferred from that build
success. BM still implements exact identity/admission/lifetime coordination and
adapts native results to its transport and serving interfaces.

## Executable lifecycle

`main.rs` is now the native path: verified local `GenesisConfig`, lifecycle lock,
native full/incremental acquisition or clean restore, native scheduler and replay,
root-derived ingress/leader authority, bridge publication and joined shutdown.

CLI requires `--genesis-dir`/`GENESIS_DIR` and
`--expected-genesis-hash`/`EXPECTED_GENESIS_HASH`. The expected hash is checked
before store access. `--native-view-bytes` replaces `--read-cache-bytes`; it is an
external-view budget, not a whole-process RSS ceiling. `--fresh-snapshot` requires
unused ledger output rather than deleting an existing store.

Network acquisition retains manifest-driven spool overlap. The discovery
incremental slot anchors spooling; native decoded metadata supplies provisional
schedule/stakes/hard forks, and the actual restored Bank supplies steady-state
authority. Local archive/full-incremental restore and HTTP acquisition are covered
by finite fixtures, not a current-mainnet timed bootstrap run.

Each run creates session-local Blockstore scratch. Native Bank/status serialization
plus BM accounts form the clean restart generation. Application compatibility
requires `bm_native_checks_v1 = b"1"`; `native_identity_v1` binds slot, bank hash
and block ID independently of any oracle. Both old oracle sections are refused.
Validation runs under the retained store lock before beginning the dirty session.

Shutdown stops serving, fixes the served-confirmed drain obligation, continues
required input during that drain, joins execution and producer workers, then
joins gossip before the single clean checkpoint. Failed execution, failed joins,
unwinds, incomplete drain or partial storage operations cannot yield a clean
checkpoint. Partial spool startup and collector/slider cleanup have regressions.

## Deletion and retained coverage

`lib/replay/src` changed from **68,561 to 8,577 physical lines**, including tests:
59,984 fewer lines, approximately 87.5%. Counts use tracked HEAD source versus
the current source tree, including the new native metrics module.

Deleted the legacy driver/feed, shadow/adapted Tower, observer root writer,
executed oracle, execution overlay/read cache and BM's replay-side stake, reward,
fee, feature, sysvar, ALT, lock and status-cache implementations. Native Bank owns
those protocol operations. Removed executable legacy epoch/leader/vote-listener
wiring and obsolete cross-crate fixture imports. Native storage, shred transport,
bootstrap library utilities, fanout, parity diagnostics and native public-contract
tests remain under their respective owners.

Test-count reduction is primarily deletion of obsolete engine/copy fixtures, not
a claim of equivalent independent coverage by a smaller number of tests. Native
real-shred, sibling/replacement, status, epoch, external-store, old-reader,
scheduler, publication and clean-restart tests remain in the normal gate.

## Review findings

- Fixed confirmed notifications to walk actual frozen ancestors oldest-first
  and suppress slots at/below the last-notified watermark. A negative control
  reproduced `[3]` instead of `[1, 3]` for lineage `0 -> 1 -> 3`; the corrected
  real-shred/native-listener fixture passes and never invents skipped slot 2.
- Native HSF historical membership is intentionally used for gossip frozen-vote
  handling; pinned ReplayStage uses that same predicate.
- Differing duplicate-confirmed hashes remain terminal, matching the pinned
  ReplayStage assertion. This is distinct from its lower-priority epoch-sample
  disagreement logging.
- Native frozen-bank duplicate decisions now drive replacement without an
  operator request channel. Tests verify actual hash, new BankId, descendant
  continuation, retained old readers and root protection.
- Exact multi-confirmation arrival timing across competing forks remains
  unproved: the publication adapter coalesces slot-keyed notifications.

## Remaining availability and resource boundaries

**Execution failure stops BM.** The adapter does not implement native dead-bank
continuation and ancestor-hashes recovery. Its supported frozen-bank duplicate
path does not produce the dead/popular-pruned notifications consumed by that
recovery service. This is not complete ReplayStage recovery equivalence.

Finalized serving requires actual retained/source lineage and native ledger-root
evidence; absent historical Banks suppress publication rather than serving the
current account image under a historical slot. Served-bank lifetime protections
can delay root/dump/checkpoint operations and fail closed on drain timeout.

Bounded account views, logical ledger payloads and queues do not bound native
cache memory, RocksDB amplification, snapshot reconstruction scratch or total RSS.
Whole-process 32-GB operation, catch-up, serving load and current-mainnet bootstrap
timing remain runtime acceptance work. No hosts, existing runtime stores or
remote services were operated during this implementation.

## Validation

Final local command:

```sh
CC=/usr/bin/clang CXX=/usr/bin/clang++ make gate
```

**Passed:** formatting, workspace/all-target checks, strict Clippy, **461 tests /
2 ignored**, and workspace release build. Key groups: binary36/1 ignored,
replay55, native-store48, snapshot58, shred103, store54/1 ignored; bridge, fanout
and parity/provenance suites also passed. `target/release/bm --help` confirms the
required genesis arguments and native-view flag.

The early macOS Agave link attempt failed with incompatible LLVM summary output;
using Apple C/C++ compilers resolved it. The first full BM gate found a deleted
legacy status-cache fixture import; it was removed after checking native coverage.
The next found an unused shared BankForks accessor in the external-store fixture;
the fixture now verifies that consensus sees its actual native root Bank.

Agave validations across the published sequence include runtime consensus58,
commitment-service7, vote-listener19, replay-stage68/1 ignored, duplicate-state60,
landed-duplicate15, external-snapshot11 and serde-snapshot20, plus affected
production runtime/core strict Clippy. These overlap and are not an additive
single-suite coverage count. Whole-Agave stable formatting encountered existing
unrelated formatting differences/nightly-only configuration; changed source files
were formatted/checked explicitly. BM's full formatting gate passes.

Dashboard v26 validates **48 panel/row IDs, 129 parsed queries, 99 emitter-backed
metric families**, layout/idempotence and coverage freshness. Four small native
families expose actual execution, durable root, commitment publication and last
checkpoint result. They do not restore oracle metrics or claim verification
coverage. Historical dashboard evidence remains revision-specific.

Final gate transcript is retained in the local harness artifact
`tool_0a17cb1e2001gTZwuO3gQnJvWC`; the source/test summaries above are the durable
repository evidence. Validation preceded the separately authorized BM commit/push;
no deployment was performed.
