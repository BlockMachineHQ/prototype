# Native Bank / single-version bm-store root experiment

2026-09-13. Implemented after the operator approved the bounded root experiment
and explicitly required single-version durable storage. This is genesis-based
integration evidence, not snapshot or mainnet deployment acceptance.

## Paired working source

- BM: `bm-agave-boundary`, base `64731171fa615777ec7bace273a0477c2c78f19f`,
  `/Users/aniket/Projects/BlockMachine/prototype-storage-uring`.
- Agave: `bm-4.2.1-storage-boundary`, base
  `63bca54a15bd12de505a11aa6f0f5258356db537`,
  `/Users/aniket/Projects/BlockMachine/agave-storage-boundary`.
- These are base commits, not identities of the uncommitted candidate. Exact
  transferred filenames/hashes and the lint-only correction are recorded in the
  [first P1 report](2026-09-13-native-bank-p1.md) and
  [corrected-source report](2026-09-13-native-bank-p1-retry.md).
- BM's production manifests/pins/lock and the Agave manifest/lock are unchanged.
  The experiment is its own workspace with a separate lockfile and local paired
  source dependencies. Registry resolution differs from the Agave lockfile.
- No commits or pushes were performed. The earlier direct rent/hash reuse and
  unrelated working files were preserved.

## What was built

### Native side

`accounts-db/src/external_backend.rs` defines a bank-bound storage provider.
`Accounts` retains native account locks and dispatches point loads, ordered
stores, child creation, sealing, root marks and retirement to that provider or
the existing native AccountsDb path. The external variant allocates no AccountsDb.
Native-only physical maintenance, scans and snapshot paths explicitly refuse
external operation rather than returning fabricated empty/successful results.

`Bank::new_from_genesis_with_external_backend` injects a fresh empty genesis
view into shared native initialization. Existing child construction uses actual
BankIds and the exact parent. Native transaction selection, nontransaction
writes, stakes/sysvars, hash preimages and freeze remain native.

`BankForks` invokes external `apply_root` before publishing the new root. The
path is the actual frozen retained parent chain, oldest-to-newest, including any
already-rooted prefix. Initial genesis is applied before its first squash and
publication. The barrier rejects unsupported snapshot controllers, unfrozen or
mixed ancestry, and a target not descending from the exact current root.
Native AccountsDb retains its existing root ordering.

The adapter issues receipts after applying the unrooted suffix. Subsequent native
logical `mark_root` calls require those receipts and permit legitimate repeats.
Backend errors on native protocol paths abort, including worker errors that
cannot safely be recovered after native side effects. A successful root barrier
does not establish fsync or a reusable clean checkpoint.

`FrozenExternalAccountPin` exposes only identity/load and retains the view after
Bank drop. Compile-fail tests reject mutation/root calls on this pin. Raw provider
handles remain accessible to trusted framework/provider code; this is not an
adversarial capability boundary. Direct raw stores can bypass native protocol
bookkeeping, just as misuse of the native storage backend can. Ordinary clients
must use Bank methods and the read-only pin.

### BM side

[`experiments/native-bank-store`](../../experiments/native-bank-store/README.md)
implements the provider over one `AccountsStore`. Persistent state is only the
current rooted account map; zero-lamport writes delete/hide old base values.
There are no persistent per-bank copies or durable version histories.

Each retained view owns flat overrides/absence anchors against that rooted map
and its own last-write delta. Forks copy the parent's RAM overrides after shared
budget admission. Rooting reserves the entire path's work before mutation,
preserves old reader values, applies selected slot deltas in order and rebases
survivors. No ancestor allocation chain is retained. Same-slot versions are
distinguished by BankId. Final reader release frees its view and charge.

The adapter budget is conservative accounting, not a process RSS ceiling. It
includes protocol-maximum preflight read scratch, payload/entry allowances and
view metadata. Native Bank/cache allocations, caller-owned accounts, AccountsStore
index/mappings and allocator overhead are separate. Explicit capacity refusal
is allowed; claimed indefinite progress under pressure would require more proof.

The prototype refuses existing store directories and marks a fresh disposable
lifetime dirty before native initialization. Every returned root error poisons
the shared backend before releasing its mutex, preventing retry after partial
application. It never publishes a clean checkpoint, even after a successful test.

## Review findings and corrections

Independent review preceded P1 transfer. Corrections included:

1. Added shared poison after any root error; removing a fault hook cannot resume
   a partially applied root.
2. Marked the store lifetime durably dirty before budget admission/genesis so
   an early fatal cannot leave a raw-reopenable empty store.
3. Reserved read scratch before allocating old disk account payloads. Oversized
   corrupted record headers are checked against bounded record locations before
   copying data; a regression exercises that allocation boundary.
4. Replaced the view-registry HashMap with a BTreeMap so refunded entries do not
   leave an uncharged high-water bucket allocation. Allocator instrumentation
   exercises 4,096 simultaneous children over three rounds.
5. Refused sealing/rooting released unreceipted views while preserving pinned
   reads and valid already-rooted prefixes.
6. Added the read-only native pin and documented trusted raw-provider access.

The follow-up source review found no remaining concrete blocker for the finite
trusted-provider experiment. It did not certify arbitrary corruption handling,
whole-Bank parity or a total-memory bound.

## Validation

Local development passed adapter14, native external-backend7, native BankForks14
and pin compile-fail doctests2, plus focused native accounts/hash/Bank controls
and production runtime checks. macOS linked tests needed a command-local
Homebrew libLTO flag; it was not used on Linux.

P1 validation was explicitly authorized as isolated paired-source testing with
jobs2, tmux, disk-backed disposable fixtures, hashes, logs and stop-on-failure.
The operator personally ended the previous BM run and removed
`/home/bm/.blockmachine`; the agent verified absence before testing. No clean
stop/reuse claim is made for that removed runtime.

| P1 check | Result |
|---|---|
| BM experiment | 14 passed, repeated after correction |
| Experiment strict all-target Clippy | Passed on first attempt |
| Native external backend | 7 passed, repeated after correction |
| Existing native BankForks | 14 passed, repeated after correction |
| Native production runtime check | Passed on first attempt |
| Native strict production Clippy | First attempt failed collapsible-if; equivalent let-chain fix passed on approved second attempt |
| Read-only-pin compile-fail docs | 2 passed on second attempt |

First-attempt artifacts remain immutable. Only `runtime/src/bank_forks.rs`
changed between attempts; all 1,978 source entries were compared. Corrected hash:
`66c4aa105cb5ba29bb436b2d192d4d4c3cf5cf77cdf8b72d9f271b6b1fa61e29`.
The second attempt ended exit0. P1 has no BM/build process, its default checkout
remains `521cdab`, and its default runtime directory is absent. Test artifacts,
including dirty abort remnants, remain closed in the authorized validation tree.

### Broader native caller check remains open

After the focused pass, local
`cargo check --locked -p solana-core --features agave-unstable-api` was attempted
to test compatibility of the account wrapper across larger native callers.
The first build failed in protobuf's native linker due to inherited ThinLTO and
Apple tooling. Command-local `CFLAGS=-fno-lto CXXFLAGS=-fno-lto` plus a clean of
only verified `protobuf-src` build artifacts allowed protobuf to build.

The repeated core check then failed compiling pinned RocksDB C++:
`port_posix.h:235` unknown `pid_t`, `:237` unknown `ThreadId`, and
`stderr_logger.cc:15` undeclared `free`. No source or dependency changes were
made to work around these native build errors. No Rust consumer error was
reported, but core compilation did not complete, so full native caller
compatibility is **not established**. Runtime-level production checks and the
P1 finite gate are the validated boundary.

## What the tests establish, and next work

The finite sequence includes native genesis, siblings, grandchild, transfers and
nontransaction writes; selected native/control hash/capitalization/data-size
comparisons; root application; loser retirement; old readers; and a post-root
child/control comparison. It checks repeated writes, tombstones, modification
slots, same-slot BankIds, bounded refusal and resource release.

The partial-root subprocess genuinely commits its first slot, observes disk
slot1 with published root0, then injects an error before the second slot's store.
It verifies abort, dirty marker, absent clean checkpoint and refused reopen.
This is not a device failure midway through one write or power-loss experiment.

**Roots are chosen by the fixture.** Native BankForks applies them with the new
storage barrier. These tests do not exercise Agave consensus root selection or
an oracle. They are not whole-Bank, nonzero-fee/nonce/FeesOnly/epoch parity claims.

Next integration work is native snapshot state attachment to the verified BM
image without AccountsDb reconstruction, then native epoch/reward continuation
and a native-state-bound clean checkpoint/reopen. Native ReplayStage/Blockstore
integration, supported scan capabilities and production publication of immutable
paired revisions remain separate. Whole-machine 32-GB operation, catch-up and
serving workload acceptance still require runtime measurement.
