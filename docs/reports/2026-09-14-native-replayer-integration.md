# Native replayer integration — 2026-09-14

## Scope and identity

The operator narrowed full native cutover to the replayer first. This uncommitted
working patch on `bm-native-driver-cutover` builds on the pre-existing dirty native
store/checkpoint promotion. Production Agave remains the already selected
`54461e5b4249b019b07942d75a339608ce3ce740`; no additional fork changes were needed.
The matching Cargo checkout was source-verified before protocol integration.

The result is an integrated native **library feed**, not the application's active
feed. `bin/bm/src/main.rs` still constructs `ReplayDriver` and calls `spawn_feed`.
The old replay engine has not been deleted: its application, epoch-source,
bootstrap, shutdown, publication and regression callers still depend on it.

## Implementation

- `lib/shred/src/window.rs` exports bounded exact-version original data shreds,
  preserving recovered payloads, signatures and shared sibling prefixes. It checks
  complete coverage and actual FEC chaining without decoding/re-shredding entries.
- `native_ingress.rs` authenticates the actual leader/version and validates native
  metadata and byte preservation after insertion. Existing unclassified slot state
  is refused; an interrupted insertion prevents subsequent admission.
- `native_driver.rs` owns Blockstore, NativeReplay, policy and commitment. It binds
  queued work to slot/BankId/hash and parent block ID, uses native Rayon execution,
  and drains bounded vote/status channels concurrently with native execution and
  verification. Consensus intake stays simple-vote-only. Oracle captures include
  every successfully executed transaction accepted by the pinned first-instruction
  vote parser, including additional-instruction and v0 votes.
- `native_policy.rs` adapts native vote accounts and epoch stakes to existing
  HSF/ShadowTower and confirmation policies. Candidate contexts stay Bank-local;
  global commitment contexts come from the applied native root.
- `native_oracle.rs` reuses persistent Oracle and stake tally semantics. Exact
  selected source lineage supplies computed hashes and executed evidence, including
  late evidence from the persistent floor through the new root. Missing captures
  or contexts defer; missing attestations remain pending; age-outs stay accounted.
  Concrete mismatches prevent continued publication/checkpoint handoff.
- `native_feed.rs` owns execution, selection, oracle authorization, root application
  and matching oracle handoff. Startup, root advancement and duplicate retirement
  require an acknowledged ingress/repair refresh before additional replay. Errors
  and unwinds during publication or root operations invalidate the feed.
- Explicit duplicate replacement uses actual duplicate-confirmed commitment
  evidence, exact stale lifetimes/descendants and specified originals. Descendants
  retire deepest-first. Ledger, executable progress, oracle captures and window
  versions retire coherently; invalid HSF ancestry and rollback history survive.
  Publication verifies the authorized resulting bank hash. Rooted/confirmed
  protection and stale-proposal refusal remain enforced.
- Native roots prune program deployments before BankForks rooting, following
  pinned `votor/src/root_utils.rs`. Ledger root bookkeeping precedes native root
  publication; exact purges/chaining cleanup precede payload refunds. Checkpoint
  handoff removes descendant metadata so same-ledger re-admission works on reopen.
- `native_bridge.rs` adapts frozen external account pins and native metadata to
  bridge snapshots. Native Bank APIs answer blockhash validity/expiry. See the
  [bridge report](2026-09-14-native-bridge.md) for its Bank lifetime cost.

## Review corrections and failed attempts

An integration review found three defects in the initial patch:

1. Speculative global epoch publication could conflict between valid forks and
   affect commitment. Root contexts are now preflighted before irreversible effects
   and published only after successful native rooting.
2. Clear-slot preserved empty metadata which strict ingress later refused.
   Checkpoint retirement now completes exact purge/chaining cleanup, tested with
   same-ledger reopen/re-admission and unrelated-occupied negative controls.
3. Native consensus notifications omitted non-simple oracle vote transactions.
   A separate bounded native status consumer restores successful parser coverage
   without broadening consensus intake.

The initial duplicate-retirement proposal would have erased HSF rollback history.
It was not implemented. The completed path preserves that history and adds exact
oracle-capture retirement, including refusal during staged rooting.

Intermediate fixture compilation errors, underfunded transaction controls and an
incorrect same-slot Tower-revote expectation were corrected before reported passes.
An intermediate full replay run had a subprocess executable ENOENT; its isolated
rerun and final gate passed. The first full gate hit its 120-second tool limit
during native snapshot tests; the longer-deadline rerun completed successfully.

Final focused read-only review checked the corrections and duplicate replacement
against pinned source and found no concrete blocker. It did not rerun the tests.

## Final validation

`make gate` completed locally on macOS with ordinary immutable Cargo resolution:

| Check | Result |
|---|---|
| Workspace formatting, all-target check and strict Clippy | Passed |
| Workspace release tests | 955 passed, 4 ignored |
| Replay tests within gate | 502 passed, 2 ignored |
| Native-store fixtures within gate | 43 passed |
| Production workspace release build | Passed |

The 955 total excludes four nested replay subprocess pass lines. Focused native
replay checks before the final gate passed 54 tests. Coverage includes recovered,
disk-spilled shreds through 100 slots with repeated roots, epoch transitions and
ledger refunds; exact identities; native external pins; branching replacement;
late oracle evidence; status overflow and verification failure. These are finite
fixtures. The existing proc-macro-error2 future-incompatibility notice remains.

## Remaining integration boundary

1. Application acquisition must supply an authenticated native Bank, genesis
   identity and matching oracle checkpoint metadata. Full/incremental inventory
   and provenance integration remains outside this slice.
2. Adopt `NativeFeed` in the live collector/leader/gossip/lifecycle loop. Its
   synchronous API requires caller-owned authenticated leader/network inputs.
3. Supply native HSF/duplicate-aware repair publication. The explicit refresh
   callback can acknowledge conservative root-only repair but does not itself
   reproduce the complete existing live repair projection.
4. Wire live processed/confirmed/finalized bridge publication and exact root-account
   write fanout. Snapshot adaptation alone is not that publication pipeline.
5. Installed unified scheduling needs persistent bounded event consumers and an
   attempt fence compatible with pool-owned senders. This driver uses native Rayon;
   the underlying coordinator retains its tested installed-scheduler API.
6. Complete application worker joins/native checkpoint publication, then delete the
   legacy engine, duplicated Bank machinery, obsolete metrics/dependencies and
   superseded fixtures.

No host operations, live native run, catch-up/RSS measurement, commit or push was
performed. Payload/capture limits do not bound RocksDB amplification, status-batch
allocation or native resources retained by serving Bank pins. No sustained 32-GB
or production bootstrap/restart acceptance is established here.
