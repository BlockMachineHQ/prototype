# Native replay scheduling/events and metric retirement — 2026-09-14

## Scope and source

Operator requested full native replay slimming, with `lib/replay` the primary
target, then explicitly requested removal of metrics for behavior BM no longer
controls. This continuation extends the native integration API and performs the
first metric/code retirement. It does not claim the full driver/feed cutover or
the proposed approximately8,000-line non-test endpoint.

BM remains on `bm-agave-boundary`, base `959623a`, plus the first slice and these
working changes. Paired Agave remains clean at
`d87c81640020fe23dd77db3d1848a20f39621fb9`; its remote branch was checked to name
that revision too. Production `Cargo.toml`/`Cargo.lock` and their63bca54 pins remain
unchanged. No commit, push, host work or Grafana Cloud publication was performed.
Earlier reports and pre-existing D1 documentation changes are preserved.

| Working file | SHA-256 |
|---|---|
| `lib/replay/src/native.rs` | `12a73ff2d91bc9813084cf0d9a71e3cbc61cf0c4e7d233261f58d63bf0f159a3` |
| `lib/replay/src/driver.rs` | `a330f3a3889912765d47e0223f1a76c3f2e284899914102d168aa3a6dac9deab` |
| `lib/replay/src/feed.rs` | `cf273c3281c42b8d82139af0213a7ea46f01435663cb0e138a53e22e476ddfb4` |
| `lib/replay/src/metrics.rs` | `b79f3a517afb326f91bd656507b2566429fc26fe9a553fd281e45cc862a2063f` |
| `experiments/native-bank-store/tests/replay.rs` | `e36c895d72dce8c3cb9b6136ea7a3ca8773bebae99b07c093aed7a9694ceb2ee` |
| `experiments/native-bank-store/Cargo.lock` | `729c8f6adcfc7aaa601671f923d4065ff479707d5b5f8f5ce774d79aaa8998df` |
| `ops/grafana/bm-dashboard.json` | `ff5d22450193d89c379d813f3f0bda391f7051e97c6d4b2f609be60486607513` |

The experiment adds native scheduler-pool, vote and test-channel dependencies.
Its dependency graph remains isolated and path-resolved through the paired Agave
workspace. The production library accepts the existing native object-safe pool
interface; it does not require a new production dependency pin or copy native
scheduling implementation into BM.

## Integration

- `from_root_with_scheduler` installs the supplied native pool before admitting
  child Banks. Native BankForks manages scheduler assignment and teardown.
- `replay_slot_with_notifications` passes native transaction-status, entry and
  replay-vote senders into the production ledger processor. Installed pools must
  use the same vote/status sinks in their native handler configuration.
- Execution and verification are both drained on errors, preserving the primary
  native processing error. Successful native completion has already consumed
  the scheduler result; the extra drain does not double-count its timings.
- An interrupted native operation leaves a sticky coordinator flag. If an outer
  caller catches the panic, Bank access returns no Bank and subsequent admission
  or root application returns `Interrupted`. This is not native state recovery.
- Native vote messages remain provisional: Executed and Verified correlate by
  BankId/message hash, and BankComplete is not BM commitment/frozen publication.
  No local vote parser, threshold or selection policy is added to the new path.
- `ReplayedSlot::used_scheduler` records which execution path actually ran, rather
  than assuming installing a pool always supplied a scheduler.

Reviewed the pinned native `BankForks`, `BankWithScheduler` completion/drop paths,
`SchedulerPool::new`/pool return/uninstall, the ledger production processor, and
native vote-sender types. No Agave source change was needed.

## Failures discovered and corrected

The first combined test command exceeded its600-second tool deadline in the
scheduled replay test. No test process remained afterward. A bounded15-second
reproduction followed by a one-second macOS `sample` attributed the wait to
`SchedulerPool::uninstalled_from_bank_forks` in fixture teardown, not transaction
execution. That native method repeatedly tries to unwrap its Arc. The test held
another strong pool reference outside NativeReplay, so teardown could not finish.
The diagnostic process was explicitly terminated; its interrupted temporary
stores were not reopened. The corrected test transfers pool ownership and uses a
Weak reference for observations, including on assertion unwind.

The next run exposed an incorrect assertion: after invalid PoH, backend charges
were196,105 bytes versus the pre-attempt139,961 bytes. Native idle handlers retain
their last SchedulingContext even after all execution has drained. This is real
Bank ownership, not an accounting refund opportunity. The regression now checks
rejected-bank invisibility, unchanged durable root, valid next-child parity,
bounded fixture view population and final release of every scheduler-owned Bank
after native teardown. A secondary native channel panic printed while unwinding
the bad assertion; corrected normal teardown completes successfully.

The Bank-count limit counts the BankForks registry, not caller pins or idle native
handler contexts. Those account views stay charged until final release. Native
pool retention and its default queue/cache allowances still require workload
measurements for the32-GB target.

## Metric retirement

Removed these BM-exported families:

- `bm_replay_native_cache_events_total`
- `bm_replay_native_cache_samples_total`
- `bm_replay_svm_timing_ns_total`
- `bm_replay_svm_timing_batches_total`

Deleted `svm_metrics.rs`, its TLS aggregation/cache sampling and dedicated tests;
removed the driver adapter that translated native VM/cache stage counters, the
feed's sampler/worker hooks, HELP declarations, and metric-only assertions from
an otherwise retained transaction-rejection regression. The native result remains
available to its native caller; BM no longer re-exports its internals as these
metric families. No zero-valued compatibility series is fabricated.

BM execution-boundary elapsed, its storage callbacks, queues, root barriers,
memory accounting and independent fidelity metrics remain. Driver-specific
metrics retire with their implementation during subsequent feed cutover.

Dashboard v24 removes five dedicated native-cache/VM panels and the retired
timing-batch target from the remaining batch-shape panel. Row04 now describes BM
execution scheduling. Regenerated JSON, coverage index and operator guidance;
historical evidence retains its original metric names. Source/dashboard search
finds no remaining retired-family references in current Rust or ops artifacts.

## Validation

Local rustc/cargo1.98.1, macOS. Paired commands run from
`experiments/native-bank-store` with:

```sh
CFLAGS=-fno-lto \
CXXFLAGS='-fno-lto -include cstdlib -include sys/types.h' \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target
```

| Command | Final result |
|---|---|
| `cargo check --locked -p bm-replay` | Passed at production pin |
| paired `cargo test --locked --test replay -- --test-threads=1` | 10 passed |
| paired `cargo test --locked -- --test-threads=1` | 37 passed: native12 + registry2 + replay10 + snapshot13 |
| paired `cargo clippy --locked --all-targets --no-deps -- -D warnings` | Passed |
| paired `cargo fmt --check` | Passed |
| `make gate` | Full pass:871 tests /4 ignored, all-target check/strict Clippy, formatting and release build |
| `python3 ops/grafana/dashboard.py --write` then `--check` |131 panel/row IDs,407 queries,240 referenced/documented families, idempotent layout and coverage |
| `git diff --check` | Passed |

Three new replay tests cover native scheduled success/rejection/continuation and
final teardown; native TowerSync/status/entry output in both execution modes with
one-element channels and concurrent consumers; and native scheduler-admission
panic refusal. They supplement the prior seven replay tests. The aggregate gate
count decreased by three passing metric tests and one ignored metric benchmark;
replay now462 passed/2 ignored. Nested subprocess invocations are not counted twice.

PromQL parser was not installed/run in this validation. Existing expressions were
removed, not replaced with newly invented queries; source, layout, cadence,
counter/gauge checks and coverage passed. No live datasource/label validation.
The existing unused crossbeam patch, native transaction-status deprecation and
proc-macro-error2 future-compatibility notices remain; changed-code strict Clippy
passes. Formatting corrections were made before the final gates.

## Actual reduction and remaining work

Counts use physical source lines including comments/blanks. The approximate
non-test count excludes trailing test modules and dedicated included test files;
embedded test hooks remain in the estimate. This is the same method as the
operator's preceding size rundown, not an AST/compiler item census.

| `lib/replay/src` | First-slice baseline | This continuation | Net reduction |
|---|---:|---:|---:|
| Total source |59,800|59,389|411|
| Approximate non-test |26,089|25,920|169|
| Approximate tests/support |33,711|33,469|242|

The native module grew208→302 lines while its production dependencies' internals
remain in Agave. The new paired integration tests are outside `lib/replay/src`,
so these counts are not whole-repository savings. No protocol code was moved to
another BM crate to inflate the reduction.

The large deletion is still pending: production `main::init_replay`, the feed,
frozen/evidence registries, bridge publication and checkpoint state still depend
on ReplayDriver's BM-specific Bank representation. Replacing that representation
requires exact completion/parent identities through ingress, native selection and
commitment callers, and real native bootstrap/restart state. The current snapshot
transfer proof still depends on a native AccountsDb producer. Do not remove those
live paths or manufacture missing native state just to meet the line target.

Next integration remains native Bank handles through the feed and ingress,
followed by selection/commitment and native checkpoint/bootstrap wiring. No
mainnet, native same-slot replacement, full-core, sustained catch-up or32-GB
acceptance claim is made by this continuation.
