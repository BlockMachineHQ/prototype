# Native Bank → single-version bm-store experiment

This is the paired-checkout harness for the production
[`bm-native-store`](../../lib/native-store) implementation. The ordinary BM gate
also runs these test files against its immutable Cargo dependency graph.
Use Agave
`54461e5b4249b019b07942d75a339608ce3ce740` on `bm-4.2.1-storage-boundary` in
`../../../agave-storage-boundary`. Check out that exact revision from
`https://github.com/BlockMachineHQ/agave.git` at the sibling path before running.
Its own workspace and lockfile do not change BM's
production dependency graph. All Agave workspace crates are local path
dependencies, transitively through the paired workspace. Registry dependencies
are resolved in this experiment's lockfile, not copied from Agave's lockfile.

## Run

From this directory on the tested macOS/Homebrew machine:

```sh
CFLAGS=-fno-lto CXXFLAGS='-fno-lto -include cstdlib -include sys/types.h' \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target \
cargo test --locked -- --test-threads=1

CFLAGS=-fno-lto CXXFLAGS='-fno-lto -include cstdlib -include sys/types.h' \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target \
cargo clippy --locked --all-targets --no-deps -- -D warnings

cargo fmt --check
```

The shared target was verified against the paired checkout before use. Avoid
concurrent builds into it. The first independent resolution rebuilt dependencies;
sharing the directory does not guarantee artifact reuse.

The replay tests now compile native ledger/RocksDB too. The command-local C++
header includes above address the previously observed local RocksDB missing
`pid_t`/`free` declarations; they do not patch dependency source.

## Native replay integration

`tests/replay.rs` compiles the actual production
[`lib/replay/src/native.rs`](../../lib/replay/src/native.rs) module against this
paired dependency graph. It exercises the native production full-slot processor
on genuine entry/shred fixtures, with bm-store on the target and an independent
AccountsDb control. The ordinary BM workspace separately compiles that module
against its production pin. The module owns the replay API contract; the
[first-slice report](../../docs/reports/2026-09-14-native-replay-first-slice.md)
records its original seven tests. The
[scheduler/event follow-up](../../docs/reports/2026-09-14-native-replay-scheduler-metrics.md)
adds three tests for native scheduler ownership/draining and real native event
streams. Test channels have one-element capacity and concurrent consumers.
Scheduler observers hold only Weak references: native BankForks teardown waits
for external pool owners to release. Idle handler Bank contexts remain charged
until their actual final release. These are finite integration tests; the live
feed still uses the existing driver.

## Storage and ownership

`View` implements the native `ExternalAccountBackend`, including `apply_root`.
Native Bank owns execution, nontransaction writes, deferred hash work, freeze,
and parent identities. **The test chooses the root slot.** Native BankForks
derives/applies its exact ancestor path and invokes the barrier before
publishing its root, including the initial genesis root. The external path has
no AccountsDb instance. AccountsDb is instantiated only for test controls.

There is one `AccountsStore`. `View::fresh` calls `begin_runtime_session`
before native initialization, durably marking the session dirty even if genesis
never finishes. Native checkpoint/reopen and its acceptance limits are recorded
in the [checkpoint report](../../docs/reports/2026-09-14-native-store-checkpoint.md).
Before initial rooting, genesis account writes are
RAM deltas. Each live view owns:

* flat overrides/explicit absence anchors against the current rooted disk map;
* its own ordered-last-write delta, never an inherited root-write batch;
* identity, parent identity, sealing, removal and root-receipt flags.

Forks copy the parent's RAM overrides after shared-budget admission. Rooting
validates the complete native-derived path and already-receipted prefix, reserves
a conservative whole-suffix budget, applies only new per-bank deltas in path
order using `AccountsStore::commit_slot`, and rebases every surviving view.
Deleted accounts become store tombstones; old readers retain explicit old values
or absence anchors. Equal anchors are removed, including comparison of original
modification slots. No persistent bank copies or ancestor version chains exist.
Receipts permit repeated native `mark_root`; an unreceipted mark fails.

Every `apply_root` error sets a shared, irreversible terminal poison latch,
including validation and budget refusal before mutation. Direct low-level calls
cannot retry or resume after a returned root error. Account reads, mutation,
fork/seal, initialization, root marks and removals then refuse. Identity queries,
diagnostic counters and lifetime cleanup remain available. Native callers abort
on every backend error; direct negative tests of other validation methods do not
simulate a resumable native Bank. The public backend is a trusted provider
boundary, like public AccountsDb mutation APIs, not adversarial capability security.

`remove_unrooted` refuses receipted identities and blocks new mutation/forks for
the exact removed identity. Existing pinned readers remain readable.
`release_bank` ends native ownership; final backend `Arc` drop frees the state.
Released unreceipted views cannot seal or enter a new root path. Already-receipted
views allow idempotent seal/root/mark calls and can be a rooted prefix of a live
descendant's path. Both overrides and the identity registry are BTreeMaps, so
refunded entries release nodes instead of retaining a HashMap capacity high-water.
Descendants need no parent-state allocation because their overrides are flat.

BM replay overlay/budget types are private to the replay implementation and
coupled to replay types. This crate uses a minimal storage adapter rather than
importing a replay dependency or reproducing replay root/oracle policy.

## Inspectable tests

* `native_forks_single_version_and_retention`: identical deterministic genesis,
  real native transfer plus nontransaction stores, parent and different-slot
  siblings, account/hash/capitalization/data-size parity, native BankForks winner
  rooting and loser pruning, tombstones, receipt retries/rejections, pinned old
  readers and a next native child/root. Store reads show only the selected winner.
  That next child's native/control hash comparison occurs **after** slot 1 rooting.
* `native_same_slot_identity_separately`: concurrent external same-slot BankIds,
  each compared to an independent AccountsDb control; selected replacement roots
  through BankForks while the discarded identity's reader remains exact.
  Independent controls are necessary because AccountsDb itself aliases slots.
* `partial_root_failure_aborts_dirty`: subprocess applies slot 1 then injects a
  terminal barrier error before slot 2. An observer records store slot 1 and
  native published root 0 immediately before failure. Parent verifies SIGABRT,
  the diagnostic, dirty marker, no `state.bin`, and refused store reopen.
* `ordered_tombstones_budget_and_lifetime`: ordered repeated-key writes and
  tombstones; failed oversized admission preserves state; final reader release
  returns the shared charge to baseline over 99 fork lifetimes.
* `root_preflight_refuses_before_any_slot_write`: whole-path budget refusal
  leaves both candidate slots unapplied and unreceipted, and poisons all retries.
* `repeated_roots_rebase_without_version_chain`: 99 rooted adapter transitions
  plateau in retained charge while a genesis reader remains pinned; a late child
  of that reader sees its original values but cannot root over the newer chain.
* `returned_partial_error_poison_is_shared_and_irreversible`: direct slot-2
  failure after slot-1 application, then removing the fault injection cannot
  revive any view or replay even a previously receipted prefix.
* `before_first_root_failure_aborts_with_durable_invalidation`: native genesis
  budget exhaustion aborts before the first root; raw AccountsStore reopen is
  refused. A zero-budget `View::fresh` failure also leaves a durable dirty marker.
* `preflight_scratch_is_admitted_before_first_allocating_read`: insufficient
  scratch headroom produces zero disk reads and poisons the failed root attempt.
* `preflight_peak_includes_payload_scratch_and_retained_old_values`: payload
  replacement accounts for scratch plus pinned old values within the budget.
* `dropped_native_unrooted_bank_cannot_reseal_or_root_held_backend` and
  `released_receipted_prefix_and_live_descendant_can_root`: native final-Bank
  release refusal and legitimate receipted-prefix continuation respectively.
* `tests/registry.rs`: scoped allocator accounting checks three rounds of 4,096
  concurrent views return actual requested allocation bytes to baseline, and a
  corrupted oversized disk header fails before allocating an oversized payload.

## Exact limits

* This is finite storage-integration evidence, not production cutover,
  large-ledger, Linux snapshot, throughput or RSS acceptance. Native dev-context
  utilities are enabled only in this experiment's tests. Snapshot and epoch
  coverage is bounded to the fixtures described below.
* The RAM budget is conservative **adapter-accounting**, with 512 bytes/view and
  256 bytes/map entry plus payload lengths (shared payloads are charged repeatedly).
  It includes root-work reservations. Before the first allocating preflight read,
  reserve `2 * solana_system_interface::MAX_PERMITTED_DATA_LENGTH + 512` bytes
  (two maximum-sized payload buffers plus metadata); carry that reservation in
  addition to the complete suffix/anchor estimate through root application.
  No old payload is collected across preflight iterations. The peak diagnostic
  reports reserved adapter bytes, not measured RSS. BTreeMaps avoid retained high-water entry
  capacity after rebasing. It is not an allocator/RSS ceiling: native Banks,
  caller-owned input/output accounts, test controls, AccountsStore's disk-index/
  slab/mmap resources and allocator overhead are outside this budget. The budget
  and fixture bounds intentionally allow explicit refusal rather than eviction
  or guessed old values. Admission may reject a batch that a tighter estimator
  could fit. Fork cost and root rebase cost scale with retained deltas/views.
* Scratch bounds rely on fresh-only storage, verified immutable base winners,
  and input length admission against the real native maximum. Acquisition output
  is exclusively owned; no concurrent external writer may change its files or
  paths before or after attachment. BM's `Delta::get` uses in-memory `Loc.size`, and `encode::read_record`
  checks the on-disk header length against it before `rec.data.to_vec()`, so a
  corrupted larger header cannot enlarge the allocation. There is no public
  nonallocating point-size API; the similarly named bounded index diagnostic
  actually reads/copies payloads and is deliberately not used for admission.
* The fault is injected at the boundary before the second candidate slot's store
  call, after the first has genuinely mutated AccountsStore. It does not simulate
  a device failing midway through an individual `commit_slot` or power loss.
* A successful root receipt is not a clean checkpoint or an fsync guarantee.
  Only explicit native checkpoint publication permits reuse; dirty reopen fails.
* Required native scan/snapshot/physical-maintenance capabilities remain outside
  this finite seam. The suite does not establish ALT/nonce/FeesOnly/reward parity.
  BankForks applies test-chosen roots; this experiment implements/exercises no
  consensus root selection or oracle. No BM consensus/oracle policy is copied.

## Pristine snapshot attachment

`View::pristine_snapshot(path, budget, image, source_proof)` accepts exclusively owned BM
acquisition output: `accounts/`, `base/`, and bootstrap-only `meta/` containing
`version` and `bank_slot`. It refuses any prior runtime directory, including
an empty `delta/`, a previous `meta/lock`, dirty/clean checkpoint, resume marker,
or other runtime artifact. `AccountsStore::open_pristine_snapshot` acquires the
ordinary store's lifecycle lock **before classifying** the input and never enters
the checkpoint/delta restore branch. It retains that same lock through verification,
native reconstruction and use. After classification it durably marks this
disposable lifetime dirty, including when later base parsing fails. Missing or
corrupt jump sidecars are refused without repair. Ordinary runtime open retains
its existing behavior.

On Linux, pristine loading retains the file registry only when
`BM_BASE_PREFETCH_BYTES` is nonzero, just as ordinary loading does. Account
prefetch still requires a valid `BM_INDEX_PREFETCH_BYTES` budget, and strict
pristine sidecar checks remain in force. Default loading retains no extra registry.

**Early failure boundary:** dirty refusal by ordinary open depends on successful
marker creation/persistence. If `ensure_dirty` fails, or a crash occurs before
marking, the directory may contain a lock and an empty delta without a dirty
marker. Pristine reattachment refuses those runtime artifacts, but ordinary
`AccountsStore::open` may accept that empty delta. No native Bank has been
constructed and no account mutation has occurred at this point. This is not a
cross-API guarantee of ordinary-open refusal for every pre-native I/O failure.

The existing immutable AppendVec base and mmap winner index stay in place.
`visit_verified_base_winners` uses **index-order O(1) traversal scratch**, checking
every index key's shard, strict ordering/uniqueness, key-to-record binding and
every loaded jump sample. `Base::get` also returns corruption rather than relying
on a debug assertion for key mismatch. Borrowed records are hashed with native
`AccountsDb::lt_hash_account`; checked capitalization/data-length sums and native
maximum account-data length are verified before allocating account conversions.
Neither a bootstrap stamp nor a `VerifiedSnapshotImage` is sufficient evidence.
Base accounts never pass through `commit_slot` or the View's RAM anchor map.

### Separate source-transfer proof: finite trust boundary

These BM AppendVecs are a **distinct converted representation**, not the exact
storage-file set described by native serialized snapshot metadata. Conversion
file ids are planned ordinals, not native AccountsDb storage ids. This experiment
does not claim native storage-inventory extraction or cryptographic authentication
of arbitrary archives.

`SnapshotTransferProof::capture_native` scans an **independent frozen native
AccountsDb Bank**, rejecting external-backend Banks. Before any output file is
written or perturbed, it captures native-selected live accounts and modification
slots, verifies the scan against native snapshot metadata, and binds the separately
planned `(slot, conversion_file_id)` inventory. The proof fields are private;
there is no constructor that reads a BM registry to bless it as provenance.
Verification compares every mapped file identity against that plan, and every
selected account's full value and modification slot against the native source.
Strict unique keys plus exact live-account count establish complete coverage.
Accounts absent from the native live source cannot be resurrected from older files.
Byte-identical rewrites must retain their native-selected latest slot.

The finite acquisition proof owns an explicitly budgeted account map outside
View. It is passed by reference and not retained by the adapter; it is neither
an anchor map nor a scalable production acquisition solution. The native source
Bank, native scan internals, caller-owned inputs and mapped store metadata remain
outside the adapter's accounting limit. A production archive pipeline still needs
its own authenticated source-inventory/transfer contract.

Attachment pre-admits `512 + VERIFICATION_SCRATCH_BYTES` (**64 KiB scratch**) before
opening or mapping input. It then performs a sequential borrowed scan with one
hash accumulator, without the old 8-byte/winner location lists or per-AV LT-hash
partials. The scratch reservation appears in `budget_peak`; retained logical
View charge starts at512. This is not an overall allocator/RSS ceiling. Index-order
verification performance is unmeasured and may trade locality for bounded scratch.

Call `view.restore_snapshot(...)` with actual native bank-file `Read + Seek` streams,
latest native status-cache bytes, native `SnapshotManifest`, genesis/runtime/
reward configuration, and the separately acquired incremental archive base slot.
The wrapper checks archive-base pairing; the caller must obtain that base slot
from acquisition metadata, not synthesize it from the full stream. This experiment
does not download/extract archives. Native streams cannot establish that pairing.
The wrapper calls `bank_from_snapshot_streams_with_external_backend` and
irreversibly poisons the shared adapter on **every returned error**, including
decode, manifest and status failures before the initialization callback. Native
consumption itself starts only at `initialize_verified_snapshot`; the wrapper
enforces the stronger one-shot contract for earlier errors. Native validation
caps complete files, requires byte-zero positioning and rejects trailing bytes. A second
restore attempt is terminal too. Use the wrapper rather than calling the native
entry point directly with a retained raw adapter.

`initialize_verified_snapshot` binds the once-verified disk image to the fresh
parentless `(snapshot_slot, BankId 0)` view. The reconstructed native Bank already
has `freeze_started=true`: **zero initialization writes are supported**. The
snapshot identity rejects every adapter store callback, including an empty batch,
and poisons the adapter. This corrects the former nonempty-initialization-delta
claim; there is no invented snapshot write/hash-completion phase. A successful
native return permits the initial BankForks barrier, but does not itself issue a
receipt. The barrier receipts the already-present disk root without writes.
Subsequent native child suffixes retain the ordinary own-write barrier. Genesis
is never replayed over the image. No clean checkpoint is issued.

### Snapshot fixtures and results

`tests/snapshot.rs` builds a genuine native `SnapshotPackage` and calls the public
production `snapshot_utils::serialize_snapshot` writer. That writer invokes
`serialize_bank_snapshot_into` and the private canonical status-cache serializer.
Inputs are actual native serialized bank-file bytes, not archives or BM manifest
schemas. For the distinct BM representation, native `AppendVec::append_accounts`
writes each genuine modification-slot batch to disk; the index selects winners across full and incremental batches while
old overwritten records remain in the immutable files. An untouched account from
slot 0 verifies that attachment does not stamp every account with slot 3 or 7.

**Control distinction:** native same-input reconstruction helpers are `pub(crate)`.
These external-crate tests compare against the fixture's live AccountsDb parent,
created with the production genesis constructor. They do not claim an independent
AccountsDb restore from the same streams. `Bank::new_for_tests` deliberately changes
fee structure, so it is unsuitable for this live-parent control. Leader schedules,
epoch configuration, status-cache serialization and Bank hashes are native-owned.

Thirteen snapshot tests cover:

* full slot 3 and full-3/incremental-7 merged disk images; child transfer, native
  account/modification-slot/hash/capitalization/data-size/hash-stat/epoch-stake
  comparisons against that fixture control; selected-root persistence and pinned
  old snapshot readers;
* both fixtures continued one child/root per slot through **145**, with a distinct
  transfer in every child and finite native epoch transitions;
* incorrect account bytes (same cap/data length), capitalization, data length,
  LT hash and native Bank hash; wrong manifest slot/hash/stream presence, trailing
  status bytes, a canonically serialized future status root, truncated bank bytes
  and wrong incremental archive base. The future-root error is asserted as native
  `SlotGreaterThanMaxRoot(8, 7)`, after native Bank reconstruction;
* poison/no publication/no delta application on failed native input; refused
  retry, reads, sealing and rooting; retained lock and dirty reopen refusal;
* prior untouched, dirty and clean-checkpoint runtime refusal, plus individual
  checkpoint/resume/delta artifacts. The clean-refusal fixture uses an opaque
  store envelope, not a fabricated native or BM replay checkpoint;
* a native-written account exceeding the native maximum data size;
* index-key rename with unchanged location; registry `0→999`, in-range `0→1`
  and file-id renames; real native equal-content slot-7 rewrites and full-live /
  incremental-tombstone nonresurrection;
* a 20,000-extra-account fixture: tiny-budget refusal before lock creation, no
  attachment allocation at or above64KiB on the counted thread, and **zero total
  allocations** in the sequential store scanner. These are test assertions,
  not process-wide/native-thread RSS bounds;
* terminal refusal of snapshot initialization stores.

Four focused bm-store regressions additionally cover every key/shard/order/
duplicate binding, release-mode `get` corruption, a checksummed middle jump sample
within valid bounds, no sidecar repair, continuous locking, and a deterministic
ordinary-runtime creation race before pristine lock acquisition.

The original attachment fixtures below predate native checkpoint/reopen testing.
The [checkpoint report](../../docs/reports/2026-09-14-native-store-checkpoint.md)
records the subsequent implementation and independent native restore controls.
Current cutover and production acceptance boundaries belong in
[`STATUS.md`](../../STATUS.md). Native snapshot initialization writes remain
unsupported.

Follow-up validation: **27 experiment tests passed (14 existing + 13 snapshot)**,
strict all-target Clippy and formatting passed; focused store4 passed and full BM
`make gate` passed **874 tests / 5 ignored**. These checks cover the finite contract
above, not general snapshot or protocol parity acceptance.
[Follow-up review and evidence](../../docs/reports/2026-09-14-native-bank-snapshot-review-fixes.md).
The [original report](../../docs/reports/2026-09-14-native-bank-snapshot-attachment.md)
is preserved unchanged; its supported-attachment and initialization-write claims
are superseded by the follow-up.
