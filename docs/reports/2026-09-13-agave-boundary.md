# Agave/BM boundary: paired branches and first implementation slice

Date: 2026-09-13. This is revision-specific source evidence and a bounded next
experiment proposal, not a native-Bank implementation or deployment receipt.
Current product targets belong in `STATUS.md`; ownership policy in `CLAUDE.md`.

## Identity and work performed

- Initial five parallel audit lanes inspected BM `52b171f` plus then-uncommitted
  storage integration and pinned Agave `63bca54a15bd12de505a11aa6f0f5258356db537`.
- On the operator's continuation, BM was clean at
  `64731171fa615777ec7bace273a0477c2c78f19f`. Created `bm-agave-boundary` in
  `/Users/aniket/Projects/BlockMachine/prototype-storage-uring` from that revision.
- Created Agave worktree `/Users/aniket/Projects/BlockMachine/agave-storage-boundary`,
  branch `bm-4.2.1-storage-boundary`, from the exact immutable Cargo pin above.
  Cargo's dependency checkout was not edited. Agave source remains unchanged.
- Three parallel continuation lanes implemented direct native rent/hash reuse,
  mapped the Bank backend, and assessed native Blockstore/spool integration.
- No commits, pushes, host operations or dependency changes were performed.

## Implemented slice

`lib/replay/src/fees.rs` calls the pinned SVM's public
`check_static_account_rent_state_transition`, replacing private RentState and
transition logic. The adapter still handles zero deposit, owner, overflow,
feature input and failure mapping in the existing order.

`lib/replay/src/bankhash.rs::account_lt_hash` calls
`AccountsDb::lt_hash_account(account, pubkey).0`, as bootstrap verification
already does. Calling this static helper does not construct AccountsDb. Native
Bank-hash final assembly and BM's preimage/account-view machinery are separate.

Native source checked: `svm/src/rent_calculator.rs:147`,
`runtime/src/bank/fee_distribution.rs:98-234`,
`accounts-db/src/accounts_db.rs:4370-4414`, and production
`runtime/src/bank/accounts_lt_hash.rs`. Source references below are relative to
the pinned Agave tree unless prefixed BM; lines describe that revision.

Regression coverage includes rent thresholds with both feature states,
zero/funded accounts, overflow and preservation of other account fields; account
hash byte preimages across the native 200-byte buffering threshold, executable
values, omitted rent epoch and zero-lamport identity. These changes reduce
semantic maintenance, not demonstrated memory or throughput cost.

## Validation

| Command | Result |
|---|---|
| `cargo test --release --locked -p bm-replay --lib fees::tests` | 8 passed |
| `cargo test --release --locked -p bm-replay --lib bankhash::tests` | 7 passed |
| `make gate` with 120-second tool deadline | Interrupted during snapshot tests; not a pass |
| `make gate` with 600-second tool deadline | Passed formatting, workspace check, Clippy, release tests and release build |

Completed replay suite: 465 passed / 3 ignored; snapshot 57 passed; store
50 passed / 1 ignored. The binary has a further ignored manual test. Nested
subprocess results must not be added again to top-level suite totals. Existing
panic-containment fixtures intentionally print panic messages and pass. Cargo
reported the existing `proc-macro-error2` future-incompatibility warning.
No native source changed, so no separate Agave gate was needed for this slice.
Linux/live benefit, native-Bank feasibility and target-machine acceptance remain
unmeasured.

## Boundary finding

BM owns acquisition, physical account representation/I/O, storage-view lifetime,
spooling and fanout resource policy. Native Agave should own protocol decisions
and state transitions. An account backend necessarily needs fork-specific views;
the current durable BM store alone is not such a backend.

Native Bank reuse is plausible but **not a light callback patch**. The finite
interface is small compared with a replacement runtime, but its semantics span
construction, commit, root publication and failure containment. No conclusion
that Bank must be permanently removed follows from its concrete AccountsDb field.

## Native Bank storage callsite matrix

| Operation/family | Native source | BM primitive or missing contract |
|---|---|---|
| Storage ownership + locks | `accounts-db/src/accounts.rs:62-83` | Keep native locks; dispatch physical account access below Accounts. Avoid generic Bank types throughout the runtime. |
| Genesis/child construction | `runtime/src/bank.rs:1254-1278,1373-1394,1509-1512` | Shared store manager, fresh bank-private view and locks; exact parent and `(slot, BankId)` identity. BM `observer.rs` scratch/frozen views are reusable mechanisms. |
| Restored image | `runtime/src/serde_snapshot.rs:795-854,1019-1064` | Factor decoded native state from AccountsDb reconstruction/indexing. BM verified base must attach without a second native image. |
| Restore verification | `runtime/src/snapshot_bank_utils.rs:224-275`; `bank.rs:1927-1934,2034-2044,2174-2188` | Preserve status, stakes, genesis, fees, features, rewards and identity checks. BM ManifestSeed is not the complete native Bank state. |
| Point reads, ALT, SVM | `accounts.rs:88-203`; `bank.rs:5001-5058,6636-6639` | Bank-bound reads return account plus original modification slot. Absence, tombstone and I/O failure remain distinct. |
| Transaction stores | `bank.rs:4309-4337`; `accounts.rs:499-566`; `runtime/src/account_saver.rs:53-154` | Native selection and side effects remain authoritative; bank-local ordered batches need admission and publication semantics. |
| Nontransaction stores | `bank.rs:4695-4758` | Same backend for native sysvars, rewards, features and builtin migrations. Do not add separate BM protocol handlers. |
| Hash preimages and freeze | `runtime/src/bank/accounts_lt_hash.rs:38-187`; `bank.rs:3017-3043` | Native old-value reads precede writes; storage seal follows native deferred work/hash completion. BM scratch freeze currently expects BM hash inputs and needs a storage-only seam. |
| Root application | `bank.rs:3086-3113`; `runtime/src/bank_forks.rs:455-519` | Exact frozen path, preflight reservations, oldest-to-newest application, completion receipt before external root publication. |
| Forced removal and final drop | `bank.rs:3943-3944,7093-7103`; `accounts_db.rs:4340-4367`; `runtime/src/accounts_background_service.rs:85-94,369-375` | Distinguish invalidated bank/scan from last-owner release; preserve old readers and same-slot replacements. |
| Versioned scans | `accounts.rs:208-449`; `accounts_db.rs:3425-3582` | Existing BM owner/base scans do not implement arbitrary bank-visible scans, root fencing or removed-bank errors. Streaming merged-view enumeration is a substantive gap. |
| Native physical maintenance | `bank.rs:4761-4765,5422-5428,5579-5626,5924-5958` | Separate required restore verification from native-only flush/clean/shrink/snapshot production. Unsupported physical capabilities must not pretend success. |
| Configuration escape hatches | `bank.rs:1167-1171,2086-2090,4817`; `runtime/src/bank/bank_hash_details.rs:248-253` | Rewards configuration and diagnostic paths are not account storage. Supply native values explicitly; no dummy AccountsDb to satisfy field access. |

Native epoch processing and child preparation (`bank.rs:1941-1995`) should remain
native. Native scans, Geyser and snapshot production are distinct capabilities:
excluding an optional service does not allow skipping required snapshot checks.
Native Geyser notifications/write versions are not equivalent to BM's rooted net
account-update stream.

### Critical ordering and failure constraints

Native BankForks stores/publishes its root at `bank_forks.rs:455-460` before
squash. Native `AccountsDb::add_root` (`accounts_db.rs:6012-6025`) marks metadata;
it is not a BM disk-write barrier. BM's writer applies selected path deltas and
waits before adoption (`lib/replay/src/observer_root.rs:400-435`). Replacing
`add_root` with `commit_slot` would permit root publication before a failed write.

Proposed external-backend integration therefore prepares/applies the exact root
path **before native root publication**, issuing a receipt for subsequent native
logical root marks. Native root choice, status rooting and pruning remain native.
This is a proposed storage-specific ordering change, not existing Agave behavior.
An applied-root receipt is not a crash-reusable clean checkpoint.

Native loads return Option and stores generally do not return a storage Result.
After a store failure, counters, stake state or hash jobs may already have changed.
The experiment must terminate on backend faults, never convert them to absence,
ordinary invalid transactions or a retryable Bank. Recoverable error propagation
would require a broader native API change. Worker errors must reach that terminal
boundary rather than silently discarding an invalid candidate.

### Proposed bounded vertical slice

1. Native AccountsDb control and BM-backed native Bank consume identical native
   snapshot state and verified account image.
2. Create siblings and a grandchild using native preparation and transaction
   execution. Exercise success, instruction failure, FeesOnly, nonce rollback,
   ALT reads, repeated writes and native nontransaction writes.
3. Freeze with native hashing. Root through BankForks with the external barrier;
   retain old readers, remove the loser and continue over repeated roots.
4. Inject read/hash-worker/store/second-slot-root failures. Refuse clean checkpoint
   publication after any partial mutation or terminal error.
5. Compare accounts, modification slots, tombstones, hashes, capitalization,
   statuses and epoch/reward state against native control. Add same-slot BankId
   replacement and root/scan races where those capabilities are enabled.
6. Before production, bind native exported Bank state and status cache to BM's
   checkpoint generation and prove clean reopen. Existing BM driver-state blobs
   are not assumed compatible with native Bank restore.

Invalidate the proposed seam if it needs a second full AccountsDb image, guesses
missing manifest fields, leaks canonical writes into old Banks, or copies native
Bank commit/epoch/hash/root-selection algorithms into BM. The experiment is not
yet implemented and is not a product cutover authorization.

## Blockstore: independent exception, concrete ingress option

Native `Blockstore::insert_shreds_at_location_handle_duplicate`
(`ledger/src/blockstore.rs:2303`) is the production API. The similarly named
convenience wrapper is dev-feature gated. The production caller is
`core/src/window_service.rs:214`.

A BM private spool can hand off bounded serialized shred batches after native
admission and leader signature checks, using real leader/recovery context,
`is_trusted=false`, ordinary non-repair classification and original block
location. Untrusted insertion is not a substitute for signature verification.
Native recovery assumes verified source shreds. Before real Bank context exists,
retain raw inputs rather than invent feature rules.

Private forwarding is not turbine-parent authentication. Preserve native
retransmitter checks for actual turbine reception; preserve request/nonce and
alternate-location context for genuine repair. Never mark private traffic as
repair to bypass transport checks. Native duplicate handling and completion/replay
signals must remain wired to their actual consumers.

Retaining Blockstore is a candidate, not a change in this slice. It can remove BM
FEC/completion/repair/version bookkeeping only when corresponding native replay
and repair consumers are integrated. Constructing all of TVU is not the minimal
ingress seam: it starts additional services and channels needing real owners.

### Resource evidence required before the decision

At the pin, `ledger/src/blockstore_db.rs:1065` configures 256-MiB write buffers
and up to eight per column family. The 24 known CFs (`:173`) therefore have
48 GiB of nominal aggregate allowances, **not resident allocation or measured
RSS**. Thread counts are exposed through Blockstore options, but cache/memtable
budgets are not. The pinned Rocks wrapper has budget APIs worth evaluating before
replacing the ledger. Native verified-insertion and duplicate channels also have
unbounded paths (`core/src/tvu.rs:353`, `core/src/window_service.rs`).

No aggregate of nominal Rocks/cache/queue limits establishes a 32-GB fit. Compare
bounded configuration on the same workload, attribute memory/I/O, and retain
native ledger behavior if it fits. Eliminate only if measured costs remain a
material blocker and the replacement covers metadata, duplicates, dead slots,
purge/reinsert, repair, signals and restart. No live Rocks cost was measured here.

## Remaining audit dispositions

- Native direct/shared reuse already covers SVM, HSF, dependency scheduling,
  program-cache policy, leaders, archive visitation, write selection and ticks.
- Next small native seams: fee/collector logic, Tower predicates/switch inputs,
  vote admission/root aggregation, snapshot/status decoding, shred admission and
  repair wire helpers. Both native and BM callers must use the same implementation.
- BM's dual root trigger, terminal confirmation contradictions and bootstrap tip
  evidence are explicit policy/trust questions, not consequences of disk layout.
- Fanout owns immutable request pins and transport backpressure, not new
  commitment rules. Accepted ineffective options and aggregate client/byte budgets
  need bounded follow-up; native account encoding is directly reusable.
- The fresh-replay report records roughly 20-minute bootstrap to self-check at
  another revision, not sustained tip/32-GB acceptance. Startup buffers, mapped
  residency, native programs/stakes, retained views, spool and client work must
  all be included in the intended machine workload.
