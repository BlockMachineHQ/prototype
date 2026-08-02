# Componentized replay architecture

Status: target architecture and migration plan. Current completion and remaining
work are tracked in [`PROGRESS.md`](../../PROGRESS.md).

Normative engineering policy remains in
[`docs/development/code-design.md`](../development/code-design.md). This plan
applies its service, link, fidelity, dependency, resource, and test rules to the
replay boundary; it does not replace them.

The type and function sketches below illustrate the current target composition;
the semantic ownership, ordering, exact `BlockRef`, and component graph are the
contract, not a frozen public API shape.

## Decision

Make `bm-replay` the owner of a small set of replay-facing contracts and a
generic, synchronous, single-lineage block transition kernel. The v0.1
production composition uses it in one bm-selected committed lane. Remove its
dependencies on concrete BlockMachine implementations.

The final component graph is:

```text
bm-store ---\
bm-svm ------+--> bm-replay[ports + generic kernel]
bm-shred ---/

bm-replay --\
bm-svm ------+
bm-shred ----+--> bm-epoch [leaf domain component]
bm-oracle ---/

bin/bm --> bm-atc --> every selected component
 [OS shell]  [top-of-DAG control plane]
```

The arrows from implementation crates to `bm-replay` are ports-only
dependencies. They must not compile or link the replay kernel or the concrete
SVM implementation during focused package builds. `bm-epoch` is a shared domain
component, not a generic common crate: it owns validated epoch stake state,
epoch-transition calculation, leader derivation, and the durable generated
artifact format. It depends on no other bm crate.

The production kernel is instantiated as:

```rust,ignore
ReplayKernel<AccountsStore, SvmExecutor>
```

The 52% bm-local selection gate is not part of the replay kernel. `bm-shred`
initially owns the default gate and sends caller-selected complete blocks over a
bounded channel. Replay neither receives nor validates a Solana-style
confirmation claim.

`bm-atc` is the production composition root. It owns cross-component
coordination, process resource policy, shutdown, supervision, persistence policy,
and exact ordering. `bin/bm` remains the only product binary and owns only the OS
boundary: allocator selection, environment/CLI parsing, tracing, signal
registration, ATC invocation, and final exit status. Signal registration creates
the caller-owned process cancellation mechanism and passes it into ATC; ATC does
not register signals or create a private process-lifetime cancellation flag.

ATC grows only by clean ownership cuts. A cut introduces the final controller,
switches production and its contract tests in the same change, and deletes the
old owner. It does not add compatibility aliases, forwarding wrappers, duplicate
paths, `*Parts` transfer bags, test-only production features, or publicly
representable partial startup/handoff/shutdown states. Responsibilities not yet
moved remain wholly with their current owner until their complete cutover.

## Goals

1. `cargo check` and `cargo test` each implementation crate without compiling
   unrelated BlockMachine implementations.
2. Benchmark replay, SVM execution, epoch calculation/artifacts, oracle
   reconciliation, storage, and shred ingestion independently through the same
   APIs used in production.
3. Keep protocol-visible replay behavior in one exact single-lineage state
   machine whose parent advances only through explicit logical application.
4. Let store, SVM, and shred implementors control their internal data structures,
   concurrency, and resource policy behind narrow replay-owned contracts.
5. Keep independently scheduled coordination explicit, bounded, and observable;
   channels remain the selected production mechanism where they fit.
6. Keep long-lived execution caller-hostable and make `bm-atc` own process
   lifecycle policy.
7. Preserve distinct fork-gated, executed, oracle-reconciled, state-applied, and
   durable frontiers.
8. Give shared epoch state and bank-hash reconciliation independent owners
   without moving replay ordering or process policy out of their domains.

## Non-goals

- A stable third-party plugin ABI.
- Runtime loading of alternative stores or executors.
- A general `bm-common` utility crate.
- A crate per replay module or protocol helper.
- Compatibility with existing store or checkpoint formats.
- Moving the 52% selection policy into replay.
- Turning account loads or SVM execution into channel request/response services.
- Speculative execution of unselected forks in the v0.1 production path.
- Alpenglow protocol support; this migration preserves a typed unsupported-
  transition halt and the ownership boundaries needed to add it later.
- Reducing the clean full-binary build to the size of one component. The final
  binary still links every selected implementation.

## Evolution envelope

The v0.1 production path is one **committed lineage**, where "committed" means
accepted by bm's local selection and logical-application protocol. It is not a
Solana commitment claim. A `ReplayKernel` instance owns exactly one lineage. It
uses private working state while executing the next child, but this is an
internal transactional mechanism: the public v0.1 operation returns only after
the child has been logically applied. Its parent checkpoint and `ReplayState`
frontier advance together or neither advances.

The selected `ReplayBlock -> AppliedBlock -> ReplayApplied` path defined below
is the committed lane. A future fork-aware speculative path must use a distinct
candidate contract and must not send unselected candidates through this lane or
acknowledge them with `ReplayApplied`.

Future speculation composes around, rather than inside, the single-lineage
kernel:

```text
candidate blocks
  -> speculative coordinator
  -> bounded fork-local replay sessions + ephemeral overlays
  -> selected child/result
  -> committed apply/oracle/publication lane
  -> ReplayApplied
```

Each fork-local session owns its checkpoint, status cache, sysvars, current-slot
overlay, and executor/runtime lineage. Losing sessions are discarded. They never
advance the committed `ReplayState`, oracle, durable frontier, shred root, or
pruning authority. The concrete bm store remains single-version; speculative
versions belong in bounded ephemeral overlays or independent sessions above its
immutable committed read view, not in `bm-store` by default.

This section states an architectural direction, not a v0.1 API or migration
phase. Do not introduce a speculation trait, candidate channel, fork-store API,
or runtime mode until a concrete implementation is designed. Likewise,
Alpenglow is a future cross-component protocol transition: `bm-epoch` owns its
validated epoch-domain data, `bm-shred` owns admission/evidence/selection,
`bm-replay` owns exact state-transition ordering, and `bm-atc` owns coordinated
readiness and cutover. The current Tower-era vote input and 52% bm-local gate are
the v0.1 selection policy, not replay-kernel contracts.

## Meaning of self-contained

For this plan, a component is self-contained when its focused package build and
tests do not compile unrelated implementation crates:

| Package | Must not require for focused checks/tests |
|---|---|
| `bm-store` | replay kernel, `bm-svm`, `bm-shred` |
| `bm-shred` | replay kernel, `bm-store`, `bm-svm` |
| `bm-svm` | replay kernel, `bm-store`, `bm-shred` |
| `bm-replay` | concrete store, SVM, or shred implementations |
| `bm-epoch` | every other bm crate |
| `bm-oracle` | replay kernel, concrete store, SVM, or shred implementations |
| `bm-metrics` | any other bm crate |
| `bm-atc` | `bin/bm` and process-global allocator, CLI, tracing-subscriber, or signal-registration facilities |

Implementation crates do compile the lightweight replay contract surface. That
is the selected consequence of owning the traits in `bm-replay` and placing the
implementations beside their concrete types. Rust's orphan rules make this
dependency necessary: `bm-store` can implement a replay-owned trait for its
local `AccountsStore`; `bm-atc` cannot implement that trait for the foreign type
without a local newtype.

## Package features

`bm-replay` is one package with two compile surfaces:

```toml
[features]
default = ["kernel"]
ports = []
kernel = [
    "ports",
    # optional protocol dependencies used only by the kernel
]
```

Implementation crates use:

```toml
bm-replay = {
    workspace = true,
    default-features = false,
    features = ["ports"],
}
```

Replay ports may use the lightweight immutable epoch types owned by `bm-epoch`.
The ports surface excludes concrete bm implementations, direct `solana-svm` and
`solana-program-runtime` dependencies, and any bm-owned async runtime or async
execution. Its full transitive tree does include `bm-epoch`'s
`solana-svm-transaction` edge; this is not a categorical absence of all SVM
support crates. In particular, `bm-epoch` defines its own slot-to-leader map
shape instead of depending on `solana-ledger` merely for its `SlotPubkeys` alias.

The binary enables the kernel:

```toml
bm-replay = { workspace = true, features = ["kernel"] }
```

All dependencies used only by kernel modules must be optional and activated by
`kernel`. A ports-only build must not directly depend on `solana-svm` or
`solana-program-runtime`, pull concrete `bm-svm`, `bm-store`, or `bm-shred`
implementations into its dependency tree, or introduce a bm-owned async runtime.
`bm-epoch` remains available to ports as a small protocol-domain dependency,
including its transitive `solana-svm-transaction` edge. No new dependency is
needed for this boundary.

Cargo feature unification means a full binary build enables the kernel for the
one workspace instance of `bm-replay`. That is expected. The isolation guarantee
applies to focused package commands, not to the final composed binary.

## Coordination forms

A crate boundary is not automatically a service boundary. The final design uses
four coordination forms, selected by scheduling and ownership rather than by
package placement:

| Form | Use |
|---|---|
| Static generic trait + direct call | Hot, synchronously ordered capability with a production and test/benchmark implementation |
| Concrete type + direct call | One implementation, immediate typed result, and strict caller-owned ordering |
| Bounded channel + hosted service | Independently scheduled work that needs buffering, backpressure, or blocking-I/O isolation |
| Immutable snapshot/shared read view | Many readers need one coherent version without treating shared mutation as an event bus |

The component-level decisions are:

| Boundary | Form | Contract |
|---|---|---|
| replay -> store logical state | Static `ReplayState` trait | Hot account reads, coherent scans, and synchronous all-or-nothing logical block apply |
| replay -> SVM | Static `TransactionExecutor` trait | Prepare/execute on replay-owned pools; effects return synchronously for ordered commit |
| SVM -> replay account view | Static `AccountReader` capability trait | Overlay-before-parent reads; no direct SVM-to-store edge |
| shred selection -> ATC coordinator | Bounded channel | Capacity-one reliable `ReplayBlock` transfer within the process memory envelope |
| ATC coordinator -> shred selection | Bounded channel | Capacity-one, reliable `ReplayApplied` acknowledgement |
| ATC coordinator -> store publisher | Bounded channel | Bounded checkpoint/generation candidates with typed service failure |
| ATC coordinator -> replay kernel | Concrete direct call | `preflight_block`, then one `execute_block` transaction returning `AppliedBlock` |
| replay/ATC coordinator -> epoch | Concrete direct call + immutable snapshots | Synchronous transition calculation/publication; epoch-scoped reader views |
| ATC coordinator -> oracle | Concrete direct call | Reconcile in executed-block order before checkpoint acceptance and acknowledgement |
| epoch -> SVM/shred/oracle | Immutable snapshots | Frozen execution stakes, leaders, and vote weights atomically installed between blocks |
| components -> metrics | Direct metrics-facade calls | Pre-registered hot handles and aggregated updates; no telemetry queue |
| metrics HTTP service -> registry | Shared read view | Caller-hosted responder reads the atomic registry |

Only `ReplayState` and `TransactionExecutor` are component substitution traits.
`AccountReader` and `PreparedEntry` are subordinate executor capabilities needed
to preserve replay visibility and hide runtime types. Do not add component traits
for epoch, oracle, shred control, artifact repositories, checkpoint composition,
metrics, publication, or lifecycle unless a concrete second implementation
appears. Production composition uses static dispatch; no `dyn` hot-path boundary
is required.

Account loads, transaction execution, epoch calculation, oracle observation, and
logical state application must not become request/response services. Channels
belong where producers and consumers are independently scheduled, not merely
where code crosses a crate boundary.

## Replay boundary

The kernel evaluates one caller-selected complete child against one exact parent
lineage using private internal working state, then returns only after logical
application succeeds:

```text
ReplayBlock
  -> parent/frontier validation
  -> block verification
  -> slot preparation
  -> entry preparation and scheduling
  -> transaction execution through TransactionExecutor
  -> ordered effect commitment
  -> slot finalization
  -> lattice and bank hash
  -> private complete child transition
  -> logical account-state application through ReplayState
  -> install child lineage state
  -> AppliedBlock
```

Before logical application, all account writes, sysvars, status-cache changes,
bank-hash state, running capitalization/block height, recent blockhashes,
epoch/reward/stake state, executor lineage, checkpoint output, converted votes,
and statistics remain in kernel-local working state; every external state and
kernel read view continues to see the exact parent. Allocation, validation,
pruning plans, checkpoint construction, output conversion, and checked
generation arithmetic complete before `ReplayState::apply_block`, which is the
final fallible operation. After that succeeds, a unit-returning private function
installs the already-built child by ownership swaps and atomic stores only. A
short publication barrier makes the `ReplayState` frontier, companion views,
exact committed `BlockRef`, and kernel generation observable together.
Replay metric handles resolve once at kernel construction and each slot's metric
values are staged before logical apply in `AppliedBlock`. ATC emits them only
after `execute_block` has returned the coherently committed child, so metrics
facade code cannot unwind the execute transaction post-commit. Dropping an armed
`PreparedBlock` synchronously invokes a private abandonment callback: a Ready
epoch boundary's pending epoch transition and executor child are discarded
before the kernel is terminalized, while all installed parent views remain
unchanged.

Execution or state-apply failure is fatal to that kernel instance and advances
neither parent frontier. There is no public pending-child handle,
`ExecutedBlock`, or separate apply operation in v0.1. Those APIs would add stale,
wrong-kernel, duplicate-apply, and abandonment states without a current caller.
Future sibling speculation instead starts independent sessions from the same
parent and may introduce a separate candidate-result contract when that concrete
feature is designed.

### Input

```rust,ignore
pub struct BlockRef {
    pub slot: Slot,
    pub id: BlockId,
}

pub struct ReplayBlock {
    pub block: BlockRef,
    pub parent: BlockRef,
    pub entries: Arc<[ReplayEntry]>,
}
```

`ReplayBlock` means only:

- an external component selected this block;
- shred reconstruction claims it is complete;
- it is offered as the next linear child.

`BlockId` is not a synonym for `Slot`. The exact `BlockRef { slot, id }` is the
block-version identity carried through snapshot/checkpoint state, shred
reconstruction, selection, acknowledgement, repair, and pruning. Production may
not acknowledge or prune solely by slot when duplicate versions are possible;
the separate P0-10 evidence and closure gate remains owned by
[`PROGRESS.md`](../../PROGRESS.md), and this structural contract does not
substitute for it.

The entries remain untrusted protocol input. Replay still verifies parent
continuity, PoH, ticks, transaction signatures, sanitization, transaction
semantics, and bank state. The name deliberately does not contain `confirmed`,
`finalized`, or `commitment`.

### Output

```rust,ignore
pub struct AppliedBlock {
    pub block: BlockRef,
    pub parent: BlockRef,
    pub bank_hash: Hash,
    pub checkpoint: ReplayCheckpoint,
    pub successful_votes: Vec<ExecutedVote>,
    pub stats: ExecutionStats,
    pub notices: Vec<ReplayNotice>,
}
```

`AppliedBlock` means verification, execution, freeze, and all-or-nothing logical
application succeeded, so the complete net account delta and child kernel state
now form the logically visible committed lineage. It still does not mean
oracle-reconciled, accepted for generation publication, durable, or a Solana
commitment level.

## Replay state port

`bm-replay::ports` owns the logical parent-state contract:

```rust,ignore
pub trait ReplayState: Send + Sync + 'static {
    fn frontier(&self) -> Slot;

    fn load_account(
        &self,
        pubkey: &Pubkey,
    ) -> Result<Option<VersionedAccount>, ReplayStateError>;

    fn accounts_by_owner(
        &self,
        owners: &[Pubkey],
    ) -> Result<Vec<(Pubkey, VersionedAccount)>, ReplayStateError>;

    fn apply_block(&self, update: &ReplayStateUpdate)
        -> Result<(), ReplayStateError>;
}

pub struct VersionedAccount {
    pub account: AccountSharedData,
    pub modified_slot: Slot,
}

pub struct ReplayStateUpdate {
    pub slot: Slot,
    pub accounts: Vec<AccountUpdate>,
}
```

### State contract

- `frontier` is the last completely applied block.
- `load_account` returns exact bytes and exact account modification slot.
- A storage failure is never translated into account absence.
- `accounts_by_owner` is a coherent boundary scan with newest-state shadowing.
- `apply_block` makes one complete net block delta logically visible or returns
  an error without advancing its frontier.
- All subsequent loads see the applied block before `apply_block` returns.
- `apply_block` performs no generation serialization, full mmap flush, fsync, or
  durable publication.
- A failed logical apply is fatal to the current kernel instance.
- This is the committed-lineage state contract, not a fork database. It retains
  no speculative account versions or rollback lineage.

The current store API cannot yet satisfy the `modified_slot` requirement:
`AccountView` omits it and the current overlay substitutes the store-wide bank
slot. Phase 5 therefore includes a deliberate store format/read-API change that
preserves each account's exact modification slot through both snapshot base and
delta records. This is not a trait-only adapter and may not be weakened to an
approximate slot.

### Replay-owned current-slot state

The kernel owns the current-slot overlay:

```text
account load
  -> current-slot overlay
  -> ReplayState::load_account
```

This overlay provides first-write parent capture, last-write final state,
same-slot read-after-write, create/delete/recreate, and net block-delta
formation. These are protocol-facing replay semantics and must not be
independently reimplemented by each store.

`bm-store` implements `ReplayState` for `AccountsStore` and remains free to
choose its resident cache, cold generations, dirty suffix, allocation, sharding,
spill, persistence, and recovery design.

## Transaction executor port

`bm-replay::ports` defines the SVM execution boundary. `bm-svm` implements it.

```rust,ignore
pub trait TransactionExecutor: Send + Sync + 'static {
    type PreparedEntry: PreparedEntry + Send + 'static;

    fn configure_epoch(
        &self,
        config: EpochExecutionConfig,
    ) -> Result<(), ExecutorError>;

    fn advance_slot(
        &self,
        slot: Slot,
        epoch: Epoch,
    ) -> Result<(), ExecutorError>;

    fn prepare_entry<A: AccountReader>(
        &self,
        request: PrepareEntry<'_>,
        accounts: &A,
    ) -> Result<Self::PreparedEntry, ExecutorError>;

    fn execute_entry<A: AccountReader>(
        &self,
        request: ExecuteEntry<'_, Self::PreparedEntry>,
        accounts: &A,
    ) -> Result<EntryEffects, ExecutorError>;

    fn refresh_sysvar_cache<A: AccountReader>(
        &self,
        accounts: &A,
    ) -> Result<(), ExecutorError>;

    fn deploy_program(
        &self,
        request: ProgramDeployment<'_>,
    ) -> Result<(), ExecutorError>;
}

pub trait PreparedEntry {
    fn lock_footprint(&self) -> &EntryLockFootprint;
    fn transaction_count(&self) -> usize;
}
```

The associated prepared type hides sanitized runtime transactions, ALT results,
and SVM check metadata while exposing the lock footprint replay needs before
scheduling.

### Account reader

The executor receives a narrower read view:

```rust,ignore
pub trait AccountReader: Send + Sync {
    fn load_account(
        &self,
        pubkey: &Pubkey,
    ) -> Result<Option<VersionedAccount>, ReplayStateError>;
}
```

Replay implements this trait for a view that checks its current-slot overlay
before the parent state. The SVM callback therefore cannot bypass replay's
visibility rules.

### Entry effects

```rust,ignore
pub struct EntryEffects {
    pub writes: Vec<AccountUpdate>,
    pub writable_prestates: Vec<WritablePrestate>,
    pub successful_transaction_indices: Vec<usize>,
    pub successful_loaded_accounts: Vec<LoadedTransactionAccount>,
    pub signature_count: u64,
    pub fee_details: FeeDetails,
    pub timings: ExecutionTimings,
}
```

Replay commits these effects in entry order. The executor does not publish
accounts, update replay stake state, distribute fees, or advance the replay
frontier.

## `bm-svm` scope

`bm-svm` owns:

- `TransactionBatchProcessor` and fork-graph runtime integration;
- runtime and program cache continuity;
- SVM callback implementation;
- ALT resolution;
- transaction construction and sanitization;
- compute-budget processing;
- fee and nonce transaction checks;
- exact SVM invocation configuration;
- successful and rollback account extraction;
- writable prestate callback capture;
- program deployment into the runtime cache;
- SVM-specific timings and metrics.

`bm-svm` does not own:

- block selection, PoH, ticks, or entry signature orchestration;
- entry scheduling or conflict ordering;
- status-cache chain state;
- current-slot account visibility;
- effect commitment;
- slot sysvars, fee distribution, rewards, or capitalization;
- feature-activation policy or epoch-boundary ordering;
- lattice or bank hashing;
- checkpoints, persistence, channels, services, threads, or pools.

There is no channel between replay and SVM. This is a synchronous hot boundary
and uses static generic dispatch. ATC owns the pools on which replay invokes the
executor.

## What remains in `bm-replay`

The replay kernel remains the substantial protocol state machine. It owns:

- parent/frontier validation;
- PoH, tick, and block verification;
- transaction-signature verification orchestration;
- FIFO entry-conflict scheduling;
- commit-before-dependent-release ordering;
- current-slot overlay and net delta;
- status cache and `AlreadyProcessed` ordering;
- blockhash-validity chain state;
- slot preparation and finalization;
- Clock, SlotHashes, SlotHistory, and RecentBlockhashes evolution, plus ordered
  application of `bm-epoch`'s StakeHistory result;
- feature activation, boundary preflight, and epoch-transition ordering;
- ordered application of epoch rewards, fee distribution, incinerator,
  capitalization, and block height;
- core-BPF migration policy and account synthesis;
- lattice accumulator and bank hash;
- successful executed vote extraction;
- replay checkpoint meaning and codec;
- replay-specific metrics and deterministic execution statistics.

The final generic type is a single-lineage state machine:

```rust,ignore
pub struct ReplayKernel<S, E>
where
    S: ReplayState,
    E: TransactionExecutor,
{
    state: Arc<S>,
    executor: E,
    // Exact parent lineage; per-call child working state remains internal.
}
```

Multiple future speculative sessions may each own an independent kernel and
ephemeral state lineage, but one kernel never becomes a shared mutable fork
graph. This keeps status-cache, sysvar, epoch, and runtime lineage ownership
explicit and prevents speculative concurrency from leaking into the v0.1
committed-state contract.

## Shred and selection link

No shred trait is added to the kernel. Shred ingestion and replay are
independently scheduled components, so their active boundary is a channel.

```text
bm-shred receive/FEC/window/repair/52%-selection
  -> bounded ReplayBlock channel
  -> bm-atc coordinator
  -> ReplayKernel::preflight_block / execute_block
  -> bounded ReplayApplied channel
  -> bm-shred root/prune
```

This is exclusively the bm-selected committed lane. Future unselected candidate
delivery, speculative completion, and loser disposal use separate contracts;
none can produce `ReplayApplied` or authorize root advance/pruning.

### Selected-block link outcomes

| Field | Contract |
|---|---|
| Producer | `bm-shred` selection service |
| Consumer | `bm-atc` replay coordinator |
| Item | `ReplayBlock` |
| Capacity | One item; the checked per-block retained envelope covers every outstanding transfer |
| Ordering | FIFO selected-chain order |
| Delivery | Reliable stop-and-wait: selection sends no child while one exact acknowledgement is outstanding |
| Overflow | `Full` is a fatal invariant violation; selected-block delivery never blocks or drops |
| Sender disconnect | Fatal while live; normal only during ordered shutdown |
| Receiver disconnect | Fatal replay-component loss |
| Authority | `bm-shred` retains the authoritative source block until exact acknowledgement |
| Observability | Enough to detect retained-memory pressure, stalls, and live disconnects |

The resource account covers all memory retained because the transfer is
outstanding: decoded entries, the authoritative source block, and any duplicate
representation that cannot be released before `ReplayApplied`. Selection checks
each selected or harvested block against the configured per-block envelope and,
while a selected block is outstanding, gives harvesting the plain remaining
budget (`max_block_bytes - selected_retained_bytes`). Budgeting only the shallow
`ReplayBlock`/`Arc` size is invalid. The retained authoritative source, not a
channel item or notification, remains the recovery and acknowledgement authority.

### Applied acknowledgement

```rust,ignore
pub struct ReplayApplied {
    pub block: BlockRef,
}
```

| Field | Contract |
|---|---|
| Producer | `bm-atc` replay coordinator |
| Consumer | `bm-shred` selection service |
| Capacity | One item |
| Ordering | Monotone slot order |
| Delivery | Reliable stop-and-wait for the one outstanding selected block |
| Overflow | `Full` is a fatal invariant violation; acknowledgement never blocks or drops |
| Effect | Source may advance root and prune only after receipt |
| Disconnect | Fatal while live; normal only during ordered shutdown |

The 52% gate remains explicitly bm-local and outside replay. The default
implementation may stay in `bm-shred` until a separate selection component has
a concrete second use. Replay never accepts a `ConfirmedBlock` type or a
confirmation-evidence DTO.

Readiness notifications internal to `bm-shred` must follow LNK-6: they may wake
selection, but the authoritative bounded window must remain rescan-able. A lost
notification must not strand a complete block.

### Selection ownership and internal links

The selection service is the sole writer of `ForkChoice`. The current
cross-component `Arc<Mutex<ForkChoice>>` does not survive the migration. Raw
descendant votes are harvested from selection-owned authoritative blocks;
sanitized and signature-verified gossip votes enter through a bounded owned
service port. Repair consumes an immutable selected-chain/target snapshot rather
than mutating or polling fork choice. Replay receives no vote or fork-choice
port.

The verified-vote link is reliable/backpressured and carries bounded normalized
vote batches after unsupported-epoch and out-of-window filtering. Full-queue
behavior blocks the listener rather than silently losing an accepted vote;
sender or receiver loss is fatal while live. Phase 6 derives the item and byte
capacity from measured CRDS burst size, selection drain rate, and the process
memory envelope before enabling the link.

Other shred-internal links remain channels because their stages are independently
scheduled:

| Link | Delivery | Recovery/authority |
|---|---|---|
| UDP receive -> prefilter | Lossy evict-old, bounded items and bytes | Network rebroadcast and repair; exact eviction counted |
| prefilter -> sigverify | Lossy drop-new, bounded items and bytes | Network rebroadcast and repair; full and disconnect distinguished |
| sigverify -> decode | Lossy drop-new, bounded items and bytes | Repair; full and disconnect distinguished |
| repair verification -> decode inserter | Lossy drop-new, bounded items and bytes | Cooldown then re-request from repair authority |
| decode/FEC -> selection readiness | Coalescing notification | `ShredWindow` rescan is authoritative |

`ShredWindow` remains documented shared authoritative state, not a stream. Its
single-writer insertion, read/prune ownership, lock scope, RAM/disk envelope, and
recovery rules remain governed by its design. None of these internal channels
defines the replay-to-SVM or replay-to-store boundary.

## `bm-epoch` boundary

Delete the current `EpochSource` trait. It mixes exact execution input,
filesystem persistence, checkpoint serialization, shared catalog mutation, and
shred sigverify side effects. Replace it with a proper `bm-epoch` domain crate,
not merely an artifact helper.

`bm-epoch` owns:

- validated immutable `EpochStakeRecord` and `EpochStakeSnapshot` values;
- the bounded copy-on-write epoch catalog and its deterministic fingerprints;
- the single pinned duplicate-threshold cutoff calculation over epoch total
  stake; selection and exact-hash reconciliation retain their distinct semantics
  in `bm-shred` and `bm-oracle`;
- the live Agave-style stake/vote cache, owner-directed account-update behavior,
  stake activation, delegated-stake calculation, VAT filtering, and its
  checkpoint codec;
- leader-schedule derivation from exact frozen vote accounts, including both the
  full replay leader map and the identity-only shred sigverify map;
- pure epoch reward and generated-stake calculation where it can return ordered
  values without applying accounts;
- `EpochArtifactData`, content references, canonical encoding, identity hashing,
  atomic publication, restore validation, and retention-aware cleanup.

`bm-epoch` does not own:

- feature-activation, sysvar-application, capitalization, lattice, or bank-hash
  ordering;
- account application or current-slot visibility;
- SVM runtime reconfiguration or program deployment;
- installation into shred sigverify, fork choice, vote listeners, or the oracle;
- the decision to cross, clean-halt, acknowledge, poison, or durably publish a
  block;
- channels, threads, pools, service supervision, or generation cadence.

It depends on protocol leaf crates such as account, stake, vote,
leader-schedule, clock, and epoch-schedule types, but on no other bm crate. It
must not depend on `solana-ledger` merely to name the slot-pubkey map.

Replay initialization receives normalized immutable data owned by `bm-epoch`:

```rust,ignore
pub struct EpochExecutionData {
    pub epoch: Epoch,
    pub bank_stakes: Arc<EpochStakeSnapshot>,
    pub svm_stakes: Arc<EpochStakeSnapshot>,
    pub leaders: Arc<HashMap<Slot, SlotLeader>>,
    pub frozen_vote_accounts: Arc<HashMap<Pubkey, AccountSharedData>>,
}
```

The mutable catalog has one logical writer in ATC. Consumers receive immutable
snapshots; they do not mutate publication or retention policy. The catalog may
encapsulate copy-on-write synchronization, but it is state, not an event bus.

### Boundary publication protocol

Generated future epoch data is required before the boundary block is taken: the
current implementation publishes the generated context and extends shred
sigverify before boundary execution. Returning an `EpochEffect` only after an
`AppliedBlock` would be too late and would change failure semantics.

The kernel therefore exposes a two-step preflight:

```rust,ignore
pub enum BlockPreflight {
    Ready(PreparedBlock),
    NeedsEpochPublication {
        prepared: PreparedBlock,
        generated: GeneratedEpochData,
    },
    CleanHalt(ReplayHaltReason),
}
```

For `NeedsEpochPublication`, `bm-atc` synchronously:

1. asks `bm-epoch::EpochRepository` to durably publish the canonical artifact;
2. validates and publishes the immutable context into the epoch catalog;
3. installs its identity-only leader map into `bm-shred`;
4. adds the returned content reference to checkpoint composition;
5. resumes the same preflighted block with the installed execution data.

No account mutation or window take occurs before this sequence succeeds. Missing
structural input or the unsupported Alpenglow protocol transition remains a
typed `ReplayHaltReason` clean halt. The reason is intentionally not epoch-only:
future Alpenglow support requires coordinated epoch, shred selection, replay,
and composition changes. Artifact, identity, catalog-publication, or
schedule-installation failure remains fatal. Replay owns the exact
feature/reward/sysvar/application order after resumption; ATC owns the
cross-component publication transaction.

## Oracle boundary

The vote-derived bank-hash oracle is supporting validation, not selected-block
execution. Extract it into `bm-oracle`, which owns exact-hash vote tallying,
pending and reconciled state, the 8192-slot retention rule, statistics, and its
checkpoint codec. Replay returns its computed bank hash and normalized
successful executed votes. ATC applies them to the oracle synchronously before
checkpoint composition.

`bm-oracle` consumes immutable `bm-epoch` stake snapshots and owns a small
`VoteAttestation` input value. It does not parse SVM transactions and does not
depend on replay kernel, shred, store, or SVM implementations. Raw vote parsing
for selection remains shred-side; successful vote extraction remains at the
replay/SVM boundary, and ATC maps that output into `VoteAttestation`.

Do not add an asynchronous oracle-vote channel: it creates ordering and
checkpoint races without useful concurrency. A mismatch is a typed fatal result
that ATC routes to store publication refusal and poison handling. `bm-oracle`
does not know about the concrete store, process exit, or fatal metrics flushing.

## Persistence boundary

`ReplayState::apply_block` publishes logical account state only. Persistence
observes the resulting `AppliedBlock` afterward:

```text
AppliedBlock
  + oracle checkpoint
  + bm-epoch artifact references
  -> bm-store publication service
```

The outer durable envelope stores bounded, uniquely named opaque component
sections. Replay owns replay checkpoint encoding; `bm-oracle` owns its encoding;
`bm-epoch` owns its stake and artifact-reference encodings; the store owns atomic
publication and recovery validation. Section names must be unique, and section
count, per-section bytes, and aggregate bytes are bounded and validated before
allocation or publication.

Every component codec is canonical. It must sort map/set content or use an
ordered representation before encoding; direct serialization of randomized
`HashMap`/`HashSet` iteration order is not an exact checkpoint-byte contract.

Generation cadence, candidate coalescing, durability, fsync, recovery, and
poison state remain entirely in `bm-store` and its ATC-owned service host.

### Publication link outcomes

`ReplayState::apply_block` is not implemented by this link. Logical state and its
frontier become visible synchronously through the trait. After oracle validation,
the coordinator presents the composed checkpoint to a concrete store publication
controller. Acceptance synchronously validates section bounds, captures a
publication-safe store-owned state reference, and either updates the latest
candidate or returns an error.

| Field | Contract |
|---|---|
| Producer | ATC-owned store publication controller on the replay coordinator thread |
| Consumer | ATC-hosted `bm-store` publication service |
| Item | Store-owned immutable generation candidate: logical-state reference, slot/frontier, and bounded opaque component sections |
| Capacity | At most one candidate executing plus one pending; admission keeps retained state and serialization inside the store/process envelope |
| Ordering | Monotone slot order; a newer candidate contains a complete superseding state |
| Delivery | Coalescing/latest-value for the pending candidate |
| Overflow | Replace only the older pending candidate after the newer complete candidate is safely retainable |
| Sender disconnect | Normal only after ordered producer shutdown and final candidate submission |
| Receiver disconnect | Fatal required-service loss; reject further checkpoint acceptance |
| Recovery | Last atomically published generation plus bounded suffix replay from authoritative blocks/network inputs |
| Observability | Enough to detect backlog/resource pressure, publication failure, and durable-frontier stalls |

Coalescing never crosses a poison or publication-refusal transition. The retired
flush path retained 64 variable-sized slot write sets; the observed OOM geometry
makes that count-only design explicitly unacceptable.
Shutdown stops replay production, submits the final complete candidate, closes
the producer, drains and joins the publisher, atomically publishes the final
generation, and only then reports clean success.

## Metrics

`bm-metrics` remains self-contained. It owns only the recorder, Prometheus
exposition, and HTTP server. ATC installs and hosts it on caller-owned execution
resources; `bin/bm` only supplies OS-shell configuration and cancellation.

Each component owns its metric definitions:

| Component | Metrics |
|---|---|
| `bm-svm` | sanitize, check, callback load, execute, program-cache, collect |
| `bm-epoch` | stake cache, activation, generation, leaders, artifacts, retention |
| `bm-replay` | block verify, schedule, current-slot commit, finalize, bank hash |
| `bm-oracle` | pending, reconciliation, matches, mismatches, retention age-outs |
| `bm-store` | resident/cold loads, logical apply, dirty state, generation, disk |
| `bm-shred` | receive, FEC, repair, window, spill, selection, link pressure |
| `bm-atc` | service lifecycle, cross-component frontiers, end-to-end lag |

No metrics trait is introduced. Components may emit through the `metrics` facade
and return structured timing snapshots for deterministic component benchmarks.

## Service ownership

The replay kernel, SVM executor, epoch calculator/repository, and oracle are
synchronous components, not services. They spawn no long-lived work.

Long-lived store, shred, repair, selection, persistence, metrics, and coordinator
activities remain caller-hostable and follow the rulebook's lifecycle outcomes.
A blocking `run` method is the expected simplification where it fits, not a
required universal API signature.

ATC owns the material process-level decisions, including:

- all channel construction and capacities;
- item and byte budgets;
- OS threads and names;
- Rayon pools and widths;
- shutdown tokens;
- typed service handles and supervision;
- startup rollback;
- ordered shutdown and persistence drain.

Constructors validate and acquire dependencies but do not spawn.

### Internal execution links

Channels inside a crate do not become component APIs:

- Replay entry jobs/results may use bounded scoped queues sized from the
  caller-owned execution width. Every accepted job is reliable, handlers are
  joined before freeze, and commit-before-dependent-release remains unchanged.
- Vote-harvest and DAG/statistics offloads use capacity-one request/result links
  with their existing correctness-preserving inline fallback. Auxiliary worker
  failure never drops required replay work.
- Per-block PoH/tick/signature verification remains scoped work with a direct
  join, not a long-lived request service.
- Store generation publication uses the service link above; logical apply and
  reads do not.
- `bm-svm`, `bm-epoch`, and `bm-oracle` expose no long-lived run loop or internal
  request queue. Their work executes synchronously on caller-owned resources.

Metrics updates never use an event channel. Components resolve hot handles
outside event loops or aggregate before direct facade emission. `bin/bm` invokes
ATC with caller-owned cancellation; ATC hosts the HTTP responder over the
registry's shared read view with explicit shutdown and typed completion.

## Production composition

Illustrative ATC wiring:

```rust,ignore
let state = Arc::new(AccountsStore::open(store_config)?);
let executor = SvmExecutor::init(svm_config)?;
let mut kernel = ReplayKernel::init(
    state.clone(),
    executor,
    replay_init,
    replay_resources,
)?;

loop {
    let block = replay_blocks.recv()?;
    let prepared = match kernel.preflight_block(block)? {
        BlockPreflight::Ready(prepared) => prepared,
        BlockPreflight::NeedsEpochPublication { prepared, generated } => {
            let published = epoch_repository.publish(generated)?;
            epoch_catalog.publish(published.execution_data.clone())?;
            shred_epoch_control.install(published.shred_leaders.clone())?;
            checkpoint_parts.observe_epoch_ref(published.reference.clone())?;
            prepared.install_epoch(published.execution_data)?
        }
        BlockPreflight::CleanHalt(reason) => return Ok(reason.into()),
    };
    let applied = kernel.execute_block(prepared, replay_resources)?;
    let reconciliation = oracle.observe(
        applied.block.slot,
        applied.bank_hash,
        applied
            .successful_votes
            .iter()
            .map(map_vote_attestation),
    )?;

    store_publisher.observe_checkpoint(
        applied.block.slot,
        &applied.checkpoint,
        reconciliation.checkpoint(),
        checkpoint_parts.epoch_refs(),
    )?;

    let acknowledgement = kernel.acknowledge(applied)?;
    replay_applied.send(acknowledgement)?;
}
```

The acknowledgement point is after all of these synchronous steps succeed:

1. internal replay execution/freeze and all-or-nothing logical
   `ReplayState::apply_block`, completed by `execute_block` before it returns
   `AppliedBlock`;
2. epoch reference and replay checkpoint composition;
3. `bm-oracle` observation with no mismatch;
4. store publication-controller acceptance of the complete checkpoint candidate.

ATC then sends `ReplayApplied`. It does not wait for coarse generation
serialization or fsync. If any step fails, ATC does not acknowledge the block,
so `bm-shred` retains its authoritative source while fatal shutdown begins.
`acknowledge` validates and consumes the token for the already-applied exact
child; it does not advance kernel lineage or perform generation arithmetic.

## Final Cargo graph

```text
bm-store    -> bm-replay[ports]
bm-svm      -> bm-replay[ports]
bm-shred    -> bm-replay[ports]

bm-replay   -> bm-epoch
bm-svm      -> bm-epoch
bm-shred    -> bm-epoch
bm-oracle   -> bm-epoch

bm-snapshot -> bm-store
bm-snapshot -> bm-gossip
bm-snapshot -> bm-metrics

bm-atc      -> bm-replay[kernel]
bm-atc      -> bm-store
bm-atc      -> bm-svm
bm-atc      -> bm-shred
bm-atc      -> bm-epoch
bm-atc      -> bm-oracle
bm-atc      -> bm-snapshot
bm-atc      -> bm-gossip
bm-atc      -> bm-metrics

bin/bm      -> bm-atc
```

Prohibited final dependencies:

```text
bm-replay -> bm-store
bm-replay -> bm-svm
bm-replay -> bm-shred
bm-epoch  -> any bm crate
bm-oracle -> bm-replay[kernel]
bm-oracle -> bm-store
bm-oracle -> bm-svm
bm-oracle -> bm-shred
bm-atc    -> bin/bm
bin/bm    -> selected bm implementation crates other than bm-atc
```

## Component benchmarks

### SVM benchmark

```text
fixed transactions
  + in-memory AccountReader
  + fixed epoch/runtime context
  -> SvmExecutor
  -> EntryEffects
```

Measure sanitization, ALT resolution, transaction checks, callback loads,
program cache behavior, SVM execution, and effect collection. Do not instantiate
replay, shreds, persistence, or metrics serving.

### Replay benchmark

```text
versioned ReplayBlock tape
  + MemoryReplayState
  + DeterministicExecutor
  -> ReplayKernel
  -> exact AppliedBlock bank hashes/checkpoints
```

This isolates block verification, scheduling, current-slot semantics, sysvar and
ordered epoch-effect application, lattice, and bank hash. A second integration
benchmark composes the real `SvmExecutor` without store or shred
implementations.

### Store benchmark

Run the replay-owned state contract against `AccountsStore`. Measure resident
and cold loads, exact modification slots, logical block apply, dirty spill,
memory accounting, generation interference, and restart.

### Epoch benchmark

```text
fixed stake/vote account tape
  + epoch schedule and feature inputs
  -> bm-epoch stake cache / transition calculation
  -> exact stake snapshots, leaders, rewards, and artifact bytes
```

Measure cache updates, activation reductions, VAT selection, leader derivation,
artifact encoding, publication, restore, and retention. Validate exact outputs
and restart identity before reporting throughput. Do not instantiate replay,
SVM, shreds, the account store, or metrics serving.

### Oracle benchmark

Feed fixed computed hashes and normalized vote attestations against immutable
epoch snapshots. Measure tally and retention behavior while asserting exact
match, mismatch, pending, disagreement, and age-out outcomes. Do not instantiate
replay, SVM, shred ingestion, or persistence.

### Shred benchmark

```text
packets and repair responses
  -> bm-shred receive/FEC/window/selection
  -> ReplayBlock channel
  -> sink returns ReplayApplied
```

No store or SVM is needed.

### Correctness requirement

Production and benchmarks use the same component APIs. Benchmark-only
simplified execution paths are prohibited. Every fixture carries source/build
identity and validates exact outputs before throughput is reported.

## Migration plan

### Phase 0: characterize and freeze behavior

- Record clean and incremental package build times, test times, dependency-node
  counts, and test binary sizes.
- Add a deterministic selected-block tape around the current execution path.
- Canonicalize component checkpoint codecs before treating bytes as golden; until
  then compare decoded semantic state rather than randomized map/set order.
- Record per-slot bank hashes, canonical checkpoint bytes, successful votes,
  final account state, and exact terminal errors.
- Add direct characterization tests for SVM success, failed-execution rollback,
  fees-only rollback, writable prestate capture, and successful transaction
  indices.

Acceptance: no structural work starts without a golden comparison seam.

### Phase 1: add the ports-only surface

- Add replay-owned block, state, executor, checkpoint, error, and metric DTOs;
  add shared epoch DTOs to `bm-epoch`.
- Create `lib/epoch`; move the immutable stake record/context/catalog and the
  single duplicate-threshold cutoff helper out of `bm-shred`, preserving behavior
  while making `bm-epoch` a dependency leaf before `bm-svm` extraction.
- Add `ports` and `kernel` feature separation.
- Keep all current implementations and behavior temporarily.
- Prove a ports-only dependency tree excludes the kernel and SVM stack.

Acceptance: ports compile independently and no production behavior changes.

### Phase 2: extract the synchronous replay kernel

- Move the selected-block execution body out of `feed.rs` into
  a `ReplayKernel::execute_block` compatibility shell.
- Keep the existing concrete store and SVM path behind temporary in-crate
  adapters.
- Make production feed and `ReplayHarness` delegate to the same kernel.
- Pass caller-owned verification and execution pools.

This phase establishes one production API but preserves the then-current mutation
mechanism behind its adapter. It does not claim that child working state is yet
isolated from `OverlayStore`; that semantic cutover belongs to Phase 4.

Acceptance: golden outputs and failure behavior are unchanged at pool widths 1,
2, and production width.

### Phase 3: extract `bm-svm`

- Create `lib/svm`.
- Move callback, ALT loader, processor/runtime setup, transaction checks,
  execute-entry body, result normalization, and program-cache deployment.
- Implement `TransactionExecutor for SvmExecutor`.
- Keep replay scheduling and effect commitment unchanged.
- Wire `SvmExecutor` from ATC and delete forwarding wrappers after parity.

Acceptance: old and new entry effects, block state, and bank hashes match; focused
`bm-svm` tests and benchmark require no store, shred, or replay kernel.

### Phase 4: replay-owned current-slot state

- Introduce the replay current-slot overlay.
- Route executor reads through overlay-then-parent `AccountReader`.
- Produce one net block delta.
- Preserve commit-before-scheduler-release and first/last-write behavior.
- Keep every child-lineage mutation in private kernel working state until the
  complete transition is built, then call the temporary concrete state adapter's
  all-or-nothing logical apply before returning `AppliedBlock`.
- Make post-apply child installation infallible and make every execution/apply
  failure terminal for the kernel instance.
- Add `MemoryReplayState` for tests and benchmarks.

Acceptance: account read/write transcripts and bank hashes match the current
path under adverse execution completion orders; external state remains at the
parent during working-state execution, and kernel/state frontiers advance
together or neither advances.

### Phase 5: swap the store dependency edge

Perform this as one coherent change:

1. Move `OverlayStore` and `ReadCache` implementation into `bm-store` or replace
   them with the selected store design.
2. Remove `bm-store` from replay dependencies.
3. Add `bm-store -> bm-replay[ports]`.
4. Implement `ReplayState for AccountsStore`.
5. Add a direct production `bm-atc -> bm-store` dependency and stop using
   `bm-snapshot` as the runtime store namespace.
6. Move real store/replay integration tests to `bm-atc`.
7. Separate logical `apply_block` from generation publication.
8. Preserve exact account modification slots in base and delta reads so
   `VersionedAccount.modified_slot` is real rather than the global bank slot.
9. Replace the count-only flush queue with the one-executing/one-pending,
   coalescing publication link; keep its complete retained-memory envelope, hard
   dirty-suffix bound, and typed publisher failure explicit.

Acceptance: no Cargo cycle, focused store builds exclude SVM and replay kernel,
and memory/production state implementations produce identical replay outputs.

### Phase 6: replace the shred coupling with channels

- Move completion buffering, vote harvesting, fork choice, the 52% gate,
  window take/peek/prune, filter-root updates, and spool collection out of replay.
- Make the selection service the sole fork-choice writer; replace the shared
  mutex event bus with bounded verified-vote input and immutable repair views.
- Have `bm-shred` emit `ReplayBlock` and consume `ReplayApplied`.
- Make complete-block readiness level-triggered inside the shred component.
- Remove `bm-shred` from replay dependencies.
- Add `bm-shred -> bm-replay[ports]`.

Acceptance: dropped/coalesced internal completion notifications cannot strand an
authoritative complete block; selected-block and acknowledgement links pass
saturation, disconnect, and shutdown tests.

### Phase 7: complete `bm-epoch`

- Move the live stake cache, activation/VAT calculations, leader derivation, and
  generated artifact repository into the Phase-1 `bm-epoch` leaf.
- Keep `bm-epoch` free of every bm crate and `solana-ledger`; prove its focused
  dependency tree.
- Replace `EpochSource` with immutable `EpochExecutionData` and the two-step
  preflight/publication protocol.
- Move artifact publication calls, checkpoint-reference composition, catalog
  publication, and sigverify schedule installation to ATC-owned orchestration.
- Keep epoch runtime reconfiguration between blocks with no execution in flight;
  move pure reward calculation only when it returns ordered effects without
  applying account state.

Acceptance: deterministic N->N+1->restart->N+2 fixtures remain exact, including
active reward distribution and generated artifacts; no account mutation or
window take precedes required epoch publication; focused `bm-epoch` tests compile
no replay, SVM, store, shred, ledger, or snapshot implementation.

### Phase 8: extract `bm-oracle` and persistence orchestration

- Return computed bank hash and successful votes from the kernel.
- Move oracle tally, retention, statistics, and checkpoint codec into
  `bm-oracle`; feed it normalized votes plus immutable `bm-epoch` snapshots.
- Apply oracle reconciliation synchronously in ATC.
- Do not add an oracle worker or vote/hash channel.
- Compose independently owned checkpoint sections before publication.
- Keep executed, reconciled, state-applied, and durable frontiers separate.

Acceptance: a retroactive mismatch still refuses or poisons persistence exactly
as advertised; restart retains every required component checkpoint.

### Phase 9: simplify and delete transitional surfaces

Delete:

- old feed execution path;
- `ReplayHarness`;
- concrete store and shred imports from replay;
- `EpochSource`;
- shred-owned epoch stake contexts/catalog;
- binary-owned leader and epoch-artifact implementations;
- replay-owned oracle implementation;
- replay-owned persistence worker/cache exports;
- completion seed handoff;
- duplicate adapters and comparison seams;
- compatibility code not required by the clean cutover.

Acceptance: one production path remains and package dependency assertions pass.

### Phase 10: harden residual service lifecycle

After simplification exposes the remaining real service boundaries:

- make hidden long-lived execution caller-hostable;
- move material process resource, shutdown, and supervision decisions to
  `bm-atc`, leaving `bin/bm` as the OS shell;
- close residual startup rollback and ordered-shutdown gaps for required
  services.

Acceptance: required-service panic, error, and premature return remain fatal;
tests cover the residual startup, accepted-work, and shutdown risks of the
simplified production path.

This acceptance closes the componentized-replay structure and residual lifecycle
ownership only. It is not an acceptance gate for P0-3 transaction-admission
parity, P0-10 live block-identity evidence, live replay/reopen validation, the
process memory envelope, or branch promotion. Their requirements and current
disposition remain owned by [`PROGRESS.md`](../../PROGRESS.md); Phase 10 neither
duplicates nor advances them.

## Validation

### Package checks

```text
cargo check -p bm-replay --no-default-features --features ports
cargo test -p bm-replay
cargo test -p bm-store
cargo test -p bm-svm
cargo test -p bm-shred
cargo test -p bm-epoch
cargo test -p bm-oracle
cargo test -p bm-atc
cargo test -p bm-snapshot
cargo test --workspace
cargo tree -d
```

### Dependency assertions

- `bm-store` contains replay ports but not replay kernel dependencies,
  `bm-svm`, or `bm-shred`.
- `bm-shred` contains replay ports but not store or SVM implementation.
- `bm-svm` contains replay ports but not replay kernel, store, or shred.
- `bm-epoch` contains no other bm crate, `solana-ledger`, or direct
  `solana-svm`; its full transitive tree includes `solana-svm-transaction`.
- `bm-oracle` contains `bm-epoch` but not replay kernel, store, SVM, or shred.
- `bm-replay` contains no concrete implementation crate.
- `bm-atc` owns the selected production component dependencies and does not
  depend on `bin/bm` or process-global allocator, CLI, tracing-subscriber, or
  signal-registration facilities.
- `bin/bm` depends on `bm-atc`, not directly on selected bm implementation
  crates in the final graph.
- A focused `bm-store` or `bm-shred` check does not compile the concrete
  `solana-svm` or program-runtime implementation through replay ports, and the
  ports surface adds no bm-owned async runtime.

### Protocol correctness

- Exact parent/frontier refusal.
- Base and current-slot account visibility.
- Exact modification slots.
- Create/delete/recreate.
- First-write parent and last-write final capture.
- Scheduler output at widths 1, 2, and N.
- Success, failed-execution rollback, and fees-only rollback.
- Status-cache duplicate behavior.
- Blockhash and nonce windows.
- Straight-through versus restarted bank hashes.
- Internal child working state does not advance kernel or `ReplayState`
  frontiers; `execute_block` returns only after both advance or neither does.
- Epoch transition and active reward restart.
- Generated epoch artifact identity.
- Boundary preflight publishes required epoch state before window take/account
  mutation and preserves clean-halt versus fatal outcomes.
- Exact failure behavior for malformed blocks, account failures, and unsupported
  transitions.

### Component lifecycle and links

- Selected-block and verified-vote pressure, including retained-memory bounds.
- Live versus shutdown disconnect behavior where outcomes differ.
- Source retention until `ReplayApplied` and exact `BlockRef` acknowledgement.
- Completion notification loss with authoritative rescan.
- Required-service panic and premature return.
- Process-start SIGINT/SIGTERM registration in `bin/bm`, propagation through the
  caller-owned cancellation passed to ATC, and the same typed cleanup path for
  early bootstrap and steady-state signals.
- ATC partial-startup rollback, attributable required-service completion, and
  cancellation/join ownership without detached work.
- Publication coalescing, resource exhaustion, publisher death, and dirty-suffix
  backpressure.
- Accepted-work and final-publication shutdown ordering.

Instrument and test additional pressure details only where they are needed to
detect or distinguish these outcomes.

### Performance evidence

Record exact commit, binary, hardware, fixture/workload, slot range, duration,
pool widths, and correctness digest for every benchmark. Compare:

- focused package clean and incremental compile times;
- SVM prepare/check/load/execute/collect time;
- replay verify/schedule/commit/finalize time;
- epoch stake/activation/leader/artifact time;
- oracle tally/reconcile/retention time;
- store resident/cold/apply/generation behavior;
- shred receive/FEC/selection throughput;
- end-to-end replay rate and memory envelope.

## Risks and controls

| Risk | Control |
|---|---|
| Ports feature pulls heavy kernel dependencies | Make kernel-only dependencies optional; assert with `cargo tree` |
| Executor trait becomes a mirror of Agave internals | Expose only current call-site capabilities and one associated prepared type |
| Current-slot move changes visibility | Golden read/write transcripts and adverse completion-order tests |
| Internal execution accidentally exposes a partial child | Kernel-local working state; one `execute_block` transaction returns only after all-or-nothing apply and infallible child install |
| Program cache is recreated per block | Long-lived `SvmExecutor`; preserve processor/cache lineage |
| Feature configuration skews across callbacks/runtime | Build one immutable `EpochExecutionConfig` per epoch |
| Account error becomes absence | Typed/latching error path; discard all effects and halt |
| Status-cache omission is hidden by refactor | Treat status-cache parity as an explicit kernel acceptance gate |
| Shred channel retains unbounded blocks | Capacity one plus a complete retained-memory envelope; source retains authority |
| Acknowledgement prunes too early | Ack only after successful logical apply and synchronous fatal validation |
| Epoch artifact side effects race execution | Two-step preflight; no window take or account mutation before explicit ATC-owned publication completes |
| Shared epoch crate becomes a second replay kernel | Limit it to epoch stake/reward calculation, immutable contexts, leaders, and artifact durability; replay retains block ordering and account application |
| Epoch crate pulls ledger/RocksDB through `SlotPubkeys` | Own the equivalent map shape locally and assert the focused dependency tree |
| Oracle extraction changes fatal policy | Return typed reconciliation outcomes; ATC remains the sole store-poison/publication-refusal owner |
| Crate boundaries become request services | Restrict component traits to state and execution; keep epoch, oracle, and kernel orchestration synchronous |
| Shared fork-choice mutex remains an event bus | Give selection one writer, feed verified votes through a bounded port, and publish immutable repair views |
| Future speculation expands the committed store into fork MVCC | Keep `ReplayState` single-lineage; use bounded ephemeral overlays and independent kernel/runtime sessions |
| Publication queue repeats the observed OOM | One executing plus one coalescing pending candidate, admitted only within the complete memory envelope |
| Generic monomorphization moves codegen to binary | Measure package and downstream incremental builds; retain only two kernel generics |
| Refactor creates temporary cycles | Swap each Cargo edge atomically after generic adaptation |

## Final boundaries

- `bm-shred`: which complete block is offered next?
- `bm-epoch`: what validated epoch state, transition result, leader data, and
  durable generated artifact exist?
- `bm-svm`: what deterministic transaction effects does this prepared entry
  produce?
- `bm-store`: what parent account state exists, and how is a complete next state
  represented and recovered?
- `bm-replay`: what exact applied child state advances the one committed lineage
  after internally staging the offered block?
- `bm-oracle`: does stake-weighted vote evidence exactly reconcile a computed
  bank hash?
- `bm-atc`: how are components connected, scheduled, supervised, persisted, and
  observed under caller-owned cancellation?
- `bin/bm`: how are process-global OS concerns initialized, signals translated
  into caller-owned cancellation for ATC, and ATC's result mapped to final exit
  status?

This is the target architecture. Current completion, remaining adapters, and
cutover status are owned by [`PROGRESS.md`](../../PROGRESS.md).
