# BlockMachine code design rulebook

> **Normative.** This document defines the engineering rules for BlockMachine
> code. It applies to new code and to existing code whose lifecycle, concurrency,
> persistence, protocol behavior, or public contract is substantially changed.
> Current conformance and migration work live in [`PROGRESS.md`](../../PROGRESS.md),
> especially Backlog #19 for service supervision. Existing code is evidence of
> the current implementation, not an automatic exception to these rules.

The words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** state
requirements. A MUST-level exception requires the exception record defined in
[Exceptions](#exceptions).

## Authority and scope

**GOV-1: One owner per fact.** Stable code-design policy lives here. Current
status lives in [`PROGRESS.md`](../../PROGRESS.md), mechanisms and operations in
[`CLAUDE.md`](../../CLAUDE.md), subsystem reasoning in `docs/design/`, external
background in `docs/reference/`, and evidence in `docs/reports/`. Link to the
owner instead of copying it. Discovery documents MAY carry a concise,
nonnormative summary with a direct link, but MUST NOT define a second set of
requirements.

**GOV-2: Classify the change first.** Every material change MUST be classified
before implementation because the fidelity and failure rules differ by class.

| Class | Examples | Design obligation |
|---|---|---|
| Protocol-facing | replay, feature activation, fees, rewards, sysvars, bank hash, shred validation | Reproduce the pinned Agave behavior exactly |
| bm-defined selection/trust policy | 52% no-Tower fork gate, trust/release frontiers | Preserve the explicit bm contract and never present it as Agave/Solana semantics |
| Runtime/storage infrastructure | services, channels, scheduling, caches, persistence, observability | Preserve protocol-visible bytes and ordering while using the simplest proven design |
| Product/transport | serving APIs, protobuf, Yellowstone, speculative consumers | Remain isolated from the core replay contract and define its own trust boundary |

Infrastructure MAY differ from Agave when the difference cannot alter
protocol-visible values, ordering, acceptance, or durability claims. An
explicit bm-defined policy boundary MAY choose which complete block enters
replay, but it MUST define and honestly name that local policy; protocol-facing
execution of the selected block remains exact. Outside such a declared boundary,
if separation from protocol behavior cannot be proved, treat the change as
protocol-facing.

**GOV-3: Rules follow behavior, not file boundaries.** Moving protocol logic
into an infrastructure crate does not relax fidelity. Moving an internal queue
into a protocol module does not make the queue an Agave port.

**GOV-4: Fix conflicts in the same change.** If code, a design document, or an
operational instruction conflicts with this rulebook, the implementing change
MUST either bring it into conformance or add a documented exception. Do not
leave two competing normative statements.

## Service architecture

A **service** is a long-lived activity whose lifetime spans multiple operations
or slots. A **worker** is an execution unit owned by a service or by a bounded
operation. The **composition root** is the process-level code that assembles
dependencies, channels, threads, shutdown, and supervision. A **port** is an
explicit input or output through which a service coordinates with another
component.

Services are classified as:

| Class | Meaning | Unexpected exit |
|---|---|---|
| Required | The process cannot satisfy its contract without it | Process-fatal |
| Degradable | A documented synchronous or reduced-capability path preserves correctness | Activate the fallback and report degradation |
| Scoped | Finite work owned and joined by one operation | Fail that operation |
| External | A dependency owns threads or process-global state that bm cannot directly host | Wrap, document, and monitor the available lifecycle |

**SVC-1: Constructors do not start long-lived work.** A constructor or `init`
MUST validate and acquire dependencies but MUST NOT spawn a long-lived thread,
register a process-global callback, or start an implicit background pool.

**SVC-2: Service execution is caller-hostable.** A bm-owned service MUST let its
caller host, cancel, and observe its long-lived work without relying on hidden
execution. The service owns its loop and local state; the caller owns where and
how it runs. A blocking `run` method is one suitable shape, not a required API.

**SVC-3: Dependencies and ports are complete.** Construction MUST receive all
durable dependencies. The execution entry point MUST receive all active
coordination ports and the shutdown mechanism. A service MUST NOT discover
mandatory peers through mutable globals or create an undisclosed side channel.

**SVC-4: The composition root owns execution policy.** The caller that composes
a long-lived service MUST control the execution resources, resource bounds,
shutdown, and supervision decisions that affect process behavior. This includes
dedicated long-lived pools; finite scoped work may use local resources when all
accepted work completes or is joined before return. A library MUST NOT hide
material process policy behind construction or an undisclosed spawn.

**SVC-5: Preserve attributable completion.** A supervisor MUST be able to
identify which required service exited, distinguish success, error, panic, and
intentional shutdown, and preserve the root cause. The hosting mechanism and
handle type are implementation choices; anonymous completion that erases these
outcomes is not acceptable.

**SVC-6: Supervise every required service.** The composition root MUST observe
panic, returned error, and premature clean return while the process is running.
Heartbeats and final shutdown joins do not satisfy supervision. A required
service that exits outside its documented shutdown or completion condition MUST
cause a coordinated nonzero process exit.

**SVC-7: Distinguish exit reasons.** Normal shutdown, finite completion,
operator-authorized scope limits, degraded fallback, and fatal failure MUST not
collapse into one boolean. An unexpected input disconnect is an error unless
the link contract declares it to be normal teardown.

**SVC-8: Startup is transactional.** Fallible initialization SHOULD complete
before dependent services start. Once startup creates live workers, every later
error path MUST cancel and join them before returning. Aggregate runtime handles
MUST provide rollback on partial startup; dropping a handle must not silently
detach required work.

**SVC-9: Shutdown preserves required outcomes.** The composition root MUST
define and enforce the ordering needed to stop new work, complete or abandon
accepted work under its contract, join required services, and publish durable
state where applicable. Correctness-sensitive ordering MUST be driven by
ownership or an explicit protocol, not by sleeps.

**SVC-10: Drop is a safety net, not the control plane.** Required shutdown and
error reporting MUST be explicit. `Drop` MAY request cancellation and join as a
last resort, but it MUST NOT be the only path that surfaces worker failure.
Remember that `process::exit`, aborts, and some fatal dependency behavior bypass
destructors.

**SVC-11: Cancellation is caller-owned.** A service MAY observe a caller-owned
exit token or shutdown receiver. It MUST NOT create a private process-lifetime
exit flag that its supervisor cannot trigger. Blocking waits MUST wake promptly
on shutdown without busy polling unless measured constraints justify it.

**SVC-12: Ownership transfer is explicit.** If a service crosses a phase
boundary, the handoff MUST leave exactly one owner responsible for cancellation,
supervision, completion, and outstanding work. Phase-local workers MUST be
completed or joined before their owner relinquishes the phase.

**SVC-14: Watchdogs are not supervision.** A timeout may bound an explicitly
authorized operation, but it MUST NOT mask worker death or manufacture a clean
exit. The automatic runtime watchdog remains prohibited unless the operator
explicitly authorizes a bounded run.

**SVC-15: Signals are installed at process start.** The composition root MUST
install SIGINT and SIGTERM handling before fallible bootstrap or worker startup.
An early signal follows the same typed cancellation and cleanup path as a signal
during steady state. Process-global signal facilities are wrapped and documented
as external lifecycle dependencies under `DEP-5`.

Illustrative shape, not a required set of concrete type names:

```rust
pub struct Service {
    dependency: Dependency,
}

pub struct Ports {
    pub inbox: Receiver<Input>,
    pub output: Sender<Output>,
}

pub enum ExitReason {
    Shutdown,
    Completed,
}

impl Service {
    pub fn init(dependency: Dependency) -> Result<Self> {
        Ok(Self { dependency })
    }

    pub fn run(self, ports: Ports, shutdown: Shutdown) -> Result<ExitReason> {
        let _ = (self, ports, shutdown);
        todo!("service event loop returns failures and intentional exits")
    }
}
```

`lib/snapshot/src/av.rs` plus the caller-owned thread in
`lib/snapshot/src/lib.rs::extract_attempt` is the closest current exemplar:
initialization is separate from `run`, the caller chooses the bounded channel
and thread, closes the producer, joins the worker, and preserves its typed root
cause. `bm_shred::spawn`, hidden constructor spawns, and anonymous aggregate
join sets are migration targets, not templates. Their current disposition is
owned by `PROGRESS.md` Backlog #19/P0-9.

## Links and channels

A **link** is any active producer-to-consumer coordination path: a channel,
queue, ring, callback stream, or shared work list. A shared snapshot or store is
state, not a link, unless writers use it to signal work.

**LNK-1: Active boundaries expose coordination outcomes.** Independently
scheduled services MUST coordinate through a boundary that makes ownership,
retained work, ordering, shutdown, and failure behavior reviewable. Typed
channels are often suitable, but are not required when another mechanism makes
the same outcomes explicit.

**LNK-2: Every link has a contract.** The code or its nearest design document
MUST state the producer and consumer plus the ordering, retention, overload,
disconnect, shutdown, and recovery behavior that affect correctness or
operations. Document capacity and observability where they are material to the
link's risk; omit inapplicable fields rather than inventing mechanisms.

**LNK-3: Retained work is bounded.** Production links MUST have a finite memory
and work envelope unless they satisfy the structural proof in `LNK-9`. For
variable-size messages, an item count is sufficient only when it also establishes
a credible byte envelope; the implementation need not use a separate byte-permit
mechanism.

**LNK-4: Delivery vocabulary.** These nonnormative labels are useful shorthand;
a link may use one, combine behaviors, or describe its outcomes directly:

| Class | Full-queue behavior | Suitable use |
|---|---|---|
| Reliable/backpressured | Producer blocks or awaits capacity | Every item is required and slowing the producer is safe |
| Lossy drop-new | Reject the arriving item | Old queued work is more valuable and loss is recoverable |
| Lossy evict-old | Remove oldest, admit newest | Freshness dominates and loss is recoverable |
| Coalescing/latest-value | Replace equivalent pending state | Consumers need the newest state, not every transition |
| Fallback-inline | Producer performs the work synchronously | Offload is optional and correctness survives worker loss |
| Fatal-on-overflow | Report failure and begin fatal shutdown | Overflow proves a violated invariant and no recovery exists |

**LNK-5: Loss is never implicit.** Lossy links MUST make loss visible enough to
detect contract failure and describe how correctness recovers. Distinguish loss
reasons when they require different responses; an API result that conflates
operationally distinct failure paths is insufficient.

**LNK-6: Notifications are not authority.** A lossy or coalescing message MAY
wake a consumer, but MUST NOT be the sole record that required work exists. The
consumer must be able to rescan an authoritative bounded source or retry from a
named recovery source. This rule directly governs the complete-slot readiness
work tracked as P0-7.

**LNK-7: Ordering is deliberate.** FIFO, per-key order, monotone state, and
unordered delivery are different contracts. If correctness requires order, the
link and all fallback paths MUST preserve it. If only per-key order matters,
state that explicitly.

**LNK-8: Disconnect is protocol.** Sender drop and receiver drop MUST each have
a declared meaning: normal drain, phase handoff, degraded fallback, retry, or
fatal service loss. Holding spare sender clones merely to suppress disconnect is
prohibited unless the clone has a documented owner and shutdown role.

**LNK-9: Unbounded links require a proof.** An unbounded channel is allowed only
when structural constraints establish a small finite maximum independent of
runtime duration or input rate. Record that maximum and why producers cannot
outrun consumers. "Messages are small" and "the consumer is normally faster"
are not proofs.

**LNK-10: Capacity follows the resource envelope.** A link's retained-work limit
MUST be justified against credible bursts, recovery behavior, producer/consumer
progress, and process resources as applicable. The composition root remains
accountable for process-level bounds. Protocol constants copied from Agave still
require a bm memory-envelope check.

**LNK-11: Link health is observable.** Long-lived links MUST expose enough
telemetry or diagnostics to detect sustained pressure, loss, disconnect, and
stalled progress in proportion to operational risk. No fixed metric set is
required; byte occupancy, blocked time, age, or high-water state are used when
they materially improve detection or diagnosis.

**LNK-12: Shutdown preserves link semantics.** Shutdown MUST close producers in
an order that lets reliable consumers drain. A lossy ingress MAY stop accepting
new work immediately, but already accepted correctness-critical work follows its
normal delivery contract unless the crash contract says otherwise.

This optional template can help when introducing or materially changing a link;
include only fields relevant to its contract:

| Field | Possible answer |
|---|---|
| Producer | Service and thread/pool |
| Consumer | Service and thread/pool |
| Item | Type plus maximum or budgeted bytes |
| Capacity | Items and bytes, with derivation |
| Ordering | FIFO, per-key, monotone, or unordered |
| Delivery | `LNK-4` shorthand or direct outcome description |
| Overflow | Block, drop, evict, coalesce, fallback, or fatal |
| Disconnect | Meaning of sender and receiver loss |
| Recovery | Authoritative rescan/retry source, or none |
| Metrics | Depth/bytes, pressure, loss, disconnect, stale age |

## Shared state and ownership

**STA-1: Shared mutation is not the default event bus.** Do not coordinate
services by having both sides mutate and poll an `Arc<Mutex<_>>` when an explicit
link can express the work and backpressure.

**STA-2: One writer is preferred.** Mutable state SHOULD have one logical writer
with readers using messages, immutable snapshots, or read-only views. If several
writers are required, document conflict resolution and the invariant that makes
their interleavings safe.

**STA-3: Lock scope is bounded.** Never hold a shared lock across disk or network
I/O, channel blocking, thread join, expensive full-state scans, or user/dependency
callbacks unless a written correctness proof requires it. Measure hot-lock hold
time when contention can affect replay throughput.

**STA-4: Snapshot publication is atomic.** Immutable or copy-on-write snapshots
MAY cross service boundaries when readers need coherent point-in-time state.
Publication MUST be atomic, old readers MUST remain valid, and retention MUST be
bounded.

**STA-5: Atomics carry narrow state.** Atomics MAY carry telemetry, monotone
frontiers, latest-value hints, and caller-owned shutdown flags. They MUST define
ordering requirements and stale-value behavior. A latest-value atomic is not a
substitute for a required event stream.

**STA-6: Shared stores need an ownership model.** Read-heavy stores MAY be shared
when mutation, publication, snapshots, and reclamation have explicit owners.
Hot concurrent components such as `ShredWindow` are allowed when their design
documents the authoritative state, writer rules, lock boundaries, memory/disk
envelope, and recovery behavior.

**STA-7: Runtime-growing collections are bounded.** Collections whose contents
can grow with external input or runtime duration MUST have a finite envelope and
a retention or rejection rule. Progress-dependent pruning must account for a
stalled frontier. Fixed, input-independent collections do not need ceremonial
pruning policy or size metrics.

## Protocol fidelity

**FID-1: Read the pinned Agave source first.** Protocol-facing work MUST identify
the pinned Agave implementation before design or code changes. The port MUST cite
Agave `file:line` or an equivalently stable symbol plus pinned revision context.

**FID-2: Reproduce exact behavior.** Match constants, integer widths, order of
operations, serialization, account selection, feature gates, errors, and side
effects. Do not approximate, simplify, or improve protocol behavior based on
intuition.

**FID-3: Use real values only.** Values passed into replay or the SVM MUST be the
real protocol values. Placeholders, guessed values, zero stand-ins,
`unwrap_or_default`, and broad `Default::default` construction are prohibited
unless the default is exactly the protocol-defined value and the code says why.

**FID-4: Match failure semantics too.** If Agave aborts, asserts, rejects, burns,
or skips, bm MUST reproduce that outcome at the corresponding boundary. A
log-and-continue path is not safer when the reference halts; a new halt is not
more faithful when the reference deliberately warns and continues.

**FID-5: Assert internal protocol invariants.** Invariants that Agave treats as
impossible SHOULD use equally strong assertions. Do not convert a protocol
invariant into a tolerant fallback. Untrusted input is still validated at its
boundary and returned as a typed error where the protocol does so.

**FID-6: Separate infrastructure freedom from protocol output.** bm-owned
storage, scheduling, and caching MAY use different mechanisms only with a proof
that protocol-visible bytes, ordering, acceptance, and failure behavior remain
identical. Tests MUST cover the boundary where infrastructure output becomes
protocol input.

**FID-7: Performance does not waive fidelity.** Prefer performance mechanisms
Agave actually ships. Any bm-specific optimization must preserve exact behavior
and keep a simple comparison or fallback path long enough to validate it.

**FID-8: Trust claims name their frontier.** `executed`, `fork-gated`,
`oracle-reconciled`, and `durable` are not synonyms. `mismatched=0` always means
among oracle-reconciled slots on the cited build and run. Do not call a highest
observed value contiguous unless continuity is proved.

**FID-9: Preserve intentional bm policy boundaries.** bm's no-Tower 52%
duplicate-confirmation latch is an explicit local chain-selection policy, not a
verbatim Agave fork-choice or Solana commitment implementation. Changes to that
gate follow its bm design, tests, and current gap register and MUST retain the
distinction in names and claims. Once it selects a block for replay, execution
and protocol-visible state follow `FID-1` through `FID-7` exactly.

## Failure semantics

**ERR-1: Classify failures at design time.** Every fallible boundary MUST map
failures into one of these outcomes:

| Outcome | Meaning | Required response |
|---|---|---|
| Invalid external input | Caller, network, disk image, or CLI violated a contract | Reject with context; do not poison internal state |
| Retryable operation | A named, bounded retry can replay from authoritative state | Retry under an explicit budget and expose attempts |
| Degraded service | A documented fallback preserves correctness | Activate fallback and expose degraded mode |
| Clean scope halt | An intentional unsupported/authorized boundary was reached before mutation | Drain and exit zero with an explicit reason |
| Fatal process failure | Correctness, required liveness, or durability can no longer be guaranteed | Coordinate shutdown and exit nonzero |
| Internal invariant violation | bm or pinned dependency violated an impossible condition | Fail loud; never continue with guessed state |

**ERR-2: Required work never fails silently.** Logging and continuing is allowed
only when the reference protocol does so or a documented degraded path preserves
correctness. Required worker death, unrecoverable persistence failure, and
protocol divergence are fatal. Discarding an invalid unclean derived generation
under the explicit `DUR-3`/`DUR-7` rebuild contract is recovery from the last
valid authority, not continuation after an unrecoverable persistence failure.

**ERR-3: Catch panics only to contain them.** A panic boundary MAY convert an
unwind into a typed fatal result so other services can drain. It MUST NOT skip
the failed item and resume required protocol work. Degradable workers may switch
to their documented fallback.

**ERR-4: Preserve the root cause.** When a consumer dies and causes a producer
send error, surface the consumer's error first. Add operation, slot, path, peer,
and service context without replacing the underlying cause.

**ERR-5: Retry requires idempotence and a budget.** A retry loop MUST name the
authoritative source, prove cleanup or idempotence, bound attempts/time/bytes,
and report terminal exhaustion. Reconnecting to a different source is not useful
if a local invariant such as disk-full remains broken.

**ERR-6: `process::exit` belongs at the final root.** Libraries and services
return typed failures. The composition root decides the final exit code only
after required drain/persistence decisions. If a dependency can terminate the
process internally, record it as an external-service exception.

## Durability and recovery

**DUR-1: Name applicable frontiers.** Designs involving replay or persistence
MUST identify each frontier they create or consume, the allowed ordering between
those frontiers, and any important gaps. Metrics, logs, APIs, and claims MUST use
the same names. A component need not define frontiers outside its responsibility.

**DUR-2: Publish atomically.** A durable slot or generation MUST become visible
only after all state it references is complete and validated. Build temporary
state privately, sync in the required order, and atomically publish the final
reference.

**DUR-3: State one crash contract.** Each mutable store MUST define what clean
restart, process crash, machine crash, partial write, and corruption do. Recovery
MUST never infer success from file presence alone.

**DUR-4: Persistence is transactional at its advertised unit.** If the unit is a
slot, either all writes, deletes, checkpoint state, and frontier metadata for the
slot publish or none do. Reserve and validate before publication; partial state
must not become readable as committed state.

**DUR-5: Checkpoints are self-describing.** Durable envelopes MUST carry schema
version, identity, generation/frontier, and integrity checks appropriate to the
threat model. Restore MUST validate cross-file references before exposing state.

**DUR-6: Drain order is part of the format contract.** When queued writes own
durability, shutdown MUST first stop producers at a valid boundary, then close
senders, drain and join writers, publish the final generation, and only then
report clean success.

**DUR-7: Persistence failures preserve authority.** Failure handling MUST account
for whether the affected bytes are authoritative state, a published reference,
or rebuildable derived state. ENOSPC, short writes, sync/rename failure, worker
panic, clean authoritative-state corruption, and identity mismatch MUST
propagate to a nonzero exit. A checksum-invalid or incomplete **unclean derived
generation** MAY be discarded only when `DUR-3` defines a safe rebuild from an
intact authority; that rebuild is visible and is not called a resume. Otherwise
preserve the last known-valid generation or mark/poison state and exit nonzero.

**DUR-8: Recovery behavior is tested, not inferred.** Tests MUST distinguish the
crash states and failure boundaries that can produce different recovery outcomes,
with depth proportional to authority and data-loss risk. Authoritative mutable
stores require strong coverage of publication interruption, write/sync failure,
corruption or truncation, identity/generation mismatch, queued-work disposition,
and clean versus unclean reopen. Rebuildable derived data may use a narrower
matrix when its rebuild authority and refusal behavior are proven.

## Resource and performance design

**RES-1: Material resources have an envelope.** Account for resources that can
grow with runtime/input or materially affect the process budget, including
retained payloads, caches/state, execution resources, mmap/page-table cost, and
disk spill as applicable. State steady-state and credible burst usage at the
precision needed to show the process envelope holds.

**RES-2: Bounds match payload risk.** An item count does not establish a memory
bound when retained items vary materially in size. Variable-size queues,
snapshots, and batches MUST have a credible byte envelope and SHOULD enforce it
directly when input can otherwise exceed the process budget; fixed-size or
otherwise tightly bounded items need no duplicate byte accounting.

**RES-3: Backlogs cannot depend on eventual progress.** If pruning requires a
frontier to advance, define the stalled-frontier bound or fail/degrade before the
process exceeds its memory/disk envelope.

**PERF-1: Measure before material redesign.** A performance change that
materially redesigns execution, storage, or resource behavior MUST name the
observed bottleneck, representative workload, baseline, and acceptance criterion,
with hardware and metrics recorded when they affect the conclusion. Small local
improvements need evidence proportionate to regression risk.

**PERF-2: Keep the hot path bounded.** Avoid full-state scans, global sorts,
blocking disk access, per-event registry lookup, allocation churn, and long
critical sections on replay/ingest hot paths. Move bounded auxiliary work off the
path only when its fallback and queue contract are explicit.

**PERF-3: Concurrency follows ownership.** Thread count, names, affinity, pool
size, and queue placement are part of architecture. The composition root MUST be
able to reason about the total CPU and memory footprint. Busy polling or CPU
pinning requires measured justification and an operational configuration.

**PERF-4: Preserve a correctness oracle.** Optimized protocol code needs a
deterministic reference, golden output, or A/B seam that detects semantic drift.
Remove the comparison path only after evidence is recorded and regression tests
own the result.

**PERF-5: Soak evidence is qualified.** Throughput claims cite exact commit,
binary, hardware, ingress, slot range, duration, and fidelity counters. A short
peak is not a sustained result; absence of observed pressure is not a hard bound.

## Observability

**OBS-1: Observe contracts, not implementation trivia.** Metrics and logs SHOULD
answer whether services are alive, links are pressured, correctness frontiers
advance, recovery is operating, and resource envelopes hold.

**OBS-2: Required services expose lifecycle.** Required-service observability
MUST make unexpected exit and the final lifecycle outcome diagnosable, including
degradation or fatal failure where those outcomes exist. Emit start, stop,
heartbeat, or panic-specific signals only where they add operational value. A
heartbeat MAY diagnose hangs but does not replace typed supervision. Link
observability follows `LNK-11`.

**OBS-4: Fatal signals survive shutdown.** Set fatal metrics at detection time
and flush terminal counters before process exit when safe. Do not rely on a
future periodic scrape update after the failing service has stopped.

**OBS-5: Hot-path metrics are cheap.** Resolve metric handles outside per-item
loops, use uncontended atomic updates where appropriate, and aggregate at a
bounded cadence. Instrumentation MUST NOT add an unbounded queue or hidden async
runtime.

**OBS-6: Gauges preserve meaning.** Do not subtract asynchronously produced slot
gauges as if they were one aligned sample. Name latest-value, highest-observed,
and contiguous frontiers accurately.

## Dependencies and boundaries

**DEP-1: Inspect before adding.** Read the pinned Agave source and run dependency
tree analysis before introducing a crate. Reuse the workspace's selected stack
and types across the SVM boundary.

**DEP-2: Avoid duplicate protocol stacks.** Do not add a `solana-*` or
`agave-*` version that creates a second incompatible stack. `cargo tree -d` and
the pin rationale in `Cargo.toml` are required checks for dependency changes.

**DEP-3: Preserve required forks and pins.** The Agave shred export patch and
single RocksDB resolution are deliberate. Changes follow the runbook in
`docs/design/agave-4.1-migration.md`; do not remove or independently bump them.

**DEP-4: Keep the core synchronous and product-neutral.** Do not add serving,
protobuf code generation, or an async runtime to the core workspace. A future
product branch MUST isolate transport dependencies and may not weaken replay,
durability, or trust-frontier contracts.

**DEP-5: External ownership is explicit.** Third-party services or
process-global facilities that hide threads MUST be wrapped at the composition
root. Document startup side effects, available shutdown/join controls, panic or
process-exit behavior, and the monitoring that compensates for missing handles.

**DEP-6: No speculative dependency or abstraction.** Add a crate, trait, generic
layer, or compatibility shim only for a concrete current requirement. Prefer the
smallest design that exposes ownership and preserves fidelity.

## Safety and trust boundaries

**SAF-1: Minimize and explain `unsafe`.** Every `unsafe` block or function MUST
have an adjacent `SAFETY` comment that states the caller obligations and the
proven lifetime, aliasing, alignment, initialization, and ownership invariants.
Safe code around it MUST make those invariants difficult to violate.

**SAF-2: `Send` and `Sync` require a concurrency proof.** An unsafe `Send` or
`Sync` implementation MUST document every mutable field, publication edge,
reader/writer rule, reclamation lifetime, and memory ordering that makes sharing
sound. It requires focused review and adverse-schedule tests; a type compiling
across threads is not a proof.

**SAF-3: Declare trust at every external boundary.** Network data, snapshots,
manifests, local archives, persisted state, CLI paths, dependency callbacks, and
product consumers MUST be classified as untrusted, authenticated, integrity-
checked, or explicitly trusted. State exactly where trust is established and do
not describe trusted-but-unverified input as verified. Current gaps remain owned
by `PROGRESS.md`, including P0-5 snapshot trust.

**SAF-4: Incremental parsing stays bounded.** Incrementally parsed untrusted input
MUST validate applicable lengths, counts, expansion, nesting, path scope, and
cumulative work before each allocation, disk growth, or publication can exceed
its envelope. Signatures, identities, checksums, and structural invariants are
checked before their data crosses the corresponding trust boundary.

**SAF-5: Secrets have narrow scope.** Identity keys and other sensitive material
MUST NOT enter logs, metrics, error strings, reports, or general-purpose caches.
Pass the least authority needed and do not persist secret material unless a
documented format and operational requirement demand it.

**SAF-6: Partial validation never becomes authority.** Failed or interrupted
validation leaves no state that a later run can mistake for complete. Temporary
paths, generation markers, atomic publication, and cleanup follow the same crash
contract as durable replay state.

## Testing and validation

**TST-1: Deterministic tests precede soaks.** Unit and integration tests MUST own
known invariants and failure paths before expensive host validation. A soak does
not replace a deterministic regression test.

**TST-2: Service tests exercise lifecycle risk.** Required-service tests MUST
prove unexpected exit is supervised and shutdown preserves accepted-work and
durability contracts. Add startup rollback, panic, wakeup, drain, join, or
handoff cases where those mechanisms create distinct outcomes or material risk.

**TST-3: Link tests exercise material contract outcomes.** Test ordering,
overload, disconnect, recovery, shutdown, and observability cases in proportion
to the link's correctness and resource risk. Lossy notification tests MUST prove
the authoritative source still makes progress.

**TST-4: Protocol tests compare exact output.** Use pinned Agave fixtures,
verbatim expected bytes, bank hashes, account states, or a deterministic
straight-through/restart comparison. Assert failure semantics as well as success.

**TST-5: Persistence tests inject faults.** Follow `DUR-8`; include process-level
exit status when a failure is required to be fatal.

**TST-6: Concurrency tests target credible adverse schedules.** Exercise the
saturation, stalls, worker death, lock failure, slow dependency, and shutdown
races that can violate the component's actual invariants. Coverage depth follows
consequence and likelihood; a fast-path-only test does not prove a risky
concurrent boundary.

**TST-7: Evidence language stays scoped.** Record exact code, binary, hardware,
configuration, ingress, duration, and slot range. Report computed, reconciled,
matched, mismatched, pending, and aged-out counts rather than only
`mismatched=0`.

## Documentation and code shape

**DOC-1: Stable policy lives here.** Subsystem documents explain local design,
proofs, exceptions, rollout, and historical decisions; they link to rule IDs
instead of restating general policy. README and session-entry documents MAY keep
a concise public/discovery summary when they identify this rulebook as normative.

**DOC-2: Update changed truth in the same change.** A change that alters actual
status, an owned contract, an accepted decision, or recorded evidence updates its
single owner and prepends the required one-line `docs/reports/changelog.md` entry
in the same change-set. Changes that alter current status also update
`PROGRESS.md`; routine edits that change none of these truths do not manufacture
status churn.

**DOC-3: Evidence is immutable.** Dated reports under `docs/reports/` are not
rewritten. Corrections use prepend-only banners. The changelog is the mutable
newest-first index.

**DOC-4: Comments explain why.** Comments document invariants, ownership,
ordering, protocol citations, workarounds, and surprising constraints. Do not
paraphrase the next line of code.

**DOC-5: Validate at boundaries.** CLI, network, disk, and dependency inputs get
typed validation and context. Internal code relies on established invariants and
fails loud when they are violated; do not add branches for impossible states
without evidence they are possible.

**DOC-6: Names carry semantics.** Types, metrics, and APIs MUST distinguish
notifications from authority, latest values from contiguous frontiers, clean
halts from fatal failures, and protocol commitment from bm-local classifications.

**DOC-7: Designs cover applicable operational concerns.** A design that adds or
materially changes a service, link, resource envelope, or durable format MUST
address the shutdown, failure, observability, capacity, migration, and validation
concerns that affect its operation. Concerns that do not apply may be omitted;
happy-path data flow alone is insufficient when operational risks remain.

## Exceptions

**EXC-1: Exceptions are narrow and reviewable.** A MUST-level exception records
the rule, scope, concrete reason, safety argument, and owner. The remaining
fields are required only when the exception implicates that concern; temporary
exceptions also record a removal condition:

| Field | Content when applicable |
|---|---|
| Rule | Exact rule ID being waived |
| Scope | Files, services, links, and lifetime |
| Reason | Concrete constraint, not convenience |
| Safety | Why correctness and fidelity still hold |
| Bound | Memory, time, retries, and retained state affected by the waiver |
| Failure | Relevant overflow, disconnect, panic, and shutdown behavior |
| Evidence | Tests, metrics, or validation proportionate to risk |
| Owner | Design document, plus `PROGRESS.md` item if temporary |
| Removal | Trigger or condition for deleting a temporary exception |

**EXC-2: Approved shapes are not blanket exemptions.** The following patterns
may satisfy the rules when their local contracts are documented:

- Immutable or copy-on-write snapshots with atomic publication and bounded
  retention.
- Telemetry, monotone-frontier, latest-value, and caller-owned shutdown atomics.
- Read-heavy shared stores with explicit writer, publication, and reclamation
  ownership.
- Documented hot concurrent components such as `ShredWindow` whose authority and
  resource envelope cannot be represented as a simple stream.
- Degradable offload workers with an automatic correctness-preserving inline
  fallback.
- Finite scoped pools and structurally finite unbounded result channels whose
  maximum outstanding work is proved.
- External dependency services whose hidden threads cannot be hosted directly,
  wrapped and monitored per `DEP-5`.

**EXC-3: Existing code is not an exception record.** A hidden spawn, unbounded
channel, unsupervised worker, or shared mutex already in the tree remains debt
unless it independently satisfies these rules or has an `EXC-1` record. New code
MUST NOT copy it merely for consistency.

## Review checklist

Every material change should answer these before approval:

- **Scope:** Is the change protocol-facing, bm-defined selection/trust policy, infrastructure, or product/transport?
- **Fidelity:** For protocol work, what pinned Agave source governs it? For bm-defined policy, what local specification and semantic distinction govern it?
- **Ownership:** Who constructs, runs, supervises, stops, and joins each service?
- **Lifecycle:** Are startup rollback, phase handoff, shutdown order, and exit reasons explicit?
- **Links:** Does every link have the applicable `LNK-2` contract and describe its delivery outcomes, using or combining `LNK-4` labels where useful?
- **Authority:** Can any lossy notification strand required work, or can the consumer rescan?
- **Bounds:** What are the item, byte, thread, memory, disk, and stalled-progress envelopes?
- **Failure:** Which outcomes retry, degrade, clean-halt, or terminate nonzero?
- **Durability:** What publishes atomically, and what does every crash point restore?
- **Observability:** Can operators distinguish pressure, loss, stale state, worker death, and fatal shutdown?
- **Dependencies:** Does the change preserve the single Agave stack and core/product boundary?
- **Safety:** Are every `unsafe` invariant and cross-thread soundness proof explicit?
- **Trust:** Which inputs are trusted, authenticated, integrity-checked, or untrusted, and where is that established?
- **Tests:** Are saturation, disconnect, panic, fault injection, and exact output covered deterministically?
- **Documentation:** Were the single fact owners and changelog updated without rewriting evidence?
- **Exception:** If a MUST is waived, is the complete `EXC-1` record present?
