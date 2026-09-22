# Store working-set and coalescing baseline review

## Scope and identity

September 22 evidence/source review on clean `bm-store-audit` at
`8c415381b3d4654f46c341b692e4e44fa912c6f4`. Runtime source matches deployed BM
`42433355546b70e71ff6a16f339c2a9f85c79f5f`; subsequent changes concern reporting,
documentation and analyzer wording. Agave remains pinned to
`81df517003e157faf79b712424ba2c58550f4fd6`. No implementation or dependency changes
were made for this review.

This establishes an **audit/measurement baseline**, not RA-G acceptance or an
approved account design. [STATUS](../../STATUS.md#targets-to-meet) owns the active
next step and RA-G/RA-5 gates. An independently delegated read-only adversarial
review challenged the findings against source, callers and existing tests and
verified the native source pin. Tests were inspected, not rerun.

Primary captured evidence is the [P1 deployment/profile report](2026-09-22-p1-store-access/README.md)
and its [numeric summary](2026-09-22-p1-store-access/summary.json). Those artifacts
remain unchanged. The capture was repair-driven, before full replay alignment,
with no matched instrumentation-off comparison.

## Quantitative baseline and precision

The 45 deduplicated valid windows comprise 37 one-second, six ten-second and two
sixty-second observations. They have no captured loss/overflow/late-event fault.
The minute windows below overlap other tracks; sequence 4 predates capture start.
They must not be summed or treated as independent resamples of persistent keys.

| Sampled/scaled quantity | 60s sequence 4 | 60s sequence 5 |
|---|---:|---:|
| Distinct SVM keys | 119,744 | 110,592 |
| Latest SVM payload | 435.79 MiB | 413.68 MiB |
| Distinct root-attempt keys | 99,072 | 88,064 |
| Latest root-attempt payload | 314.49 MiB | 315.71 MiB |
| Latest root-attempt encoded records | 319.29 MiB | 320.33 MiB |
| Ideal omitted encoded bytes | 2,586.42 MiB | 1,772.88 MiB |
| Ideal encoded-byte reduction | 89.01% | 84.70% |
| All-three-scope union keys | 129,984 | 123,008 |

The union derives from shared-table selected-key counts 2,031 and 1,922 scaled by
64. It covers the observed scopes, not all account callers. Published per-scope
byte sums cannot recover union payload ownership: the same key may have different
versions, sizes and observation times across scopes.

Across captured one-second windows, latest SVM payload estimates range from
6.99 to 129.06 MiB; across ten-second windows, 91.87 to 356.58 MiB. These are demand
observations, not synchronized points on a cache-capacity curve. Per-key maximum
payload sums likewise do not measure simultaneous peak residency.

### What the ideal means

For sampled key `k`, let `T_k` be total attempted encoded bytes and `L_k` the last
observed action's encoded bytes. Live records encode `64 + data.len()` bytes;
deletes encode no record. The reported ideal is `64 * sum(T_k - L_k)`: bytes
omitted by retaining only the last action per key **inside that window, ignoring
semantic barriers**. The percentage is a ratio estimate.

This is a sampled estimate of a policy-specific ideal upper bound, **not a
statistical upper confidence bound**, eligible/successful writes, physical-I/O
savings or speedup. It is not a universal optimization bound: comparison with
pre-window state or coalescing across windows defines a different opportunity.
Required intermediate materialization reduces eligibility.

Under the independent Bernoulli-key model with `p = 1/64`, the plug-in cardinality
relative standard error is `sqrt((1-p)/n)`. For the latest 1/10/60-second SVM
sample counts 93/510/1,728, this is approximately 10.3%/4.4%/2.4%. These are
**cardinality-only model estimates**, not byte or ratio uncertainty. Persistent
hash selection is shared across scopes and windows; zero loss does not establish
sampling precision or independent resampling.

The published sums lack per-key second moments and covariance for useful
byte/ratio uncertainty estimation. A future specification should retain
`sum(T_k^2)`, `sum(L_k^2)` and `sum(T_k*L_k)`, or equivalent difference/total
moments, plus concentration diagnostics. Pooling windows would additionally
require accounting for shared-key covariance. Large-account and hot-key
concentration remain unknown; existing exports cannot reconstruct these moments.

## RAM interpretation and ownership

Neither roughly 414 MiB latest SVM payload nor roughly 320 MiB latest encoded
root values establishes a sufficient cache or write-back budget. Required memory
depends on:

- Active scratch and frozen-bank versions, historical preimages and absences.
- Distinct shared payload allocations and their capacity, not one copy per handle.
- Key/account headers, map capacity, tombstones and allocation overhead.
- Queued and in-flight request metadata, retained charges and encoding workspace.
- Read-cache lifetime and caller population, mmap/index residency, native execution,
  verification, shreds and other process state.

Source owners: [scratch/frozen views](../../lib/replay/src/observer.rs),
[overlay ownership and retained accounting](../../lib/replay/src/overlay.rs),
[read cache](../../lib/replay/src/read_cache.rs), and
[delta allocator](../../lib/store/src/delta.rs).

Preimages are captured at logical staging, before hot-state mutation. A saved
value may be shared across anchors in a staging call, while each anchor retains
its own entry/charge. Preserving logical staging preserves this work even if
physical writes are coalesced. Longer buffering may extend backing-allocation
lifetimes without making a new payload copy per pin.

The relevant incremental cost is **candidate minus baseline allocation lifetime
and charge lifetime**, including owners retained beyond their baseline release.
Track actual shared ownership separately from conservative retained-budget
charges. Budget affordability and physical RSS affordability are different tests.
The retained estimator explicitly allows overcounting shared data; the read-cache
occupancy is soft-watermark accounting, not allocator/RSS measurement.

The delta already frees/reuses replaced allocations. Avoiding repeated encoded
bytes therefore does not imply equal disk-capacity or device-write savings.

## Semantic eligibility audit

### Existing coalescing precedes the measurement

`SpeculativeScratch::try_stage_write` retains the last action per key, and frozen
`root_delta()` is a per-key map. `PendingSlot` also telescopes same-slot actions.
`ObserverRootWriter` submits the raw frozen delta for each authenticated bank in
the root path. Unchanged-value filtering for the hash fold is separate: a raw
delta is not necessarily limited to accounts whose bytes differ from their parent.

`flush_request` invokes access telemetry immediately before `commit_slot`, after
within-bank coalescing, at worker service rather than root staging. The observed
repetition therefore concerns cross-bank store attempts downstream of existing
coalescing. The existing `seal_emits_one_flush_per_slot_with_telescoped_writes`
regression establishes the current mechanism, not new savings or native parity.

### Missing evidence prevents an eligible percentage

`store_access::Event` contains key/hash, timestamp/order, scope and optional
payload length. It lacks bank/request identity, original modification slot,
enqueue/completion information, barrier position, resolving read version and
allocation ownership. Exported aggregates discard individual key histories.
Empty banks and barriers emit no account events.

`write A -> write B` and `write A -> required evidence drain -> write B` can
produce identical window totals with different eligibility. A frozen-ancestor
read and a current-root read can also look identical. Existing evidence cannot
reconstruct historical eligibility. A future analysis must separate potentially
eligible, known ineligible and unknown cases; unknown is not eligible.

### Obligations for any later approved design

| Obligation | Source-established consequence |
|---|---|
| Historical values and absences | Staging preserves preimages before mutation; write/delete/recreate cannot erase a pinned version or absence. |
| Original modification slots | `commit_slot(bank_slot, ...)` stamps every live record with that slot. Combining all survivors under the final bank's slot would mislabel keys last modified earlier. |
| Metadata consumers | Pinned Agave `svm/src/program_loader.rs` uses modification slots in program candidates and verified-program input identity. Modification slot is distinct from deployment/effective slot. Byte-identical rewrites are not automatically no-ops. |
| Complete-prefix reporting | Do not advertise completion beyond the fully represented logical prefix, including earlier-bank survivors and empty-bank progression. This does not require every intermediate physical record to exist. |
| Hot/cache handoff | `complete_flush` removes only entries matching the flushed slot and seeds the cache with that value; an earlier completion cannot retire a newer hot value. |
| Barriers and failure | Fatal-evidence drains, authority transfer and shutdown require preceding work complete. Actual errors remain fail-closed with poisoning and no false checkpoint success. |

Intervening reads neither automatically forbid nor authorize physical elision;
the required resolving version matters. Write-to-delete must preserve any final
tombstone needed to shadow the immutable base; delete-to-recreate must preserve
historical absence. Removing a physical operation need not reproduce a hypothetical
I/O failure on that eliminated operation, but must preserve actual failure and
completion guarantees.

Primary sources: [root submission and finish](../../lib/replay/src/observer_root.rs),
[pins, staging, queue, barriers and completion](../../lib/replay/src/overlay.rs),
[store application/persistence](../../lib/store/src/store.rs),
[record layout](../../lib/store/src/encode.rs),
[callback metadata](../../lib/replay/src/callback.rs), and
[raw scratch/hash fold](../../lib/replay/src/driver.rs).

### Completion is not per-slot fsync

Use three boundaries when interpreting this review or the earlier report:

1. **Staged/sealed:** overlay publication and submission to the flush worker.
2. **Store-applied:** worker mutations completed and `bank_slot` advanced.
3. **Clean-checkpoint persisted/reusable:** controlled shutdown persistence and
   marker publication completed successfully.

`commit_slot` marks dirty before mutation, applies individual deletes/writes and
advances the watermark after the loop. It is not an atomic rollback transaction
or per-slot fsync. Failure may leave a partial mutation; dirty-store refusal is
the safety boundary. `persist_state` separately flushes segments and publishes
the synced state/checkpoint and lifecycle markers. Earlier “durable write” wording
must not be read as successful per-slot crash-recoverable persistence.

## Existing pressure boundary before longer horizons

The flush channel holds 64 requests. Root application drains at backlog 8, checked
after submitting the root path. Eight is a drain trigger, not a strict outstanding
request maximum. Queue length excludes the in-flight request; existing stalled
worker tests explicitly cover an empty queue with unfinished work. Reservations
remain with requests until release, and budget refusal is an error rather than
automatic draining until enough space exists.

A 60-second measurement window is **not** a feasible 60-second buffering policy
under these rules. Delaying the worker encounters drain/backpressure; moving
requests into a private accumulator hides them from the existing backlog unless
the pressure contract changes. Such changes belong in the gated design decision.

The smaller measurement target is overlap among already-outstanding requests:
repeated bytes, supersession distance in time and bank count, banks per root
application, queue plus in-flight bytes/age, enqueue blocking, pressure drains and
retained headroom. Longer-horizon models must explicitly state their counterfactual
pressure policy rather than silently bypassing these constraints.

## Timestamped P1 follow-up observations

Read-only SSH inspection during this review verified at **09:24:02Z**:

- Clean `bm-store-audit` checkout at `4243335`; PID **1358666** in
  **`store-audit-run:1.1`**.
- `/proc/1358666/exe` and checkout `target/release/bm` SHA-256 both
  `763e625e013d09175847539230cd835d3bcbb91a3555c42050a1b76ee4b78988`.
- Same command-line paths/default flags as the deployment report; log
  `/home/bm/.blockmachine/logs/bm-20260922T085350Z.log`.

At approximately **09:24:30Z**, `/proc`, host memory and metric observations gave
RSS about **22.0 GiB**, anonymous RSS **8.33 GiB**, file RSS **13.68 GiB**, host
`MemAvailable` **19.15 GiB**, and read-cache accounted occupancy **1.85 GiB** of
the 4 GiB soft budget. At **09:25:49Z**, retained reservations were **3.93 GiB**
against 8 GiB, pending-write charges and queue backlog were zero, selected processed
slot was **449334699**, and lag was **3043**. Oracle accounting was:

`19,711 computed = 19,668 matched + 27 unreconciled + 16 pending`.

The observed process remained in phase 9, with zero mismatch, flush errors and
prefetch faults. At **09:26:14Z**, the process's tmux cgroup reported
`memory.current = 28858179584`, `memory.max = max`, and zero recorded OOM/OOM-kill
events. Cgroup memory covers a different population from process RSS.

These reads are not simultaneous, a new profiling window, a sustained-pressure
test or a minimum-RAM proof. They overlap accounting populations and must not be
summed. They are session observations, not entries in the original captured
summary. The later inspection did not independently re-establish direct-ingress
health; repair-driven attribution belongs to the original capture. No checkpoint
or reusable-store classification was attempted for the active run.

P1 was left running. No pull, build, profiling attach, stop, restart, store
mutation or A1 contact occurred. The delegated review made no host contact.

## Follow-up specification and validation boundary

The proposed bounded slice is specification-only:

1. Define lifecycle boundaries and ideal/potentially eligible/ineligible/unknown
   estimands, including empty banks and required drains.
2. Specify outstanding-request opportunity under existing pressure behavior first.
3. Specify minimal identity, slot, lifecycle, barrier and terminal-outcome correlation.
4. Specify baseline-relative allocation ownership, extended lifetimes and charges.
5. Specify per-key moments/concentration before assigning byte precision.
6. Only then model horizons with explicit byte/age limits and forced-drain rules.

The review recalculated summary arithmetic and inspected relevant current source,
callers and tests. No new implementation, runtime tests, matched-input experiment
or performance acceptance was performed. **Additional proven savings: none
established.** Semantic eligibility, sufficient RAM, instrumentation overhead,
store-specific physical I/O and end-to-end benefit remain open. RA-G and explicit
RA-5 design approval must precede account implementation; any approved trial must
include native differential validation. None of these gates is satisfied by this
baseline.
