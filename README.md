# BM: A focused replayer

**How small can a useful Solana replayer get?**

BM is a research experiment in making replay small enough to scale horizontally:
get from a peer-discovered snapshot to the live tip quickly, reduce memory
pressure, and remove everything that does not help replay or serve its state.

The aim is a sub-30-minute snapshot-to-tip startup and a focused read layer built
around shreds, local SVM execution, and custom fanout. The repository contains the
implementation, mainnet experiments, profiling artifacts, and findings—including
the approaches that did not work.

**v0.1 is pre-Alpenglow research, tested on mainnet in the Tower era.** It uses a
pinned Agave fork and is not compatible with today's Alpenglow mainnet. Results
below describe their recorded revisions and conditions.

## Who this is for

- **Validator operators** exploring separate read-serving instances fed by
  forwarded shreds, keeping public query workloads off their validator.
- **Shred subscribers** who want locally replayed account state and a bank-facing
  interface for their applications.
- **Infrastructure builders** who want custom RPC, streaming, or other fanout
  over a focused replay substrate.

The idea is to separate validation, replay, and serving so the read layer can
scale independently. Horizontal scaling is the motivation; the reports measure
individual replay instances, not a distributed read-serving deployment.

## Four areas of research

### Bootstrap: snapshot to replay

Peer discovery, parallel downloading, and streaming extraction overlap work
instead of first landing a compressed snapshot archive. Capturing the manifest
mid-stream lets leader-map preparation and shred intake start while the account
image is still being built. Snapshot verification then checks the image before
replay begins.

Recent fresh runs reached the bank-hash self-check in **19m53s and 20m25s**.
That is verified bootstrap, not time to the live tip. A historical
confirmation-gated run reached near-tip replay from wiped disk in approximately
20 minutes. These are different experiments, not a universal startup guarantee.

[Recent bootstrap findings](docs/reports/2026-09-13-fresh-replay/README.md) ·
[Historical cold-to-tip run](docs/reports/2026-07-03-jito-cold-start-bounded-delta.md) ·
[Verification locality failure and fix](docs/reports/2026-09-10-base-fold-verify-wedge.md)

### bm-store: keep only the state replay needs

A single-version **rooted backing store** combines mmap snapshot append-vecs,
sharded account-location indices, and a reusable slab/free-list delta. Retained
fork versions and bank-pinned views live above that store. The design explores
less in-memory indexing and fewer storage mechanisms while preserving the state
needed for replay.

The experiments follow the real costs: page faults, cache ownership, retained
preimages, root publication, and repeated writes. An opt-in RAM-first buffer
elided **97.43% of encoded writeback bytes** in one bounded live run, but cold
pressure made the synthetic drain-inclusive workload **22.07% slower**. Neither
result establishes a general replay speedup or whole-process memory saving.

[Store and overlay architecture](docs/architecture.md) ·
[RAM-first findings](docs/reports/2026-09-22-ram-first-store-experiment.md) ·
[Eviction-pressure counterexample](docs/reports/2026-09-22-d1-turbine-ram-profile.md)

The separate [`v0.1-gpa` branch](https://github.com/BlockMachineHQ/prototype/tree/v0.1-gpa)
explores indexed `getProgramAccounts` enumeration and merge-time owner-index
construction. It has a different storage schema and scan semantics; it is not
part of the v0.1 serving surface.

### bm-spool: collect shreds while bootstrapping

Bootstrap and live intake run concurrently. A frontier-aware window keeps nearby
shreds resident and spills farther-ahead payloads to disk, then hands that intake
state into replay. Repair fills gaps. This is temporary replay buffering, not an
archival blockstore.

The reports cover both recovery and the failure modes at this handoff—including
a spool admission floor that accidentally excluded the very slots needed to
bridge the snapshot to live intake.

[Spool handoff findings](docs/reports/2026-09-07-spool-floor-fix.md) ·
[Latest live intake profile](docs/reports/2026-09-25-a1-repair-live-intake-profile.md) ·
[Repair-lock experiment](docs/reports/2026-10-14-repair-window-lock-scope.md)

### bm-fanout: one bank-facing boundary, multiple serving approaches

Bank-reader traits and immutable bank selections let serving plugins query a
pinned state instead of reading an advancing mutable store. The repository
includes JSON-RPC and a Yellowstone-shaped gRPC subset, illustrating different
fanout approaches over that boundary.

Account streams publish rooted net slot changes, not per-transaction updates.
The implemented API surface and commitment distinctions are documented explicitly.

[Serving interfaces](docs/serving.md) ·
[Bank interface](lib/bridge/src/bank.rs) ·
[Architecture](docs/architecture.md)

## What the runs showed

Recent multi-fork results are the starting point; earlier confirmation-gated
experiments remain part of the research history.

| Experiment | Finding | Scope |
|---|---|---|
| [September 13 bootstrap](docs/reports/2026-09-13-fresh-replay/README.md) | Approximately 20 minutes to bank-hash self-check on two hosts; both subsequently outran observed tip in the first paired five-minute window | Different snapshot inputs and configurations; early catch-up evidence |
| [September 20 catch-up](docs/reports/2026-09-20-a1-p1-direct-ingress-baseline.md) | P1 closed lag from 2,356 to 1,257 over approximately 13 minutes | Bounded slot advancement, not sustained throughput across all workloads |
| [September 15 tip tracking](docs/reports/2026-09-15-p1-tip-hold-772ea5e.md) | Closed an approximately 11.7k-slot gap, then tracked near tip for 1h49m | Heavier workload subsequently increased lag |
| [September 25 intake](docs/reports/2026-09-25-a1-repair-live-intake-profile.md) | 111 successful advances in 30.041 seconds; recorded accounting reached 490,570 reconciled matches | Counters include prior run history; 595 unreconciled and 10 pending, zero reconciled mismatches |
| [September 22 writeback](docs/reports/2026-09-22-ram-first-store-experiment.md) | Repeated hot writes substantially reduced encoded backing writes | No live eviction pressure in that measurement; cold-pressure regression documented |

### Memory is a finding, not a fixed requirement

The research includes historical confirmation-gated and later retained
multi-fork experiments on constrained-memory hosts. Sharded indices, bounded
retention, caches, and spool budgets constrain selected allocations—not the
entire process. Workload, bootstrap, lag, fork retention, and file-backed residency
all change the observed footprint.

The [store working-set analysis](docs/reports/2026-09-22-store-working-set-coalescing-review.md)
and [degraded-run investigation](docs/reports/2026-09-12-d1-degraded-profile/README.md)
explain what was measured and where ownership or causality remained unresolved.

## Scope and reproduction

BM is a replayer, not a voting or block-producing validator. It uses native Agave
components through a [pinned fork](lib/parity/DEPENDENCIES.md); complete independent
replay parity remains an open research question. Zero reconciled bank-hash
mismatches does not mean every computed bank had oracle coverage.

Persistence supports validated clean-shutdown reuse. Crash recovery, arbitrary
snapshot compatibility, and full RPC/Yellowstone compatibility are not implied.
See [technical status](STATUS.md), [architecture](docs/architecture.md), and
[serving semantics](docs/serving.md).

- [Build and validate locally](docs/development/local.md)
- [Configure a compatible research run](docs/running.md)
- [Contribute](CONTRIBUTING.md)

## Explore the research

**[All reports and findings →](docs/reports/README.md)**

The index includes successful runs, failures, negative results, synthetic
benchmarks, and integration records. Dated reports pin their revisions and test
conditions; historical host paths identify evidence locations, not public setup
requirements. Some raw captures remain external to the repository.

[Documentation guide](docs/README.md) · [Change history](CHANGELOG.md) ·
[Design records](docs/design/) · [Historical designs](docs/archive/)

## License and credits

BM-owned work is released under the [MIT license](LICENSE). Adapted and bundled
third-party material retains its applicable terms; see
[third-party notices and provenance](THIRD_PARTY_NOTICES.md).

BM builds on Solana's SVM and Agave implementation. The source provenance records
identify native imports, adapted code, and the fork boundary.

## AI-native development

This repository was developed with human direction and AI-agent assistance.
Agent instructions, source maps, pinned dependency provenance, experiment reports,
and validation records are part of the engineering workflow—not just supporting
documentation added at the end.

[Agent context](CLAUDE.md) routes work to code and evidence. Reports record
revisions, observations, failures, and corrections so later work can build on
what was actually established. Human decisions set direction and accepted
experiments; tests and measured runs provide the evidence. Agent output alone
does not establish correctness, parity, or performance.
