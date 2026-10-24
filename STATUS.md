# bm v0.1 project tracker

## Current decision

**Documentation baseline:** `bm-open` includes October 14 repair lock-scope work
at `a1f96be`. Current runtime structure is routed through
[architecture](docs/architecture.md). Host observations below are dated evidence;
no current host state is established by this documentation reconciliation.

**2026-10-10 — v0.1 branch promotion.** The operator accepted the sustained run
as sufficient to promote `bm-store-audit` at `4ba1d60207b50ed8b0c809f0d2bf54864b52c752`
to `v0.1`, fast-forwarding the previous `v0.1` head `1c1bb4a` with the promotion
record. This is the operator's branch-promotion decision based on their reported
run acceptance; no new runtime measurements or stop/reopen validation were
collected during promotion. The open replay-alignment, parity, coverage, resource
and account-layer approval gates below remain open. Package version is already
`0.1.0`.

**2026-09-19 — Agave replay alignment.** Pinned Agave is the replay
specification. Divergent BM replay behavior is a defect, not an intentional
policy or an exception to preserve. BM optimizes shred delivery, low-memory
storage, and fanout. This is the required contract, not a claim of achieved
parity or performance acceptance.

The operator selected the [replay-alignment operation](docs/design/agave-replay-alignment.md).
Resolve root maintenance, sanitation, scheduler lifecycle, and verification
before account-layer optimization. Measure the aligned system first; account
optimization then requires a separate explicit design approval. Residual time
must be attributed, not automatically labeled BM overhead.

This file owns active state, ordering, blockers, and gates. The operation owns
the method and phase exit criteria; [CLAUDE.md](CLAUDE.md) owns agent policy.
Historical handoffs and their permissions are not current instructions.

## Active replay-alignment operation

| ID | Target | State / next gate |
|---|---|---|
| RA-1 | Root maintenance | Preimage batching deployed/profiled on A1; target cost lower, whole-root acceptance open; parity blockers remain |
| RA-2 | Sanitation and preparation | Owned preparation and native admission/delivery deployed on P1 with Linux/bounded live validation; per-batch boundaries, incremental input and resource/performance acceptance remain open |
| RA-3 | Scheduler delivery and lifecycle | Shared native engine/attachment, priority and reusable sessions integrated; local/D1 gates and bounded resource/benchmark checks passed; wider acceptance remains |
| RA-4 | Verification orchestration | Shared native tick/async interface published; BM tick delegation locally validated; orchestration pending RA-2/RA-3 |
| RA-G | Post-alignment performance assessment | Required after RA-1–RA-4, before account optimization; preserve baseline and unresolved attribution |
| RA-5 | Account-layer optimization | Opt-in experiment `b35bce7` locally/D1 gated and clean-stop/reopen validated; bounded live write elision measured, cold-pressure timing regressed; production approval and RA-G remain open |

All phases remain unchecked. Each uses the operation's common closure checklist;
source audit, local gate, live validation, and performance acceptance are separate
results. A discovered correctness defect takes precedence over performance
ordering. If its correction needs account-layer redesign, record the blocker and
seek approval rather than widening scope.

### Repair/live-intake experiment (September 25)

Operator selected integration into parent branch `bm-store-audit` and removal of
the temporary worktree after the code-first `experiment/repair-live-intake` trial
based on `e889150`. The first slice is implemented and locally gated: ordinary
FEC repair grace and input-wakeable feed idle waiting. Agave remains pinned to
`81df517003`.
[Implementation and checks](docs/reports/2026-09-25-repair-live-intake-experiment.md).
Operator deployed `3abef09` to A1; September 25 02:41Z inspection verified clean
checkout and matching executable, PID 1051095 in `0:1.1`, Jito/default flags.
Bounded profile/export/render succeeded. A 30-second bracket measured 547 repair
requests/s and 116-ms slot execute wall; unmatched earlier values were 1,582/s and
165 ms. Different workloads/publication windows prevent causal speedup acceptance.
Latest accounting: 491,175 computed = 490,570 matched + 595 unreconciled + 10 pending;
zero mismatch/flush error. Left running; deployment gate/reopen not reconstructed.
[Profile and exact lag definitions](docs/reports/2026-09-25-a1-repair-live-intake-profile.md).
Next: sustained/matched live latency and resource acceptance. Repair lock-scope
reduction has a local implementation below; incremental arrival
still follows the RA-2/RA-4 complete-slot batch prerequisites below. This experiment
does not close any replay-alignment phase.

### Repair window lock scope (October 14)

Landed as `a1f96be` (included in `bm-open`), originally developed on
`fix/repair-window-lock-scope` from `v0.1` `a925037`. The change moves gap
enumeration to owned index snapshots and response parsing/Merkle extraction
outside the window mutex. Current-state admission and decode insertion fences
remain authoritative. Sampled wait/hold metrics cover planning, admission and
insertion. Matched local dense early-gap planning measured 6.362 → 1.806 ms and
competing window-lock p99 wait 5.717 → 0.821 ms; snapshot index capacity was
2 MiB for the 128-slot/4,096-index fixture. These are local synthetic results.

Workspace checking, release tests/build, profiler selftests and shred Clippy
passed (111 shred tests; 480 replay tests). The full gate is blocked by pre-existing replay Clippy
`nonminimal_bool` diagnostics in `driver.rs`, `feed.rs` and `fees.rs` on Rust
1.96.1. Next: matched live
repair/decode contention, completion, CPU and memory validation before performance
acceptance. No replay-alignment phase is closed by this change.
[Implementation, benchmark method and validation](docs/reports/2026-10-14-repair-window-lock-scope.md).

### RA-1 handoff (parallel operation)

- **Slice:** RA-1 bounded preimage-lock batching experiment completed and profiled.
  Operator selected A1 before/after profiling, checkpoint stop, same-clean-store resume and
  commit/push to the current task branch. Evaluate profiling costs, not slots/s;
  direct ingress is absent and the existing run is repair-driven.
- **Identity:** implementation/A1 trial `8b13cdbcc2f06c1f3637a9d250f567ddc364bc67`,
  compared with starting BM `2a97172c52a9a077134928b373b74231268092fe`;
  Agave `39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`, unchanged pins/features.
  Later dated A1 observations supersede this trial identity; see the runtime table below.
- **Findings:** root authority, status retention, notification ordering, program
  cache lifecycle, historical finalized retention and failure contracts remain
  parity blockers. Details and closure sequence are in the
  [A1 baseline/audit report](docs/reports/2026-09-19-a1-root-preimage-baseline.md).
  Preimage values are already shared; this experiment batches maintenance using
  that same representation.
- **Changes/validation:** local focused tests and all gate targets passed;
  `make gate` hit the tool timeout at the final build, then `make build
  profile-selftest` completed. A1 Linux `make gate` passed after correcting tmux
  PATH via a login shell. Controlled hot-state timing and live preimage scope
  improved; later whole-root wall cost increased with retirement work. No
  sustained whole-root or matched-state no-shift acceptance. Root authority
  remains unchanged for this isolated experiment; the measured baseline is not
  fully Agave-aligned.
- **Runtime evidence:** old A1 leg checkpointed cleanly at 448472751; same-store resume
  ran in tmux `ra1-run`, PID 2406099, default flags. At September 19
  17:56:52Z: phase 9, zero mismatch/flush error, 3,020 additional matches, repair
  input active and direct-ingress tip zero. Checkpoint reopen took 867 seconds;
  repair lag was about 5.6k. Exact accounting, paths, digests, profiling and
  confounds are in the [results report](docs/reports/2026-09-19-a1-root-preimage-results.md).
  That leg subsequently checkpointed cleanly for RA-2 deployment; later observed
  identities are in the runtime table below.
- **Next action:** return to the first parity correction: native-differential
  Tower-only root authority. Preserve this performance baseline; retirement-scan
  attribution and buffered checkpoint decode are measured follow-ups, not
  authorization for an account redesign or another unnecessary restart.
- **Approval boundary:** root work may not redesign account views, ancestry
  indexes, lookup caches, or store layout. Those belong to RA-5 even when
  motivated by rebase cost. Existing host/store rules remain in force; this
  operation does not inherit publication or host permissions from older plans.
  The current operator separately authorized this A1 profiling/deployment trial.
- **Evidence to inspect first:** [root-cost iteration 2](docs/reports/2026-09-15-p1-root-cost-iteration2.md)
  and [lag attribution](docs/reports/2026-09-15-p1-lag-episode-final-profile.md).

Replace each bounded handoff at session end using the
[session contract](docs/design/agave-replay-alignment.md#multi-session-contract).
Record exact checks and unfinished work; do not append another running history.

### RA-2 current slice and next action

- **Slice:** native batch admission/delivery prerequisite implemented and locally
  gated on top of owned preparation. Neither RA-2 nor RA-3 is closed.
  [Current evidence](docs/reports/2026-09-20-ra23-native-batch-delivery.md);
  [preparation evidence](docs/reports/2026-09-20-ra2-owned-batch-preparation.md).
- **Identity:** BM committed/deployed as `223b1af`, based on `658a9c9`; published/pinned Agave
  `58e65ed9f3eec5653d62207b918cb00c2da26b7f`. Operator explicitly authorized
  native commit/push and BM pin/lock/provenance integration. Package versions and
  declared features unchanged. Operator selected P1-first deployment; A1 preserved.
- **Changes/findings:** BM and native production share lock/drain/retry and
  unlock/submit/error ordering. The whole-slot admission sweep is removed; valid
  prefixes can execute before a later entry-admission failure. Preparation/evidence
  ownership is preserved and admission metadata is reserved before delivery.
  Corrected a test that required divergent zero-prefix effects. BM still sanitizes
  all ranges before submission and uses whole-slot verification; completed-range
  submission boundaries, tick orchestration and later sanitation failure remain gaps.
- **Validation:** native public-interface tests 4 passed, processor tests 62 passed
  (one existing ignore), production-library check passed. Complete final local
  `make gate` passed: 460 replay tests (3 existing manual ignores), 101 shred tests,
  eight provenance tests, workspace checks/build and profiling selftests. Native
  Bank and BM real-SVM fixtures establish bounded prefix behavior, not independent
  full-Bank same-input replay parity. P1 exact-revision Linux gate and bounded
  clean-resume/live validation passed; matched-input performance, peak-allocation,
  sustained-pressure and A1 deployment acceptance remain open, as does raw decoder
  allocation reservation.
- **Next action:** on the D1-validated RA-3 engine recorded below, integrate
  actual completed-range preparation/submission and ticks
  with RA-4 cumulative verification before claiming complete-slot batch parity.
- **Runtime:** P1 checkpointed cleanly at 448749717 and resumed `223b1af` in
  `ra23-deploy:2.1`, PID 389740, existing paths/default flags. At September 20
  14:05:01Z: phase 9, 1,401 additional exact matches, zero mismatch/flush/prefetch
  errors, seven additional unreconciled age-outs, advancing direct ingress and lag
  about 2.3k after deployment downtime. Checkout/live binary digests match; left
  running. [Deployment evidence](docs/reports/2026-09-20-p1-native-delivery-deployment.md).
  A1 was not contacted during that deployment; its then-latest observation was the
  [earlier direct-ingress baseline](docs/reports/2026-09-20-a1-p1-direct-ingress-baseline.md).
- **Boundary:** authorized P1-first commit/push, clean stop, Linux gate and
  same-clean-store resume passed. A1 deployment was not selected. Preserve the
  running legs; later prose commits are not a reason to pull or restart. Stop on
  failed checkpoint or unclean/incompatible state; no replacement, repair or signal
  escalation. RA-1 parity and RA-G/RA-5 design gates remain independent.

### RA-3 next integration slices

- **Maintained-branch integration (September 21):** operator selected merging
  experiment `b1e16d9` into `bm-replay-root-cost-experiment` on top of profiling
  revision `38e508d`. Agave `bm-storage-independent-replay` fast-forwards to the
  already validated/pinned `81df517003`; runtime code and dependency identity are
  unchanged from the experiment. Profiling now recognizes native worker names.
  The complete combined local `make gate` passed, including the updated profiling
  selftests. Existing D1 evidence remains scoped to
  `27d53e4`, not a new deployment of the merged branch.
- **Slice (September 21):** operator selected completion of experiment slices A–D
  and D1 tests. Native engine/attachment, exact-attempt BM leases, committed-cost
  completion and production coordinator replacement are implemented and validated
  locally and on D1. BM tested revision is `27d53e4`, including the typed-backend-fault
  correction;
  published/pinned Agave is `81df517003e157faf79b712424ba2c58550f4fd6`.
  Pins, lock and provenance agree.
  [Integration, resource evidence and checks](docs/reports/2026-09-21-native-session-integration.md).
- **Findings/validation:** native fatal completion now waits for handlers and
  cannot return an ordinary success on handler panic. Repeated-abort testing also
  found and corrected retained task/usage-queue cycles; cleanup runs on the native
  token-owning coordinator after handler exit. Native tests and bounded heap
  checks pass. Local `make gate` passed: 462 replay tests, 101 shred tests, nine
  provenance tests and all other gate targets. The legacy coordinator is test-only
  for matched-input measurement. Independent full replay and sustained resource/
  performance acceptance remain open.
  D1's final gate passed on the exact pair: 462 replay, 101 shred, nine provenance
  tests and all other gate targets; 99 selected native tests and production check
  passed. The synthetic 64-transfer benchmark matched hashes: median total wall
  was 22.6% lower at one handler and 2.1% higher at four. This is bounded evidence,
  not a live-throughput claim. [D1 results](docs/reports/2026-09-21-d1-native-session-validation.md).
- **Additional correction:** BM's process panic hook makes even caught panics
  fatal. The temporary infrastructure-panic bridge in `7d8bd79` is superseded by
  explicit native `ExecutionFault`/`finish_outcome` handling. Capacity refusal now
  triggers no panic hook; a bounded child regression and the full local gate pass.
  Genuine panics remain terminal and fully drained before restoration.
  [Correction and validation](docs/reports/2026-09-21-native-backend-fault-contract.md).
- **Next action / runtime boundary:** proceed to RA-2/RA-4 complete-slot per-range
  preparation/ticks and cumulative verification on this shared session seam;
  preserve remaining independent parity and sustained resource/performance gates.
  The approved D1 unchanged-checkout stop
  completed cleanly at **12:33:17Z**, checkpoint **449056274**; old PID 3426415 is
  gone. `/home/bm/prototype` remains at `d0a50b0`; isolated validation worktrees are
  `/home/bm/prototype-session-validation` and `/home/bm/agave-session-validation`.
  At 14:04:32Z both validation checkouts were clean and no bm process was running.
  Logs are in `/home/bm/replay-session-validation-20260921`; the completed validation
  tmux session was absent at final inspection. All final test/benchmark exit files
  were zero.
  D1 testing is approved under P1-equivalent rules; no historical-store operation
  or restart is included. P1/A1 remain untouched.
- Preserve the RA-2 owned batch/evidence/budget contract and shared native
  admission/delivery seam, now P1 Linux/bounded-live validated; sustained resource,
  independent parity and performance gates remain open.
  The earlier decoder prerequisite is deployed/validated above.
- Both native priority paths and uncapped native admission are integrated with
  pre-reserved metadata, zero-preallocated FIFO queues and completed-session cache
  reclamation. Bounded pressure, failure, reuse and cross-attempt tests pass;
  sustained retained-memory/throughput acceptance is not inferred from them.
- Cover scheduler-worker supervision, queue/session memory, commit visibility and
  checkpoint quiescence in these slices. RA-4 cumulative verification and partial
  input remain follow-ons; historical STRAND/oracle/program incidents need their
  own evidence. RA-1 parity and RA-G/RA-5 approval boundaries remain independent.

### RA-4 current slice and next action

- **Slice:** RA-4A native verification interface and BM tick delegation completed
  locally. Async orchestration, cumulative production progress and phase closure
  remain open. [Source comparison and validation](docs/reports/2026-09-20-ra4-verification-primitives.md).
- **Identity:** BM prerequisite committed as `685e8cc` (verified at this session's
  startup; supersedes the earlier uncommitted handoff); published/pinned Agave
  `de2305da6e56195a65a9c2491d07552c413088a2`. Pin/lock/provenance updated together;
  no package-version or declared-feature changes. Native publication and BM
  pin/integration were explicitly approved by the operator.
- **Changes/findings:** native production and BM share tick validation; native
  async submission/collection is now public. BM still uses whole-slot scoped
  verification with late PoH and serial signatures. Queue capacity does not bound
  pending payload bytes; panic/result accounting must be resolved before async
  production integration.
- **Validation:** native processor tests 61 passed/one existing ignore, public
  interface fixture and production-library check passed. BM focused checks and all
  local gate targets passed (452 replay tests, three existing manual ignores;
  seven provenance tests). Provenance mismatch was fixed; timed-out gate continued
  with `make test build profile-selftest`. Subsequent P1 Linux/bounded-live
  validation is recorded in RA-2 above; performance acceptance remains open.
- **Next action:** RA-4B early per-batch PoH, independent
  signatures and cumulative barriers using the published interface. Cover worker
  supervision, verification-memory pressure, stop/restoration and cross-bank
  isolation within that integration; historical incident closure remains separate.
- **Runtime:** September 20 follow-up inspection verified A1 running this
  prerequisite at `685e8cc`, and P1 running it plus owned preparation at `add493d`.
  See the RA-2 runtime handoff and direct-ingress baseline; newer Linux gate and
  deployment history were not reconstructed by the read-only inspection.
- **Deployment decision:** operator approved BM commit/push and A1 deployment of
  this slice: unchanged-checkout `make stop`, verified clean checkpoint, exact
  revision Linux gate, then same-store/default-flag resume and at least 128 new
  exact matches. September 19 22:33:17Z inspection found clean checkout `ce19d97`,
  matching running executable/PID 2508257, phase 9 and zero mismatch/flush error.
  Stop on failed checkpoint or dirty/incompatible state; no repair or escalation.

### Remaining orchestration order and adjacent coverage

Operator selected this sequence on September 20; each implementation remains a
bounded slice with the operation's independent closure gates:

1. RA-2 owned preparation and RA-2/RA-3 native batch admission/delivery are locally
   gated above. Later admission failure preserves valid-prefix effects; per-range
   sanitation/submission interleaving and later sanitation failure remain open.
2. RA-3 native scheduler/handler priority, uncapped native admission and post-commit
   errors are integrated and locally/D1 gated above; wider acceptance remains.
3. RA-3 reusable sessions, token ownership and aborted-session retirement are
   locally/D1 gated above; sustained resource acceptance remains.
4. RA-2/RA-4 complete-slot per-batch preparation/delivery boundaries, synchronous
   ticks, early PoH, independent signatures, cumulative progress and native
   error/completion collection before freeze/restoration.
5. RA-2/RA-3/RA-4 partial arrival with exact identity/generation, cancellation and
   bounded pending ownership, after complete-slot batch integration is proven.
6. Integrated independent parity, resource, Linux/live and performance gates, then
   RA-G. RA-1 remains independently actionable, starting with Tower-only authority
   and joining at root/retirement/quiescence boundaries.

Include scheduler/verification worker supervision, queue/session/verification-byte
pressure, commit/root fanout ordering and stop/checkpoint quiescence within these
slices. Historical STRAND, oracle starvation and program incidents still require
their own reproductions; full duplicate/dead-bank recovery, snapshot expansion,
epoch/reward parity and serving acceptance are separate evidence scopes. Account
redesign remains RA-G/RA-5 approval-gated. The operator approved publication and
BM pin integration of the bounded batch-delivery seam above. Further shared Agave
extractions need their own explicit paired-publication decision; no host deployment
is implied.

## Current state

**Latest recorded host evidence:** A1 September 25 (`3abef09`, repair/live-intake
profile), D1 September 22 21:59:10Z (`4cd9285`, Turbine/RAM-first run), and P1
September 22 09:24–09:26Z (`4243335`). See the runtime table below. October 10
promotion records operator acceptance, not a new host inspection; October 14
repair validation is local. The older handoffs retain their original evidence scope.

**D1 isolated store experiment, September 22:** exact `b35bce7` passed local and
D1 Linux gates, drain-inclusive store benchmarks, bounded live replay and clean
stop/reopen. The operator subsequently started a newer-store run and switched to
Turbine. At **21:59:10Z**, D1 was running PID **4078178**, tmux **`0:1.1`**,
clean checkout `4cd9285`, with the unchanged tested executable SHA-256
`422a29ae32246f6dcae5b24d1a25e1177d52e0c732d89e13beec451dc771bef4`.
Command: `cargo run`-launched release bm with `--ingress turbine`, public gossip
`152.53.86.48:8002`, TVU range `8003-8004`, and `--ram-first-store`; normal data
paths and 4-GiB record budget. This process resumed checkpoint 449445750.
Phase 9; 42,257 computed = 42,109 matched + 117 unreconciled + 31 pending;
zero mismatch/flush error. Lag 23,208, advancing direct ingress. Live eviction is
now active (2.65 million); resident/retired records near 4 GiB plus a 1.90-GB
container estimate. Left running; output is the tmux terminal, not a Makefile
run log. [Profile and current observation](docs/reports/2026-09-22-d1-turbine-ram-profile.md).
The prior bounded live
leg demonstrated encoded-write elision, not segment-space or matched replay
improvement. [Report and remaining gates](docs/reports/2026-09-22-ram-first-store-experiment.md).
P1/A1 were not contacted during this experiment.

P1 was last verified running **`4243335`**, branch `bm-store-audit`, on September 22
at **09:24–09:26Z**, following the authorized clean deployment and exact-revision
Linux gate. Clean checkout, PID 1358666 in tmux `store-audit-run:1.1`, and matching
running/checkout binary digests were confirmed read-only. Phase 9 replay continued;
at 09:25:49Z, lag was 3,043, with exact oracle accounting:
`19,711 computed = 19,668 matched + 27 unreconciled + 16 pending`.
Mismatch/flush/prefetch errors were zero. Left running; A1 was not contacted.
[Follow-up observations and audit](docs/reports/2026-09-22-store-working-set-coalescing-review.md).
Same-store resume and the earlier bounded profile passed; that capture was
repair-driven with direct-ingress tip zero. The follow-up did not re-establish
ingress health. [Deployment/profile evidence](docs/reports/2026-09-22-p1-store-access/README.md).
Earlier caught-up observations below are not current P1 tip hold.

P1 also entered the caught-up band at **September 20 07:59:53Z**, lag 38;
at 08:00:14Z lag was 40 with 21,780 matches, zero mismatch/flush error,
54 unreconciled and 30 computed pending. Both hosts have now recorded caught-up
transitions; sustained tip hold and oracle coverage remain open.
[P1 arrival evidence](docs/reports/2026-09-20-p1-caught-up.md).

September 20 read-only validation found A1 tracking near tip for about 21 minutes
(sampled lag 30–57; caught-up band 50), while P1 closed lag 2,356 → 1,257 over
13 minutes. Direct ingress advanced on both hosts during that observation; the
operator reported the shred stream enabled for that day. Both had zero observed
mismatch/flush error, but common oracle
coverage holes age out on both revisions. [Evidence and exact runtime identities](docs/reports/2026-09-20-a1-p1-direct-ingress-baseline.md).
Sustained headroom and 48-hour acceptance remain open. Earlier September 15
catch-up/tip hold and later workload/depth/page-cache sensitivity remain historical
evidence, as do the recorded root-maintenance gates.

Native scheduler logic and a shared native program cache are integrated, but
native-component reuse does not prove orchestration parity. Earlier custom
cache-policy experiments are historical, not the next work queue. Independent
same-input Agave parity, incident reproduction, oracle coverage, and pressure
liveness remain open.

## Blockers (urgent)

- **Replay parity:** RA-1–RA-4 must identify and correct behavioral divergence;
  tests preserving old BM behavior are not specification authority.
- **STRAND:** historical account-view/payer/rent incidents remain un-attributed
  to a common proven fix. Local retained-view, scratch, and native-runtime
  corrections are not incident-specific closure. In particular, the observed
  table extension in the September 7 reference report failed in BM with
  `InsufficientFundsForRent`; do not assert a successful write was lost from
  missing traces alone. [Reference evidence](docs/reports/2026-09-07-strand-reference-evidence.md),
  [core work](docs/reports/2026-09-08-core-replayer-night.md).
- **RESUME-STARVE / ORACLE-STARVATION:** fresh and resumed coverage failures
  remain open. Missing successful vote execution, restored state, and intake
  behavior require attribution. Bounded age-outs and zero mismatches do not
  prove complete coverage. [View-hole evidence](docs/reports/2026-09-04-alt-view-hole-findings.md).
  September 20 A1/P1 logs identify five shared age-out slots starting at 448657162;
  next bounded diagnostic is same-slot vote execution/intake/threshold attribution.
  [Current witnesses](docs/reports/2026-09-20-a1-p1-direct-ingress-baseline.md#tip-hold-and-coverage-findings-from-current-run-logs).
- **Identity/recovery:** observed invalid-entry failure attribution, independent
  shred/FEC corpus parity, and full native duplicate/dead-bank repair behavior
  remain open. Rejection-to-repair work is partial, not closure of native recovery.
- **Memory/progress:** sustained retained-memory behavior under stalls, lag and
  shorter slots, oracle/status growth, and store/page-cache headroom remain gates.
- **RA-5:** isolated pre-RA-G RAM-first experimentation is now explicitly approved
  below. Production acceptance, full ownership consolidation and RA-G remain open.

## Known problems

Historical IDs are retained for links and continuity. Status below reconciles
later recorded fixes; archival wording does not reopen fixed code or close
unvalidated incidents. Source and tests define actual runtime behavior.

| ID | Disposition / remaining gate |
|---|---|
| P0-1 | Oracle persistence and explicit age-outs exist; coverage remains bounded/non-contiguous and sustained attribution is open. |
| P0-2 | Subtree replay latch/raw descendant harvest removal landed; independent replay/gossip/selection parity acceptance remains open. The native 52% duplicate-confirmation threshold is a different mechanism. |
| P0-3 | Native transaction scheduling, lock validation, exact-bank status and rejection handling have local coverage; independent full admission/execution parity remains open under RA-2/RA-3. Estimated-cost diagnostics are not actual admission proof. |
| P0-4 | Reuse is clean-only. Crash, fatal, OOM, interrupted publication, dirty or unclassified stores are closed pending a new decision; historical crash-recovery results do not authorize reuse. |
| P0-5 | Supported snapshot identity/account-image verification landed September 9–10, including the mainnet-scale fold fix. Larger/overlapping native-valid archive restrictions, broader parity, and cancellation remain open; the older blanket “unverified snapshot” claim is superseded. |
| P0-6 | Tower-era epoch/reward transitions have local and named live coverage, not complete generated/restored independent boundary parity. Alpenglow remains unsupported. |
| P0-7 | Sibling completion/recovery and later head-sharing work landed; independent full duplicate/dead-bank recovery and identity acceptance remain open. |
| P0-8 | Owned/protected shred-window cleanup fix recorded; no current reopening evidence. |
| P0-9 | Major fatal/feed/flush paths are supervised; complete typed mandatory-worker termination and bootstrap cancellation/retry remain gaps. |
| P0-10 | Per-FEC/version identity and sibling retention/recovery exist; historical slot-only descriptions are superseded. Invalid-entry incident attribution, native dead-bank recovery and full corpus parity remain open. |
| ALT / STRAND | Native sanitation rejects the entry on address-loading failure; old per-transaction containment prose is superseded. Historical payer/account-view incidents remain open. |
| ORACLE-STARVATION | See blocker above; negative/equivalence tests do not close live coverage attribution. |
| SLOT-TIME | Pinned historical slot-parameter work has named live validation; future activation assumptions require actual feature inputs. |
| STOP | Supported stop/checkpoint paths have named validation; September 10 input routing passed local checks. Full current Linux signal-to-checkpoint acceptance and long bootstrap/root-drain limits are not inferred closed. |
| SIMD-0392 | Partitioned-reward adjustment fix has local and named epoch-1027 live validation; not blanket epoch parity. |
| COMMISSION | CCC implementation and local active-reward reopen coverage exist; independent reward-boundary evidence remains open. |
| DEPLOYMENT / RESTART | Native cache and retained-parent regressions do not establish historical program-deployment/restart incident reproduction or full independent lifecycle parity. |
| SERVING-FLOOR | Greater-lag finalized serving when the required bank is older than retained history remains a source-visibility gap; preserve valid pinned state rather than guessing current-root contents. Serving acceptance is separate from replay parity. |
| SHRED-CAPS | Historical root-derived caps and signed recovery fixtures exist; independent full intake/recovery corpus parity remains open. |
| MEMORY | Stall, shorter-slot and sustained memory/headroom acceptance remain open. P1 is diagnostics; A1 is sustained acceptance. Machine sizing facts belong in machine summaries. |
| INGRESS | F1 was selected and direct flow observed in named reports; future runs must verify their actual ingress. No present host/source health claim. |
| D1-STATE | Historical D1 stores remain closed and outside standing access; see Dependencies. |

Supporting corrections: [account-lock/snapshot verification](docs/reports/2026-09-09-account-locks-snapshot-verification.md),
[snapshot fold](docs/reports/2026-09-10-base-fold-verify-wedge.md),
[native cache replacement](docs/reports/2026-09-12-native-program-cache-replacement.md),
[shared execution workers](docs/reports/2026-09-11-storage-independent-replay-workers.md),
[rejection repair](docs/reports/2026-09-09-admission-migration-rejection-repair.md).

## Targets to meet

Profiling tooling: the whole-process report and shared bounded resource sampler
are locally validated (September 21; [usage and attribution limits](docs/development/hosts.md#reading-the-report)).
P1 bounded live capture passed September 22; matched overhead validation and
application phase/task markers remain open.
This tooling does not close replay or performance acceptance gates.

D1 September 22 profiling: default joint capture hit a switch-stack output bound
and the collector could not identify its perf child to stop; no collector remained
on inspection. A five-second full retry/export/render passed. Fix the bounded-stop
failure before larger switch-stack captures. The delivered profile was before
live store eviction began; later pressure-state observations are separate evidence.
[Capture details](docs/reports/2026-09-22-d1-turbine-ram-profile.md).

### Store working-set and coalescing baseline

- **September 22 operator authorization:** implement an isolated RAM-first store
  experiment before RA-G, using the reviewed ownership/failure requirements;
  commit/push the tested revision and validate on D1 with unchanged-checkout
  `make stop`, Linux `make gate`, and tmux `make run`. Reuse only a verified clean,
  compatible current store; historical closed stores remain excluded. Report
  drain-inclusive write/segment, memory and replay measurements. This explicitly
  changes experiment sequencing, not replay-parity or production acceptance.
  Initial read-only D1 inspection: clean `4f1f62e`, branch
  `bm-replay-root-cost-experiment`, PID 3756982, matching checkout/running binary
  SHA-256 `5424758a7f85228462e2a8266d00ae70dc85171deea170fe598544b44951ec9d`.
  **Completed bounded experiment:** `b35bce7`; complete local/D1 `make gate`
  passed (478 replay, 55 store and 101 shred tests; manual benchmark ignores
  separate). Live drain-inclusive encoded-byte elision was 97.4334%, with no
  eviction pressure reached and no segment-space reduction. Synthetic hot median
  total time improved 10.51%; cold-pressure median regressed 22.07%. Same-store
  reopen added 216 exact matches, zero mismatch/flush error and one age-out, then
  stopped cleanly at 449411162. [Exact report and evidence](docs/reports/2026-09-22-ram-first-store-experiment.md).
  Keep opt-in. Next evaluation must address sustained live eviction/pinning,
  container memory, cold-pressure cost and matched replay performance; full
  startup/export ownership consolidation and RA-G/production approval remain open.

- **Baseline established (September 22): audit/measurement only, not RA-G
  acceptance.** Always-on telemetry/profiler revision `4243335` is P1-deployed;
  local split gate, P1 full Linux gate and bounded live profile passed. The capture
  retained 45 valid sampled windows with zero loss/overflow.
  [Capture and artifacts](docs/reports/2026-09-22-p1-store-access/README.md).
- **Findings:** root-attempt telemetry measures worker-service attempts after
  existing within-bank coalescing. The two sampled 60-second ideal encoded-byte
  reductions are 84.70–89.01%, not confidence bounds, eligible savings, physical-I/O
  reductions or replay benefit. Existing aggregates lack the identity, lifecycle,
  barrier and ownership information needed to quantify eligibility. Working-set
  payload estimates do not establish sufficient RAM/cache capacity; additional
  proven savings remain unestablished.
  [Source audit, precision and ownership review](docs/reports/2026-09-22-store-working-set-coalescing-review.md).
- **Operator design direction (September 22):** record the
  [RAM-first account-store proposal](docs/design/ram-first-account-store.md).
  Selected requirements are eviction-driven dirty writeback with clean-stop-only
  reuse, cohesive store ownership with replay-owned version semantics, and shared
  payload uniqueness per retained account version. The proposal owns detailed
  requirements and unresolved choices. The original documentation-only boundary
  is superseded for the isolated experiment by the explicit authorization above.
- **Baseline specification (preserved input to the approved experiment).** Audit native payload ownership, publication and reservation ordering,
  direct backing reads/scans, slot-watermark consumers, barriers and checkpoint
  finalization. Establish how retained versions stay discoverable without duplicate
  materialization and how pinned/in-flight ownership remains bounded. Preserve the
  existing queued/in-flight opportunity, identity/barrier, allocation-lifetime and
  per-key-precision measurement specification as baseline input. Separate eligible,
  ineligible and unknown observations; sampled windows do not authorize residency
  horizons, memory budgets or changes to current pressure behavior.
- **Boundary:** preserve the running P1 leg; documentation changes require no pull
  or restart. Store-caused slowdown, matched instrumentation overhead, semantic
  eligibility and sufficient RAM remain unquantified. Account-layer implementation
  has isolated experimental approval above; production acceptance still requires
  RA-G and explicit RA-5 approval. This baseline neither
  closes replay alignment nor establishes feasibility or approval of the proposed
  storage implementation.

### Replay acceptance targets

- [ ] Complete RA-1–RA-4 parity/resource/validation gates and RA-G measurement.
- [ ] Attribute residual account-layer costs and obtain RA-5 design approval
  before optimization; do not claim all residual time is caused by BM design.
- [ ] Clear or deterministically contain urgent correctness blockers.
- [ ] Establish sustained positive advancement gain against observed tip and
  shrinking lag while catching up, then sustained tip hold with workload headroom.
- [ ] Preserve exact computed/matched/unreconciled/pending accounting, zero
  reconciled mismatch, and no fatal, mandatory-channel, prefetch or store/flush
  failure in the acceptance window. Zero mismatch alone is insufficient.

## Target milestones

### Runtime acceptance

- [ ] Fresh snapshot on the selected pinned runtime, verified image and replay.
- [ ] Independent same-input/native behavioral parity and incident-specific
  evidence for the named open scope; BM-vs-BM fixtures alone do not establish it.
- [ ] 48 uninterrupted hours from the first exact oracle match, including
  sustained speed/memory and coverage gates.
- [ ] Clean stop after that window, reusable checkpoint, same-clean-store reopen,
  at least 128 new exact matches within two hours, and another clean stop.
- [x] Explicit branch-promotion decision: October 10 operator acceptance above.
  Completion of the combined runtime acceptance gate remains unverified.

Historical bounded stop/reopen passes and the August 23 duration override remain
evidence for their named runs, not completion of this combined acceptance gate.

## Last verified runtime observations

These are dated evidence, not a substitute for inspecting current host state.

| Observation | Revision / result | Evidence |
|---|---|---|
| A1, September 25 02:41Z | Operator-deployed `3abef09`, clean checkout and matching executable, PID 1051095. Bounded profile passed; computed 491175 = matched 490570 + unreconciled 595 + pending 10, zero mismatch/flush error. Left running; deployment gate/reopen not reconstructed. | [Repair/live-intake profile](docs/reports/2026-09-25-a1-repair-live-intake-profile.md) |
| D1, September 22 21:59:10Z | `4cd9285`, unchanged tested executable, PID 4078178, Turbine with RAM-first store. Computed 42257 = matched 42109 + unreconciled 117 + pending 31; zero mismatch/flush error, lag 23208, live eviction active. Left running. | [Turbine/RAM-first profile](docs/reports/2026-09-22-d1-turbine-ram-profile.md) |
| D1, September 22 15:24:15Z | Clean stopped `b35bce7`, checkpoint 449411162, no bm process. Linux gate, benchmark and same-store live/reopen passed; encoded-write elision measured, segment-space and replay gains unproven. | [RAM-first experiment](docs/reports/2026-09-22-ram-first-store-experiment.md) |
| P1, September 22 09:24–09:26Z | Read-only follow-up: clean `4243335`, same PID 1358666 and matching executable. Phase 9; at 09:25:49Z computed 19711 = matched 19668 + unreconciled 27 + pending 16, lag 3043, zero mismatch/flush/prefetch errors. Left running. | [Working-set/coalescing review and observations](docs/reports/2026-09-22-store-working-set-coalescing-review.md) |
| P1, September 22 09:14Z | `4243335`; Linux gate, clean resume from 449327962 and profile passed. 4,099 additional matches; computed 17139 = matched 17101 + unreconciled 18 + pending 20. Zero mismatch/flush/prefetch errors. Lag 2940, repair-driven. PID 1358666 left running. | [Store-access deployment/profile](docs/reports/2026-09-22-p1-store-access/README.md) |
| P1, September 20 14:05Z | `223b1af`; Linux gate and clean resume from 448749717 passed. 1,401 additional matches; computed 101845 = matched 101463 + unreconciled 348 + pending 34, zero mismatch/flush/prefetch error. Lag 2284; PID 389740 left running. | [Native delivery deployment](docs/reports/2026-09-20-p1-native-delivery-deployment.md) |
| P1, September 20 08:00Z | `add493d`, same PID/executable; caught-up transition at 07:59:53Z, lag 38. Latest lag 40; computed 21,864 = matched 21,780 + unreconciled 54 + pending 30, zero mismatch/flush error. Left running. | [Caught-up transition](docs/reports/2026-09-20-p1-caught-up.md) |
| A1/P1, September 20 07:43Z | A1 `685e8cc`: about 21 minutes sampled near-tip tracking, lag 30–57. P1 `add493d`: lag 2,356 → 1,257 over 13 minutes. Direct ingress active, zero observed mismatch/flush error; unreconciled 12 / 35 with shared age-out witnesses. Both left running. | [Profiles and bounded live validation](docs/reports/2026-09-20-a1-p1-direct-ingress-baseline.md) |
| A1, September 19 21:01Z | `ce19d97`; Linux gate and clean-store resume passed, 359 new exact matches, zero mismatch/flush error, one additional unreconciled. Running repair-driven; sustained acceptance open. | [Entry-batch deployment](docs/reports/2026-09-20-a1-entry-batch-deployment.md) |
| A1, September 19 17:56Z | `8b13cdb`; clean stop/reopen and bounded before/after profiling. Preimages lower; retirement rose, whole-root improvement unproven. Running repair-driven with zero mismatch/flush error and 3,020 new matches. | [Preimage experiment](docs/reports/2026-09-19-a1-root-preimage-results.md) |
| P1, September 15 15:19Z profile | `4433296`; 1.93–2.00 slots/s, growing lag, zero mismatch; execute 366.9 ms/advanced slot, root rebase 23.3 ms/application; workload, depth and colder page-cache factors. Leg left running; report says no third restart without a new decision. | [Lag profile](docs/reports/2026-09-15-p1-lag-episode-final-profile.md) |
| P1, September 15 earlier tip hold | `772ea5e`; caught up 11.7k lag and held tip 1h49m, then workload-sensitive lag; not 48-hour acceptance. | [Tip hold](docs/reports/2026-09-15-p1-tip-hold-772ea5e.md) |

The September 20 report and later observations describe their named runs, not
present host state. Inspect revision, worktree, tmux, exact executable and
store classification before host work under the current procedure. Historical profiling/publication
authorizations are not renewed by this operation.

## Dependencies

- [Host procedure](docs/development/hosts.md), [P1 facts](docs/machines/bm-eu-p1.md),
  [A1 facts](docs/machines/bm-eu-a1.md), and [standing policy](CLAUDE.md#remote-development-machines)
  own host operations. Repository firewall surface: [nftables](ops/hosts/nftables.conf).
- D1/`snapshot` are historical only. The closed extraction at `441110966`,
  terminal August 21 store, and historical `core-5d9d4c7-d1` stores remain outside
  standing access. Preserve their incident evidence; archive records are not
  reopen/cleanup permission.
- Snapshot inputs and F1 are external dependencies. Name and verify actual inputs
  for each runtime experiment; historical Jito or snapshot-host instructions are
  not current endpoints.

## Evidence and historical navigation

- [Operation and phase contracts](docs/design/agave-replay-alignment.md)
- [Change/validation history](CHANGELOG.md)
- [Verbatim pre-operation tracker](docs/archive/2026-09-19-status-before-replay-alignment.txt)
- [Browsable tracker at the setup revision](https://github.com/BlockMachineHQ/prototype/blob/9b6b828dc70d8485e23edee39455b71c080f6fb2/STATUS.md)
- [Original gap definitions](docs/reports/2026-07-13-full-implementation-audit.md)

The archive preserves old branch heads, incident coordinates, decisions and
handoffs verbatim. Its relative paths are those of the original root-level file.
It is evidence/navigation only; active ordering and approval gates are above.

### Branches

October 10 cleanup retains `main` (GitHub default), `v0.1`, `bm-agave-boundary`
and `v0.1-gpa`. Agave-boundary local/remote tips are synchronized. GPA histories
were subsequently reconciled and synchronized at `2497b39`, retaining both
parents and the exact previous local tree; original tips remain archived.
Historical reference branches are
published annotated archive tags; the two experiment worktrees remain detached
with their existing files. See the [exact archive mapping and cleanup evidence](docs/reports/2026-10-10-branch-archive.md).

Historical branch descriptions referenced by older changelog entries are in the
[setup-revision branch table](https://github.com/BlockMachineHQ/prototype/blob/9b6b828dc70d8485e23edee39455b71c080f6fb2/STATUS.md#branches)
and the verbatim archive above. Discover current branch/worktree identity with git;
do not select work or infer promotion from the historical table.
