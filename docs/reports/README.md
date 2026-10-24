# Reports and evidence

Start with the recent highlights, then use the complete topic index below. Reports
are point-in-time evidence for their named revisions, inputs and machines;
“running”, “landed” and “accepted” describe that report's scope, not today's state.
Current priorities belong in [STATUS](../../STATUS.md). Older references to
`PROGRESS.md` describe the historical tracker, which is absent from this checkout.

## Recent highlights

- **October 14 — repair lock scope:** [matched local measurements](2026-10-14-repair-window-lock-scope.md)
  reduced dense-prefix median planning from 6.654 ms to 0.018 ms. These are
  synthetic index-shape microbenchmarks, not live throughput acceptance. The full
  gate stopped at existing replay Clippy errors; separate checks are recorded.
- **September 25 — repair/live intake:** [A1 profile](2026-09-25-a1-repair-live-intake-profile.md)
  measured 3.695 processed slot numbers/s over 30.041 seconds, with 50 repair
  and 61 live completion events. Earlier/later windows differ in workload and
  cache state; the observed request reduction is not a causal speedup result.
- **September 22 — storage:** [RAM-first experiment](2026-09-22-ram-first-store-experiment.md)
  eliminated 97.4334% of observed root-attempt encoded bytes, including final
  drain. Segment space did not improve; cold-pressure median drain-inclusive
  time increased 22.07%. This is write elision, not equivalent device-I/O savings.
  Read the [working-set review](2026-09-22-store-working-set-coalescing-review.md)
  and [P1 telemetry bundle](2026-09-22-p1-store-access/README.md) for the baseline.
- **September 21 — native execution:** [D1 validation](2026-09-21-d1-native-session-validation.md)
  records exact BM/Agave revisions, Linux checks and a matched-input experiment;
  [typed backend faults](2026-09-21-native-backend-fault-contract.md) explains why
  caught infrastructure panics were incompatible with the binary's fatal hook.
- **September 13–20 — catch-up and tip hold:** [fresh paired replay](2026-09-13-fresh-replay/README.md),
  [A1 threshold-qualified hold](2026-09-13-valid-tip-hold/README.md),
  [P1 September 15 hold](2026-09-15-p1-tip-hold-772ea5e.md), and
  [September 20 caught-up transition](2026-09-20-p1-caught-up.md) provide distinct
  windows. A1's 30-minute observation added ten unreconciled age-outs despite
  zero mismatches. These are not interchangeable lag definitions or proof of
  complete oracle coverage.

## Read by era and evidence strength

- **Historical confirmation-gated era (June–early September):** confirmed-tip
  catch-up and long soaks predate today's multi-fork path. The
  [July implementation audit](2026-07-13-full-implementation-audit.md) corrects
  earlier fidelity/coverage claims. [September 2 commitments](2026-09-02-cluster-commitments-landed.md)
  still ran on the 52% gate; retained-bank/shadow work did not itself remove it.
- **Transition and current multi-fork lineage:** the
  [September 8 S7 cutover](2026-09-08-s7-cutover-latch-removal.md) removed the
  one-shot latch; the [first canary](2026-09-08-s7-cutover-p1-first-canary.md)
  failed. Subsequent root, native-runtime and storage reports describe fixes and
  bounded validation on this lineage. The September 15 report's “first” tip-hold
  wording must be read in this lineage, not as erasing earlier confirmed-tip soaks.
- **Limits:** a build/test gate is not a live soak; a successful clean reopen is
  not a crash-recovery matrix. Zero mismatches covers reconciled hashes, not all
  computed hashes: retain pending and age-out counts. Different traffic, ingress,
  hardware, process age and cache state limit before/after comparisons. Nested
  elapsed timers are not CPU concurrency; RSS and file cache are not additive.
  Read corrections and terminal updates before relying on an earlier verdict.

## Artifacts and bundles

Bundle landing pages are included in the index as **bundle** entries. They own
capture identity, quality and artifact inventories. This checkout includes HTML
and JSON for the two D1 September 12 bundles, plus a PDF for native-cache;
the P1 September 22 bundle includes `index.html.gz` (decompress a copy to view)
and `summary.json`. September 13 bundles retain different subsets of summaries,
identity and quality records; a landing page does not guarantee raw samples exist.

Absolute host paths, `/tmp` paths, sibling `../profiles` copies and historical
`docs/logs` references are provenance, not downloadable artifacts in this tree.
Check the bundle contents and report manifests/checksums before reproducing an
analysis; missing raw captures limit independent reanalysis. The August 9 cold
launch and August 10 commissioning/live-check documents are explicitly **missing
evidence markers**, not successful reports. Branch-only evidence is linked
separately below; it does not establish that its feature shipped on `bm-open`.

## Complete topic index

All Markdown reports beneath this directory are linked below, including nested
bundle READMEs; this navigation page is excluded. Entries run newest-first within
each category. Categories and shortened titles are navigation aids, not verified
result labels; reports may span several topics. Curated findings above are based
on report contents, not inferred from filenames.

### Bootstrap / snapshot / restart

- [2026-09-13 Fresh replay — bundle](2026-09-13-fresh-replay/README.md)
- [2026-09-11 Fresh cold-bootstrap handoff](2026-09-11-fresh-cold-bootstrap-handoff.md)
- [2026-09-11 Cold-run monitoring](2026-09-11-cold-run-monitoring.md)
- [2026-09-10 Base-fold verification wedge](2026-09-10-base-fold-verify-wedge.md)
- [2026-09-09 Account locks and snapshot verification](2026-09-09-account-locks-snapshot-verification.md)
- [2026-08-23 Agave 4.2.1 clean resume and override](2026-08-23-d1-agave-421-clean-resume-override.md)
- [2026-08-19 Peer diagnostic stopped](2026-08-19-d1-a1-peer-diagnostic-stopped.md)
- [2026-08-09 Schema-v10 cold launch — missing evidence marker](2026-08-09-p1-schema-v10-cold-launch.md)
- [2026-07-15 Fresh-download eight-hour soak](2026-07-15-cold-fresh-download-8h-soak.md)
- [2026-07-14 Zero-RPC integration soak](2026-07-14-core-norpc-integration-soak.md)
- [2026-07-13 COW/oracle fault smoke](2026-07-13-phase2-cow-oracle-smoke.md)
- [2026-07-03 Jito cold start and bounded delta](2026-07-03-jito-cold-start-bounded-delta.md)
- [2026-06-30 mmap-store cold start](2026-06-30-mmap-store-cold-start.md)
- [2026-06-29 Streaming extract and fresh incremental](2026-06-29-streaming-extract-fresh-incremental.md)
- [2026-06-27 Jito ingress catch-up](2026-06-27-jito-ingress-catchup.md)
- [2026-06-20 Parallel-spool bootstrap soak](2026-06-20-parallel-spool-soak.md)

### Storage / memory

- [2026-09-22 Working-set and coalescing review](2026-09-22-store-working-set-coalescing-review.md)
- [2026-09-22 Store-access audit](2026-09-22-store-access-audit.md)
- [2026-09-22 RAM-first experiment](2026-09-22-ram-first-store-experiment.md)
- [2026-09-22 P1 store access — bundle](2026-09-22-p1-store-access/README.md)
- [2026-09-22 D1 Turbine/RAM profile](2026-09-22-d1-turbine-ram-profile.md)
- [2026-09-19 Root-preimage results](2026-09-19-a1-root-preimage-results.md)
- [2026-09-19 Root-preimage baseline](2026-09-19-a1-root-preimage-baseline.md)
- [2026-09-15 Flush-barrier decoupling](2026-09-15-root-flush-barrier-decoupling.md)
- [2026-09-15 Root-cost iteration 2](2026-09-15-p1-root-cost-iteration2.md)
- [2026-09-15 Root-cost iteration 1](2026-09-15-p1-root-cost-iteration1.md)
- [2026-09-13 A1 slowdown transition — bundle](2026-09-13-a1-transition/README.md)
- [2026-09-12 Native program-cache replacement](2026-09-12-native-program-cache-replacement.md)
- [2026-09-11 P1/A1/Agave resource sample](2026-09-11-p1-a1-agave-resource-sample.md)
- [2026-09-10 Ranked cache replacement](2026-09-10-ranked-cache-replacement-iteration4.md)
- [2026-09-10 Cache admission diagnosis](2026-09-10-cache-admission-iteration3.md)
- [2026-09-09 Verified compiled rediscovery](2026-09-09-verified-compiled-rediscovery.md)
- [2026-09-09 Useful-idle cache retention](2026-09-09-useful-idle-cache-retention.md)
- [2026-09-08 Retention-capacity night](2026-09-08-retention-capacity-night.md)
- [2026-08-31 P1/A1/Agave memory pressure](2026-08-31-p1-a1-agave-memory-pressure-sample.md)
- [2026-08-21 Gossip slot-port RSS stop](2026-08-21-d1-gossip-slot-port-rss-stop.md)
- [2026-08-12 Schema-v10 terminal outcomes](2026-08-12-p1-d1-schema-v10-terminal.md)
- [2026-08-10 Schema-v10 live check — missing evidence marker](2026-08-10-p1-d1-schema-v10-live-check.md)
- [2026-08-06 Schema-v9 memory-guard stop](2026-08-06-store-v9-cold-memory-guard.md)
- [2026-07-25 Epoch/checkpoint pressure OOM](2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)
- [2026-07-14 Jemalloc/prep-depth-16 check](2026-07-14-jemalloc-prep16-final.md)
- [2026-07-03 Base-index account-loss RCA](2026-07-03-base-index-jump-table-account-loss.md)
- [2026-06-30 Lag and SIGBUS soak failure](2026-06-30-jito-soak-prepare-slot-divergence-sigbus.md)

### Replay / runtime

- [2026-09-21 Native-session integration](2026-09-21-native-session-integration.md)
- [2026-09-21 Native-session extraction experiment](2026-09-21-native-session-extraction-experiment.md)
- [2026-09-21 Native backend fault contract](2026-09-21-native-backend-fault-contract.md)
- [2026-09-21 D1 native-session validation](2026-09-21-d1-native-session-validation.md)
- [2026-09-20 RA-4 verification primitives](2026-09-20-ra4-verification-primitives.md)
- [2026-09-20 RA-3 entry-batch prerequisite](2026-09-20-ra3-entry-batch-prerequisite.md)
- [2026-09-20 RA-2/3 native batch delivery](2026-09-20-ra23-native-batch-delivery.md)
- [2026-09-20 RA-2 owned batch preparation](2026-09-20-ra2-owned-batch-preparation.md)
- [2026-09-20 P1 native-delivery deployment](2026-09-20-p1-native-delivery-deployment.md)
- [2026-09-20 P1 caught up](2026-09-20-p1-caught-up.md)
- [2026-09-20 A1/P1 direct-ingress baseline](2026-09-20-a1-p1-direct-ingress-baseline.md)
- [2026-09-20 A1 entry-batch deployment](2026-09-20-a1-entry-batch-deployment.md)
- [2026-09-19 RA-2 indexed sanitation](2026-09-19-ra2-indexed-sanitation.md)
- [2026-09-19 A1 RA-2 deployment](2026-09-19-a1-ra2-deployment.md)
- [2026-09-15 P1 tip hold](2026-09-15-p1-tip-hold-772ea5e.md)
- [2026-09-13 Valid-tip hold — bundle](2026-09-13-valid-tip-hold/README.md)
- [2026-09-11 Storage-independent replay workers](2026-09-11-storage-independent-replay-workers.md)
- [2026-09-11 Shared-read rebase](2026-09-11-shared-read-rebase.md)
- [2026-09-11 D1 storage-independent replay monitoring](2026-09-11-d1-storage-independent-replay-monitor.md)
- [2026-09-11 Catch-up night](2026-09-11-catchup-night.md)
- [2026-09-11 Catch-up continuation](2026-09-11-catchup-continuation.md)
- [2026-09-10 Throughput/performance iterations — corrected claims](2026-09-10-replay-throughput-sample-and-perf-iteration1.md)
- [2026-09-09 Native transaction scheduling](2026-09-09-native-transaction-scheduling.md)
- [2026-09-09 Runtime imports: first slice](2026-09-09-runtime-imports-first-slice.md)
- [2026-09-09 Runtime imports: core-BPF/snapshot](2026-09-09-runtime-imports-core-bpf-snapshot.md)
- [2026-09-09 Fee admission, migration and rejection repair](2026-09-09-admission-migration-rejection-repair.md)
- [2026-09-08 Core replayer night](2026-09-08-core-replayer-night.md)
- [2026-09-07 Ready-replay P1 gate](2026-09-07-ready-replay-p1-gate.md)
- [2026-09-07 Ready-replay budget](2026-09-07-ready-replay-budget.md)
- [2026-09-07 Ready-replay A1 benchmark](2026-09-07-ready-replay-a1-benchmark.md)
- [2026-08-16 Temporary replay analysis — see terminal update](2026-08-16-v01-d1-temporary-replay-analysis.md)
- [2026-08-16 Missing-ALT fatal](2026-08-16-v01-d1-missing-alt-fatal.md)
- [2026-07-15 Agave parity compatibility](2026-07-15-replay-agave-parity-compat.md)
- [2026-07-14 Replay-seal worker split](2026-07-14-replay-seal-hd8-ab.md)
- [2026-07-14 Replay-seal completed-slot A/B/A](2026-07-14-replay-seal-completed-slot-ab.md)
- [2026-07-09 Agave 4.1 Jito soak](2026-07-09-agave-4.1-jito-soak.md)
- [2026-07-05 S1/S2 replay soak](2026-07-05-wip-replay-s1-s2-soak.md)
- [2026-06-27 Unified-scheduler host A/B](2026-06-27-w4-unified-scheduler-host-ab.md)

### Forks / commitments / oracle

- [2026-09-10 Vote-admission evidence lifetime](2026-09-10-vote-admission-evidence-lifetime.md)
- [2026-09-09 Shared consensus imports](2026-09-09-runtime-imports-consensus.md)
- [2026-09-09 Gossip admission contract](2026-09-09-gossip-admission-contract.md)
- [2026-09-08 Tower split roots and ratchet](2026-09-08-tower-split-roots-and-ratchet.md)
- [2026-09-08 S7 first canary](2026-09-08-s7-cutover-p1-first-canary.md)
- [2026-09-08 S7 latch removal](2026-09-08-s7-cutover-latch-removal.md)
- [2026-09-08 Agave verbatim replay audit](2026-09-08-agave-verbatim-replay-audit.md)
- [2026-09-07 STRAND reference evidence](2026-09-07-strand-reference-evidence.md)
- [2026-09-07 Pre-latch P1 gate](2026-09-07-prelatch-p1-gate.md)
- [2026-09-07 Pre-latch integration](2026-09-07-prelatch-integration.md)
- [2026-09-07 Pre-latch D1 canary](2026-09-07-prelatch-d1-canary.md)
- [2026-09-07 Pre-latch A1 diagnostic](2026-09-07-prelatch-a1-diagnostic.md)
- [2026-09-07 Pending-metadata P1 gate](2026-09-07-pending-metadata-p1-gate.md)
- [2026-09-07 Pending-metadata fix](2026-09-07-pending-metadata-fix.md)
- [2026-09-07 Pending-metadata A1 diagnostic](2026-09-07-pending-metadata-a1-diagnostic.md)
- [2026-09-07 Observer-root preparation](2026-09-07-observer-root-preparation.md)
- [2026-09-07 Observer-root P1 canary](2026-09-07-observer-root-p1-canary.md)
- [2026-09-07 Confirmation headroom](2026-09-07-confirmation-headroom.md)
- [2026-09-06 STRAND/oracle local hardening](2026-09-06-strand-oracle-local-hardening.md)
- [2026-09-06 Speculative-replay prerequisites](2026-09-06-spec-replay-landing-prerequisites.md)
- [2026-09-06 Retained-bank P1 canary](2026-09-06-retained-bank-p1-canary.md)
- [2026-09-06 Retained-bank local validation](2026-09-06-retained-bank-local-validation.md)
- [2026-09-06 Retained-bank A1 diagnostic soak](2026-09-06-retained-bank-a1-diagnostic-soak.md)
- [2026-09-06 A1 canary handoff](2026-09-06-a1-canary-30c8027-handoff.md)
- [2026-09-06 A1 canary follow-up](2026-09-06-a1-canary-30c8027-followup.md)
- [2026-09-04 Speculative selection stack](2026-09-04-spec-replay-selection-stack.md)
- [2026-09-04 Phase 4/5 switch plan](2026-09-04-phase45-plan-and-switch-assembly.md)
- [2026-09-04 ALT view-hole findings](2026-09-04-alt-view-hole-findings.md)
- [2026-09-03 Speculative execution](2026-09-03-phase2-speculative-execution.md)
- [2026-09-03 Phase 2 slices and ancestry wedge](2026-09-03-phase2-slices-and-ancestry-wedge.md)
- [2026-09-02 Cluster commitments](2026-09-02-cluster-commitments-landed.md)
- [2026-09-02 Blocker-4 canary acceptance](2026-09-02-blocker4-fix-p1-canary-acceptance.md)
- [2026-09-01 Blocker-4 stall evidence](2026-09-01-blocker4-stall-evidence.md)
- [2026-07-14 Verified gossip-vote smoke](2026-07-14-verified-gossip-vote-smoke.md)

### Spool / repair

- [2026-10-14 Repair-window lock scope](2026-10-14-repair-window-lock-scope.md)
- [2026-09-25 Repair/live-intake experiment](2026-09-25-repair-live-intake-experiment.md)
- [2026-09-25 A1 repair/live-intake profile](2026-09-25-a1-repair-live-intake-profile.md)
- [2026-09-07 Spool-floor P1 gate](2026-09-07-spool-floor-p1-gate.md)
- [2026-09-07 Spool-floor fix](2026-09-07-spool-floor-fix.md)
- [2026-09-07 Spool-floor D1 resume](2026-09-07-spool-floor-d1-resume.md)
- [2026-07-05 Shred ring and repair-only recovery](2026-07-05-shred-ring-jito-crash-repair-recovery.md)
- [2026-07-04 Shred-window contention death spiral](2026-07-04-shred-window-lock-contention-death-spiral.md)

### Epoch

- [2026-09-09 Sysvar/rent/reward corrections](2026-09-09-sysvar-rent-reward-corrections.md)
- [2026-09-09 Reward/stake runtime imports](2026-09-09-runtime-imports-rewards-stakes.md)
- [2026-09-02 Epoch 1027 / SIMD-0392 halt and fix](2026-09-02-epoch-1027-simd-0392-clean-halt.md)
- [2026-08-19 Slot-time guard halt](2026-08-19-d1-slot-time-guard-halt.md)
- [2026-07-22 Live epoch-boundary match](2026-07-22-wip-epoch-live-boundary-match.md)
- [2026-07-20 Epoch 1004 boundary halt](2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md)
- [2026-07-15 Epoch integration promotion](2026-07-15-epoch-wip-integration-promotion.md)
- [2026-07-08 Epoch-boundary soak — blocked crossing](2026-07-08-epoch-boundary-live-soak.md)

### Fanout / GPA

- [2026-07-15 WSS confirmed-lag smoke](2026-07-15-wss-confirmed-lag-smoke.md)

GPA reports below are **branch-only**, absent from this checkout. The origin was
verified as `https://github.com/BlockMachineHQ/prototype.git`; each path exists
in local Git at `fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e`, the archived remote
GPA tip recorded in the [branch archive](2026-10-10-branch-archive.md). Links pin
that commit, rather than assuming a moving branch or inventing local paths.
These titles identify evidence to explore, not independently verified results.

- [2026-09-10 GPA vote-admission rebase gate](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-10-gpa-vote-admission-rebase-gate.md)
- [2026-09-10 GPA runtime-imports rebase D1 gate](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-10-gpa-runtime-imports-rebase-d1-gate.md)
- [2026-09-04 Phoenix GPA index/RPC validation](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-04-d1-phoenix-gpa-index-and-rpc-validation.md)
- [2026-09-04 GPA promoted fresh soak](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-04-d1-gpa-promoted-fresh-soak.md)
- [2026-09-04 Fresh stakes seed skip](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-04-d1-fresh-stakes-seed-skip.md)
- [2026-09-02 GPA v11 witness abort](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-02-d1-gpa-v11-witness-abort.md)
- [2026-09-02 GPA Stage B SIMD-0392 halt](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md)
- [2026-09-02 GPA Stage B clean v11 cycle](https://github.com/BlockMachineHQ/prototype/blob/fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e/docs/reports/2026-09-02-d1-gpa-stageb-clean-v11-cycle.md)

For fanout capacity evidence referenced by other reports but absent here, use
the archive's fanout/local, fanout/remote and fanout-bench revisions. Inspect
`git ls-tree -r --name-only <revision> docs/reports` and then
`git show <revision>:<path>`; the archive documents recovery if the object is not
available locally. This avoids treating historical references as available files.

### Profiling / integration / history

- [2026-10-10 Branch archive and recovery](2026-10-10-branch-archive.md)
- [2026-09-15 P1 lag-episode final profile](2026-09-15-p1-lag-episode-final-profile.md)
- [2026-09-12 D1 native-cache profile — bundle](2026-09-12-d1-native-cache-profile/README.md)
- [2026-09-12 D1 degraded-state profile — bundle](2026-09-12-d1-degraded-profile/README.md)
- [2026-09-11 Catch-up integration](2026-09-11-storage-independent-catchup-integration.md)
- [2026-09-11 Shared-read/worker integration](2026-09-11-shared-read-worker-integration.md)
- [2026-09-11 Library honesty audit, Tier 3](2026-09-11-lib-honesty-tier3.md)
- [2026-09-11 Library honesty audit](2026-09-11-lib-honesty-audit.md)
- [2026-09-11 Dashboard operator validation](2026-09-11-dashboard-operator-validation.md)
- [2026-09-10 Replay metrics, Phase 1](2026-09-10-replay-metrics-phase1.md)
- [2026-09-07 Pre-latch host preparation](2026-09-07-prelatch-host-preparation.md)
- [2026-09-07 Pinned observer reference night](2026-09-07-pinned-observer-night.md)
- [2026-09-01 Phase 0 classification/node tier](2026-09-01-phase0-classification-and-node-tier.md)
- [2026-08-31 Phase 0 capture/harness](2026-08-31-phase0-capture-and-harness.md)
- [2026-08-31 Observer-profile validation](2026-08-31-observer-profile-validation.md)
- [2026-08-10 D1 commissioning — missing evidence marker](2026-08-10-bm-eu-d1-debian-commissioning.md)
- [2026-07-14 Safe-core cleanup soak](2026-07-14-safe-core-cleanup-soak.md)
- [2026-07-14 Replay-seal core-rebase audit](2026-07-14-replay-seal-core-rebase-audit.md)
- [2026-07-13 Full implementation audit](2026-07-13-full-implementation-audit.md)
- [2026-07-13 Core-before-epoch plan — archived decision](2026-07-13-core-before-epoch-plan.md)
- [2026-07-09 Cleanup audit — corrected scope](2026-07-09-cleanup-audit.md)
