# bm v0.1 project tracker

This file is the project manager's tracker for current state, targets, urgent
blockers, known problems, and milestone gates. Agent policy and source routing
live in `CLAUDE.md`; landed changes and validation events live in
`CHANGELOG.md`; revision-specific evidence lives in `docs/reports/`. Runtime
behavior is defined by Rust code and tests.

**Last updated:** 2026-08-22.

## Current state

### Branches

| Branch | Role | State |
|---|---|---|
| `agave-4.2.1` | Current migration and acceptance line | Branched from accepted base `v0.1-cleanup @ c2b3a38`; migration committed at `9069f8c`, pinned snapshot-peer support at `b37dce5`, historical slot parameters at `a98b8cf`, and ALT fatal evidence at `5d8af88`. The local gate is green (300 tests). D1 acceptance remains open. |
| `v0.1-cleanup` | Accepted migration base | Infrastructure ownership split from the product repository at `c2b3a38`; accepted as the base for `agave-4.2.1`. |
| `v0.1` | Maintained integration line | Reconstructed from the complete Tower-era epoch implementation, schema-v9 store fixes, and schema-v10 clean-shutdown persistence. Local Cargo gates pass; D1 runtime acceptance remains open. |
| `main`, `wip`, `wip-fast`, `wip-frontier`, `wip-next`, `ops/*` | Historical/reference lines | Untouched by the v0.1 reconstruction. |

The operator selected `v0.1-cleanup @ c2b3a38`, rather than `v0.1`, as the
Agave 4.2.1 migration base. Promotion remains a separate decision after the
migration line passes its acceptance gate.

### Runtime candidate

The current line resolves Agave 4.2.1 from recovery fork
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`, which is upstream
`v4.2.1 @ c4b48df` plus the Bank-free `shred::recover` export bm requires.

Commit `a98b8cf` ports Agave's historical 350/300/250/200 ms slot-parameter
archive. `reduce_slot_time_to_350ms` activated at slot `440208000`, with its
epoch-rounded bank-state effect beginning at `440640000`. The port applies that
history to timestamps, inflation, rewards, and PoH parameters and archives the
reduced execution limits. Cost admission remains a P0-3 gap, and shred intake
still uses legacy superset receive caps. Commit `5d8af88` adds bounded ALT fatal
evidence and lifecycle diagnostics.

The 2026-08-21 D1 diagnostic bootstrapped from gossip, passed the bank-hash
self-check, replayed 2,884 slots with 2,884 exact matches and zero mismatches,
and exercised live F1 ingress, repair, ALT lifecycle processing, and the current
slot-time regime. It was stopped at 24.39 GiB RSS because of an erroneous 24 GiB
ceiling; **there is no RSS ceiling**. The stop path interrupted the `bm | tee`
pipeline, prevented checkpoint publication, and left the 528 GiB store dirty.
That store is terminal and must not be reopened or reused. See the
[terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md).

The earlier 2026-08-16 dirty store and 2026-08-19 diagnostic paths were removed.
No retained clean extraction is available on D1. A replacement fresh bootstrap
therefore requires a new path and approximately 550--600 GiB of extraction.

The v0.1 runtime product tree is byte-identical to historical schema-v10
implementation `fda733e` across `Cargo.toml`, `Cargo.lock`, `bin/`, `lib/`, and
the bm Grafana dashboard. Schema v10 publishes one reusable checkpoint only
after a clean shutdown; every crash, fatal exit, mismatch, interrupted final
publication, dirty store, or old schema requires a fresh network snapshot.

## Targets to meet

1. Replay current mainnet from a fresh snapshot on the Agave 4.2.1 line with
   exact oracle matching and no reconciled mismatch, fatal, mandatory-channel
   failure, prefetch fault, or store/flush failure.
2. Clear or deterministically contain the observed blockers that can fail an
   unattended acceptance run.
3. Starting at the first exact oracle match, run for 48 uninterrupted hours
   while preserving exact computed/matched/unreconciled/pending accounting.
4. Cleanly stop after 48 hours, publish a reusable checkpoint, reopen the same
   clean store, obtain at least 128 new exact matches within two hours, and
   cleanly stop again.
5. Decide promotion only after the runtime acceptance evidence is complete.

## Blockers (urgent)

1. [ ] **Fix operator stop and checkpoint publication.** `make d1-stop` sends
   Ctrl-C to the tmux foreground pipeline (`bm | tee`) rather than bm alone.
   Signal bm, keep logging alive through shutdown, preserve the real exit status,
   wait for bounded checkpoint publication, and verify `state.bin`, the resume
   marker, and absence of `delta/dirty` locally before another D1 clean-stop test.
2. [ ] **Finish live validation of historical slot parameters.** The port is
   locally green and the 2026-08-21 run produced 2,884 current-mainnet exact
   matches, but the erroneous stop prevented the requested sustained evidence
   window and clean checkpoint/reopen proof.
3. [ ] **Classify the recurrent missing/inactive-ALT fatal.** The diagnostic
   sidecar and lifecycle coverage are landed. Fresh-snapshot reproduction,
   physical-absence versus inactivity classification, and any causal fix remain.
4. [ ] **Diagnose the zero-subtree-stake confirmation stall.** Explain why child
   `438454330` retained zero stake for 12,040 seconds and preserve the accepted
   and rejected vote-weight trail before assigning causality.
5. [ ] **Make the 32-GiB stall envelope safe.** Bound protected Zone-H memory
   during an indefinite confirmation stall and prove spill/promotion recovery
   without OOM, prefetch faults, or block starvation.
6. [ ] **Close block/FEC identity for the observed invalid-entry fatal.** Carry
   canonical block/Merkle/FEC identity through receive, recovery, completion,
   repair, fork choice, and take, and reject conflicts deterministically.
7. [ ] **Secure an ingress path for later runs.** Jito announced ShredStream
   shutdown for 2026-09-05. A run after that date needs a known available shred
   source; historical F1 availability is not sufficient.

## Known problems

These are all currently known correctness, durability, and operational gaps.
Urgent target blockers are repeated above so their ordering remains visible.

| ID | Status | Problem |
|---|---|---|
| P0-1 | Partial | Oracle reconciliation is persisted and age-outs are explicit, but coverage remains bounded and non-contiguous. The 2026-08-16 run ended with one permanent age-out and 1,607 pending hashes. |
| P0-2 | Partial | Verified gossip votes supplement fork choice, but execution-unverified descendant votes still carry stake. The observed zero-subtree-stake stall remains unclassified. |
| P0-3 | Open | Complete Agave admission controls and status-cache parity are absent. Historical execution-limit values are archived, but cost admission is not enforced. |
| P0-4 | Guarded | Only a successfully published clean-shutdown checkpoint is reusable. Crash, fatal, OOM, interrupted publication, or dirty state requires a fresh snapshot. The current stop wrapper breaks the clean-stop path. |
| P0-5 | Open | Downloaded snapshot identity and account state are trusted rather than cryptographically verified. |
| P0-6 | Partial | Supported Tower-era transitions are implemented or guarded, but a live generated/restored `1007 -> 1008` transition and clean reopen remain unproved. |
| P0-7 | Open | Completion trimming can strand a complete block permanently. |
| P0-8 | Fixed | Destructive shred cleanup is confined to an owned, protected window child. |
| P0-9 | Partial | Major fatal/feed/flush paths are supervised, but not every mandatory receiver, prefilter, sigverify, decode, feed, tip, vote-listener, repair, and flush worker reports typed termination. |
| P0-10 | Open | Slot-only identity cannot represent conflicting block/FEC versions. The invalid-entry fatal remains unclassified. |
| ALT | Open | A transaction can fail fatally because an address lookup table is absent or inactive. Evidence capture is landed; root cause and causal fix are open. |
| SLOT-TIME | Validation open | Historical 350/300/250/200 ms behavior is ported and current-mainnet exact matches were observed, but sustained D1 and restart evidence remain open. |
| STOP | Open | The supported D1 stop wrapper interrupts the logging pipeline and can prevent clean checkpoint publication. |
| SIMD-0392 | Guarded | bm fails closed if SIMD-0392 is active because its reward adjustment is not ported. |
| COMMISSION | Open | The Agave 4.2.1 inflation-commission extension of `custom_commission_collector` is not ported. |
| SHRED-CAPS | Open | Shred intake retains legacy superset receive caps rather than enforcing historical reduced caps. |
| D1-STATE | Operational | No clean reusable D1 extraction exists. The 2026-08-21 528 GiB store is terminal/dirty; the earlier stores and source paths are absent. |
| INGRESS | Deadline | Jito ShredStream is scheduled to shut down on 2026-09-05, so later runtime validation needs another available source. |

The authoritative baseline definitions for P0-1 through P0-10 remain in the
[implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md).

## Target milestones

### v0.1 baseline integrity

- [x] Runtime product tree matches historical `fda733e`.
- [x] Schema-v10 targeted tests cover deterministic N -> N+1 -> restart -> N+2.

### Agave 4.2.1 migration

- [x] Branch from the accepted `v0.1-cleanup @ c2b3a38` base.
- [x] Pin the minimal Agave 4.2.1 recovery fork.
- [x] Port historical slot-time parameters and add boundary/restart coverage.
- [x] Add ALT fatal evidence and lifecycle diagnostics.
- [x] Bootstrap and obtain current-mainnet exact matches on D1.
- [ ] Complete a sustained current-mainnet evidence window without an artificial
  resource stop.

### D1 runtime acceptance

- [ ] Clear or deterministically contain the urgent correctness blockers.
- [ ] Prove the supported stop path publishes a reusable clean checkpoint.
- [ ] Start from a fresh snapshot and fresh paths; never reopen a terminal store.
- [ ] Reach replay with exact accounting and zero reconciled mismatch, fatal,
  mandatory-channel failure, prefetch fault, or store/flush failure.
- [ ] Run for 48 uninterrupted hours from the first exact oracle match.
- [ ] Cleanly stop, reopen, obtain at least 128 new exact matches within two
  hours, and cleanly stop again.
- [ ] Review the complete evidence and make a separate promotion decision.

### Follow-on work

- [x] Add `--snapshot-peer` and `--snapshot-peer-only` support.
- [x] Validate pinned-peer discovery and transfer against A1 before it became
  unavailable.
- [ ] Close remaining non-urgent P0 problems required for a usable MVP.

## Dependencies

- D1 is the operator-managed Debian host `bm-eu-d1`; `snapshot` is a historical
  SSH alias, not its canonical name. Current machine facts and provenance live in
  [`docs/machines/bm-eu-d1.md`](docs/machines/bm-eu-d1.md).
- Repository-owned D1 configuration is limited to
  [`ops/d1/nftables.conf`](ops/d1/nftables.conf). Remote-machine usage rules live
  in [`CLAUDE.md`](CLAUDE.md#remote-development-machines).
- Snapshot and shred/telemetry inputs are external dependencies. When available,
  A1 and F1 are the default `bm-infra` resources for running `bm` on D1; their
  interfaces and ownership are summarized in
  [`docs/machines/bm-eu-d1.md`](docs/machines/bm-eu-d1.md#default-bm-infra-resources).
- Jito announced ShredStream shutdown for 2026-09-05. Future validation must name
  an ingress source that is available at run time.

## Evidence

- [Agave 4.2.1 migration design](docs/design/agave-4.2.1-migration.md)
- [D1 gossip slot-port terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md)
- [D1 slot-time guard halt](docs/reports/2026-08-19-d1-slot-time-guard-halt.md)
- [D1 A1-peer disk-projection stop](docs/reports/2026-08-19-d1-a1-peer-diagnostic-stopped.md)
- [v0.1 recurrent missing-ALT fatal](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md)
- [Temporary v0.1 D1 replay analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md)
- [Schema-v10 mixed-machine terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md)
- [Live Tower-era epoch-boundary match](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [Authoritative implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md)
