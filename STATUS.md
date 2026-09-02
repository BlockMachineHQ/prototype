# bm v0.1 project tracker

This file is the project manager's tracker for current state, targets, urgent
blockers, known problems, and milestone gates. Agent policy and source routing
live in `CLAUDE.md`; landed changes and validation events live in
`CHANGELOG.md`; revision-specific evidence lives in `docs/reports/`. Runtime
behavior is defined by Rust code and tests.

**Last updated:** 2026-09-02.

## Current state

### Branches

| Branch | Role | State |
|---|---|---|
| `main` | Current Agave 4.2.1 baseline | Promoted from the accepted `v0.1-cleanup @ c2b3a38` base under an explicit early-promotion override. Runtime candidate `69fca45` clean-resumed the D1 checkpoint, added 238 exact matches, and clean-stopped through the corrected operator path. The local gate is green (300 tests), but the 48-hour and remaining correctness gates are not satisfied. |
| `v0.1-fanout` | Active development line | Rebased onto the promoted `main` baseline during the 2026-08-23 branch archival. This is the only maintained development branch. |
| `v0.1-gpa` | GPA integration line | Rebased onto `v0.1-fanout`. Schema-v11 Stage A owner identity, durable base indexes, configured convergence, freshness watermarks, and indexed stakes seeding are landed through `f21cb54`; the merge-time owner-index locality fix is D1-validated. Stage B landed as the indexed store engine (`8235118`), bridge program-account reader (`dc5fe5f`), and `getProgramAccounts` binding (`4c4d894`), with the post-rebase full local gate green (371 tests) and dependency pins unchanged. On 2026-09-02 the operator overrode the clean-v11 landing gate: land and push Stage B first, replace the running D1 witness with a fresh Stage-B run, and keep the clean-v11 cycle open as pending acceptance. |

The operator selected `v0.1-cleanup @ c2b3a38`, rather than `v0.1`, as the
Agave 4.2.1 migration base. On 2026-08-23 the operator explicitly overrode the
remaining acceptance gates and selected the line for promotion. This is recorded
as an override, not as a full gate pass.

All other branch refs and their linked worktrees were retired on 2026-08-23.
History already merged into `main` remains reachable there. The stacked legacy
`wip` and ops history is preserved at
`archive/pre-v0.1-fanout-legacy @ ea2f565`; the final uncommitted frontier notes
were committed and preserved separately at
`archive/wip-frontier-terminal @ 87e9123`. Earlier unmerged references remain at
`archive/wip-mod @ 7354f13` and `archive/wip-wire @ 52b23b8`.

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

The 2026-08-22 through 2026-08-23 D1 run bootstrapped from a fresh snapshot,
passed self-check, and ran exact replay for about 19 hours 46 minutes. A direct
`SIGINT` published a clean checkpoint at slot `441110728`. Candidate `69fca45`
reopened that same store without snapshot acquisition, added 238 exact matches,
and clean-stopped through the corrected `make d1-stop` at slot `441110966`.
Terminal accounting was `194643 computed = 194615 matched + 26 age-outs + 2
pending`, with zero mismatch. The fresh leg's two initial-handoff prefetch faults
and the shortened window were explicitly accepted for early promotion; other
urgent blockers remain open. See the
[override report](docs/reports/2026-08-23-d1-agave-421-clean-resume-override.md).

The 2026-08-21 D1 diagnostic bootstrapped from gossip, passed the bank-hash
self-check, replayed 2,884 slots with 2,884 exact matches and zero mismatches,
and exercised live F1 ingress, repair, ALT lifecycle processing, and the current
slot-time regime. It was stopped at 24.39 GiB RSS because of an erroneous 24 GiB
ceiling; **there is no RSS ceiling**. The stop path interrupted the `bm | tee`
pipeline, prevented checkpoint publication, and left the 528 GiB store dirty.
That store is terminal and must not be reopened or reused. See the
[terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md).

The current D1 extraction is clean and closed at slot `441110966`. It is not
authorized for another reopen. Any failed, dirty, incompatible, or interrupted
future use makes it terminal and requires a fresh path. The earlier 2026-08-16
dirty store and 2026-08-19 diagnostic paths were removed.

The `main` runtime product tree is byte-identical to historical schema-v10
implementation `fda733e` across `Cargo.toml`, `Cargo.lock`, `bin/`, `lib/`, and
the bm Grafana dashboard. The `v0.1-gpa` development line uses schema v11 and
refuses every schema-v10 store. Its next D1 run therefore requires a fresh
snapshot and fresh runtime path; the existing closed extraction remains
non-reusable independently of the schema change.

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

The 2026-08-23 promotion is an explicit operator override of targets 1 through 4,
not evidence that they passed. The checkpoint/reopen portion of target 4 passed
with two clean stops and 238 new post-resume exact matches, but its preceding
48-hour condition did not. Open blockers and the 48-hour target remain the true
bar before `main` can be called fully gated.

## Blockers (urgent)

1. [x] **Fix operator stop and checkpoint publication.** `make d1-stop` now
   identifies the exact run binary, signals bm directly, waits without forced
   escalation, verifies exit zero, and checks the reusable checkpoint. The
   2026-08-23 resumed D1 leg passed this supported path.
2. [x] **Finish live validation of historical slot parameters.** The 2026-08-22
   fresh run exact-matched through the active current-mainnet regime, and the
   2026-08-23 same-store resume added 238 exact matches before a second clean
   stop. The 48-hour acceptance duration remains explicitly waived, not passed.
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
| P0-1 | Partial | Oracle reconciliation is persisted and age-outs are explicit, but coverage remains bounded and non-contiguous. The 2026-08-23 checkpoint ended with 26 age-outs and two pending hashes. |
| P0-2 | Partial | Verified gossip votes supplement fork choice, but execution-unverified descendant votes still carry stake. The observed zero-subtree-stake stall remains unclassified. |
| P0-3 | Open | Complete Agave admission controls and status-cache parity are absent. Historical execution-limit values are archived, but cost admission is not enforced. |
| P0-4 | Guarded | Only a successfully published clean-shutdown checkpoint is reusable. Crash, fatal, OOM, interrupted publication, or dirty state requires a fresh snapshot. The corrected stop wrapper passed live checkpoint publication. |
| P0-5 | Open | Downloaded snapshot identity and account state are trusted rather than cryptographically verified. |
| P0-6 | Partial | Supported Tower-era transitions are implemented or guarded, but a live generated/restored `1007 -> 1008` transition and clean reopen remain unproved. |
| P0-7 | Open | Completion trimming can strand a complete block permanently. |
| P0-8 | Fixed | Destructive shred cleanup is confined to an owned, protected window child. |
| P0-9 | Partial | Major fatal/feed/flush paths are supervised, but not every mandatory receiver, prefilter, sigverify, decode, feed, tip, vote-listener, repair, and flush worker reports typed termination. |
| P0-10 | Open | Slot-only identity cannot represent conflicting block/FEC versions. The invalid-entry fatal remains unclassified. |
| ALT | Open | A transaction can fail fatally because an address lookup table is absent or inactive. Evidence capture is landed; root cause and causal fix are open. |
| SLOT-TIME | Validated | Historical 350/300/250/200 ms behavior exact-matched current mainnet across a sustained fresh run and same-store restart. |
| STOP | Fixed | The supported D1 stop wrapper signals bm directly and verified exit-zero checkpoint publication on the 2026-08-23 resumed leg. |
| SIMD-0392 | Active blocker | SIMD-0392 (`relax_post_exec_min_balance_check`) activated on mainnet between slots `443676151` and `443785056` on 2026-09-02. The Stage-B fresh run halted fail-closed at driver init on the unported reward feature, and every future fresh snapshot trips the same guard. The partitioned-reward port (likely sharing scope with COMMISSION at the same epoch boundary) is now the critical path for any future fresh-snapshot run. No pre-activation archive exists on D1/A1/F1 → [halt report](docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md). |
| COMMISSION | Open | The Agave 4.2.1 inflation-commission extension of `custom_commission_collector` is not ported. |
| SHRED-CAPS | Open | Shred intake retains legacy superset receive caps rather than enforcing historical reduced caps. |
| D1-STATE | Operational | A clean schema-v10 531 GiB extraction is closed at slot `441110966`; it is incompatible with the GPA line's schema v11 and remains unauthorized for reuse. The separate 2026-08-21 store remains terminal/dirty. The 2026-09-02 schema-v11 Stage A run (`58152bf`, `--gpa-seed-cross-check`, PID `4136723`) was healthy but still inside the legacy witness scan at session handoff after 4h55m (3.01 TiB physical reads, about 25.0 GiB RSS and climbing, no cross-check marker).   The operator authorized aborting it for a fresh Stage-B run. Once killed mid-bootstrap its `store/` is terminal/dirty and must not be reopened; preserve its `logs/` as evidence. The 2026-09-02 approved Stage-B attempt (`7f0638d`, run path `gpa-v11-stage-b`) disposed of that store, bootstrapped cleanly from a fresh snapshot (slot `443785056`, owner indexes `Kept`), and halted fail-closed in about 33 minutes on the newly active SIMD-0392 guard; its 529 GiB store is terminal (no checkpoint), deletion pending, logs preserved → [halt report](docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md). |
| INGRESS | Deadline | Jito ShredStream is scheduled to shut down on 2026-09-05, so later runtime validation needs another available source. |
| GPA-COLD-BUILD | Locality fix validated | The first schema-v11 D1 attempt at `fd427c1` had read more than 11 TiB after two hours without publishing a stake/vote owner file. At `58152bf`, D1 completed the winner merge in 119 seconds, published canonical owner files before store open, validated stake `1,432,111` and vote `6,854` entries as `Kept`, and observed zero prefetch faults. The optional `--gpa-seed-cross-check` legacy witness did not complete before the 2026-09-02 operator abort decision; indexed-vs-legacy seeding equality therefore rests on local tests until that path is retired or revalidated. |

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
- [x] Complete a sustained current-mainnet evidence window without an artificial
  resource stop; promotion used an explicit duration override before 48 hours.

### D1 runtime acceptance

- [ ] Clear or deterministically contain the urgent correctness blockers.
- [x] Prove the supported stop path publishes a reusable clean checkpoint.
- [x] Start from a fresh snapshot and fresh paths; never reopen a terminal store.
- [ ] Reach replay with exact accounting and zero reconciled mismatch, fatal,
  mandatory-channel failure, prefetch fault, or store/flush failure.
- [ ] Run for 48 uninterrupted hours from the first exact oracle match.
- [x] Cleanly stop, reopen, obtain at least 128 new exact matches within two
  hours, and cleanly stop again.
- [x] Review the evidence and make a separate explicit override decision.

### Follow-on work

- [x] Add `--snapshot-peer` and `--snapshot-peer-only` support.
- [x] Validate pinned-peer discovery and transfer against A1 before it became
  unavailable.
- [x] Wire the bridge/plugin serving surface (2026-08-30 operator decision,
  executing despite open core-replay blockers): slot-lifecycle streaming
  (`ConfirmedGate` = bm's 52% gate, not Solana `confirmed`; processed ==
  finalized because bm's single irreversible commit is both frontier and
  root), unary view queries, and flush-lagged committed-account reads over
  `--rpc-bind`/`--stream-bind` (opt-in, loopback defaults).
- [x] Wire account subscriptions over the stream plugin (2026-08-31): the
  driver stashes each committed slot's net changed write-set at freeze (the
  same net delta the accounts-lt-hash fold computes; byte-unchanged accounts
  excluded), the feed publishes it to a dedicated bounded accounts hub at
  commit cadence, and `geyser.Geyser` account filters (pubkey/owner/memcmp/
  datasize/lamports) are served from it. Documented deviations: net per-slot
  updates (not per-transaction), no `txn_signature`, a bridge-assigned global
  monotone `write_version`, `is_startup: false`, and sysvar/reward writes
  included. Tx/block/entry subscriptions and deshred/replay-info streams
  remain refused — bm has no retention source for them.
- [x] Land Stage B under the 2026-09-02 operator override: store engine
  `8235118`, bridge reader plus bm wiring `dc5fe5f`, and RPC binding `4c4d894`;
  rebase onto `origin/v0.1-gpa` skipped the three patch-identical GPA design
  commits, the post-rebase full gate passed, and dependency pins stayed
  unchanged.
- [ ] Replace the D1 witness with a fresh Stage-B validation run. Partially
  executed 2026-09-02: the witness had already been killed (137, no
  checkpoint), its terminal store deleted, Stage B deployed and launched —
  but the run halted fail-closed on the newly active SIMD-0392 guard before
  RPC opened, and no pre-activation archive exists on D1/A1/F1. The launch,
  curl validation, and cycle now wait on the SIMD-0392 port and a
  post-2026-09-05 ingress source. On the first post-port run, curl-validate
  vote-owner GPA, memcmp/dataSize, `dataSlice` with full `space`, unindexed
  owner `-32010`, refused `withContext`/oversized filters `-32602`,
  `minContextSlot` `-32016`, the 64 MiB result cap and single-flight refusal
  `-32012`, and health while GPA runs. Binding choices are 64 MiB, 32 slots,
  and 30 seconds; `tokenAccountState`, base58 result encoding, and
  `jsonParsed` remain refused.
- [ ] Complete the still-open clean schema-v11 cycle on the fresh Stage-B run:
  at least 128 exact matches, clean stop, same-store reopen, at least 128 new
  exact matches, and clean stop; then record the dated evidence and update the
  tracker and changelog.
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

- [D1 GPA Stage-B SIMD-0392 halt](docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md)
- [D1 GPA schema-v11 witness abort handoff](docs/reports/2026-09-02-d1-gpa-v11-witness-abort.md)
- [D1 Agave 4.2.1 clean-resume override](docs/reports/2026-08-23-d1-agave-421-clean-resume-override.md)
- [Agave 4.2.1 migration design](docs/design/agave-4.2.1-migration.md)
- [D1 gossip slot-port terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md)
- [D1 slot-time guard halt](docs/reports/2026-08-19-d1-slot-time-guard-halt.md)
- [D1 A1-peer disk-projection stop](docs/reports/2026-08-19-d1-a1-peer-diagnostic-stopped.md)
- [v0.1 recurrent missing-ALT fatal](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md)
- [Temporary v0.1 D1 replay analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md)
- [Schema-v10 mixed-machine terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md)
- [Live Tower-era epoch-boundary match](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [Authoritative implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md)
