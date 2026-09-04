# bm v0.1 project tracker

This file is the project manager's tracker for current state, targets, urgent
blockers, known problems, and milestone gates. Agent policy and source routing
live in `CLAUDE.md`; landed changes and validation events live in
`CHANGELOG.md`; revision-specific evidence lives in `docs/reports/`. Runtime
behavior is defined by Rust code and tests.

**Last updated:** 2026-09-04.

## Current state

### Branches

| Branch | Role | State |
|---|---|---|
| `main` | Current Agave 4.2.1 baseline | Promoted from the accepted `v0.1-cleanup @ c2b3a38` base under an explicit early-promotion override. Runtime candidate `69fca45` clean-resumed the D1 checkpoint, added 238 exact matches, and clean-stopped through the corrected operator path. The local gate is green (300 tests), but the 48-hour and remaining correctness gates are not satisfied. |
| `v0.1-spec-replay` | Active development line | Extends the fanout implementation at `28e1532`. Phase 0 tooling and the Phase 1 block-identity core landed 2026-09-01 (`4900277`…`c97debd`); the blocker-4 feed-completion fix landed and was accepted on the P1 canary 2026-09-02 (`db3ae38`, [report](docs/reports/2026-09-02-blocker4-fix-p1-canary-acceptance.md)) — tip reached and held with zero mismatch/fatal/drop while two burst excursions self-healed. Cluster commitment parity landed and was node-tier validated 2026-09-02 ([report](docs/reports/2026-09-02-cluster-commitments-landed.md)): `confirmed` from exact-hash >2/3 tallies and `finalized` from supermajority-root aggregation (`df8a7c4`..`4b7e536`); over a 40-minute matched window at tip bm's processed/confirmed tracked the public mainnet reference within 1-4 slots (median +1) and finalized trailed conservatively by 3-7, never ahead. The local gate is green (35 suites, 395+ tests). Both overnight runs clean-halted at the epoch-1027 boundary (SIMD-0392 activation, slot `443664000`) with reusable checkpoints at `443663999` ([halt report](docs/reports/2026-09-02-epoch-1027-simd-0392-clean-halt.md)); the SIMD-0392 reward port landed at `21f4570` and P1 crossed the boundary LIVE from its checkpoint — 1,151,634 reward items, 375 partitions, zero mismatch/drop through the full distribution. A1's checkpoint resume then exposed an oracle-checkpoint layout break from `df8a7c4` — the clean `443663999` checkpoint was published by a pre-`df8a7c4` binary and undecodable by the newer one, so the failed reopen wrote quarantine and marked that store spent; the layout is version-bumped to v3 at `6b4e5dd` and A1 relaunched fresh on `6b4e5dd` as the Phase 1 + commitments soak. The A1 `db3ae38` soak evidence (~4h at tip, 44,807 matched, zero mismatch/drop) is preserved in the report. Branch head `95ab900` (A1-ingress doc correction). Read-only snapshot late 2026-09-02: P1 (checkout `a15dc93`, docs-only past `21f4570`; the running process launched 12:04Z resuming `443663999` from the `21f4570` build — binaries embed no git revision, so running legs are identified by launch log and checkpoint) is catching up past the boundary at slot `443701777`, lag 15,062, 75,322 matched, zero mismatch/drop/fatal; the A1 soak (`6b4e5dd`) holds tip at slot `443716834`, lag 2, 13,719 matched, zero mismatch/drop/fatal, 10.43M decode-inserted vs 1.78M repair-inserted. |

| `v0.1-gpa` | GPA integration line (feature-complete, pending promotion) | Schema-v11 Stage A (owner identity, durable base indexes riding the snapshot winner merge, convergence, freshness watermarks, indexed stakes seeding) through `f21cb54`; Stage B (indexed store engine `8235118`, bridge program-account reader `dc5fe5f`, `getProgramAccounts` binding `4c4d894`) under the 2026-09-02 operator override. `v0.1-spec-replay @ baabdd5` (SIMD-0392 port, cluster commitments, blocker-4 fix, oracle-checkpoint v3) was merged at `e9a52f0`/`59c4984` after the first Stage-B fresh run halted fail-closed on the then-unported SIMD-0392 ([halt report](docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md)). The merged line then passed the complete clean schema-v11 cycle on D1 ([cycle report](docs/reports/2026-09-02-d1-gpa-stageb-clean-v11-cycle.md)): fresh post-activation extraction → 11/11 live GPA curl checks → replay at tip, zero mismatch → clean stop at `443804202` → same-store reopen, 7,443 new exact matches → clean stop at `443805612`. `1805b98` then removed the redundant checkpointless-empty-delta stakes owner rescan; D1 reduced the post-manifest phase from 159.311 seconds to 0.558 seconds, exact-matched 6,660 slots with zero mismatch/drop/prefetch fault, and clean-stopped at reusable checkpoint `444171257` ([report](docs/reports/2026-09-04-d1-fresh-stakes-seed-skip.md)). Gate green locally and on D1 (435 tests). Promoted head `910ca20` then passed its first fresh soak on D1: fast path replicated (manifest→ready 0.664 s), ~46 minutes at tip with 9,302 exact matches and zero mismatch/drop/fault, clean-stopped at `444185665` ([report](docs/reports/2026-09-04-d1-gpa-promoted-fresh-soak.md)). `02a3329` then ordered cold owner-index probes by `(av_index, offset)` (gate green, 435 tests), and the Phoenix GPA validation run confirmed the merge-time owner build covers `--gpa-index` owners and served a 10/10 live `getProgramAccounts` suite for Phoenix (65,651 accounts, owner-uniform, budget/filters/minContextSlot fail-closed correct) → [Phoenix report](docs/reports/2026-09-04-d1-phoenix-gpa-index-and-rpc-validation.md). |

The operator selected `v0.1-cleanup @ c2b3a38`, rather than `v0.1`, as the
Agave 4.2.1 migration base. On 2026-08-23 the operator explicitly overrode the
remaining acceptance gates and selected the line for promotion. This is recorded
as an override, not as a full gate pass.

The pre-fanout branch refs and their linked worktrees were retired on 2026-08-23.
History already merged into `main` remains reachable there. `v0.1-fanout` is the
immediate predecessor of the active line. The stacked legacy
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

The 2026-08-31 read-only host sample compared live bm on P1 and A1 with Agave
4.2.1 plus Yellowstone on an external matched 64-GB-class host. P1 bm ran from
clean `22e48a4` with a fresh snapshot and 4-GiB read cache; A1 ran from
`a8f18b4` with an existing Makefile override selecting an 8-GiB cache and
omitting `--fresh-snapshot`. Over 60 seconds P1 continuously direct-reclaimed
page cache (447 major faults/s, 13.5k scanned pages/s) while A1 usually avoided
reclaim (203 major faults/s). Both advanced at cluster cadence in the bounded
window with zero mismatch and prefetch faults; P1 lag moved `0 -> 2`, so the
sample shows reduced memory headroom rather than a captured terminal tip-loss.
See the [comparison report](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md).

After that sample, the P1 `22e48a4` run halted fatally at `443139151`
(`replay_fatal=true`, 2026-08-31T11:23:54Z) with the recurrent missing-ALT
error ("Transaction loads an address lookup table account that doesn't exist").
This is a fresh-snapshot reproduction of blocker 3 with the evidence sidecar
landed; the 236 MB quarantine artifact, full run log, and store metadata are
preserved on P1 at `/home/bm/fatal-evidence/20260831-alt-slot443139151/`. On
2026-08-31 the operator decided to clear the terminal store after preservation
and relaunch P1 as a clean soak (`22e48a4`, tmux `bm-soak`,
`bm-20260831T150422Z.log`, `--fresh-snapshot` bootstrap in progress). The same
day, the Phase 0 fixture-capture window (one-hour operator budget) passively
captured raw F1 shred traffic on P1 and shreds+repair+gossip alongside the
healthy A1 `a8f18b4` soak into `/home/bm/phase0-capture/20260831T1450Z/` on
each host (manifests and bm metrics snapshots included; no repo code changed).
This is the deadline-critical Phase 0 asset ahead of the 2026-09-05 Jito
ShredStream shutdown.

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

The historical D1 extraction is clean and closed at slot `441110966`. It is not
authorized for another reopen and is outside the active P1/A1 workflow. The
separate dirty D1 store remains terminal. The earlier 2026-08-16 dirty store and
2026-08-19 diagnostic paths were removed.

The historical schema-v10 byte-identity claim — product tree identical to
`fda733e` — held only for the original `v0.1` baseline when it was recorded.
`main @ 1c1bb4a` and the active `v0.1-spec-replay` line have diverged from
`fda733e` by the Agave 4.2.1 migration and subsequent work; byte-identity is
no longer a live property of any current tree. The durable invariant is the
schema-v10 checkpoint contract: one reusable checkpoint is published only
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
   sidecar and lifecycle coverage are landed. Fresh-snapshot reproduction
   occurred on 2026-08-31 (P1 `22e48a4`, slot `443139151`, evidence preserved
   on P1 at `/home/bm/fatal-evidence/20260831-alt-slot443139151/`);
   physical-absence versus inactivity classification and any causal fix
   remain.
4. [x] **Diagnose the zero-subtree-stake confirmation stall.** Root-caused,
    fixed (`db3ae38`), and accepted on the P1 canary 2026-09-02
    ([fix-acceptance report](docs/reports/2026-09-02-blocker4-fix-p1-canary-acceptance.md)):
    single-shot completions evicted at the old 8,192-slot feed-map cap lost
    fork-choice edges permanently; the frontier later dead-ended at the hole
    while the window held every slot complete. The map now mirrors the
    window span (1<<19) and the harvest pass re-links in-window holes from
    window state. The canary reproduced the burst conditions live — two
    transient post-tip lag excursions self-healed (14,350 heals, zero
    drops, zero mismatch, no wedge) through 4h44m+ at tip.
5. [ ] **Prove the 64-GB-class memory envelope under stalls and shorter slots.**
   Bound protected Zone-H and future observer-bank memory during an indefinite
   confirmation/root stall, preserve read-cache headroom, and prove recovery
   without OOM, prefetch faults, block starvation, or sustained reclaim-driven
   tip loss. This planning envelope is not a hard RSS ceiling.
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
| P0-7 | Partial | The poisoned-boundary strand is fixed on `v0.1-spec-replay` (`c97debd`): a conflicting version that completes over a stalled primary is promoted, so a short/poisoned `last_index` can no longer strand the slot. Head-sharing later-set versions stay retained-but-incomplete until Phase 2; the slice is not yet soaked. |
| P0-8 | Fixed | Destructive shred cleanup is confined to an owned, protected window child. |
| P0-9 | Partial | Major fatal/feed/flush paths are supervised, but not every mandatory receiver, prefilter, sigverify, decode, feed, tip, vote-listener, repair, and flush worker reports typed termination. |
| P0-10 | Partial | Slot-only identity cannot represent conflicting block/FEC versions. Per-version identity (per-FEC-set merkle roots), bounded sibling retention, sibling FEC recovery, and repair exclusion off the latch onto duplicate-confirmed popularity landed on `v0.1-spec-replay` (`c97debd` + 2026-09-02/03 slices, unsoaked); repair-selection identity and HSF-coupled duplicate handling remain. The invalid-entry fatal is still unclassified. |
| ALT | Open | A transaction can fail fatally because an address lookup table is absent or inactive. Evidence capture is landed; root cause and causal fix are open. |
| SLOT-TIME | Validated | Historical 350/300/250/200 ms behavior exact-matched current mainnet across a sustained fresh run and same-store restart. |
| STOP | Fixed | The supported D1 stop wrapper signals bm directly and verified exit-zero checkpoint publication on the 2026-08-23 resumed leg. |
| SIMD-0392 | Fixed | The partitioned-reward delegation adjustment is ported end to end (`21f4570`): calculation-time `delegation_may_need_adjustment` emission (incl. missing-vote adjustment-only items), distribution-time cap against current lamports with immediate deactivation, restore-path parity, and integrated boundary/restart coverage. Epoch 1027 (`443664000`) crossed in the fixture and live on P1 — checkpoint resume through the boundary with 1,151,634 reward items over 375 partitions, zero mismatch/drop through the full distribution; the run continues past the boundary. |
| COMMISSION | Open | The Agave 4.2.1 inflation-commission extension of `custom_commission_collector` is not ported (the transaction-FEE collector path is ported; the inflation destination `vote_state.inflation_rewards_collector()` is not). The reward-boundary guard now fails closed on CCC activation; absent on mainnet as of the 4.2.1 pin. |
| SHRED-CAPS | Open | Shred intake retains legacy superset receive caps rather than enforcing historical reduced caps. |
| MEMORY | Open | Target support is the 64-GB machine class — A1 and the sahil-class hosts running Agave (operator decision 2026-09-02). 32-GB P1 page-thrashes on long soaks and eventually lags ([sample](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md)); P1 remains the test/diagnostic host. Stall and shorter-slot acceptance on the 64-GB class remain open (blocker 5). |
| D1-STATE | Historical | A clean 531 GiB extraction is closed at slot `441110966`; the separate 2026-08-21 store is terminal/dirty. Both are outside active standing access. 2026-09-02: the schema-v11 Stage A witness was aborted (explicit `SIGKILL`, no checkpoint; logs preserved); the first Stage-B fresh run halted fail-closed on newly active SIMD-0392 (its 529 GiB store terminal, deleted); the merged line then completed the full clean v11 cycle — the store at `gpa-v11-stage-b` is clean and closed at `443805612`, reuse requires a fresh operator decision → [halt report](docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md), [cycle report](docs/reports/2026-09-02-d1-gpa-stageb-clean-v11-cycle.md). The later default-path `f6c279a` run ended externally without shutdown evidence at `2026-09-03T23:48:14Z`; its dirty terminal store was deleted under an explicit operator override while its log was preserved. The `1805b98` fresh-seed experiment then clean-stopped with a reusable default-path checkpoint at `444171257`; reuse remains outside standing access → [experiment report](docs/reports/2026-09-04-d1-fresh-stakes-seed-skip.md). The operator's default-path `make run` at promoted `910ca20` then discarded that store by design (`--fresh-snapshot`), soaked ~46 minutes at tip with zero mismatch, and clean-stopped at `444185665`; that store is clean and closed, reuse requires a fresh operator decision → [soak report](docs/reports/2026-09-04-d1-gpa-promoted-fresh-soak.md). Later on 2026-09-04 the Phoenix GPA legs ran: a clean resume leg stopped at `444186646`; two cold-build legs were operator-SIGKILLed (one pre-mutation leaving `444186646` published, one mid-replay leaving a dirty terminal store); the terminal store was then replaced by the operator-approved pinned-peer fresh re-extract at `02a3329`, whose run (log `bm-20260904T124624Z.log`, tmux `bm-gpa-phoenix`) was left live in catch-up → [Phoenix report](docs/reports/2026-09-04-d1-phoenix-gpa-index-and-rpc-validation.md). |
| GPA-COLD-BUILD | Open | The first schema-v11 D1 attempt at `fd427c1` exceeded 11 TiB of physical reads without publishing an owner file; from `58152bf` the merge-time owner-index build publishes canonical owner files before store open (winner merge 119 s; stake `1,432,111` / vote `6,854` `Kept`; zero prefetch faults), reproduced on both 2026-09-02 Stage-B runs. 2026-09-04: adding a `--gpa-index` owner to an existing store re-triggers the cold path — unfixed it read >4.4 TiB in 40+ min without completing; `02a3329` (probe ordering by `(av_index, offset)`) bounds and completes it (~2 h 18 m for 529 GiB, Phoenix 65,583 entries) but a single-pass sequential append-vec walk redesign remains open. Fresh extraction with `--gpa-index` rides the merge-time build for all owners (Phoenix `Kept`, 65,645 entries, 1 ms validation) → [Phoenix report](docs/reports/2026-09-04-d1-phoenix-gpa-index-and-rpc-validation.md). The optional `--gpa-seed-cross-check` legacy witness never completed (operator-aborted); indexed-vs-legacy seeding equality rests on local tests until that path is retired. |
| GPA-FRESH-SEED | Validated | `1805b98` retains the manifest-restored Agave stakes cache as the authoritative fresh-store base and skips the redundant 1.4M-account indexed owner scan only for a checkpointless empty delta. D1 fresh validation held cache counts exactly stable at vote `6,851` / stake `1,412,430`, reduced manifest-cache-ready → driver-ready from the prior run's 159.314 seconds to 0.560 seconds, exact-matched 6,660 slots with zero mismatch/drop/prefetch fault, and clean-stopped at `444171257` → [report](docs/reports/2026-09-04-d1-fresh-stakes-seed-skip.md). |
| INGRESS | Deadline | Jito ShredStream is scheduled to shut down on 2026-09-05, so later runtime validation needs another available source. Found 2026-09-01: F1 had been delivering A1's feed to the GOSSIP port (`bm_decode_inserted_total=0`; that soak ran entirely off repair). The misdirection was fixed the same day and verified live (`bm_decode_inserted_total` 0→climbing), re-confirmed on the current `6b4e5dd` soak (jito `0.0.0.0:8001` bound; 10.43M decode-inserted vs 1.78M repair-inserted late 2026-09-02 — A1 ingests directly with repair supplementary). |

The authoritative baseline definitions for P0-1 through P0-10 remain in the
[implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md).

## Target milestones

### v0.1 baseline integrity

- [x] Runtime product tree matches historical `fda733e` (original `v0.1`
  baseline at the time; no longer a live property of any current tree — see
  Runtime candidate).
- [x] Schema-v10 targeted tests cover deterministic N -> N+1 -> restart -> N+2.

### Agave 4.2.1 migration

- [x] Branch from the accepted `v0.1-cleanup @ c2b3a38` base.
- [x] Pin the minimal Agave 4.2.1 recovery fork.
- [x] Port historical slot-time parameters and add boundary/restart coverage.
- [x] Add ALT fatal evidence and lifecycle diagnostics.
- [x] Bootstrap and obtain current-mainnet exact matches on D1.
- [x] Complete a sustained current-mainnet evidence window without an artificial
  resource stop; promotion used an explicit duration override before 48 hours.

### Runtime acceptance

- [ ] Clear or deterministically contain the urgent correctness blockers.
- [x] Prove the supported stop path publishes a reusable clean checkpoint.
- [x] Start from a fresh snapshot and fresh paths; never reopen a terminal store.
- [ ] Reach replay with exact accounting and zero reconciled mismatch, fatal,
  mandatory-channel failure, prefetch fault, or store/flush failure.
- [ ] Run for 48 uninterrupted hours from the first exact oracle match.
- [x] Cleanly stop, reopen, obtain at least 128 new exact matches within two
  hours, and cleanly stop again.
- [x] Review the evidence and make a separate explicit override decision.

P1 is the test and non-soak diagnostic host. A1 is the sustained-soak and
acceptance host. Historical D1 passes above remain evidence for their named
revisions; they do not make D1 an active runtime host.

### Follow-on work

- [x] Add `--snapshot-peer` and `--snapshot-peer-only` support.
- [x] Validate pinned-peer discovery and transfer against A1 before it became
  unavailable.
- [x] Wire the bridge/plugin serving surface (2026-08-30 operator decision,
  executing despite open core-replay blockers): slot-lifecycle streaming (at
  wiring time: `ConfirmedGate` = bm's 52% gate, `processed == finalized` on
  the single irreversible commit — superseded for `confirmed`/`finalized` by
  the 2026-09-02 cluster commitments, next item), unary view queries, and
  flush-lagged committed-account reads over `--rpc-bind`/`--stream-bind`
  (opt-in, loopback defaults).
- [x] Resolve `confirmed`/`finalized` to the cluster commitments (2026-09-02,
  `df8a7c4`/`2d2e1c6`): RPC and stream unary queries read the exact-hash
  >2/3 cluster-confirmed tip and the supermajority-root tip; slot streams map
  both the transitional `ConfirmedGate` and the new cluster `Confirmed` events
  to `SLOT_CONFIRMED`. `processed` still names bm's committed frontier until
  observer-bank Tower selection (design Phase 3), and the 52% `ConfirmedGate`
  remains a separate transitional phase
  ([report](docs/reports/2026-09-02-cluster-commitments-landed.md)).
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
- [ ] Review the tentative
  [Agave observer-bank parity design](docs/design/agave-observer-bank-parity.md),
  revised 2026-08-31 after a three-agent audit (bm-code, pinned-Agave, and
  adversarial). It proposes removing bm's custom 52% replay gate, keeping
  processed forks in RAM, reproducing Agave's HSF+Tower `processed` and
  exact-hash >2/3 `confirmed` banks, a rooted-only durable delta with a RAM
  confirmed chain (no optimistic durable commit), block-identity work
  sequenced first on the current runtime, slot-keyed confirmed visibility
  matching pinned Agave, and failing terminal on a later root violation. The
  audit cleared the Agave citations, thresholds, and Phase 0 profile
  viability; the recorded operator decisions and open review gates
  (post-09-05 ingress, drop-vs-halt taxonomy, retention caps, subscription
  cadence, vendored cut) live in the design document. On 2026-08-31 the
  operator authorized Phase 0 execution. On 2026-09-02 the operator
  accepted review gates 3-5 as designed (drop-vs-halt taxonomy per the
  design; retention caps 8,192 banks / 512 branch depth / 8 GiB
  delta-union with a 15-minute shutdown drain timeout, tunable on A1
  evidence; subscriptions stay root-cadence) and authorized the
  observer-bank runtime phases 2-6 with: P1 canary then A1 rotation per
  accepted landing, one-shot (big-bang) removal of the 52% latch when
  Phase 3 completes, and full P1/A1/sahil host authorization for this
  work. The sahil pinned-observer reference was restarted fresh by the
  operator 2026-09-02 (leg-5, `./run-agave.sh`, Agave's own
  `--accounts-index-limit 25GB`; no cgroup caps — on a repeat OOM the
  fallback is clearing page cache and restarting the script). Open gates:
  Phase 0 acceptance (strict pinned-observer matched window), post-09-05
  ingress source (blocker 7), and the vendored source cut (gate 6, from
  per-module compile-level dependency analysis). Current bridge,
  fork-choice, persistence, and acceptance behavior is unchanged until
  the Phase 2-6 landings.
- [x] Execute Phase 0 of the
  [Agave observer-bank parity design](docs/design/agave-observer-bank-parity.md)
  (2026-08-31 operator decision): validate the
  deterministic zero-stake no-voting observer profile in pinned Agave
  `3e51643` (fresh Tower file per leg, empirical propagation check), capture
  sibling/duplicate/fork fixtures before the 2026-09-05 Jito ShredStream
  shutdown or from a named post-deadline ingress source, and stand up the
  two-tier differential oracle (algorithm-exact vendored-module tests plus
  shared fixtures; node-tier transition-exact comparison). Progress
  2026-08-31: raw captures on P1 and A1 (manifests and carve summaries
  under `/home/bm/phase0-capture/20260831T1450Z/`; [session
  report](docs/reports/2026-08-31-phase0-capture-and-harness.md)), the A1
  corpus decoded, the algorithm tier (`lib/parity`) green, and the
  observer profile's leader-schedule absence plus tower non-persistence
  proven ([profile
  report](docs/reports/2026-08-31-observer-profile-validation.md)).
  Progress 2026-09-01 ([completion
  report](docs/reports/2026-09-01-phase0-classification-and-node-tier.md)):
  the A1 corpus is direction- and variant-aware classified
  (`decoded-classified/`) — **zero data-shred identities with more than
  one chained merkle root** (every digest conflict is same-block transport
  re-serialization; the only genuine duplicate-slot evidence is the
  cluster's own 447k DuplicateShred proofs over 36 slots), the true
  inbound vote corpus is 2.38M records (the 12.6M reading was mostly A1's
  own outbound echoes), and the capture exposed **F1 delivering A1's feed
  to the gossip port** with `bm_decode_inserted_total=0` — that soak
  replayed entirely off repair (the F1 destination was corrected the same
  day; see the INGRESS row). Leg-3 was stopped by operator decision and
  leg-4 (Yellowstone removed) **OOM-died at the same ~91% of
  accounts-index generation — kernel `oom_kill 2` recorded, cgroup limits
  ruled out — so a fresh-snapshot observer restart does not fit a 64-GB
  host**; the strict pinned-observer matched window is blocked on an
  operator host decision. A 33-minute matched window against the public
  mainnet RPC validated the node-tier harness end to end: bm replayed
  every reference-observed slot, 6,327 transitions with zero
  discontinuities, gate lag median 7 slots (3-19). Execution is complete
  (harness, fixtures, classification, node-tier validation against the public
  reference); Phase 0 acceptance remains operator review gate 1, with the
  strict pinned-observer matched window blocked by the sahil-class
  fresh-snapshot OOM above.
- [ ] Execute Phase 1 (block identity and multi-version survival) on the
    current 52%-gate runtime (2026-08-31 sequencing decision). Core landed
    2026-09-01 at `c97debd`: per-FEC-set merkle-root identity through
    parse/window/completion, bounded sibling retention replacing the
    first-wins drop (data and coding), stalled-primary promotion (P0-7
    core), and the root-aware feed policy (sibling evidence instead of the
    ambiguous-parent fatal; one-version-two-parents corruption still
    halts). Blocker-4 feed-completion fix landed and canary-accepted at
    `db3ae38` (2026-09-02). 2026-09-02/03 remainder landings: repair
    exclusion moved off the 52% latch onto duplicate-confirmed popularity
    evidence (live `stake_voted_subtree >= DUPLICATE_THRESHOLD`), sibling
    versions gained their own per-set Reed-Solomon recovery (a holed
    conflicting version completes from its own coding and can rescue a
    stalled primary), `tower_vote_state` vendored verbatim, and
    `cost_tracker` resolved as direct pinned-crate consumption.
    Recorded remainder: HSF-coupled duplicate/dead-bank evidence and
    repair-selection identity (with the Phase 3 vendored-HSF runtime
    state), head-sharing later-set versions (Phase 2), and the A1
    fresh-snapshot soak (running on `6b4e5dd` since 2026-09-02).
- [x] Run the fresh Stage-B validation on D1 and complete the clean schema-v11
  cycle (2026-09-02, merged line `59c4984`): the run passed the full curl
  suite 11/11 (vote-owner GPA, memcmp/dataSize, `dataSlice`+`space`,
  unindexed `-32010`, `withContext`/oversized filters `-32602`,
  `minContextSlot` `-32016`, 64 MiB cap + single-flight `-32012`, health
  during scans), reached tip with zero mismatch, clean-stopped at `443804202`,
  reopened the same store, added 7,443 new exact matches, and clean-stopped at
  `443805612` →
  [cycle report](docs/reports/2026-09-02-d1-gpa-stageb-clean-v11-cycle.md).
  Binding choices: 64 MiB, 32 slots, 30 seconds; `tokenAccountState`, base58
  result encoding, and `jsonParsed` remain refused.
- [x] Retire the `delta_accounts()` legacy walk and `--gpa-seed-cross-check`
  per design decision 16 (`0ee4a80`, 2026-09-02, unblocked by the passed
  cycle): `accounts_by_owner`, base `scan_owned`, and `DeltaAccountScan` went
  with it; the §15.1 post-seed cache-state property tests remain the permanent
  oracle and the full gate stays green (434 tests).
- [ ] Close remaining non-urgent P0 problems required for a usable MVP.

## Dependencies

- P1 is the 32-GB-class test/diagnostic host and A1 is the 64-GB-class sustained
  soak host. Machine facts live in
  [`docs/machines/bm-eu-p1.md`](docs/machines/bm-eu-p1.md) and
  [`docs/machines/bm-eu-a1.md`](docs/machines/bm-eu-a1.md); standing procedure
  and exclusions live in [`CLAUDE.md`](CLAUDE.md#remote-development-machines)
  and [`docs/development/hosts.md`](docs/development/hosts.md).
- Repository-owned P1/A1 firewall configuration is
  [`ops/hosts/nftables.conf`](ops/hosts/nftables.conf). Applying it is outside
  standing host access.
- Snapshot inputs and F1 shred/telemetry are external dependencies. A1 is a bm
  runtime host, not the current pinned snapshot provider.
- D1 and its `snapshot` alias are historical evidence context only. Its closed
  stores remain governed by the D1 state entry above.
- Jito announced ShredStream shutdown for 2026-09-05. Future validation must name
  an ingress source that is available at run time.

## Evidence

- [D1 GPA Stage-B clean schema-v11 cycle](docs/reports/2026-09-02-d1-gpa-stageb-clean-v11-cycle.md)
- [D1 GPA Stage-B SIMD-0392 halt](docs/reports/2026-09-02-d1-gpa-stageb-simd0392-halt.md)
- [D1 GPA schema-v11 witness abort handoff](docs/reports/2026-09-02-d1-gpa-v11-witness-abort.md)
- [P1/A1 bm and Agave memory-pressure sample](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md)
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
