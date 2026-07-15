# bm — status

**The single owner of current state.** A fresh session starts here (read NOW
first). Facts live once: *status* here, *mechanisms/how-to-operate* in
[`CLAUDE.md`](CLAUDE.md), *evidence* in `docs/reports/`, *gaps + rationale* in the
[2026-07-13 audit](docs/reports/2026-07-13-full-implementation-audit.md), *history*
in [`docs/reports/changelog.md`](docs/reports/changelog.md). This file absorbs the
audit §7.3 roles of `docs/status/current.md` + `docs/status/branches.md`.

**Last updated:** 2026-07-14.

## Branches

| Branch | Commit | Agave | Role / state |
|---|---|---|---|
| `main` | `d0717ec` | 4.1.1 | **Fast-forwarded to `wip` under an explicit early-promotion override (2026-07-15)** — the full wip→main gate matrix is NOT satisfied (see below). Previous soaked baseline was `18b732d` / 4.0.0-beta.7. |
| `wip` | `d0717ec` | 4.1.1 (fork `bm-4.1-shred-exports @ d0c32ce4`) | **Aligned with `wip-core` by fast-forward.** Cold-bootstrap + ~7 h tip-hold soak passed; open fault/repair-only/epoch/CI gates still block `main`. |
| `wip-core` | `d0717ec` | 4.1.1 | **Cold fresh-download + 8 h-cap tip-hold soak passed** on artifact `e4ffaf36…`. P0-2 and the remaining core/main gates stay open. |
| `wip-yellowstone` | `c2934cd` | — | Reference only (+7: confirmed-stream prototype). Do not merge. |
| `wip-yellowstone-processed` | `f30f71d` | — | Reference only (+19: processed speculation, StakesCache experiments). Do not merge; salvage list in audit §6. |
| `archive/wip-wire` (tag) | — | — | Salvaged lib/stream + seal_slot-tap code from retired `wip-wire`. |

## NOW

**`main` was fast-forwarded to `wip`/`wip-core` (code `d0717ec`, 4.1.1) on
2026-07-15 under an explicit operator override — NOT by satisfying the
wip→main gate matrix.** Gates #1 (CI suite), #2 (fault-injection matrix), #5
(repair-only recovery), and #8 (epoch-boundary hygiene) remain open, and #3 is
only partial (cold start proven, but the snapshot is trusted-not-verified P0-5
and replay held lag 1, not 0). `main` is consequently no longer a fully-gated
baseline; treat the open gates as the outstanding work before it can be called
one again. The evidence backing the override is the cold-soak report below.

**Safe-core cleanup is promoted through `wip-core` into `wip` by fast-forward.**
Promotion source `b862741` carries implementation/host artifact `d0717ec`, based
on `f877924`. All 192 workspace tests pass, as do the locked workspace all-target
check, workspace clippy with `-D warnings`, default-jemalloc release build,
system-control release build, dashboard JSON parse, and `git diff --check`.
This integration promotion does not authorize `main`.

**The bounded default-jemalloc host gate passed.** Exact artifact `d0717ec`
(`e4ffaf36…374b15`) warm-resumed the schema-v8 store at `432779977`, replayed
2,520 slots with zero reconciled mismatches, drops, prefetch faults, or fatal
flags, crossed four 512-slot periodic generations, and process-only Ctrl+C
clean-checkpointed at `432782497` with `rc=0` and no dirty marker. A second run
strictly reopened that newly written checkpoint in 6.046 seconds, restored three
pending oracle records, replayed through `432782673`, and again clean-exited
`rc=0`. Pre-stop accounting was exact (`73,693 computed = 73,663 matched + 27
explicitly unreconciled + 3 pending`), removed metrics were absent, and captured
`MemAvailable` stayed at or above about 22.5 GiB with no swap. This was bounded
warm-resume evidence → [report](docs/reports/2026-07-14-safe-core-cleanup-soak.md).

**The same artifact now has cold-bootstrap + multi-hour tip-hold evidence.** On a
**wiped disk** it cold-started with zero RPC, streamed a ~117 GB mainnet snapshot
from a gossip-discovered peer (peer-speed retry churn 08:02→15:26, good peer then
extract+256-shard base index by 16:19, `bank_slot=432886663`, epoch 1002,
bank-hash self-check PASSED), handed off `5,378` spool-seed slots, caught up from a
397-slot backlog to the live tip, and **held the tip for ~7 h** at lag 1 /
~2.47 slots/s (== cluster) with `frontier_stall≈0`. Across the entire 27 MB log:
`mismatched=0`, `prefetch_faults=0`, `buffered_slots_dropped=0`, zero fatal/ERROR.
A `timeout --signal=INT 8h` cap cleanly SIGINT-stopped it at `432949369` (`rc=124`
= scheduled clean stop, checkpoint persisted, no dirty marker). Exact accounting:
`62,697 computed = 62,680 matched/reconciled + 16 unreconciled + 1 pending`,
`cluster_only=0`. Epoch 1002 throughout (no boundary crossing); the snapshot is
trusted not verified (P0-5). This advances the `main` matrix on cold start,
multi-hour hold, and reporting only — not the fault, repair-only, epoch, or CI
gates → [report](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md).

**The runtime surface is reduced to selected production paths.** Replay now uses
only the entry-granularity continuous-dataflow scheduler. Cross-slot prep, the
BSP executor, tx-DAG measurement, their environment selectors, schedule-level
metric, and prep metrics are deleted. `prepare_slot` and its timing remain part
of normal per-slot replay; the entry-DAG critical path, DAG-calc timing, and
harvest timing remain observable. Bounded harvest and DAG-stat workers remain
default behavior and automatically fall back inline on spawn failure, queue
saturation, or disconnect. `bm-wire` and its protobuf/codegen dependency surface
are removed; Backlog #22 remains open for its other metrics-bind, CLI-validation,
and dead-knob work.

**Completion liveness and required-state invariants are tighter, without closing
P0-9 or the promotion gates.** Decode is now the sole owner of the completion
sender, so an unexpected decode/completion-channel exit while replay is running
sets `bm_fatal{reason="completion_channel_disconnected"}` and shuts down
nonzero; orderly shutdown remains nonfatal. Spool hand-off thread panics now
propagate instead of silently dropping the seed. Persisted manifests and complete
schema-v8 checkpoints are mandatory; resume requires the exact
block-height-derived blockhash window and verifies its first 150 hashes against
the persisted RecentBlockhashes sysvar. Malformed positive-stake vote accounts
and stake overflow are errors, invalid blockhash-queue/tip-stake inputs fail loud,
empty replay blocks cannot seal, and repair request redundancy/nonces preserve
their nonzero/unique invariants. Other stage panics and early exits are not yet
fully supervised, so P0-9, P0-7, and the full fault/promotion matrices remain
open.

**Obsolete source lines are retired.** `wip-core-norpc`, `wip-norpc`,
`wip-replay-seal`, `wip-replay-seal-core-rebase`, `wip-safe-core-cleanup`, and
the local pre-rebase backup were deleted without archive tags after their
selected work reached `wip`; their dedicated worktrees were removed. Historical
commit IDs and local convenience refs may remain in the evidence trail, but no
unmerged source line remains. The two Yellowstone reference branches remain
intact pending their later salvage or replacement.

**The replay-seal candidate is promoted through `wip-core` into `wip` by
fast-forward.** Promotion base `5b526e4` carries tested implementation `36bcc0d`:
T0/T1, bounded harvest+DAG workers default-on, T4 config parity, prune-safe vote
re-harvest, completed-slot immutability, and default jemalloc. The host gates and
exact qualifications remain in the linked reports. This is a core integration
promotion, not satisfaction of the `wip` to `main` matrix.

**Agave-parity jemalloc remains bm's selected default process allocator.** The
binary uses `tikv-jemallocator 0.6.0` with Agave's
`unprefixed_malloc_on_supported_platforms` feature so linked native allocations
use the same heap, and logs the effective allocator at startup. A reproducible
system-allocator control remains available through `--no-default-features`.
Both configurations pass `cargo check -p bm --all-targets`, all 14 `bm` tests,
release builds, and startup/link smoke. Exact commit `36bcc0d`, binary SHA-256
`d044779e…57517`, ran two Nuremberg/Jito catch-up checks with zero mismatches,
fatal flags, drops, faults, cache evictions, swap, or observed memory pressure.
At report capture no bm process was running. The run did not compare against the
system allocator, so it is safety evidence only, not an allocator-benefit claim.
The default is retained by decision; allocator A/B is no longer required or
pending for this cleanup.

**Final cross-slot prep check was NO-GO; the path is now removed locally.** On
the same jemalloc
artifact, prep-16 sustained 4.637 slots/s versus prep-0 at 3.834, but its slots
carried 18% less summed SVM work and its SVM-work/wall-second rate was 1% lower.
It consumed 195 ms/slot of prep-worker elapsed time at a 71.2% hit rate while
discarding 244 prepared slots in the aligned window. Anonymous RSS and memory
headroom were equivalent. Prep-16 executed 3,491 slots with exact computed/
matched deltas, restored the prior run's valid dirty generation, and then
clean-checkpointed at `432779977` with `rc=0` and no dirty marker. Combined with
the earlier depth-16 A-B-A no-uplift result, this closes the experiment in favor
of deleting prep → [report](docs/reports/2026-07-14-jemalloc-prep16-final.md).

**Backlog Phase 2 implementation + host fault smoke are complete** (items 6–8;
Phase-3 item 10 folded in because it shares the oracle path). The smoke proved a
512-slot-distance periodic generation, observed rollback from executed
`432671619` to durable `432671279`, pending-oracle restore, clean 3.17s reopen,
rc=0 shutdown, and literal `kill -9` recovery at durable `432671914` in 3.71s
([report](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md)).

The continuing Phase-2 Jito run later confirmation-stalled at `432690360`: the
child was on disk but remained at zero subtree stake for over 26 minutes while
4.8k completed slots buffered and lag widened past 11.4k. It still reported
19,577 reconciled matches, zero mismatches, three explicit unreconciled age-outs,
1,725 promotions, and zero prefetch faults. Preserve that as liveness evidence,
not a catch-up or promotion pass; a recurrence blocks the integration merge.

**Zero-RPC bootstrap merged into `wip-core`** — the spool leader schedule comes
from the manifest captured mid-stream, the live tip from the gossip vote-tip
proxy (adopted by phase 5 at hand-off); `lib/rpc` + `shred-probe` + `fork-probe`
are deleted. The combined build `ee9b2b2` PASSED the basic integration soak on
the host (`142d1ff0…74bc39`): zero-RPC cold network fetch, manifest map installed
mid-stream (`epochs=[1001, 1002]`), catch-up to `lag=0` pacing the cluster with
`frontier_stall≈0`, `mismatched=0`, clean Ctrl+C (`rc=0`, checkpoint persisted,
no dirty marker) at slot `432714812`, and a warm resume that reused the store,
restored the pending oracle state, and continued without divergence
([report](docs/reports/2026-07-14-core-norpc-integration-soak.md)). The full
`wip-core` promotion matrix (multi-hour hold, repair-only recovery, the
persistence-step/Nth-write fault matrix, CI suite) still remains.

**Verified gossip votes now supplement the fork-choice gate; launch smoke and a
~2.5 h tip hold completed.**
Phase 5 drains CRDS votes at agave's 100 ms cadence, sanitizes the simple-vote
shape, fully verifies transaction signatures, requires the supported replay
epoch's authorized voter to be a signer, and feeds only votes in
`(root, root+128]` into fork choice. Unsupported-epoch/far-ahead votes are
dropped + counted so they cannot be weighted with stale epoch stakes or poison
`latest_vote` during catch-up;
the existing descendant-block harvest remains the catch-up source. The tip proxy
also samples at 100 ms (was 5 s), and the idle feed rechecks the gate every 100 ms
so asynchronous confirmation does not wait for another `SlotComplete`. Unit +
workspace tests pass. Host `b5ea3ca` warm-resumed at reconciled frontier
`432735704`, caught lag `271→0`, then entered tip hold; the launch evidence is in
the immutable [smoke report](docs/reports/2026-07-14-verified-gossip-vote-smoke.md).

**Final aligned `vote-soak` sample: 2026-07-14 01:33:43 UTC, ~2.5 h running,
Nuremberg 12-vCPU AMD EPYC 9645, Jito loopback.** Replay was at `432757884`, lag
1, at 2.486 slots/s. Listener accounting was exact: `15,317,227 drained =
14,363,585 applied + 812,873 out-of-window + 130,607 unauthorized + 10,162
unsupported-epoch + 0 sigverify-failed + 0 parse-failed`. Hash accounting was
exact: `49,267 computed = 49,242 reconciled/matched + 22 explicitly
aged-unreconciled + 3 pending`, `cluster_only=0`; the persisted mismatch counter
remained zero throughout the observed `b5ea3ca` range beginning at `432735705`
(among oracle-reconciled slots on that build, hardware, and ingress; P0-1).
Repair insert drops, shred overflow, and prefetch faults were zero, with no fatal
flag. The tmux-wide stop also killed the launcher and left a dirty marker, so the
stop is classified unclean; replay-seal A1 restored durable `432757721` plus the
three pending oracle records, then clean-checkpointed. This narrows but does not
close P0-2. Evidence and the handoff are recorded in the
[A-B-A report](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md).

**Grafana dashboard v16 is a readable graph-first catch-up/replay console.**
The headline and time-aligned frontier/rate graphs remain, and the operational hero
is now nine large time-series panels with at most six related lines each, two panels
per row, table legends showing last + mean, and separate right axes for mixed units.
It covers catch-up/gate state, workload shape, replay costs and bottleneck ratios,
shred spill, repair effectiveness, back-pressure, exact-hash Fidelity, and durable
storage pressure without the unreadable dense multi-stat grids from v14. The stage
timeline retains scrape, prefilter, sigverify, decode, optional repair,
verified-vote, and replay-feed heartbeat lanes.

**`wip-core` was fast-forwarded into `wip` as an explicit early-integration
override.** The verified-vote run ended healthy after ~2.5 h, but the unchecked
validation gates below remain unchecked. This is not a complete core-soak pass
and does not authorize promotion to `main`.

**T-line T0/T1 host A/B completed on pre-rebase build `e884be4`.** The
`core-norpc` soak was clean-stopped (rc=0, slot `432717879`) and the seal build
clean-resumed the same store (oracle state carried over, ~295-slot gap caught up
in ~280 s, `mismatched=0`). T1 confirmed (finalize ~3.3× down), T2 measured
NO-GO (tx-DAG ceiling only ~5–6% above entry-DAG), T3 promoted — numbers in
`docs/design/replay-seal-throughput.md` "Host A/B (2026-07-14)". The host later
returned to the `wip-core` `vote-soak`; only one bm consumes the Jito loopback at
a time.

**T3 + the first T4 rider are rebased onto current `wip`; both discovered
candidate blockers are fixed and the bounded host gate PASSED.** T3 keeps exact
ALT/lock work after the real child `prepare_slot` and moves only state-independent
deshred/static sanitize/block verify ahead; descendant vote parsing and DAG
measurement moved to bounded workers with inline A/B/fallback paths. The audit
found that `set_root` could prune a disconnected slot's vote weight while the
harvester retained its dedup marker, preventing re-application after repair
relinked the slot. Candidate `57a62d0` now retains dedup only for slots that
survive in the rooted fork-choice tree; the regression covers prune → relink →
vote re-application while proving connected descendants stay deduplicated.
The follow-up review found that T3 could `peek_entries`, then execute a stale
snapshot after the completed slot accepted semantic data mutations. Candidate
`656b90a` ports Agave's established-`last_index` and first-LAST
versus received-height guards plus data/code index bounds before any RAM/disk/FEC
mutation, compares exact `consumed == last_index + 1` completion in `u64`, and
ignores coding/recovery output after completion. Resident, recovery-of-LAST,
malformed-overshoot/index, and spilled-slot regressions prove a peeked complete
slot remains immutable until consumption for admitted shreds. This does not add
Agave's duplicate proof/dead-slot machinery: a rejected first-LAST conflict can
still leave an incomplete slot stalled until P0-10 supplies block identity and
alternate-version handling.
Changed-file rustfmt, `cargo check --workspace --all-targets --locked`, 14 `bm`
tests, 82 `bm-replay` tests, 42 `bm-shred` tests, and the release build pass.
Workspace-wide fmt remains baseline-red on pre-existing core/source drift.
Host A-B-A on exact code `656b90a`: default T3 sustained 4.117 slots/s versus
inline controls at 4.175/4.156, while its summed account-load callback elapsed
time was 36% above the control mean. T3 removed 13.57 ms/slot of take+harvest
feed work and cleared 1.5x observed cluster rate, but did not prove net
throughput uplift or sustained 5 slots/s.
Every run had exact computed/matched deltas, zero mismatches/fatal/drops/faults,
repair-gap recovery, and clean `rc=0` exits. A2 took 113 s to honor shutdown,
reproducing the known deep-burst exit-latency blocker. Merge into `wip` was not
performed by that run and occurred later →
[report](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md).

**Historical T3 worker split selected harvest+DAG workers and disabled prep.** A follow-up A-HD-A on exact
host code `656b90a` disabled prep throughout, pinned ten replay threads and an
8-GiB read-cache override, and changed only harvest+DAG inline versus their
bounded workers. Over aligned 317-second windows after at least 750 warm-up
slots, HD8 sustained 4.230 slots/s versus 3.868/3.760 controls; changing slot
shape prevents attributing the full +10.9%, but entries/s (+6.2%) and
transactions/s (+8.1%) remained directionally positive as alternative
throughput units, not execution-cost normalization. The result supported keeping
both workers; the later final prep check rejected the opt-in, and local safe-core
cleanup removes prep entirely.
Cache evictions were zero and full-capture Linux `MemAvailable` stayed at or
above 20.44 GiB; the 8-GiB tuning override caused no observed memory pressure on
Nuremberg but was not compared against 4 GiB, so the portable default remains 4
GiB. All runs had exact vote accounting,
zero mismatches/fatal/drops/faults, clean `rc=0` checkpoints, and no dirty marker.
The selected-default worktree passes changed-file rustfmt, workspace all-target
check, `bm-replay` 82/82, `bm` 14/14, and the release build. Host `bm` is
intentionally stopped; Jito and `core-monitor` remain. Sustained 5 slots/s
remains unproven →
[split report](docs/reports/2026-07-14-replay-seal-hd8-ab.md).

## Backlog (living)

Seeded from [audit §9](docs/reports/2026-07-13-full-implementation-audit.md)
(the frozen rationale) on 2026-07-13; **owned here since**. Ordered so nothing
later invalidates earlier soak evidence. Checked items roll into the
[changelog](docs/reports/changelog.md) with the completing commit/report.

**Phase 1 — contain immediate hazards**
- [x] 1. `--shreds-dir` guard: marker file + dedicated child dir + protected-path refusal (P0-8)
- [x] 2. Proactive explicit epoch halt before any boundary attempt (P0-6; plan gate 7)
- [x] 3. Reject forward checkpoints lacking `running_state`; bump checkpoint schema (P0-6)
- [x] 4. Correct the §7.1 docs + code comments before any new soak claim (`97fa368`/`df5a155`/`b141d26`)
- [x] 5. Emit mismatch counter at reconciliation time + `bm_fatal{reason}`; flush terminal counters on feed exit

**Phase 2 — trustworthy frontiers**
- [x] 6. Executed / oracle-reconciled / durable frontiers; pending hashes/tallies survive root advance + restart; explicit 8192-slot retention counter; mismatch blocks persistence and poison-refuses an already-durable bad generation (P0-1 containment)
- [x] 7. Crash contract: preallocated durable dirty/poison marker + periodic COW generations; generation-referenced Locs cannot reuse/unlink; valid unclean reopen resumes the last generation, invalid dirty state rebuilds from base, clean corruption fails closed (P0-4)
- [x] 8. Transactional `commit_slot` (reserve/write-all then publish-all); flush/persist errors → nonzero exit; lifecycle + open-store flocks; checksummed identity-bound schema-v8 envelope; bounded flush queue

**Phase 3 — vote + canonical-chain inputs**
- [ ] 9. Only verified/executed votes into fork choice (P0-2; verified gossip supplement landed, raw descendant-block harvest remains)
- [x] 10. Filter oracle votes by execution success (Agave `find_and_send_votes` parity; retained dataflow path)
- [ ] 11. Block identity (slot + Merkle-root/block-id) through window/completion/fork-choice/repair (P0-10)
- [ ] 12. Rename the gate's output (duplicate-confirmed-style latch, not `confirmed`)

**Phase 4 — transaction admission (P0-3)**
- [ ] 13. Preserve/restore/maintain/checkpoint the snapshot status cache
- [ ] 14. `AlreadyProcessed`, same-batch dup-hash, lock limits, v1 gate
- [ ] 15. `limit_to_load_programs=false` (**landed + host-exercised on `wip`**); port block cost limits (F2, unblocked); real epoch-stake callbacks; real account-modification slots
- [ ] 16. Fail-loud guards for every known-unported active-feature path (SIMD-0232, Alpenglow, hard forks)

**Phase 5 — snapshot trust (P0-5)**
- [ ] 17. Verify hashes/inventory/lattice/capitalization before publishing `bank_slot`; quorum pair selection; sanitization; atomic generation-dir promotion

**Phase 6 — liveness (P0-7, P0-9, §3.4)**
- [ ] 18. Authoritative complete-slot readiness from the window (replace lossy one-shot hints)
- [ ] 19. Stage supervision: worker panic/early-exit → process-fatal; SIGINT/SIGTERM from process start; configurable watchdog. The decode completion sender is now single-owner and an unexpected disconnect is process-fatal, but the other stages remain unsupervised (P0-9)
- [ ] 20. Repair discovery cursor; account all ring/FEC/channel memory; retryable spill/promote/take; handoff root reconciliation. Prune-safe vote re-harvest (`57a62d0`) + completed-slot immutability are landed on `wip`

**Phase 7 — gates + hygiene (§3.7)**
- [ ] 21. CI: pinned toolchain, fmt/clippy/-D warnings, `--locked` tests, release builds, dep-duplication allowlist, container build
- [ ] 22. Drop or realign `bm-wire`; loopback-default metrics bind; CLI validation; delete dead knobs. `bm-wire`, replay experiment selectors, and several unused knobs are removed on `wip`; the metrics-bind/CLI/remaining-knob work keeps this item open

**Phase 8** — write the remaining audit §7.3 documents (fidelity matrix,
persistence architecture, snapshot-trust design, validation runbook, 1000→1001
run report) and run the §10 gates.

## Promotion gates (wip → main)

From [audit §10](docs/reports/2026-07-13-full-implementation-audit.md) —
`wip-core` entered `wip` under the explicit early-integration override recorded
above, not by satisfying this matrix.

**`wip` was fast-forwarded into `main` on 2026-07-15 under an explicit
operator override, with this matrix NOT satisfied.** Only gates #3 (cold start,
partial — snapshot trusted-not-verified P0-5, lag held at 1), #4 (a single
~7 h tip hold, no injected spikes), #6, #7, and #9 have evidence; #1 (CI suite),
#2 (fault-injection matrix), #5 (repair-only recovery), #8 (epoch-boundary
hygiene), and #10 remain **open**. `main` is therefore no longer a fully-gated
baseline until those close. The matrix below is retained as the true bar:

- [ ] 1. Deterministic suite green (every audit §8 highest-value test, in CI)
- [ ] 2. Fault-injection matrix green (SIGKILL at every persistence step; Nth-write failures; stage panics → nonzero exit)
- [ ] 3. Fresh cold start (wiped disk) → verified snapshot build → catch-up → `lag=0` — cold start + catch-up (to lag 1) demonstrated 2026-07-15, but the snapshot is **trusted, not verified** (P0-5), so this stays unchecked → [cold-soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md)
- [ ] 4. Multi-hour tip hold through traffic spikes — ~7 h stall-free tip hold observed 2026-07-15 (single run, no injected spikes) → [cold-soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md)
- [ ] 5. Repair-only recovery after ingress loss
- [x] 6. Clean Ctrl+C resume + literal SIGKILL recovery passed: 3.17–3.71s store reopen, bounded suffix replay, pending oracle state intact ([smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))
- [x] 7. Spill/promotion path exercised in `phase2-soak`: 1,725 promotions, 72 MB overflow, `prefetch_faults=0` at the 2026-07-13 18:26 UTC sample ([smoke report addendum](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))
- [ ] 8. Epoch-boundary hygiene: proactive halt fires; no boundary hash; no poisoned checkpoint; exit zero with reason
- [ ] 9. Reporting: exact commit/hardware/ingress/slot-range + executed / oracle-reconciled / unreconciled-dropped counters (not just `mismatched=0`) — format exercised by the 2026-07-15 cold-soak report (exact accounting `62,697 = 62,680 + 16 + 1`) → [cold-soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md)
- [ ] 10. Docs updated in the same change-set (this file + fidelity matrix)

## Known-broken (P0 register)

One line each; full detail in [audit §2](docs/reports/2026-07-13-full-implementation-audit.md).

| # | Defect |
|---|---|
| P0-1 | **CONTAINED, coverage still bounded:** execution/seal can precede exact reconciliation, but computed hashes are no longer replay-root-pruned; pending state survives restart, 8192-slot age-outs are explicit/counted, and retroactive mismatch blocks/poisons persistence. `mismatched=0` remains reconciled-slots-only. |
| P0-2 | **PARTIALLY MITIGATED:** a 100 ms gossip stream now full-sigverifies votes + checks the epoch-authorized signer before weighting fork choice; descendant-block `harvest_votes` still counts raw, execution-unverified txs (the catch-up path). The oracle counts only successfully executed votes. |
| P0-3 | No status cache (discarded at unpack); `AlreadyProcessed`/lock/v1/cost checks missing |
| P0-4 | **IMPLEMENTED + host-smoked:** transactional slot commit + schema-v8 checksummed COW generations + dirty/poison contract + lifecycle/open-store locks; clean + literal-SIGKILL smoke passed, but the exhaustive persistence-step/Nth-write fault matrix remains |
| P0-5 | Snapshot download + manifest trusted, not verified |
| P0-6 | Epoch: missing `StakeHistory` boundary write; external stake consumers never rotate (oracle/fork-choice/tip keep startup stakes; SVM callbacks return trait defaults). **C-part contained 2026-07-13** (Backlog #2): the feed halts cleanly BEFORE any boundary attempt — no `advance_epoch`, no boundary hash, no 180 s stall/deadlock. A+B remain (`wip-epoch`) |
| P0-7 | Completion-hint trimming can wedge a slot (lossy one-shot hints) |
| P0-8 | **FIXED 2026-07-13** (Backlog #1): `open` deletes only its marked `window/` child; root/`$HOME`/unmarked dirs refused |
| P0-9 | **PARTIALLY CONTAINED LOCALLY:** decode owns the only completion sender, so an unexpected completion disconnect becomes a fatal nonzero shutdown; other worker panics/early exits are still not comprehensively supervised |
| P0-10 | Slot-only block identity — hash-blind window/fork-choice/repair |

P1s: `limit_to_load_programs=false` is landed + host-exercised on `wip`;
F2 block cost limits remain unported (unblocked, non-hash), and
epoch-stake SVM callbacks return trait defaults. All tracked in the Backlog above.

## Landed capabilities

Narratives + validation detail: [changelog](docs/reports/changelog.md) and the
linked reports. Every `mismatched=0` claim = among oracle-reconciled slots (P0-1).

| Capability | Validated by | Design doc |
|---|---|---|
| Streaming snapshot bootstrap (pure-pipe extract + freshest incremental; ~40 min cold-start) | [2026-06-29](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md) | `fast-catchup-bootstrap.md`, `continuous-spool-to-tip.md` |
| mmap account store: immutable base + jump-table `narrow` fix | [2026-07-03 RCA](docs/reports/2026-07-03-base-index-jump-table-account-loss.md) | `bm-accounts-store.md` |
| Bounded slab/free-list delta (capacity plateau, 98.8% reuse) | [2026-07-03](docs/reports/2026-07-03-jito-cold-start-bounded-delta.md), [2026-07-04](docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md) | `bounded-slab-delta.md` |
| TVU substrate + leader schedule from frozen stakes | soaks | CLAUDE.md layout, audit §3.4 caveats |
| Frontier-anchored resident shred ring | [2026-07-05](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) | `frontier-anchored-shred-ring.md` |
| Steady-state repair (decoupled; repair-only carried ~103k slots) | [2026-07-05](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) | — |
| Vote-driven fork choice (52% subtree latch; P0-2 caveat) | soaks | `vote-driven-fork-choice.md` |
| Lattice bank hash + free vote oracle (P0-1 caveat) | [2026-06-20](docs/reports/2026-06-20-parallel-spool-soak.md) + all soaks | — |
| SVM replay throughput: W1/W2/W4 (~3.45 slots/s) | [agave-parity-throughput](docs/design/agave-parity-throughput.md) | `agave-parity-throughput.md`, `multicore-replay.md` |
| Execute path S1+S2+S3+S5+F3 (PoH/tick verify, handler-thread commit) | [2026-07-05 soak](docs/reports/2026-07-05-wip-replay-s1-s2-soak.md) | `wip-replay-execute-path.md` |
| Replay-seal T0/T1 + bounded harvest/DAG workers + T4 config parity | [corrected A-B-A](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md), [worker split](docs/reports/2026-07-14-replay-seal-hd8-ab.md) | `replay-seal-throughput.md` |
| D1 parent capture at load (`6e3a901`; unit-tested, NOT separately host-soaked) | — | `wip-replay-execute-path.md` |
| Resumable replay (~9 s clean baseline) + schema-v8 periodic COW/oracle crash recovery (3.17–4.22s store reopen smoke) | [2026-06-29 baseline](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md), [2026-07-13 fault smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md) | `resumable-replay-checkpoint.md` |
| Epoch E0–E2+E2b (boundary UNSUPPORTED: no boundary hash has ever matched; 998→999 = E1 only; 1000→1001 mismatched on `StakeHistory`) | [2026-07-08](docs/reports/2026-07-08-epoch-boundary-live-soak.md) | `epoch-boundary-replay.md` |
| agave 4.1.1 migration (~20.5 h / 178 k-slot soak) | [2026-07-09](docs/reports/2026-07-09-agave-4.1-jito-soak.md) | `agave-4.1-migration.md` |
| Jito ingress + metrics endpoint (the snapshot-free `fork-probe` was later retired with `lib/rpc`) | [2026-06-27](docs/reports/2026-06-27-jito-ingress-catchup.md) | — |

## Parked / deferred

Not scheduled in the Backlog; detailed plans live in the linked docs.

- **S4 cross-slot prep — RETIRED** — two depth-16 checks found no causal net
  uplift after workload normalization; the final run spent 195 ms/slot in the
  worker at a 71.2% hit rate while SVM-work/wall-second was 1% below prep-off.
  The local safe-core cleanup deletes the prep path, selector, and metrics.
  Bounded harvest+DAG workers, prune-safe vote re-harvest, and completed-slot
  immutability remain independently of prep →
  [final report](docs/reports/2026-07-14-jemalloc-prep16-final.md).
- **`wip-epoch`** (branch after core soaks): `StakeHistory` boundary write, full
  boundary write-set audit, proactive epoch sigverify extension, E3/E4, the
  audit §6 salvage list (owner-scan fix `a2a342b`, StakesCache line, 1000→1001
  provenance report) → `docs/design/epoch-boundary-replay.md` +
  [core-before-epoch plan](docs/reports/2026-07-13-core-before-epoch-plan.md).
- **`wip-yellowstone`** (branch after core soaks): Yellowstone-surface egress over
  the `seal_slot` tap (seal precedes exact reconciliation, so verified output must
  gate each slot on an exact match or maintain a separate contiguous verified
  frontier; the highest-match gauge is not a release watermark) →
  `docs/design/bm-stream-egress.md` (surface superseded; mechanisms inherited).
- **SIMD-0232 `custom_commission_collector`** — port only if a soak shows it
  active (fail-loud guard until then) → `docs/design/agave-4.1-migration.md`.
- **Upstream a `Bank`-free FEC `recover` to anza** → retire the agave fork.
- **Shred-derived tip metric** (today: gossip-vote stake-weighted proxy).

## History

[`docs/reports/changelog.md`](docs/reports/changelog.md) — newest-first trail;
deep evidence in the per-event reports.

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production,
and no gRPC server or current wire/protobuf crate.
