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
| `main` | `18b732d` | 4.0.0-beta.7 | Soaked baseline (last promotion: S1/S2 line). Stays at beta.7 until `wip` promotes. |
| `wip` | `6d92601` (soak code `b5ea3ca`) | 4.1.1 (fork `bm-4.1-shred-exports @ d0c32ce4`) | **Integration baseline; early-adopted from `wip-core`.** Includes the core containment fixes, zero-RPC bootstrap, verified gossip-vote supplement, and current dashboard/docs. This was an explicit integration override before every gate below passed; it is not eligible for `main` yet. |
| `wip-core` | `6d92601` (soak code `b5ea3ca`) | 4.1.1 | Promoted into `wip` by fast-forward; `vote-soak` continues as evidence collection. Launch smoke passed: warm resume, lag 271→0, exact vote-outcome accounting, `mismatched=0` among oracle-reconciled slots. P0-2 remains open because descendant-block harvest votes are still execution-unverified ([report](docs/reports/2026-07-14-verified-gossip-vote-smoke.md)). |
| `wip-core-norpc` | `6d6517a` (validated code `ee9b2b2`) | 4.1.1 | Merged into `wip-core` (fast-forward); retire once nothing further is pending. |
| `wip-norpc` | `ca32a9e` | 4.1.1 | Preserved source line for the zero-RPC bootstrap, probe/RPC deletion, and terminal download-progress fix. |
| `wip-replay-seal` | `6e8a23c` (implementation `d03bc0d`) | 4.1.1 | **Source line, unchanged during review.** T1 parallel freeze fold confirmed (~3.3× finalize reduction); T2 per-tx scheduler NO-GO (~5–6% ceiling gap); T3/T4 implemented. Do not host-A/B this head: its harvest dedup can lose votes after root pruning; the corrected candidate is below. |
| `wip-replay-seal-core-rebase` | `0fc1cca` + post-head correction (base `6d92601`) | 4.1.1 | **Review candidate; locally green, final code SHA not yet pinned.** T3/T4 rebased onto current `wip`; prune-safe re-harvest and completed-slot immutability corrections are present in the current change-set. Changed-file rustfmt, workspace all-target check, release build, `bm` 14/14, `bm-replay` 82/82, and `bm-shred` 42/42 pass; host A/B remains pending. `wip-replay-seal` is untouched → [audit](docs/reports/2026-07-14-replay-seal-core-rebase-audit.md). |
| `wip-yellowstone` | `c2934cd` | — | Reference only (+7: confirmed-stream prototype). Do not merge. |
| `wip-yellowstone-processed` | `f30f71d` | — | Reference only (+19: processed speculation, StakesCache experiments). Do not merge; salvage list in audit §6. |
| `archive/wip-wire` (tag) | — | — | Salvaged lib/stream + seal_slot-tap code from retired `wip-wire`. |

## NOW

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

**Verified gossip votes now supplement the fork-choice gate; launch smoke PASSED
and `vote-soak` continues.**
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

**Latest aligned `vote-soak` sample: 2026-07-14 00:03:59 UTC, ~61.0 minutes
running, Nuremberg 12-vCPU AMD EPYC 9645, Jito loopback.** Replay was at
`432744815`, one slot behind confirmed/heaviest/tip `432744816`, at 2.470 slots/s
versus 2.473 slots/s; the gate was already released (`gate_waiting=false`) and
frontier stall was 0.000032 s with one buffered slot. Frontiers were executed
`432744815`, highest exact-match `432744814`, and durable `432744409`. Listener
accounting was exact: `6,174,778 drained = 5,577,829 applied + 534,305
out-of-window + 52,610 unauthorized + 10,034 unsupported-epoch + 0
sigverify-failed + 0 parse-failed`.
The warm-resumed store lineage's cumulative bank-hash accounting was also exact:
`36,204 computed = 36,185 reconciled/matched + 17 explicitly aged-unreconciled
+ 2 pending`, with `cluster_only=0`. The persisted mismatch counter remained zero
throughout the observed `b5ea3ca` interval (`432735705–432744815`) — i.e. zero
mismatches among oracle-reconciled slots on that build/range, on the cited
12-vCPU host and Jito ingress; the cumulative matched total is not build-local.
Repair insert drops, shred overflow bytes, and prefetch faults were all zero; no
fatal flag or recent application warning/error was present. Process load was
~4.40 CPU cores and 25.0 GB RSS. This narrows but does **not** close P0-2: raw,
execution-unverified descendant votes still weight the gate. The multi-hour
promotion hold remains running; this ~one-hour sample is not that gate.

**Grafana dashboard v13 now reflects the current trust and liveness surface.**
The single-instance dashboard promotes `bm_fatal`, executed / latest-exact-match /
durable frontiers, COW rollback exposure, bounded oracle coverage, and the verified
gossip-vote listener into the hero and detailed rows. Its PromQL no longer derives
a fake received head, rates a gauge, mixes instances, or floors low-rate ratio
denominators to one; delta flushes are also distinguished from COW durability.
Cumulative oracle age-outs remain visible as nonfatal coverage gaps in Fidelity;
the hero instead warns on oldest-pending age as it approaches the 8192-slot bound.

**`wip-core` was fast-forwarded into `wip` as an explicit early-integration
override.** The ongoing `vote-soak` was healthy at the latest one-hour aligned
sample, but the unchecked validation gates below remain unchecked. This is not a
core-soak pass and does not authorize promotion to `main`.

**T-line T0/T1 host A/B completed on pre-rebase build `e884be4`.** The
`core-norpc` soak was clean-stopped (rc=0, slot `432717879`) and the seal build
clean-resumed the same store (oracle state carried over, ~295-slot gap caught up
in ~280 s, `mismatched=0`). T1 confirmed (finalize ~3.3× down), T2 measured
NO-GO (tx-DAG ceiling only ~5–6% above entry-DAG), T3 promoted — numbers in
`docs/design/replay-seal-throughput.md` "Host A/B (2026-07-14)". The host later
returned to the `wip-core` `vote-soak`; only one bm consumes the Jito loopback at
a time.

**T3 + the first T4 rider are rebased onto current `wip`; both discovered
candidate blockers are fixed and local verification PASSED.** T3 keeps exact
ALT/lock work after the real child `prepare_slot` and moves only state-independent
deshred/static sanitize/block verify ahead; descendant vote parsing and DAG
measurement moved to bounded workers with inline A/B/fallback paths. The audit
found that `set_root` could prune a disconnected slot's vote weight while the
harvester retained its dedup marker, preventing re-application after repair
relinked the slot. Candidate `57a62d0` now retains dedup only for slots that
survive in the rooted fork-choice tree; the regression covers prune → relink →
vote re-application while proving connected descendants stay deduplicated.
The follow-up review found that T3 could `peek_entries`, then execute a stale
snapshot after the completed slot accepted semantic data mutations. The current
post-`0fc1cca` change-set ports Agave's established-`last_index` and first-LAST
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
Workspace-wide fmt remains baseline-red on pre-existing core/source drift. Pin
the final code SHA before deployment. Host throughput, bank-hash, and shutdown
evidence remain pending →
[audit](docs/reports/2026-07-14-replay-seal-core-rebase-audit.md).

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
- [x] 10. Filter oracle votes by execution success (Agave `find_and_send_votes` parity; both BSP + dataflow paths)
- [ ] 11. Block identity (slot + Merkle-root/block-id) through window/completion/fork-choice/repair (P0-10)
- [ ] 12. Rename the gate's output (duplicate-confirmed-style latch, not `confirmed`)

**Phase 4 — transaction admission (P0-3)**
- [ ] 13. Preserve/restore/maintain/checkpoint the snapshot status cache
- [ ] 14. `AlreadyProcessed`, same-batch dup-hash, lock limits, v1 gate
- [ ] 15. `limit_to_load_programs=false` (**implemented on `wip-replay-seal`, host A/B pending**); port block cost limits (F2, unblocked); real epoch-stake callbacks; real account-modification slots
- [ ] 16. Fail-loud guards for every known-unported active-feature path (SIMD-0232, Alpenglow, hard forks)

**Phase 5 — snapshot trust (P0-5)**
- [ ] 17. Verify hashes/inventory/lattice/capitalization before publishing `bank_slot`; quorum pair selection; sanitization; atomic generation-dir promotion

**Phase 6 — liveness (P0-7, P0-9, §3.4)**
- [ ] 18. Authoritative complete-slot readiness from the window (replace lossy one-shot hints)
- [ ] 19. Stage supervision: worker panic/early-exit → process-fatal; SIGINT/SIGTERM from process start; configurable watchdog
- [ ] 20. Repair discovery cursor; account all ring/FEC/channel memory; retryable spill/promote/take; handoff root reconciliation; promote the candidate's prune-safe vote re-harvest (`57a62d0`) + completed-slot immutability corrections

**Phase 7 — gates + hygiene (§3.7)**
- [ ] 21. CI: pinned toolchain, fmt/clippy/-D warnings, `--locked` tests, release builds, dep-duplication allowlist, container build
- [ ] 22. Drop or realign `bm-wire`; loopback-default metrics bind; CLI validation; delete dead knobs

**Phase 8** — write the remaining audit §7.3 documents (fidelity matrix,
persistence architecture, snapshot-trust design, validation runbook, 1000→1001
run report) and run the §10 gates.

## Promotion gates (wip → main)

From [audit §10](docs/reports/2026-07-13-full-implementation-audit.md) —
`wip-core` entered `wip` under the explicit early-integration override recorded
above, not by satisfying this matrix. Promotion from `wip` to `main` remains
blocked until **all** of:

- [ ] 1. Deterministic suite green (every audit §8 highest-value test, in CI)
- [ ] 2. Fault-injection matrix green (SIGKILL at every persistence step; Nth-write failures; stage panics → nonzero exit)
- [ ] 3. Fresh cold start (wiped disk) → verified snapshot build → catch-up → `lag=0`
- [ ] 4. Multi-hour tip hold through traffic spikes
- [ ] 5. Repair-only recovery after ingress loss
- [x] 6. Clean Ctrl+C resume + literal SIGKILL recovery passed: 3.17–3.71s store reopen, bounded suffix replay, pending oracle state intact ([smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))
- [x] 7. Spill/promotion path exercised in `phase2-soak`: 1,725 promotions, 72 MB overflow, `prefetch_faults=0` at the 2026-07-13 18:26 UTC sample ([smoke report addendum](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))
- [ ] 8. Epoch-boundary hygiene: proactive halt fires; no boundary hash; no poisoned checkpoint; exit zero with reason
- [ ] 9. Reporting: exact commit/hardware/ingress/slot-range + executed / oracle-reconciled / unreconciled-dropped counters (not just `mismatched=0`)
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
| P0-9 | Unsupervised workers — a dead stage is silent, not fatal |
| P0-10 | Slot-only block identity — hash-blind window/fork-choice/repair |

P1s: `limit_to_load_programs=false` is implemented on `wip-replay-seal` but not
host-A/B'd; F2 block cost limits remain unported (unblocked, non-hash), and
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
| D1 parent capture at load (`6e3a901`; unit-tested, NOT separately host-soaked) | — | `wip-replay-execute-path.md` |
| Resumable replay (~9 s clean baseline) + schema-v8 periodic COW/oracle crash recovery (3.17–4.22s store reopen smoke) | [2026-06-29 baseline](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md), [2026-07-13 fault smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md) | `resumable-replay-checkpoint.md` |
| Epoch E0–E2+E2b (boundary UNSUPPORTED: no boundary hash has ever matched; 998→999 = E1 only; 1000→1001 mismatched on `StakeHistory`) | [2026-07-08](docs/reports/2026-07-08-epoch-boundary-live-soak.md) | `epoch-boundary-replay.md` |
| agave 4.1.1 migration (~20.5 h / 178 k-slot soak) | [2026-07-09](docs/reports/2026-07-09-agave-4.1-jito-soak.md) | `agave-4.1-migration.md` |
| Jito ingress + metrics endpoint (the snapshot-free `fork-probe` was later retired with `lib/rpc`) | [2026-06-27](docs/reports/2026-06-27-jito-ingress-catchup.md) | — |

## Parked / deferred

Not scheduled in the Backlog; detailed plans live in the linked docs.

- **S4 cross-slot pipeline** — T3's bounded stateless-prep form is implemented
  on `wip-replay-seal` with exact ALT/locks retained post-`prepare_slot`, but
  remains host-A/B pending and unmerged. The current candidate also fixes
  root-prune/relink vote re-harvest (`57a62d0`). Current plan + measurements:
  `docs/design/replay-seal-throughput.md`; lineage: `docs/design/wip-replay-execute-path.md`.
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

No voting, no turbine retransmit, no shred blockstore, no snapshot production, no
gRPC server (Yellowstone proto types compile in `lib/wire` only; nothing serves
them).
