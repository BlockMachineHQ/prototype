# bm — status

**The single owner of current state.** A fresh session starts here (read NOW
first). Facts live once: *status* here, *mechanisms/how-to-operate* in
[`CLAUDE.md`](CLAUDE.md), *evidence* in `docs/reports/`, *gaps + rationale* in the
[2026-07-13 audit](docs/reports/2026-07-13-full-implementation-audit.md), *history*
in [`docs/reports/changelog.md`](docs/reports/changelog.md). This file absorbs the
audit §7.3 roles of `docs/status/current.md` + `docs/status/branches.md`.

**Last updated:** 2026-07-13.

## Branches

| Branch | Commit | Agave | Role / state |
|---|---|---|---|
| `main` | `18b732d` | 4.0.0-beta.7 | Soaked baseline (last promotion: S1/S2 line). Stays at beta.7 until `wip` promotes. |
| `wip` | `b141d26` | 4.1.1 (fork `bm-4.1-shred-exports @ d0c32ce4`) | Integration baseline: 4.1.1 migration, E0–E2b, D1, 2026-07-09 batches, docs truth pass. |
| `wip-core` | `d595918` | 4.1.1 | **Active.** Stabilization target — Backlog Phase 1 hardening COMPLETE (P0-8 guard, proactive epoch halt, checkpoint schema v7, fatal-path metrics; the E0–E2 code remains but is no longer reachable from the feed). Next: Phase 2 or baseline soak. |
| `wip-yellowstone` | `c2934cd` | — | Reference only (+7: confirmed-stream prototype). Do not merge. |
| `wip-yellowstone-processed` | `f30f71d` | — | Reference only (+19: processed speculation, StakesCache experiments). Do not merge; salvage list in audit §6. |
| `archive/wip-wire` (tag) | — | — | Salvaged lib/stream + seal_slot-tap code from retired `wip-wire`. |

## NOW

**Backlog Phase 1 is complete** (items 1–5, this change-set). Next up —
Phase 2 (trustworthy frontiers), starting with the executed /
oracle-reconciled / durable frontier split (P0-1), or a fresh baseline soak on
the hardened head (promotion gates 3–6) to re-scope S4 — decide at session
start.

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
- [ ] 6. Executed / oracle-reconciled / durable frontiers; retain computed hashes until reconciled; poison store on mismatch beyond durable-valid (P0-1)
- [ ] 7. Crash contract: durable dirty marker; unclean reopen discards delta, rebuilds from base, fail-closed (P0-4)
- [ ] 8. Transactional `commit_slot`; flush/persist errors → nonzero exit; exclusive store lock; typed checkpoint envelope

**Phase 3 — vote + canonical-chain inputs**
- [ ] 9. Only verified/executed votes into fork choice (P0-2)
- [ ] 10. Filter oracle votes by execution success
- [ ] 11. Block identity (slot + Merkle-root/block-id) through window/completion/fork-choice/repair (P0-10)
- [ ] 12. Rename the gate's output (duplicate-confirmed-style latch, not `confirmed`)

**Phase 4 — transaction admission (P0-3)**
- [ ] 13. Preserve/restore/maintain/checkpoint the snapshot status cache
- [ ] 14. `AlreadyProcessed`, same-batch dup-hash, lock limits, v1 gate
- [ ] 15. `limit_to_load_programs=false`; port block cost limits (F2, unblocked); real epoch-stake callbacks; real account-modification slots
- [ ] 16. Fail-loud guards for every known-unported active-feature path (SIMD-0232, Alpenglow, hard forks)

**Phase 5 — snapshot trust (P0-5)**
- [ ] 17. Verify hashes/inventory/lattice/capitalization before publishing `bank_slot`; quorum pair selection; sanitization; atomic generation-dir promotion

**Phase 6 — liveness (P0-7, P0-9, §3.4)**
- [ ] 18. Authoritative complete-slot readiness from the window (replace lossy one-shot hints)
- [ ] 19. Stage supervision: worker panic/early-exit → process-fatal; SIGINT/SIGTERM from process start; configurable watchdog
- [ ] 20. Repair discovery cursor; account all ring/FEC/channel memory; retryable spill/promote/take; handoff root reconciliation

**Phase 7 — gates + hygiene (§3.7)**
- [ ] 21. CI: pinned toolchain, fmt/clippy/-D warnings, `--locked` tests, release builds, dep-duplication allowlist, container build
- [ ] 22. Drop or realign `bm-wire`; loopback-default metrics bind; CLI validation; delete dead knobs

**Phase 8** — write the remaining audit §7.3 documents (fidelity matrix,
persistence architecture, snapshot-trust design, validation runbook, 1000→1001
run report) and run the §10 gates.

## Promotion gates (wip-core → wip/main)

From [audit §10](docs/reports/2026-07-13-full-implementation-audit.md) — a core
soak passes only with **all** of:

- [ ] 1. Deterministic suite green (every audit §8 highest-value test, in CI)
- [ ] 2. Fault-injection matrix green (SIGKILL at every persistence step; Nth-write failures; stage panics → nonzero exit)
- [ ] 3. Fresh cold start (wiped disk) → verified snapshot build → catch-up → `lag=0`
- [ ] 4. Multi-hour tip hold through traffic spikes
- [ ] 5. Repair-only recovery after ingress loss
- [ ] 6. Clean Ctrl+C resume AND a SIGKILL recovery per the chosen crash contract
- [ ] 7. Forced spill/promotion window run (nonzero `promotions_total`, bounded faults)
- [ ] 8. Epoch-boundary hygiene: proactive halt fires; no boundary hash; no poisoned checkpoint; exit zero with reason
- [ ] 9. Reporting: exact commit/hardware/ingress/slot-range + executed / oracle-reconciled / unreconciled-dropped counters (not just `mismatched=0`)
- [ ] 10. Docs updated in the same change-set (this file + fidelity matrix)

## Known-broken (P0 register)

One line each; full detail in [audit §2](docs/reports/2026-07-13-full-implementation-audit.md).

| # | Defect |
|---|---|
| P0-1 | Slots can seal before oracle reconciliation; computed-only hashes pruned silently — `mismatched=0` coverage is not total |
| P0-2 | Fork choice counts raw, execution-unverified vote txs |
| P0-3 | No status cache (discarded at unpack); `AlreadyProcessed`/lock/v1/cost checks missing |
| P0-4 | Stale `state.bin` unsafe after unclean exit (delta slot reuse/segment unlink); `commit_slot` not failure-atomic |
| P0-5 | Snapshot download + manifest trusted, not verified |
| P0-6 | Epoch: missing `StakeHistory` boundary write; external stake consumers never rotate (oracle/fork-choice/tip keep startup stakes; SVM callbacks return trait defaults). **C-part contained 2026-07-13** (Backlog #2): the feed halts cleanly BEFORE any boundary attempt — no `advance_epoch`, no boundary hash, no 180 s stall/deadlock. A+B remain (`wip-epoch`) |
| P0-7 | Completion-hint trimming can wedge a slot (lossy one-shot hints) |
| P0-8 | **FIXED 2026-07-13** (Backlog #1): `open` deletes only its marked `window/` child; root/`$HOME`/unmarked dirs refused |
| P0-9 | Unsupervised workers — a dead stage is silent, not fatal |
| P0-10 | Slot-only block identity — hash-blind window/fork-choice/repair |

P1s: `limit_to_load_programs: true` (agave replay uses `false`, `driver.rs:1384`);
F2 block cost limits unported (unblocked, non-hash); epoch-stake SVM callbacks
return trait defaults. All scheduled in the Backlog above.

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
| Resumable replay (~9 s warm; Ctrl+C-only — P0-4) | [2026-06-29](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md) | `resumable-replay-checkpoint.md` |
| Epoch E0–E2+E2b (boundary UNSUPPORTED: no boundary hash has ever matched; 998→999 = E1 only; 1000→1001 mismatched on `StakeHistory`) | [2026-07-08](docs/reports/2026-07-08-epoch-boundary-live-soak.md) | `epoch-boundary-replay.md` |
| agave 4.1.1 migration (~20.5 h / 178 k-slot soak) | [2026-07-09](docs/reports/2026-07-09-agave-4.1-jito-soak.md) | `agave-4.1-migration.md` |
| Jito ingress, fork-probe, metrics endpoint | [2026-06-27](docs/reports/2026-06-27-jito-ingress-catchup.md) | — |

## Parked / deferred

Not scheduled in the Backlog; detailed plans live in the linked docs.

- **S4 cross-slot pipeline** — the ~10–13% feed-dispatch residual; deferred until
  `wip-core` proves the post-D1 baseline → `docs/design/wip-replay-execute-path.md`.
- **`wip-epoch`** (branch after core soaks): `StakeHistory` boundary write, full
  boundary write-set audit, proactive epoch sigverify extension, E3/E4, the
  audit §6 salvage list (owner-scan fix `a2a342b`, StakesCache line, 1000→1001
  provenance report) → `docs/design/epoch-boundary-replay.md` +
  [core-before-epoch plan](docs/reports/2026-07-13-core-before-epoch-plan.md).
- **`wip-yellowstone`** (branch after core soaks): Yellowstone-surface egress over
  the `seal_slot` tap (tap not oracle-verified until P0-1 lands) →
  `docs/design/bm-stream-egress.md` (surface superseded; mechanisms inherited).
- **SIMD-0232 `custom_commission_collector`** — port only if a soak shows it
  active (fail-loud guard until then) → `docs/design/agave-4.1-migration.md`.
- **Lazy mmap-resident base index** — cold reopen eagerly reads ~54 GB (~3.9 min).
- **Upstream a `Bank`-free FEC `recover` to anza** → retire the agave fork.
- **Shred-derived tip metric** (today: gossip-vote stake-weighted proxy).

## History

[`docs/reports/changelog.md`](docs/reports/changelog.md) — newest-first trail;
deep evidence in the per-event reports.

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production, no
gRPC server (Yellowstone proto types compile in `lib/wire` only; nothing serves
them).
