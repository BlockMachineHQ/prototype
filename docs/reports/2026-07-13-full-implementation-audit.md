# Full implementation audit — the code/docs truth baseline for `wip-core` (2026-07-13)

> **Disposition update (2026-07-14; original audit text preserved below).** This
> report remains the immutable **baseline** gap register; current dispositions and
> the living backlog are owned by [`PROGRESS.md`](../../PROGRESS.md). Backlog Phase
> 2 now contains P0-1 with persisted pending oracle state, explicit 8192-slot
> age-out accounting, three frontiers, and mismatch persistence refusal; exact
> coverage is still bounded. P0-4's schema-v8 transactional/COW implementation
> passed clean + literal-SIGKILL host smoke, while the exhaustive fault matrix
> remains open. The oracle half of P0-2 now filters failed execution; fork choice
> still consumes raw execution-unverified votes. Evidence:
> [Phase-2 fault smoke](2026-07-13-phase2-cow-oracle-smoke.md).

> **Purpose.** This is the consolidated result of a full multi-agent code audit of
> every subsystem on the current baseline, run before `wip-core` implementation work
> begins. It answers three questions: **what is actually implemented**, **what is
> still missing**, and **which documents are stale, lying, or incorrect**. It is the
> single reference that separates *implementation status*, *validation status*, and
> *branch scope* — three fields prior docs collapsed into one "landed" claim.
>
> **This document supersedes the status claims** in `README.md`, `CLAUDE.md`,
> `PROGRESS.md`, and the design-doc banners listed in §7 until those are corrected.
> Historical reports remain immutable records of their runs; §7 lists which of their
> *conclusions* are superseded.

## 0. Provenance and method

- **Audited tree:** `wip @ ea126f7` — code-identical to `wip-core @ 7d7c576`
  (wip-core is currently `wip` + one documentation-only commit, the 2026-07-13
  core-before-epoch plan). All `file:line` references below are valid on both.
- **Agave reference:** the 4.1.1 fork worktree `bm-4.1-shred-exports @ d0c32ce4`
  (`/Users/aniket/Projects/Solana/agave-4.1`), the same revision the workspace
  builds via `[patch.crates-io]` (confirmed in `Cargo.lock`).
- **Method:** eight parallel read-only subsystem audits (epoch replay; replay
  fidelity; storage/bootstrap; shred pipeline/repair/fork choice;
  orchestration/observability; wire/egress; documentation truth; workspace quality)
  followed by an independent **adjudication pass** that re-verified every alleged
  P0 against the code and the Agave source before it was accepted here. Findings
  marked **CONFIRMED** survived adjudication; single-agent findings that were not
  independently re-verified are marked as such.
- **Branches inspected (read-only):** `main @ 18b732d`, `wip @ ea126f7`,
  `wip-core @ 7d7c576`, `wip-yellowstone @ c2934cd`,
  `wip-yellowstone-processed @ f30f71d`, and the local tag `archive/wip-wire`.
- **No files were modified by the audit itself. No builds or tests were run** —
  test coverage statements come from source inspection.

## 1. Executive verdict

**Intra-epoch replay has strong host evidence. Everything around it is weaker than
the documentation claims.**

The honest one-paragraph baseline:

> bm replays mainnet slots through solana-svm with a faithful port of the core
> execute path (PoH/tick/signature verification, conflict scheduling, D1 parent
> capture, lattice bank hash, legacy fees), and multiple multi-day host soaks held
> `lag=0` with zero *reconciled* bank-hash mismatches. But: (1) the oracle does not
> actually verify every slot — slots are sealed before reconciliation and
> unreconciled hashes are silently pruned; (2) checkpoints are not crash-safe — a
> prior `state.bin` is invalidated by ordinary replay and slot commits are not
> failure-atomic; (3) fork choice consumes raw, unverified vote transactions;
> (4) Agave's status cache and several transaction-admission checks are absent;
> (5) downloaded snapshots are trusted, not verified; and (6) multi-epoch replay is
> not supported — the first boundary bank hash ever computed (1000→1001) mismatched
> on the missing `StakeHistory` sysvar write. The "bit-faithful, every slot,
> zero mismatches across all runs" framing in the top-level docs is not supported.

What that means for `wip-core`: the soak evidence is real and worth protecting, but
`mismatched=0` alone is not a promotion gate. §9 gives the ordered backlog; §10
gives the promotion gates that must accompany any future soak claim.

## 2. Confirmed blockers (P0)

Each item below was adjudicated against the code and (where applicable) the Agave
4.1.1 source. "Failure precondition" states exactly what must happen for the defect
to bite.

### P0-1. Slots are sealed before oracle reconciliation; computed-only hashes are pruned silently — **CONFIRMED**

**Claimed behavior** (comments): "Durable seal is deferred to HERE — only after the
oracle confirms the bank hash… the store persists at the last valid slot"
(`lib/replay/src/feed.rs:770-773`; same claim at `lib/replay/src/driver.rs:1795`
and `bin/bm/src/main.rs:744-750`).

**Actual control flow:**

1. `reconcile_oracle(slot, &outcome, oracle)?` (`feed.rs:768`) calls
   `Oracle::observe_computed` (`feed.rs:898-915`), which inserts the hash and
   returns `None` unless the cluster has *already* duplicate-confirmed a hash for
   that exact slot (`oracle.rs:160-166`, `oracle.rs:205-223`). `None` → `Ok(())`.
2. The feed then seals the slot unconditionally (`feed.rs:774-776`).
3. Confirming votes normally arrive in **descendant** blocks (`oracle.rs:24-29`),
   so in steady state a slot is sealed *before* it can reconcile.
4. On every frontier advance, `oracle.prune_below(slot)` (`feed.rs:790`) deletes
   all computed hashes below the new frontier (`oracle.rs:228-240`). A computed
   hash whose confirming votes arrive more than one replayed block later is
   discarded **without ever being checked**. The `cluster_only` counter does not
   catch this case — it increments only when the *cluster* side confirmed
   (`oracle.rs:232-235`); there is no counter for computed-only pruning.

**Consequences:**

- A mismatch discovered while replaying slot K+1 arrives after slot K was already
  sealed and queued for durable commit; graceful shutdown then drains the flush
  queue (`bin/bm/src/main.rs:721-741`) and **persists the diverged slot**. "Store
  persisted at last valid slot" is false for the normal retroactive-mismatch case.
- `bm_bankhash_cluster_only_total = 0` does **not** mean every computed hash was
  verified; there is no metric for unreconciled computed hashes.
- The checkpoint carries no oracle state (`lib/store/src/store.rs:75-117`), so a
  restart forgets all pending validation.

**Not a one-line fix:** `OverlayStore` permits only one unsealed pending slot
(`lib/replay/src/overlay.rs:267-291` asserts if the next slot stages before the
prior seals), so "wait to seal until reconciled" deadlocks replay. A correct fix
needs separate **executed / oracle-reconciled / durable** frontiers (see §9 phase 2).

### P0-2. Fork choice trusts raw, unverified vote transactions — **CONFIRMED** (oracle side qualified)

`harvest_votes` deshreds *buffered, unreplayed* descendant blocks and feeds their
raw transactions straight into the irreversible 52% fork-choice gate
(`lib/replay/src/feed.rs:830-890` → `oracle.rs:58-92` →
`lib/shred/src/fork_choice.rs:140-159`). At that point **no** transaction
signature, authorized-voter check, PoH verification, or execution result exists —
only the leader's shred signature, which authenticates the block producer, not the
votes inside it. Agave's vote parser (`vote/src/vote_parser.rs:35-64`) extracts;
it does not verify.

**Exploit precondition:** one malicious scheduled leader includes syntactically
valid vote transactions naming arbitrary real staked vote accounts (signed by an
attacker payer; they'd fail execution as unauthorized). Raw harvesting credits the
named stake anyway → the leader can synthesize >52% apparent stake and steer or
falsely release the commit gate. Later block-signature failure halts replay only
*after* ancestors were committed.

**Qualification (adjudicated):** the *oracle's* votes are harvested from the slot
being replayed, and that slot's transaction signatures **are** verified before a
`SlotOutcome` is produced (`feed.rs:1080-1088`, `feed.rs:1457-1494`). So "oracle
votes have no signature validation anywhere" is wrong. What the oracle misses is
**execution status**: a validly signed but unauthorized/failed vote tx is still
counted (`feed.rs:975-1007` builds the vote vector pre-execution and never joins
back the per-tx result from `driver.rs:1446-1491`). Agave forwards replay votes
only for simple vote transactions that **executed successfully**
(agave `runtime/src/bank_utils.rs:43-75`); gossip votes additionally get signature
+ epoch-authorized-voter checks (`core/src/cluster_info_vote_listener.rs:515-558`).

### P0-3. Status cache and major transaction-admission checks are absent — **CONFIRMED**

bm's check stage implements compute-budget/fee derivation, blockhash age (from the
manifest's 151-entry queue — correct), and durable-nonce classification
(`lib/replay/src/driver.rs:1546-1635`). It omits:

- **Status cache / `AlreadyProcessed`.** The snapshot's `status_cache` archive
  entry is discarded at extract (`lib/snapshot/src/unpack.rs:85-103`; the unit test
  at `unpack.rs:206-251` even asserts it is dropped). No status cache exists in the
  driver or checkpoint. Agave restores it from the snapshot
  (`runtime/src/snapshot_bank_utils.rs:242-257`), checks every tx against it
  (`runtime/src/bank/check_transactions.rs:254-303`), and re-inserts after commit
  (`runtime/src/bank.rs:3083-3109`). A duplicate transaction near the snapshot
  boundary (or any ancestor-duplicate a Byzantine leader includes) executes twice
  in bm where Agave treats it as a no-op → **silent deterministic bank-hash
  divergence**.
- **Same-batch duplicate message hashes** (agave `bank.rs:3263-3291`).
- **Per-tx account-lock validation** — `TooManyAccountLocks` /
  `AccountLoadedTwice` (agave `accounts-db/src/account_locks.rs:142-153`); bm's
  `EntryLocks` dedups keys into sets and assumes uniqueness
  (`lib/replay/src/locks.rs:56-88`).
- **Transaction-v1 feature gating** (agave `check_transactions.rs:95-115`).
- **Block cost limits** (see §5 — the documented blocker is obsolete).

### P0-4. The previous `state.bin` is not a crash checkpoint; slot commits are not failure-atomic — **CONFIRMED**

**A — stale-checkpoint invalidation.** `state.bin` stores index `Loc`s into
mutable segment files, not copies. During the next run, ordinary replay:

- reuses freed slots in place (`lib/store/src/delta.rs:749-776` — `put` repoints
  the index then frees the old slot for reuse), and
- unlinks drained segments immediately (`delta.rs:443-448`, `delta.rs:471-491`).

After a `kill -9` (or failed shutdown persistence), the surviving old `state.bin`
can therefore reference an **overwritten slot** (delta records carry no pubkey —
`lib/store/src/encode.rs:5-14` — so restore silently returns another account's
bytes) or a **deleted segment** (startup ENOENT). This is not hypothetical: the
2026-07-08 report documented a restored `state.bin` failing on unlinked segments
(`docs/reports/2026-07-08-epoch-boundary-live-soak.md:109-128`). Every "kill -9
resumes from the last clean `state.bin`" claim (`lib/store/src/store.rs:9-12`,
`CLAUDE.md`, `docs/design/resumable-replay-checkpoint.md`) is **false** once a
prior checkpointed store has been reopened and mutated.

**B — non-atomic `commit_slot`.** `commit_slot` applies all deletes, then writes
one-by-one; `bank_slot`/checkpoint advance only after all succeed
(`lib/store/src/store.rs:285-329`). A `Delta::put` failure mid-slot (disk
exhaustion, I/O error) leaves **partial slot-K state paired with the K−1
checkpoint**. The flush worker records the error and exits without rollback
(`lib/replay/src/overlay.rs:412-424`); main then joins it (a non-panicking failed
worker joins Ok) and **persists the torn state anyway**
(`bin/bm/src/main.rs:731-741`). Persistence failure itself is logged but the
process still exits zero (`main.rs:735-741`, `main.rs:755`).

### P0-5. Downloaded snapshots are trusted, not verified — **CONFIRMED**

- The advertised full/incremental `SnapshotHash`es are parsed for filenames/logs
  only; the downloaded body is never checked against them
  (`lib/snapshot/src/lib.rs:28-41`, `fetch.rs:110-137`).
- The manifest's serialized **storage inventory** and `accounts_current_len` are
  deserialized and discarded (`lib/snapshot/src/manifest.rs:150-161`,
  `manifest.rs:460-475`). Missing, extra, duplicate, or wrong-slot account files
  are accepted; extraction lands any syntactically named `accounts/<slot>.<id>`.
- The extracted account set is never re-hashed: the runtime lattice accumulator is
  seeded directly from the manifest's `accounts_lt_hash`
  (`lib/replay/src/driver.rs:551-570`); `self_check` validates the manifest
  against itself, not against the landed accounts (`driver.rs:1944-1970`).
- "Consensus" pair selection is actually highest-incremental-slot-first — a single
  peer advertising a newer slot beats a large agreeing bucket
  (`lib/snapshot/src/discover.rs:173-223`, `discover.rs:158-170`).

Agave verifies both the archive-name hash and the recomputed startup lattice
(`runtime/src/snapshot_bank_utils.rs:265-279`, `:475-491`;
`runtime/src/serde_snapshot.rs:1021-1089` recomputes lattice + capitalization).
The 2026-07-03 jump-table RCA already proved the failure mode this leaves open:
a silently missing untouched account is invisible until first read, then a
deterministic divergence. **Zero mismatches over replayed slots does not prove the
untouched base.**

Related hardening gaps (single-agent, spot-checked): no decompressed-size /
entry-count / duration caps on the stream (the 512 MiB constant only sizes the
initial reservation — `lib/snapshot/src/unpack.rs:31-37`; `Cargo.toml:207-211`
explicitly defers hardened unpacking); AppendVec sanitization is a subset of
Agave's (partial trailing header accepted, executable byte not validated —
`lib/snapshot/src/av.rs:153-156`, `lib/store/src/appendvec.rs:59-64` vs agave
`accounts-db/src/append_vec/meta.rs:144-164`); retry cleanup errors are ignored
(`lib/snapshot/src/lib.rs:345-364`).

### P0-6. Epoch boundary: missing `StakeHistory`, stale stake consumers, reactive-deadlock advance — **CONFIRMED**

Three distinct defects:

**A — the `StakeHistory` write is missing** (the 1000→1001 RCA, now the P0 for the
future `wip-epoch`). Boundary preparation writes Clock/SlotHashes and runs rewards
(`lib/replay/src/driver.rs:815-853`; `sysvars.rs:31-34` excludes StakeHistory)
but never computes/stores the boundary `StakeHistory` sysvar. Agave calculates
activated stake, appends the parent epoch's entry, activates the new stakes-cache
epoch, and stores the sysvar before tx execution (agave `runtime/src/bank.rs:1428-1460`,
`:1683-1726`, `:2512-2523`; `runtime/src/stakes.rs:346-383`). The sysvar bytes
necessarily change at a boundary → deterministic mismatch even with perfect
rewards. The 1000→1001 run at slot `432432000` confirmed it live (fail-loud halt,
correct discipline). Treat StakeHistory as the *single known* cause, not the
proven-only cause, until a full boundary write-set audit passes.

**B — external stake consumers never rotate.** `advance_epoch` updates only
driver-internal state (`driver.rs:656-720`). The **oracle**
(`feed.rs:432-441`), **fork choice** (`bin/bm/src/main.rs:608-617`), and
**gossip-tip estimator** (`main.rs:595-606`) are constructed once with the startup
epoch's stakes and have no update API. After a boundary, confirmation, fork
selection, and hash attestation run on the wrong epoch's weights and denominator —
a protocol-safety issue, not just stale observability. The SVM epoch-stake
callbacks also still return zero-valued trait defaults
(`lib/replay/src/callback.rs:60-136` vs agave `runtime/src/bank.rs:6146-6156`),
and the driver's SVM `epoch_total_stake` uses the leader-schedule epoch's map
where Agave uses `epoch_stakes[E+1]` (agave `bank.rs:5277-5283`).

**C — the advance is a reactive stall path that can deadlock.** `advance_epoch`
fires only inside the wedge branch, which requires `!slots.is_empty()` **and**
180 s without progress (`feed.rs:562-563`, `:594-638`). At a boundary where the
completion buffer is empty, next-epoch shreds fail sigverify (leader map covers
only the current epoch — `main.rs:326-338`), no new completion can arrive, and the
advance condition never becomes true: a circular wait. The 1000→1001 run only
avoided it because stale hints remained buffered; it still ate the 180 s stall.

Also confirmed in this area: **active partitioned rewards do not survive resume**
(`driver.rs:614-626` always resets `RewardStatus::Inactive`; the checkpoint
persists only capitalization/block-height — a clean restart mid-distribution skips
all remaining partitions where Agave reconstructs from the `EpochRewards` sysvar,
agave `calculation.rs:704-780`), and **legacy checkpoints without `running_state`
fall back to snapshot capitalization/block-height** even for forward checkpoints
(`main.rs:990-1004` — its "replay halts at the first boundary" justification is no
longer true).

### P0-7. Completion-hint trimming can permanently strand complete blocks — **CONFIRMED**

`trim_slots` caps the feed's completion buffer at 8,192 by dropping the **highest**
slots, with a comment claiming they are "cheaply re-obtained"
(`lib/replay/src/feed.rs:1551-1567`). They are not:

- window completion notification is **one-shot** (`lib/shred/src/window.rs:193-212`,
  `:693-718`); duplicate shreds return `Duplicate` without re-emitting;
- a complete slot is absent from the incomplete-repair index, and forward probing
  skips slots already present in the window (`window.rs:598-630`);
- `select_next` requires the slot in the feed map even if fork choice confirms it.

**Failure precondition:** >8,192 completed slots buffered above the frontier (a
deep catch-up — exactly the regime the 2026-07-04/07-05 soaks hit) and a dropped
high slot on the canonical chain. When replay reaches its parent, the block sits
complete in the window forever while the feed cannot see it. Deterministic
permanent wedge; no test covers it.

### P0-8. `--shreds-dir` is an unchecked recursive-delete boundary — **CONFIRMED**

`ShredWindow::open` recursively deletes any existing supplied path
(`lib/shred/src/window.rs:243-247`). The path is operator-controlled
(`bin/bm/src/cli.rs:200-208`, env `SHREDS_DIR`; also `fork-probe`). No ownership
marker, containment, or protected-path check. A typo pointing at the ledger, home,
or a shared directory destroys it at startup. Cheap to fix; fix first.

### P0-9. Worker death is unsupervised and can be masked indefinitely — **CONFIRMED**

- `ShredStage` retains a completion-sender clone for its lifetime
  (`lib/shred/src/lib.rs:34`, `:105-107` — `completion_sender()` has no caller),
  so a dead decode thread never disconnects the feed's receiver.
- Prefilter/sigverify treat downstream disconnect as a dropped batch, not fatal
  (`lib/shred/src/prefilter.rs:232-237`, `sigverify.rs:203-207`).
- Thread panics surface only at final join, as a `warn!`
  (`lib/shred/src/lib.rs:90-96`).
- The flush worker records failure and exits without setting `exit`/`fatal`
  (`overlay.rs:412-424`); if replay stalls right after its last per-slot
  `check_flush_error`, nothing forces shutdown. Main watches only `exit`
  (`main.rs:677-719`).
- A feed-channel disconnect exits the feed loop without setting `exit`
  (`feed.rs:492-542`); ingest/repair keep running with replay dead.
- Fallible startup work (repair bind, Ctrl-C handler install) happens **after**
  the feed starts (`main.rs:638-684`) — an error there returns from `main` and
  bypasses the join/persist path. No SIGTERM handling; SIGINT is installed only
  after bootstrap (~40 min uncovered).

Net effect: a 24 h process can be alive-but-inert for hours, and durability
failures exit zero.

### P0-10. Slot-only identity cannot represent duplicate block versions — **CONFIRMED**

Fork choice is keyed by bare `Slot` and explicitly ignores vote hashes
(`lib/shred/src/fork_choice.rs:56-84`, `:134-139`). The window treats a repeated
`(slot, index, type)` as duplicate without comparing payload bytes or Merkle roots
(`window.rs:755-779`); there is no per-FEC-set Merkle-root consistency or
chained-root check; repair implements only legacy `WindowIndex`/
`HighestWindowIndex` (`repair.rs:192-225`), not Agave 4.1's block-id/FEC-root
routing (agave `core/src/repair/serve_repair.rs:428-474`). Agave keys fork choice
by `(Slot, Hash)` and tracks duplicate validity
(`core/src/consensus/heaviest_subtree_fork_choice.rs:26-137`). Two valid
leader-signed versions of a slot can be silently mixed first-wins, and bm cannot
guarantee the version it repairs/completes/replays is the cluster-confirmed one.
Related: the 52% subtree latch is **not** Solana `confirmed` commitment (hash-blind
subtree weight vs Agave's exact-`(slot,hash)` duplicate-confirmation at 52% and
optimistic confirmation at ~2/3) — rename, don't over-claim.

## 3. Subsystem inventories

Status legend: ✅ implemented and consistent with Agave · 🟡 partial / qualified ·
❌ missing.

### 3.1 Replay execute path (`lib/replay`)

| Area | Status | Notes |
|---|---|---|
| PoH entry-hash chain + `verify_ticks` (S1) | ✅ | Cumulative tick-height; joined before freeze; fatal on failure |
| Tx signature verify (overlapped) | ✅ | Pre-Alpenglow only; Alpenglow hardcoded false, unguarded (`driver.rs:1420-1425`) |
| Entry-level locks + dataflow scheduler (W4) | ✅ | Faithful unified-scheduler-logic Fifo port; BSP A/B path retained |
| Commit on handler threads (S2) | ✅ | Off the feed critical path |
| D1 parent capture at load | ✅ | Verbatim `inspect_account_for_accounts_lt_hash` port; unit-tested; **no dedicated host soak at current head** |
| Lattice-once-at-freeze (W1) + bank hash | ✅ | Byte-identical intra-epoch; **hard-fork mixing omitted** (`bankhash.rs:107-124`; manifest hard forks discarded, `manifest.rs:334-340`) |
| Legacy fee split + incinerator | ✅ | **SIMD-0232 custom collector missing and unguarded** (`fees.rs:69-98` vs agave `fee_distribution.rs:121-149`); fee rate hardcoded 5000 (`driver.rs:81`, `sysvars.rs:60-66`) — violates the no-stand-in rule though currently correct on mainnet |
| Transaction admission | 🟡 | See P0-3; status cache, dup-hash, locks, v1 gate missing |
| Block cost limits | ❌ | Now implementable — see §5 |
| SVM config | 🟡 | Explicit F3 config, but `limit_to_load_programs: true` diverges from Agave replay (`driver.rs:1384`; see §5) |
| Oracle | 🟡 | Exact-hash 52% tally correct; seal/prune semantics broken (P0-1); mismatch counter can stay 0 on the fatal path (only sampled in periodic `maybe_log` — `feed.rs:1761-1764`) |
| Fork gate | 🟡 | P0-2, P0-10 |
| Resume | 🟡 | Intra-epoch works (~9 s warm-cache); reward-distribution resume missing; legacy-checkpoint fallback unsafe (P0-6) |
| Account modification slot | ❌ | Lost across base/delta/cache/callback (base drops the winning row's slot — `base.rs:39-50`; overlay substitutes the durable frontier — `overlay.rs:185-208`); Agave SVM uses the real slot for program-cache versioning (`svm/src/transaction_processor.rs:826-873`) |

### 3.2 Epoch line (E0–E5)

| Phase | Actual status |
|---|---|
| **E0** foundations | 🟡 Substantially implemented: `EpochContext`/`EpochSource`, running capitalization + block height (incl. the `distribution_starting_block_height` off-by-one fix), manifest/checkpoint seeds. Research missed StakeHistory, current-vs-leader stake distinction, reward resume, external stake consumers. |
| **E1** cross-boundary ingest/advance | 🟡 Manifest-assisted N+1 schedule + context swap + sigverify extension exist and were live-validated (998→999). But: advance is a 180 s reactive stall path with a deadlock edge (P0-6C); oracle/fork-choice/tip never rotate (P0-6B). |
| **E2** partitioned rewards | 🟡 Machinery landed (inflation → points → redeem, commission, `EpochRewards` lifecycle, block-height partitioning, SipHasher13). **No boundary bank hash has ever matched.** Edge semantics differ from Agave: failed-distribution burn accounting (`driver.rs:1213-1244` vs agave `distribution.rs:138-160`), `debug_assert_eq!` where Agave asserts (`driver.rs:1224-1228`), warmup single-partition case omitted (`driver.rs:1104-1109` vs agave `mod.rs:393-413`), commission accounts credited from the earlier owner scan rather than reloaded at distribution (agave `calculation.rs:225-240`). |
| **E2b** delayed commission | 🟡 Landed (`a429527`) for the manifest-assisted case; per-vote `snapshot → rewarded → live` precedence correct. The **whole-map-missing** case panics where Agave falls back per-map (`driver.rs:963-992` vs agave `bank.rs:1656-1680`) — code disagrees with its own design doc (`epoch-boundary-replay.md:269-275`). Ruled out as the 1000→1001 cause; never validated end-to-end. |
| **E3** feature activation | ❌ No pending-activation writes, reserved-key updates, rent/inflation transitions, builtin/core-BPF migrations, or precompile transitions (`features.rs:19-41` activates only already-active accounts; `advance_epoch` adds enabled builtins only). No guard rejects a boundary with pending activations. |
| **E4** StakeHistory + N+2 recompute | ❌ Nothing exists (P0-6A). `ManifestEpochSource` is a map lookup (`main.rs:914-968`); the doc comment claiming store recompute (`driver.rs:284-289`) is aspirational. `stake_minimum_delegation_for_rewards` remains a fail-loud guard (`driver.rs:919-931`). |
| **E5** validation | 🟡 998→999 validated **E1 only** (halted at the E2b guard before any epoch-999 hash). 1000→1001 computed the first boundary hash and **mismatched** (StakeHistory). No successful reward-bearing crossing exists. The promised 999→1000 report does not exist; the 1000→1001 run has no dedicated report (git-only RCA in the wip-core plan; exact binary SHA unrecorded). |

### 3.3 Storage + bootstrap (`lib/store`, `lib/snapshot`)

Sound: 136-byte AppendVec layout matches Agave; base mmap lifetimes safe (no
reference escapes `Base::get`); delta runtime reader-safety (epoch-deferred reuse +
generation recheck + Arc-held unlink) holds under one writer/one process; the
bounded-delta 24 h soak (98.8% slot reuse, capacity plateau) is real.

Defects beyond P0-4/P0-5:

- **Base open tolerates corruption:** missing shard index treated as empty
  (`base.rs:215-245`); pubkey-vs-record equality only `debug_assert!`
  (`base.rs:316-338`) — release builds can return wrong bytes; no open-time
  sortedness/shard-membership/offset validation. This is the same defect class as
  the jump-table incident.
- **Delta restore trusts unsafe metadata:** no class/slot-size/capacity/duplicate-
  live-location validation (`delta.rs:609-692`); a duplicate live `Loc` can free a
  slot still referenced by another key → silent wrong-account reads.
- **Checkpoint slot coupling is inferred:** `StoredCheckpoint` has no slot;
  `checkpoint_slot()` returns current `bank_slot` whenever any checkpoint exists
  (`store.rs:357-363`); no version/identity/checksum binding to base/manifest.
- **No exclusive process lock** (`store.rs:164-216`): two `bm` processes can
  corrupt the same store; the unsafe `Segment: Sync` argument assumes exclusivity
  (`delta.rs:129-145`).
- **Disk runway is not a shutdown reserve:** checks only one new segment
  (`delta.rs:556-587`); no room reserved for `state.bin.tmp`; unlink errors
  ignored (`delta.rs:490`) though the design says fatal
  (`bounded-slab-delta.md:120-130`).
- **Unbounded flush queue** (`overlay.rs:148-171`): storage slowdown → OOM → the
  exact unclean exit for which the prior `state.bin` is unsafe.
- **"Bounded" delta:** bounded means workload-plateau (reuse), not a hard cap —
  tombstones and dedicated segments grow with the touched set.
- **Fetch/retry:** incremental body failure re-downloads the entire full
  (`lib.rs:295-343`); `BaseRolled` conflates "no peer answered re-HEAD" with a
  rolled base (`lib.rs:257-263`); the throughput watchdog blames peers for local
  disk/CPU slowness (`fetch.rs:157-176`); manifest parse tolerates trailing bytes
  (4.1.1 `block_id` unparsed — works today, fragile; `manifest.rs:484-492` vs agave
  `serde_snapshot.rs:418-439`); no real 4.1.1 manifest fixture test.
- **Read-cache invalidation race** exists but is currently unreachable via
  scheduler discipline (`overlay.rs:176-203` vs `:293-304`; acknowledged in the
  2026-07-09 audit) — must be closed before any S4 cross-slot work.

### 3.4 Shred pipeline / repair / fork choice (`lib/shred`)

Sound: repair wire discriminants + sign-then-splice offsets match Agave and are
test-pinned (`repair.rs:970-1023`); responses nonce/shape-matched before leader
sigverify; FEC recovery outside the window mutex; incremental window indexes
(no more O(N) scans); near-frontier spill protection.

Defects beyond P0-7/P0-9/P0-10:

- **Structural filtering is a subset:** prefilter checks only version + slot range
  (`prefilter.rs:25-55`); Agave's variant/index/FEC-alignment/parent/last-index
  checks (agave `ledger/src/shred/filter.rs:244-438`) are **not** covered
  downstream as the migration doc claims. Window gaps: data index past an
  established `last_index` accepted; first `LAST_SHRED_IN_SLOT` below
  `highest_seen` accepted; conflicting coding erasure configs unchecked; FEC
  recovery failure permanently marks the set resolved (`window.rs:859-885`,
  `:1113-1133`).
- **Repair discovery stalls:** the frontier probe always starts at
  `confirmed_tip + 1` and takes the first 32 unknown slots (`window.rs:614-630`) —
  a canonical child >32 slots ahead across a skipped run is probed never; known
  incomplete (possibly dead-fork) slots can displace discovery probes within
  `max_target_slots` (`window.rs:583-665`).
- **The "bounded ring" bounds only the primary data map:** `ram_bytes` excludes
  FEC buffers/coding payloads/metadata/channels (`window.rs:781-797`,
  `:820-855`); Zone H may exceed the budget without limit (`window.rs:981-998`);
  no disk cap. Channel envelope is large (64 Ki batches receiver, 8 Ki × 2
  downstream, 64 Ki repair payloads, unbounded completions).
- **Spool handoff root mismatch:** only the prefilter root moves at handoff
  (`main.rs:517-539`); `bank_slot < window.root()` is a warn but
  `record_payload` permanently ignores slots ≤ root (`window.rs:672-676`) — the
  gap is unrepairable in that window.
- **Window I/O transitions are not transactional:** `take_slot` removes metadata
  before disk read/decode (`window.rs:369-416`); promotion pops its hint before
  I/O and doesn't requeue on error (`window.rs:489-518`).
- **Repair loop can be starved** by unmatched UDP traffic (inner loop exits only
  after 256 *matched* responses — `repair.rs:316-355`); full CRDS scans every
  100 ms; redundancy can exceed budget by two.
- Turbine sigverify omits Agave's deduper and retransmitter-signature check;
  1 ms coalesce vs Agave's 5 ms (DoS/CPU differences, not hash differences).

### 3.5 Orchestration / observability (`bin/bm`, `lib/{gossip,rpc,metrics}`, probes)

- **RPC "quorum" is not enforced:** any single successful endpoint is accepted
  regardless of `RPC_QUORUM` (`lib/rpc/src/lib.rs:157-178`); 1–1 ties resolve by
  arbitrary HashMap order (`lib.rs:183-196`); the tip tracker widens the filter
  before the schedule is fetched (`tip_tracker.rs:84-113`).
- **Tip trust:** gossip-tip votes are not visibly signature-verified or bound to
  the CRDS publisher (`bin/bm/src/tip.rs:75-98`); the rate clamp re-adds the
  32-slot margin every poll so sustained rate exceeds the stated 10 slots/s
  (`tip.rs:174-188`); `bm_ingest_live_tip_slot` is a pre-sigverify monotone gauge
  poisonable by any UDP packet with the right 2-byte version
  (`prefilter.rs:190-205`).
- **Metrics truthfulness:** the headline mismatch counter is only exported via the
  periodic log path, so a fatal mismatch can scrape as 0 (P0 for observability);
  stage lanes/download gauges lie on reuse paths (`main.rs:252-257`, `:479-485`);
  `bm_shred_zone_h_resident_slots` counts all resident slots; `Phase::Spool` help
  text still describes removed bootstrap repair (`lib/metrics/src/lib.rs:49-55`);
  metrics default bind is public `0.0.0.0:9100` with a single serial
  accept loop (`lib/metrics/src/server.rs:58-78`) while Alloy scrapes localhost.
- **Hard-coded 24 h watchdog** stops the process daily with no checked-in
  supervision (`main.rs:689-711`); probes' "until ctrl-c" help is false (both stop
  at 24 h); probe tracing ignores `RUST_LOG` (`fmt::init()`).
- **Manifest tolerances vs fail-loud:** leader construction silently skips
  unparseable staked vote accounts (`leaders.rs:51-72`); stake sums clamp at
  `u64::MAX` instead of failing (`main.rs:358`, `:946-949`); no startup assert
  that Clock/bank_slot/manifest epochs agree.
- **Dead knobs:** `tip_tracker` bootstrap-repair floor (always `None`),
  `RepairConfig::max_requests_per_tick` (never set), gossip buffer sizing (never
  passed), `ShredStage::completion_sender` (no caller).
- **Probe validity:** `shred-probe` never installs the metrics recorder its
  documented breakdown depends on; its repair observer's root jumps with the tip
  (design already flags H5 as inconclusive); `fork-probe` uses the same raw-vote
  parsing as bm, fixed RPC stakes, and `forks_avoided` counts pending canonical
  children.

### 3.6 Wire / egress (`lib/wire`, Yellowstone branches)

- **Current `wip`/`wip-core` serves nothing.** No gRPC server, tap, stream CLI, or
  `lib/stream`; `lib/wire/build.rs` disables both server and client generation;
  no crate consumes `bm-wire`.
- **`lib/wire` costs a duplicate stack:** prost/tonic 0.11/0.9 (pulling tokio,
  hyper 0.14, axum 0.6) alongside Agave's prost/tonic 0.14 — contradicting the
  workspace's "matches the transitive stack" and "no tokio" comments
  (`Cargo.toml:215-226`, `lib/wire/Cargo.toml`; confirmed in `Cargo.lock`). It
  also needs an unprovisioned system `protoc`.
- **Branch-only prototypes** (do not merge wholesale): `wip-yellowstone` has a
  real confirmed-stream server with known blockers — silent whole-slot tap drops,
  partial-slot subscriber overflow (its own benchmark calls this a release
  blocker), emission before durable commit, "oracle-verified" labeling on top of
  P0-1, no auth/TLS/caps. `wip-yellowstone-processed` adds speculative processed
  replay + experimental StakesCache work — reference material only.
- **Disposition for `wip-core`:** exclude serving entirely; either drop `bm-wire`
  from the core workspace build or regenerate message-only on prost 0.14. Keep the
  internal `seal_slot` mechanism (it is core storage), but fix its semantics
  (P0-1) before any tap attaches.

### 3.7 Workspace quality

- **No CI, toolchain pin, lint config, or dependency policy exists.** All
  "builds clean / tests pass" claims are manual point-in-time results. Edition
  2024 implies an undeclared compiler floor; `protoc`/rocksdb/OpenSSL native
  prerequisites undocumented.
- **Test census (source inspection):** 132 inline `#[test]`s — replay 66, shred
  29, store 22, snapshot 5, rpc 4, metrics 2, bm 4. No integration-test dirs,
  benches, fuzz targets, Loom/Miri/sanitizer coverage. No TODO/FIXME markers, no
  ignored tests. `PROGRESS.md`'s "58/58, 11/11" counts are stale.
- Positive checks: single locked versions of solana-svm/solana-ledger/rocksdb;
  all 75 Agave patches resolve to the same pinned fork commit; no litesvm; the
  Grafana dashboard's 135 `bm_*` metric names all exist in source.
- Platform reality: 64-bit Linux-first (fallocate guarantee Linux-only;
  SO_REUSEPORT semantics; unlink-while-mapped) — declare the support matrix
  instead of implying portability.

## 4. What the soak evidence actually proves

The host soaks (2026-06-20 → 2026-07-09) are genuine and valuable. Scope them
correctly:

- **Proven:** honest-mainnet intra-epoch throughput and liveness; ~3.4 slots/s
  replay above cluster pace; tip hold through traffic spikes; repair-only
  carrying ~103 k slots; the resident ring's no-spill path; bounded-delta reuse
  plateau; zero mismatches **among reconciled slots** on those builds.
- **Not proven:** that every computed hash was verified (P0-1); untouched-base
  correctness (P0-5); crash/`kill -9` recovery (P0-4); behavior under duplicate
  blocks, malformed shreds, or Byzantine leaders (P0-2/P0-10); the ring's
  spill/promotion tier (both soaks recorded `window_bytes=0`, `promotions=0` —
  the overflow path has never run on a host); any epoch boundary; the 4.1.1 soak
  ran at `6b0969f`, before D1 (`6e3a901`) — current head has no dedicated soak.

## 5. Adjudicated disputes

1. **`limit_to_load_programs: true` is a parity bug (qualified P1).** The comment
   at `driver.rs:1372-1375` says values match Agave startup replay; adjudication
   traced Agave's replay path (`blockstore_processor.rs:1106-2095` →
   `bank.rs:4141-4170`) to `limit_to_load_programs: false`. `true` belongs to
   BankingStage/simulation. Behavioral divergence needs a program-cache
   replacement/contention edge (`svm/src/transaction_processor.rs:894-925`), so it
   is P1 not P0 — but the comment is wrong and the flag should flip with tests.
2. **The block-cost-limit "blocked" rationale is obsolete.** Docs claim the port
   needs `pub(crate)` loaded-account sizes
   (`wip-replay-execute-path.md`, `CLAUDE.md`, `README.md`). In 4.1.1,
   `ProcessedTransaction::loaded_accounts_data_size()` is public
   (`svm/src/transaction_processing_result.rs:88-99`) and `solana-cost-model` is
   already in the workspace. F2 is implementable; re-classify from
   "deferred/blocked" to "not yet done".
3. **Oracle signature coverage.** The claim "no signature validation anywhere on
   oracle votes" was rejected — replayed-slot signatures are verified before a
   `SlotOutcome` exists. The remaining oracle gap is execution-status filtering;
   the fork-choice gap is total (P0-2).
4. **StakeHistory as "the root cause".** Confirmed as a deterministic mismatch
   cause and the single *known* cause of the 1000→1001 mismatch. "The only cause"
   remains unproven until a full boundary write-set audit and a matching boundary
   hash exist. The wip-core plan itself asks for that audit.
5. **The scheduler early-return deadlock suspicion was cleared:** `job_tx` is
   moved and RAII-dropped on the error return; scoped workers exit.

## 6. Branch matrix and salvage

```text
main 18b732d      (agave 4.0.0-beta.7; last promotion = S1/S2 line)
wip  ea126f7      (agave 4.1.1 baseline; E0-E2b; D1; 2026-07-09 batches)
├── wip-core 7d7c576                    = wip + ONE docs commit (the core plan)
└── ad6a3d1… → wip-yellowstone c2934cd  (+7: confirmed-stream prototype)
              └── … → wip-yellowstone-processed f30f71d (+19: processed
                      speculation, StakesCache experiments, incident reports)
```

- **`wip-core` is a documentation fork awaiting implementation** — it contains
  zero hardening fixes and still carries executable E0–E2 code (a soak reaching a
  boundary *will* attempt it via `advance_epoch`; gate 7 of the plan requires an
  explicit safe halt first).
- **Salvage now** (docs/knowledge, not wholesale merges):
  - `af0d598` (`wip-yellowstone-processed`):
    `docs/reports/2026-07-10-spec-launch-deadlock-delta-crash-consistency.md` —
    its Defect 2 (delta unlink invalidates the last `state.bin` after `kill -9`)
    is a **baseline** defect, independently re-confirmed here (P0-4A).
  - `a2a342b` + `docs/reports/2026-07-11-epoch-1000-reward-scan-freeze.md`: the
    append-vec-order owner-scan fix (the pubkey-index walk froze the feed ~23 h).
    Core needs it **only if** boundary reward scanning stays reachable; with the
    P0-6 proactive halt it can stay parked for `wip-epoch`. Decide explicitly.
  - The 1000→1001 provenance gap: no dedicated run report, no exact binary SHA.
    Reconstruct while logs exist.
- **Preserve for `wip-epoch`, do not call landed:** `d9adea4…10c614c` StakesCache
  line, `5019ed5` (vote-owner guard), `a602913` (stake-account buffer-length fix +
  Agave burn semantics — a latent first-distribution-block divergence fix).
- **Do not merge into core:** Yellowstone server/speculation code;
  `ce6317a` (fixes a lock that only exists on the processed branch);
  `1084931`+`064fb32` (net zero).

## 7. Documentation truth ledger

### 7.1 Materially false or overstated (correct immediately)

| Doc | Claim | Reality |
|---|---|---|
| `README.md` (~:7-25, :64-70, :134-144) | "every slot byte-identical", "zero mismatches across all runs", "epoch boundaries crossed live", 998→999 "replayed with mismatched=0", state "served" | Reconciled-slots-only evidence (P0-1); 998→999 halted **before** any epoch-999 hash; 1000→1001 **mismatched**; nothing serves on wip |
| `CLAUDE.md` (:65-71, :112-124, :426-437, :547) | "Replay now crosses epoch boundaries", E0–E2 landed unqualified, 07-08 report = "E1/E2 boundary-crossing validation" | Crosses into boundary *code paths*; no boundary hash has matched; 07-08 validated E1 only |
| `CLAUDE.md` (:403-405), `lib/store/src/store.rs:9-12`, `docs/design/resumable-replay-checkpoint.md:8-12` | `kill -9` resumes the last clean `state.bin` | False after any reopened checkpointed store mutates (P0-4A); design doc also still says schema v5 (code is v6, `store.rs:28-35`) |
| `feed.rs:770-773`, `driver.rs:1795`, `main.rs:744-750` (code comments) | seal only after oracle confirms; persisted at last valid slot | False (P0-1) |
| `docs/reports/2026-07-03-base-index-jump-table-account-loss.md:139-146` | the divergent slot is never committed | Incompatible with the actual retroactive reconcile flow |
| `PROGRESSS.md` → `PROGRESS.md` (:33-39, :49-64, :149-163, :276-293) | 999→1000 soak "riding"; boundary success; schema v5; append-only delta; bootstrap repair; stale test counts; S4 "next" | All stale; superseded by the core-first plan |
| `docs/design/vote-driven-fork-choice.md:323-329, :359-361` | fork choice has a per-(slot,hash) tally / optional no-fork fallback | Implementation is hash-agnostic (P0-10); fork choice + manifest are mandatory |
| `docs/design/agave-4.1-migration.md:118-126` (+ prefilter comments) | deferred structural checks "covered downstream" | They are not (§3.4) |
| `docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md:100-109` | repair "verbatim agave", zero-mismatch proves no-skip | Repair is a subset (no block-id protocol); mismatched=0 ≠ canonical coverage |
| `README.md:97-100`, `PROGRESS.md:127-131`, `lib/metrics/src/lib.rs:49-55`, `tip_tracker.rs` comments | bootstrap-phase repair exists | Removed; only steady-state repair after handoff |
| `Cargo.toml:12-15, :170-181, :215-226` | append-only delta; four-file columnar base; wire matches transitive prost/tonic | All three retired/false |
| `CLAUDE.md:79-81` + wire docs | "oracle-verified seal_slot tap" | seal ≠ oracle-verified until P0-1 is fixed |
| `CLAUDE.md:91-99` | branch inventory | Omits `wip-core` and `wip-yellowstone-processed` |

### 7.2 True but must be qualified

- "Pure-pipe streaming extract" — network path only; the local path lands and
  deletes archives (and the `main.rs:433-441` "no re-download" reuse hint is false
  after normal local extraction).
- "Freshest incremental" — highest advertised by selected peers, not a quorum.
- "Bounded delta" — workload reuse-plateau, not a hard capacity bound.
- "~9 s restart" — warm-cache measurement; cold reopen still eagerly maps ~500 k
  files.
- "Confirmed commitment" — a 52% hash-blind subtree latch; not Solana `confirmed`.
- "`mismatched=0`" — among reconciled slots on that build; always cite commit,
  hardware, ingress, and slot range.
- D1 — implemented + unit-tested; **not** separately host-soaked at current head
  (`CLAUDE.md:512-514` overstates; PROGRESS/README had it right).
- `docs/architecture/replay-index.md` — describes a retired durable-index design;
  current window is ephemeral and deletes its directory on open. Archive it with a
  supersession banner.
- `docs/design/bm-accounts-store.md` — append-only/schema-v5 architecture is
  historical; needs an as-built banner pointing at bounded-slab-delta.
- `docs/design/frontier-anchored-shred-ring.md` — boundedness claims exclude
  FEC/channel/Zone-H memory; the spill/promotion tier is host-unvalidated; the
  advertised `bm_shred_zone_c_disk_bytes` metric doesn't exist
  (`bm_shred_window_bytes` does).
- `docs/design/continuous-spool-to-tip.md:117-124` — `--shred-disk-cap` no longer
  exists.
- `docs/reference/poh.md:216-224` — per-slot tick-sum claim contradicts the
  cumulative model the S1 fix implemented.
- 2026-07-09 cleanup audit "no fidelity bugs" — predates D1 and this audit's
  findings; scope it.

### 7.3 Missing documents (create before/with wip-core implementation)

> **Amended 2026-07-13:** items 1 and 8 are absorbed by the rewritten
> `PROGRESS.md` (single volatile status owner: branch table, NOW, living
> backlog, gates, known-broken register, capability matrix); the chronological
> trail lives in `docs/reports/changelog.md`. The remaining items stand.

1. `docs/status/current.md` — branch, commit, Agave rev; implemented / validated /
   unvalidated / known-broken, per subsystem. (This report seeds it.)
2. `docs/status/fidelity-matrix.md` — every Agave mechanism → parity state →
   guard → deterministic test → soak evidence.
3. `docs/architecture/persistence.md` — the four frontiers (executed, fork-gated,
   oracle-reconciled, durable), the chosen crash contract, restore validation.
4. `docs/architecture/runtime-pipeline.md` — replaces `replay-index.md`.
5. `docs/design/snapshot-trust.md` — archive identity, inventory, lattice +
   capitalization verification plan (P0-5 closure).
6. `docs/runbooks/core-validation.md` — the §10 gates as an executable runbook.
7. A dedicated 1000→1001 run report (binary SHA, logs, expected/computed hashes,
   checkpoint disposition).
8. `docs/status/branches.md` — the §6 matrix, kept current.

## 8. Test-gap inventory

Current inline coverage is concentrated in pure logic (window 12, fork choice 13,
delta 7, rewards 5, oracle tallies, sysvars, locks/scheduler). Zero coverage:
receiver, prefilter, sigverify, decode, socket, gossip wrapper, av.rs parser,
discovery/fetch, both probes, `main` orchestration, `features.rs`,
`ManifestEpochSource`.

Highest-value missing tests (deterministic, pre-soak):

**Oracle/persistence:** delayed match; delayed mismatch one+ descendants later
(must not leave the bad slot durable); computed-only prune detection; mismatch
counter visible on the fatal scrape path.
**Votes/fork:** forged high-stake raw vote must not move fork choice;
execution-failed vote must not count; duplicate block versions (two valid
leader-signed Merkle roots) at window + fork choice + repair.
**Admission:** snapshot status-cache restore + `AlreadyProcessed`; same-batch
duplicate message hash; `TooManyAccountLocks`; cost-limit exceed; v1 gate.
**Storage:** Nth-write/ENOSPC `commit_slot` atomicity (byte-identical K−1 after
reopen); SIGKILL matrix after reuse/unlink under the chosen crash contract;
stale-old-`state.bin` reopen; duplicate-live-`Loc` restore rejection; missing
shard / wrong-pubkey locator / unsorted index rejection; two-process exclusive
open; checkpoint `None`-after-`Some`; legacy (no running-state) checkpoint
rejection.
**Snapshot:** real 4.1.1 manifest fixture; missing/extra/duplicate storage
inventory; recomputed lattice + capitalization equality; oversized/endless/bomb
bodies; redirect policy; final-attempt cleanup.
**Liveness:** >8,192 completions then catch-up to a dropped hint; canonical child
>32 slots past a skipped run; stage panic → nonzero exit; flush-failure →
shutdown; feed-channel disconnect; unmatched-UDP repair starvation; forced spill +
promotion + fault-injection on take/promote.
**Epoch:** boundary with empty completion buffer (deadlock regression); stake
rotation for oracle/fork/tip; reward-distribution resume at each partition edge;
E2b fallback matrix; pending-activation guard.
**Ops:** RPC quorum/tie determinism; CLI range validation incl. `shreds-dir`
protected paths; SIGINT/SIGTERM during each bootstrap phase; metrics slow-client.

## 9. Ordered `wip-core` backlog

> **Amended 2026-07-13:** the **living** backlog now lives in `PROGRESS.md`
> (checkboxes, owned there since this date); this section is the frozen seed +
> rationale. Do not tick items here.

Phases are ordered so nothing later invalidates earlier soak evidence. P0 refs in
parentheses.

**Phase 1 — contain immediate hazards (days):**
1. Guard `shreds-dir` (marker file + dedicated child dir + protected-path refusal) (P0-8).
2. Proactive, explicit epoch halt: core must stop **before** attempting an
   unsupported boundary bank — no 180 s stall, no `advance_epoch` attempt, no
   boundary hash (P0-6; plan gate 7).
3. Reject forward checkpoints lacking `running_state`; bump checkpoint schema (P0-6).
4. Correct the §7.1 docs (README/CLAUDE/PROGRESS + code comments) — before any new
   soak claim.
5. Emit the mismatch counter at reconciliation time + a `bm_fatal{reason}` metric;
   flush terminal counters on feed exit.

**Phase 2 — trustworthy frontiers (the core of core):**
6. Introduce executed / oracle-reconciled / durable frontiers; retain computed
   hashes until reconciled (no silent prune); `computed_unreconciled_total` +
   oldest-unreconciled metrics; on a mismatch beyond the durable-valid frontier,
   poison the store and refuse resume (P0-1).
7. Choose and enforce one crash contract (P0-4): **recommended first contract** —
   durable dirty marker before any segment mutation/unlink; unclean reopen
   discards the delta and rebuilds from the immutable base (fail-closed). COW
   generations are the later upgrade if last-clean-checkpoint recovery is wanted.
8. Make `commit_slot` transactional (preflight/reserve, rollback on failure);
   propagate flush/persist errors to a nonzero exit; exclusive store lock; typed
   checkpoint envelope (version, slot, identity, checksum).

**Phase 3 — vote + canonical-chain inputs:**
9. Stop feeding raw block votes to fork choice; count only signature-valid,
   authorized, successfully executed votes (or Agave-equivalent verified gossip
   votes for ahead-of-frontier gating) (P0-2).
10. Filter oracle votes by execution success.
11. Introduce block identity (`slot` + Merkle-root/block-id) through window,
    completion, fork choice, and repair; add per-FEC Merkle consistency + payload
    comparison on duplicates (P0-10).
12. Rename the gate's output (duplicate-confirmed-style latch, not `confirmed`).

**Phase 4 — transaction admission (P0-3):**
13. Preserve + restore the snapshot status cache; maintain and checkpoint it.
14. Add `AlreadyProcessed`, same-batch dup-hash, lock limits, v1 gate.
15. Flip `limit_to_load_programs=false`; port block cost limits (now unblocked);
    real epoch-stake callbacks; real account modification slots end-to-end.
16. Guards for every known-unported active-feature path (SIMD-0232, Alpenglow,
    hard forks) — fail loud before divergent execution, not after.

**Phase 5 — snapshot trust (P0-5):**
17. Verify advertised hashes against downloaded bodies; enforce manifest storage
    inventory + `accounts_current_len`; recompute lattice + capitalization before
    publishing `bank_slot`; quorum policy for pair selection; size/entry/duration
    caps; Agave-parity AppendVec sanitization; build into a generation dir with
    atomic promotion; fail-loud cleanup.

**Phase 6 — liveness (P0-7, P0-9, §3.4):**
18. Authoritative complete-slot readiness (window API) instead of lossy one-shot
    hints; feed rebuilds from it.
19. Stage supervision: every worker reports panic/early-exit to a supervisor
    channel; unexpected death is process-fatal; remove the masking completion
    sender; move fallible startup before feed start; SIGINT/SIGTERM from process
    start; configurable watchdog.
20. Repair discovery cursor (reserved probe quota, widening range); account all
    ring/FEC/channel memory; retryable spill/promote/take transitions; handoff
    root reconciliation.

**Phase 7 — gates + hygiene (§3.7):**
21. CI: pinned toolchain, fmt/clippy/-D warnings, workspace tests `--locked`,
    release builds, dependency-duplication allowlist, clean-container build.
22. Drop or realign `bm-wire` (message-only on prost 0.14, or out of the core
    build); loopback-default metrics bind; CLI validation pass; delete dead knobs.

**Phase 8 — write the §7.3 documents and run §10.**

Explicitly **out of core scope** (per the core plan, confirmed here):
StakeHistory/E3/E4 implementation, Yellowstone transport, processed speculation,
S4 cross-slot pipeline.

## 10. Promotion gates (wip-core → wip/main)

A core soak passes only with **all** of:

1. Deterministic suite green: every §8 "highest-value" test, in CI.
2. Fault-injection matrix green: SIGKILL at every persistence step; Nth-write
   failures; stage panics → nonzero exit.
3. Fresh cold start (wiped disk) → verified snapshot build → catch-up →
   `lag=0`.
4. Multi-hour tip hold through traffic spikes.
5. Repair-only recovery after ingress loss.
6. Clean Ctrl+C resume **and** a SIGKILL recovery per the chosen crash contract.
7. A **forced spill/promotion** window run (nonzero `promotions_total`, bounded
   faults) — the overflow tier has never run on a host.
8. Epoch-boundary hygiene: the proactive halt fires; no boundary hash is
   computed; no poisoned checkpoint; exit zero with an explicit reason.
9. Reporting: exact commit, hardware, ingress, slot range, and the *three*
   counters — executed, oracle-reconciled, unreconciled-dropped — not just
   `mismatched=0`. `cluster_only=0` is not coverage evidence.
10. Docs updated in the same change-set (status/current.md + fidelity matrix).

## 11. Appendix — what is sound (do-not-regress list)

- Repair wire format: discriminants + sign-then-splice offsets match Agave,
  test-pinned; nonce/shape matching before leader sigverify.
- FEC recovery outside the window mutex; incremental window indexes; agave
  `consumed` completion counter; near-frontier spill protection with
  farthest-victim selection.
- The single-inserter decode discipline (turbine + repair converge on one window
  writer over a bounded hand-off).
- W1 lattice-once-at-freeze; W2 read cache (real 88% hit, warm hand-off seed);
  W4 dataflow scheduler (faithful Fifo port; BSP A/B retained); S1 PoH/tick
  verification with the cumulative tick model; S2 handler-thread commit; D1
  load-time parent capture (fail-loud on capture miss).
- Blockhash validity from the manifest's 151-entry queue (not the deprecated
  sysvar); precompile verification in the callback; real reconstructed
  `FeatureSet`; stake-weighted timestamp port.
- Base mmap read path (no reference escapes; lock-free bisect + jump table with
  the `narrow` fix); delta epoch-guarded reader safety under the single-writer
  assumption; atomic `state.bin` rename mechanics (within their stated scope).
- Streaming extract overlap (~20 min saved), freshest-incremental re-resolve,
  spool→feed warm handoff.
- All 75 agave crates pinned to one fork commit; no duplicate solana-svm/ledger/
  rocksdb resolutions; no litesvm.
- The fail-loud culture itself: the 1000→1001 halt, the E2 guards, and the
  scheduler's disjoint-dispatch discipline are the discipline working. This audit
  tightens where the discipline's *claims* outran its *mechanisms*.

---

*Audit executed 2026-07-13 on `wip @ ea126f7` / `wip-core @ 7d7c576` against
`agave-4.1 @ d0c32ce4`. Read-only; no builds or tests were run.*
