# Agave 1:1 Verbatim Replayer Audit and Session Close-Out

## Scope and authorization

Operator-requested audit: compare bm's replayer 1:1 against pinned Agave to find
what bm does wrong and what causes the root stall, then close out all machine
state ("close all, use all machines as used last night"). Analysis is local and
read-only: bm at `377215f` on `v0.1-observer-cutover` (clean worktree) vs the
pinned Agave recovery fork `3e516432e5d4029c16ee88c59a9bda02e997cb5a`
(`~/.cargo/git/checkouts/agave-1f7b66ec7d5892f3/3e51643/`, verified = upstream
`v4.2.1 @ c4b48df` plus only the `shred::recover` re-export). No host was
mutated; the close-out is read-only verification (final section).

Line references: bm paths relative to the repo root; Agave paths relative to
the pin root. All load-bearing claims were spot-verified in both trees.

## The root stall, root-caused

The stall is not a vote-processing defect (A1's 28-GiB leg held root ==
frontier whenever capacity existed). It is the product of two design
deviations from Agave acting multiplicatively on the unrooted span:

**Deviation 1 — bm gates memory release on cluster finality; Agave gates it on
the local tower.**

- Pinned Agave roots at the *local* tower's cadence.
  `ReplayStage::handle_votable_bank` calls `tower.record_bank_vote(bank)`
  unconditionally — voting or not (`core/src/replay_stage.rs:3026-3059`; the
  non-voting path only skips the vote *transaction*, `:3197-3199`,
  `:3507-3509`). The root advances when the 31-lockout tower evicts its oldest
  vote (`core/src/consensus/tower_vote_state.rs:36-54`,
  `MAX_LOCKOUT_HISTORY = 31`), i.e. roughly one root per voted slot on the
  heaviest chain, at the node's own replay pace and independent of cluster lag.
  The cluster `highest_super_majority_root` is never a rooting input; it is
  only a floor below which root-path ancestors are kept for RPC `Finalized`
  (`runtime/src/bank_forks.rs:686-731`: "cluster-confirmed root … is stronger
  than the local node's root" — kept for serving, not waited on).
- bm applies the durable root at the *cluster supermajority* cadence latched
  from vote-account states inside newly frozen banks
  (`lib/replay/src/commitment.rs:545-570`, fed only by
  `select_processed_bank` -> `shadow.bank_roots`,
  `lib/replay/src/feed.rs:1264-1310`). During catch-up those embedded roots
  reflect cluster time at each replayed slot, so the applied root trails bm's
  frontier by the full catch-up lag (~2,400 slots at fresh bootstrap).

Consequence: bm must retain the entire frontier-minus-root span at ~8-11 MB/slot
effective; Agave's unrooted span is ~31 slots plus lockout-expiry effects. That
is the 24-36 GB vs ~300 MB difference — the entire "binding economics" wall
from the retention night is an artifact of this deviation, not an intrinsic
constraint of replaying mainnet.

**Deviation 2 — bm's retention cost model charges per-key-per-anchor preimages
and fixed per-bank reservations; Agave charges written-account bytes only.**

- Agave: unrooted writes are one deduped `SlotCache` entry per (slot, pubkey)
  in one shared `Arc<AccountsDb>` (`accounts-db/src/accounts_db.rs:5758-5806`;
  per-slot latest-write-wins `:5775-5781`). No preimage copies, no per-anchor
  charges; root application (`Bank::squash`, `runtime/src/bank.rs:3092-3132`)
  is metadata-only (`AccountsDb::add_root` = two set insertions,
  `accounts_db.rs:6012-6026`); pruning is synchronous map removal plus async
  bank destruction (`votor/src/root_utils.rs:187-220`,
  `core/src/drop_bank_service.rs`); durable flush is background and rooted-only
  (`runtime/src/accounts_background_service.rs:449-579`; the write cache
  explicitly cannot flush unrooted slots, `accounts_db.rs:4424-4427`).
- bm charges the shared `RetainedBudget` (`lib/replay/src/overlay.rs:67-124`)
  per frozen bank: a selection charge `voters*8192 + 8192*256` (~8-10 MB at
  ~1,000 voters, `lib/replay/src/feed.rs:2859-2869`), a 1 MiB state charge
  (`lib/replay/src/driver.rs:6340-6356`), scratch full-value writes
  (`lib/replay/src/observer.rs:313-351`), and — the identified largest
  reducible term — `stage_commit`'s pin-capture: one `PinnedEntry` charge per
  (written key x live anchor) plus full old-value `SavedPreimage`s, created
  during every root-path commit (`lib/replay/src/overlay.rs:846-908`). Anchors
  accumulate one per root generation and dead weak registrations stay charged
  until lazy reaping (`overlay.rs:595, 848-855, 649-651`). Root application
  therefore *charges before releasing* — the production ratchet — and the
  writer's own required re-pin reservation can lose the last bytes to
  root-progress admission (the `b203e4a`/D1 cap races, 98 bytes from the cap).

**The wedge feedback loop** (a6d520b P1 fatal): bm's root evidence can only
advance when new banks freeze, so high-water deferral that stops execution also
stops the evidence, nothing retires, bytes pin at high water, and the 180 s
guard fires. Agave structurally cannot do this: rooting needs only a votable
bank and rooting *frees* memory. bm's valve (one root-progress admission per
applied-root advance, `feed.rs:2204-2212`) removed the fatal but locks
execution cadence to root cadence — below cluster cadence during catch-up,
which permanently starves the trailing root because vote evidence is transient.

## Deviation table

| # | Mechanism | Pinned Agave 4.2.1 | bm @ 377215f | Impact |
|---|---|---|---|---|
| 1 | Root that frees memory | Local tower (31-lockout eviction), self-paced, identical for non-voting observers (`replay_stage.rs:3056`, `tower_vote_state.rs:36-54`) | Cluster supermajority root from frozen vote-account states (`commitment.rs:545-570`) | Root trails by full catch-up lag; retained span explodes |
| 2 | Durability vs finality | Decoupled: local root flushes asynchronously; supermajority root is a read-side prune floor (`bank_forks.rs:686-731`) | Conflated: durable publish + retirement + evidence retirement all gated on supermajority (`observer_root.rs:96-389`) | Retention cannot drain ahead of cluster finality |
| 3 | Unrooted storage cost | Unique written bytes/slot, deduped, shared AccountsDb (`accounts_db.rs:5758-5806`) | 8-10 MB/bank reservations + per-(key,anchor) preimages + lazy-reaped dead anchors (`feed.rs:2859-2869`, `overlay.rs:846-908`) | ~5-10x cost multiplier; ratchets during root apply |
| 4 | Root application cost | `squash()` metadata-only; prune + async drop; background flush (`bank.rs:3092-3132`, `root_utils.rs:187-220`) | Writer gauntlet + per-path-bank commits with preimage capture + synchronous re-pin reservation (`observer_root.rs:96-389`) | Slow; can fail on its own headroom (cap races) |
| 5 | Evidence->root dependency | Tower roots on any votable bank; gossip votes processed on independent threads against the root bank only (`cluster_info_vote_listener.rs:442-724`) | Root only advances via newly frozen banks' vote-account states (`feed.rs:1288-1302`) | Execution stop = root stop = 180 s wedge |
| 6 | Resume ancestry | Blockstore parent edges + `update_parent` interrupts on restart (`core/src/replay_stage.rs:959-968`, `core/src/update_parent.rs`) | `ForkAncestry` keeps first-completed edge/slot, reset at root adoption, strict assert `driver.rs:209-228` | Post-resume program deployments panic (top restart blocker) |

## Confirmed verbatim (no action)

- Verified gossip votes never authorize finalization; the parsed gossip root is
  diagnostic only (`bin/bm/src/vote_listener.rs:10-14, 176-185`) — matches
  Agave, where the gossip root plays no rooting role.
- HSF subtree weights from replay votes only; gossip votes feed
  switch-proof/latest-votes (`lib/replay/src/shadow.rs:369-389`) — matches
  `core/src/unfrozen_gossip_verified_vote_hashes.rs:17-46` and the
  `latest_validator_votes_for_frozen_banks.rs:41-66` asymmetry (only replay
  votes dirty fork choice).
- 0.52 duplicate threshold and 2/3 exact-hash confirmation semantics
  (`lib/shred/src/vote_tally.rs`) match `core/src/consensus.rs:158` /
  `runtime/src/commitment.rs:9`.
- Corrected doc drift: `lib/shred/src/fork_choice.rs` no longer exists on this
  branch (deleted by the S7 cutover); fork choice lives in
  `lib/replay/src/shadow.rs` (CLAUDE.md source map updated accordingly).

## Fix direction (proposal; item 1 changes the S7 contract and needs an explicit operator go)

1. **Split the roots (closes the stall).** Make the retirement/pruning root
   follow the vendored ShadowTower at ~31-lockout cadence — Agave's local-root
   role — and seal/flush slots to the delta store at that cadence; keep the
   *served* `Finalized`/checkpoint identity at supermajority cadence — Agave's
   `highest_super_majority_root` read-side role. The retained span collapses
   from ~2,400 slots to ~31 + lockout effects; the 8-GiB default then suffices
   and the valve/wedge economics disappear.
2. **Kill the per-anchor preimage multiplication.** Charge once per key while
   pinned (storage-generation refcounting in the immutable-delta spirit of
   append vecs), not per (key, anchor); reap dead anchors eagerly at root
   adoption.
3. **Reprice the selection/state reservations** (~8-10 MB/bank -> actual
   footprint; Agave's per-bank consensus state is a progress-map entry and
   lockout vectors).
4. Then: resume-path `ForkAncestry` reconstruction for post-resume program
   deployments (restart contract, current top blocker) and
   `pin_current_bank` RetentionExceeded deferral (`feed.rs:2152`).

## Machine close-out ("close all"; lanes unchanged for next use)

Read-only verification 2026-09-08T12:01-12:05Z. Nothing was running on any bm
host and no stop action was required; sahil's reference stays running per last
night's usage (read-only reference throughout).

| Host | bm process | tmux | Checkout (branch v0.1-observer-cutover) | Disk free | Preserved evidence |
|---|---|---|---|---|---|
| P1 | none | none | `ed8c76b` clean — **corrects STATUS's `4827c6a` claim**; P1 never pulled the last night rev | 908 GiB (7%) | fatal-evidence: wedge-a6d520b, caprace-b203e4a, enosdc-b203e4a, tipreach-ed8c76b; night run roots ~2.1 GiB each (stores already removed per night report) |
| A1 | none | none | `4827c6a` clean | 1.2 TiB (38%) | ancestry-panic terminal store `night-4827c6a-a1` (533 GiB) in place + fatal-evidence dirs (ancestry-panic, cap36, depth-ed8c76b, wedge2) |
| D1 | none | none | `4827c6a` clean | 403 GiB (59%) | cycle terminal store `night-4827c6a-d1` (531 GiB) in place + fatal-evidence dirs (cap, cap2, cap-ed8c76b, caprace-b203e4a, reopen-cap) |
| sahil | agave-validator pid 198241 (pre-latch-20260907 pinned reference) | 3 observer sessions | n/a | 156 GiB (92% — watch on future rotations) | healthy: processed 445,333,413, epoch 1030 at 12:05Z |

All closed stores remain closed per reuse-is-clean-only; no store was opened,
removed, or modified. Terminal-store disposition continues to require a
separate operator decision naming paths.
