# Vote-driven fork choice

**Status:** superseded rationale and historical research, not an implementation
plan or authorization. The custom 52% latch, raw descendant-vote harvest and BM
executed-vote oracle are removed. Current native Agave HSF/Tower selection and
confirmation/duplicate checks are integrated by `lib/replay/src/policy.rs`,
`lib/replay/src/commitment.rs`, `lib/replay/src/gossip.rs`, and
`lib/replay/src/feed.rs`. Current branch and risk state live only in
[`STATUS.md`](../../STATUS.md); agent policy lives in `CLAUDE.md`.

The historical design below explains why exact-slot vote tallying was replaced
by subtree-weight selection. Its branch names, implementation steps, defaults,
and file inventories may describe an older revision and must not override code.

> **Historical target supersession (2026-08-31; superseded by native cutover):**
> [`agave-observer-bank-parity.md`](agave-observer-bank-parity.md) proposes
> removing this custom 52% subtree latch as a replay, persistence, commitment,
> and root gate. The target instead replays competing banks in RAM and ports
> Agave's HSF plus Tower selection for `processed`, exact-hash >2/3 tracking for
> `confirmed`, and supermajority-root evidence for `finalized`. The historical
> claims below that a replay observer can omit Tower while matching Agave
> `processed`, and that a strict 52% tally makes conflicting confirmations
> structurally impossible, are not valid for that target. This proposal remains
> unapproved at the time. It does not describe current runtime behavior.

> **As-built corrections (updated 2026-07-14; audit baseline:
> `../reports/2026-07-13-full-implementation-audit.md`):**
> - The confirmation gate still counts **raw, execution-unverified vote
>   transactions** harvested from buffered descendant blocks (P0-2). A 2026-07-14
>   supplement on the `f877924` baseline also drains gossip votes from an independent
>   CRDS cursor every 100 ms and applies the exact checks recorded in §8. This
>   improves tip-hold latency but does not close P0-2: the raw descendant harvest
>   remains the catch-up source.
> - Root pruning deletes disconnected slots and their vote weights. Harvest dedup
>   must be pruned by the same rooted-tree membership, not slot number alone, or
>   a later repair relink restores the edges without restoring the votes. The
>   replay-seal fixed this at `57a62d0`; the fix is on the current baseline.
>   The bounded harvest worker remains in local safe-core cleanup and falls back
>   inline automatically if it cannot run; its old A/B selector is retired.
> - The landed identity is **slot-only** (P0-10): there is no per-`(slot, hash)`
>   tally in the live gate (the early exact-`(slot,hash)` latch wedged mainnet and
>   was replaced by the hash-agnostic subtree-weight latch), so duplicate block
>   *versions* of a slot cannot be represented or disambiguated.
> - Fork choice and the manifest are **mandatory** today — the "Optional, not
>   mandatory" deviation below is obsolete; there is no legacy lowest-child
>   fallback path.
> - "Confirmed" throughout means bm's **52% duplicate-confirmation latch**, not
>   Solana's ~2/3-stake `confirmed` commitment level. Accordingly, "canonical"
>   in the historical design means the chain selected by that latch; P0-2 and
>   P0-10 prevent treating it as independent proof of canonical block identity.

Branch history: `vote-driven-fork-choice` carried only the wedge-detection
backstop (commit `f70b218`); the fork-choice work landed on
`fork-choice-confirmed-replay`.

---

## 1. The problem: a dead-fork wedge

A mainnet host run wedged. The cluster **skipped** slots 953–956: the canonical
chain goes `952 → 957` (confirmed via RPC — `getBlock(428750957).parentSlot =
428750952`, and `getBlock(428750955)` → "was skipped"). But `bm` had received
shreds for the **abandoned minority branch** `952 → 953 → 954 → 955`, and — having
no fork choice — picked the **lowest-numbered child** of 952 (i.e. 953) over the
canonical 957. It replayed three dead-branch slots, then stalled forever waiting
for 956, a slot that exists on no chain it can repair (repair probed 956 ~2/s for
~46 min, 0 responses — it is unservable to an unstaked node).

Symptoms while wedged: `parent_stall=1`, repair `responses=0`, frontier pinned at
955, the canonical 957 sitting buffered but never selected.

### Why the oracle can't catch it

The vote oracle reconciles `(slot → bank hash)` only once a `(slot, hash)` pair
crosses 52% stake from replayed votes. A **skipped** slot never receives cluster
votes, so bm's dead-branch slots 953–955 sit `pending` forever — never `matched`,
never `mismatched`. So "`bankhash_mismatched = 0`" never meant "every replayed
slot is canonical." This is a real blind spot in the prior validation: the oracle
verifies the hash of whatever bm chose to replay; it does not verify that bm chose
the canonical branch.

### Current backstop (already shipped, `f70b218`)

`feed.rs::detect_fork` + a 180 s wedge timer: if the frontier makes no progress
while a buffered slot numbered **above** the frontier has a parent **below** it
(the fork signature), bm halts loudly instead of spinning. This makes the
no-fork-choice limitation *fail legibly*. It does **not** make bm choose
correctly — by the time it fires, the dead branch is already irreversibly
committed. The real fix is below.

---

## 2. Root cause in the current replay model

`lib/replay/src/feed.rs::replay_ready_slots` (lines ~482–545) is the de-facto
fork choice today, and it is wrong for forks:

```text
loop {
    parent = driver.current_slot();
    ready  = first buffered slot whose parent == parent   // BTreeMap asc → LOWEST child wins
    if none: return
    replay(ready); commit(ready); driver.set_slot(ready)  // IRREVERSIBLE
}
```

Two facts make this a trap:

1. **Lowest-child-first.** At a fork (parent `P`, siblings `A < B`), it always
   picks `A`. If `A` is the dead branch and `B` is canonical, it picks wrong.

2. **Commit is irreversible** (confirmed in `driver.rs` / `overlay.rs`): the
   overlay hot map (`stage_commit`), the store base (`seal_slot` → append-delta
   `commit_slot`, fire-and-forget), and the accounts-lattice accumulator + `bank_hashes` map are
   all forward-only. There is no API to discard a staged-but-unsealed slot or
   revert a sealed one. So fork choice **must decide before replaying/committing**
   a slot — there is no rollback.

3. **The dead child usually arrives first.** `A` (953) is produced right after
   `P` (952); its shreds arrive before `B` (957)'s. So at the moment `P` becomes
   the frontier, often only `A` is buffered. "Commit the unique ready child"
   therefore still commits the dead branch — a fix that only acts when *both*
   siblings are already visible is insufficient. We must **not commit a child
   until it is confirmed canonical**, even when it looks like the only choice.

---

## 3. Research findings

### 3a. Agave fork choice (citations against the Cargo-pinned Agave source)

`HeaviestSubtreeForkChoice` — `core/src/consensus/heaviest_subtree_fork_choice.rs`:

- Node = `SlotHashKey = (Slot, Hash)` (`:27`). A minimal client can key on bare
  `Slot` (there is a `GetSlotHash` for `Slot` at `:60`).
- `ForkInfo` (`:89`): `stake_voted_at` (stake for exactly this slot) and
  `stake_voted_subtree` (stake for this slot **or any descendant**) — the latter
  is what fork choice compares. Plus precomputed `best_slot` (heaviest leaf in the
  subtree).
- `add_votes` (`:343`) → `generate_update_operations` (`:972`) →
  `process_update_operations` (`:1089`). Mechanics:
  - **Latest-vote-only.** `latest_votes: HashMap<Pubkey, SlotHashKey>`. A new vote
    that is older/equal is ignored (`:1017`).
  - **Subtract-on-change.** When a validator moves its vote, its stake is
    **Subtracted** from the old slot (`:1055`) and **Added** to the new slot
    (`:1079`). Both then queue `Aggregate` ops across **all ancestors**
    (`:799`,`:1063`,`:1083`).
  - **Aggregate.** `aggregate_slot` (`:856`): `stake_voted_subtree = stake_voted_at
    + Σ child.stake_voted_subtree` (`:896`); `best_slot` = best of the heaviest
    candidate child, tie → **lower slot** (`:900`, `max_by_weight :332`).
  - Stake weight = **per-epoch delegated stake**,
    `epoch_stakes.vote_account_stake(pubkey)`
    (`runtime/src/epoch_stakes.rs:249`), not vote count.
- `best_overall_slot` (`:310`) = `best_slot(tree_root)`, O(1) read of the chained
  `best_slot`. **This is the heaviest-fork answer.**

Tower (lockouts, `SWITCH_FORK_THRESHOLD = 0.38`, switch proofs, vote-threshold
depth) is a **self-restraint layer for a voting node** — it governs whether *this
validator* may switch, not which fork is objectively heaviest. **A replay-only
client can omit Tower entirely** and use `stake_voted_subtree` directly.

Thresholds: `DUPLICATE_THRESHOLD = 1 − 0.38 − 0.1 = 0.52`
(`core/src/replay_stage.rs:115`); `VOTE_THRESHOLD_SIZE = 2/3` for rooting
(`runtime/src/commitment.rs:9`). A `const_assert!(DUPLICATE_THRESHOLD > 0.5)`
(`repair/repair_weight.rs:764`) guarantees **at most one version of a slot can
cross 52%** — so the canonical child at a fork is unique once confirmed. (bm's
oracle already uses exactly this 0.52 reconciliation.)

**Minimal faithful algorithm** (slot-keyed):

```text
latest_vote: Pubkey -> Slot
stake_at:    Slot -> u64
subtree:     Slot -> u64
parent/children: from the buffered (slot -> parent) tree

on vote (voter, new_slot, stake):
    if new_slot < root: ignore
    if latest_vote[voter] >= new_slot: ignore
    if let Some(old) = latest_vote[voter]:
        stake_at[old] -= stake;  re-aggregate old..=root        # subtract path
    latest_vote[voter] = new_slot
    stake_at[new_slot] += stake; re-aggregate new_slot..=root   # add path

re-aggregate(s): subtree[s] = stake_at[s] + Σ_children subtree[c]
heaviest_child(parent) = argmax_c subtree[c]   (tie: lower slot)
```

**Essential (do not approximate):** latest-vote-only with subtract-on-change;
per-epoch delegated stake as the weight; `subtree = own + Σ children` compared at
the fork with lower-slot tiebreak; ignore votes below root. **Safe to omit:**
Tower lockouts / switch proofs, `deepest_slot`/`height`, duplicate-block validity
tracking (single-version replayer treats every node as a candidate).

### 3b. bm replay + oracle data flow (citations into this repo)

- `SlotComplete { slot, parent_slot }` (`lib/shred/src/window.rs:36`);
  `parent_slot` is authoritative, from data shred 0 (`window.rs:435`).
- The buffer `slots: BTreeMap<Slot, Slot>` (child → parent) in `feed.rs::run`
  (`:306`), populated from the spool seed (`:234`) and the live recv loop
  (`:373`). The "two parents for one slot number" guard (`:362`) is fine — sibling
  slots have **different** numbers, so both legally coexist in the map.
- Votes are harvested **only during replay** of a slot (`feed.rs:648`) via
  `oracle::vote_bank_hash` → `last_voted_slot_hash()` (`oracle.rs:57`), i.e. only
  the **last** voted `(slot, hash)`, and only from **already-replayed (behind the
  frontier)** blocks. So today's oracle has **no view ahead of the frontier**.
- The oracle (`oracle.rs`) already contains exactly the per-`(slot, hash)`
  distinct-voter stake tally we need: `SlotVotes { tallies: HashMap<Hash,
  HashTally>, confirmed }`, `HashTally { voted: HashSet<Pubkey>, stake }`,
  `threshold_stake = total * 0.52`, `observe_cluster_vote` →
  `confirmed`. It just isn't fed ahead-of-frontier votes and exposes no
  per-slot "is confirmed?" query.
- `driver.current_slot()` / `set_slot()` = a single `AtomicU64` (`driver.rs:488`).
  One linear frontier; no notion of multiple tips.
- Frozen epoch stakes available via `driver.epoch_stake_weights()`
  (`driver.rs:517`), already used to seed the oracle.

**Timing at a fork (the decisive finding):** if `P` is still gated (not yet the
frontier) when both `A` and `B` complete, both sit in `slots` at once — but the
instant `P` is replayed, `replay_ready_slots`'s ascending scan commits the lowest
(`A`) before `B` gets a turn, irreversibly, and `B` stays buffered forever.
Commonly the dead child arrives and is committed *before* the canonical sibling
even completes. **Conclusion: a pre-commit gate is mandatory; a post-hoc or
both-visible-only check cannot recover.**

---

## 4. Design: confirmation-gated replay selection

Replace "commit the lowest ready child" with **"commit a child only once cluster
votes confirm it (52% stake on one hash), choosing the heaviest fork when there
is contention."** This is agave's model (root only confirmed slots) applied as a
**pre-replay gate**, and it unifies cleanly with bm's existing 52% oracle.

### Why it fixes every facet

- **Dead forks are never confirmed** → never committed. The frontier waits at
  `P=952` until the canonical child `957` confirms, then replays `957` directly
  (its parent is 952 = frontier), **skipping 953–956 entirely** — exactly how
  agave roots 952 then 957.
- **Skipped slots** fall out for free (the canonical child's parent is the
  frontier; the skipped run is never selected).
- **Fidelity preserved.** During deep catch-up (the validated soak) the confirming
  votes for slot `S` live in blocks `S+1..S+~30`, which bm has **already
  buffered** (it is far behind the tip). So confirmation is available immediately
  → the same slots replay in the same order with the same bank hashes → the
  "8398 consecutive matches" result is unchanged. Confirmation latency only bites
  within ~tens of slots of the live tip (the natural `confirmed` commitment lag),
  which is acceptable and matches the product's stated two-commitment-levels goal.

### Where the confirming votes come from

The gate needs votes **ahead** of the frontier (in descendant blocks not yet
replayed). Two candidate sources:

- **Descendant block votes (chosen).** Peek vote transactions out of buffered,
  completed-but-not-yet-replayed slots and feed `(voter, voted_slot, hash)` into a
  fork-choice/confirmation tracker. Robust: a vote for `S` lands in the immediate
  descendants `S+1, S+2, …`, only a hop or two away — no long contiguous chain
  required.
- **Gossip CRDS votes (rejected as the primary signal; landed later as a bounded
  supplement).** These are for slots near the live tip; rolling their stake down
  to a fork hundreds of slots back requires a *gap-free* buffered chain from tip
  to fork point, which catch-up (with repair holes) cannot guarantee. The landed
  supplement therefore accepts them only in `(root, root+128]`; farther votes are
  dropped + counted, and descendant block votes remain the catch-up basis.

Cost: peeking descendant votes means deshredding those blocks once for votes and
again at replay (~2× deshred). Deshred is cheap relative to execute (~67% of wall
per the throughput work), so the overhead is small (<~5%). Caching deshredded
entries is rejected (GBs across thousands of buffered slots).

---

## 5. Implementation plan

1. **`lib/replay/src/fork_choice.rs` (new).** A minimal, slot-keyed
   `HeaviestSubtreeForkChoice` port: `insert(slot, parent)`, `add_vote(voter,
   slot, stake)` (latest-vote subtract/add + ancestor aggregation),
   `heaviest_child(parent)`, `subtree_stake(slot)`, and a 52%-confirmation query
   `confirmed_child(parent, threshold) -> Option<Slot>`. Faithful to §3a;
   heavily unit-tested. Reuse the oracle's distinct-voter `HashTally` shape (or
   factor it into a shared helper) so confirmation logic stays identical to the
   validated oracle.

2. **Descendant-vote harvesting.** Add a non-consuming vote peek to the shred
   window (deshred a completed slot and extract only vote txs, leaving the slot in
   place for replay) — or harvest votes once at completion in the recv loop and
   feed the tracker. Key by `voted_slot`. Bounded to a forward window above the
   frontier (no need to scan the whole 8192-deep buffer).

3. **Selection change in `replay_ready_slots`.** Replace the lowest-first scan
   with: among children of `current_slot`, pick the **confirmed** child (and,
   under contention, the heaviest by `subtree_stake`); if **no** child is
   confirmed yet, **return without committing** (wait for more votes/slots). The
   existing wedge timer remains as a backstop, but should now essentially never
   fire — and if it does, it should distinguish "waiting for confirmation"
   (benign) from a true unobtainable slot.

4. **Buffer-management fixes.** `trim_slots`/`prune_below` must not evict the
   lower sibling or the fork point while a decision is pending: don't `pop_first`
   a slot at/above the frontier that is a live fork candidate; only `prune_below`
   the **confirmed** frontier.

5. **Keep the oracle as-is** for post-replay fidelity (bm's computed hash vs the
   cluster's confirmed hash). Fork choice is a **separate** instance/tracker so
   the validated reconciliation path is untouched. Defense in depth: fork choice
   picks the branch *before* replay; the oracle verifies the hash *after*.

6. **Tests.**
   - `fork_choice.rs` units: subtract-on-change moves stake; heaviest child wins;
     lower-slot tiebreak; dead stub vs growing canonical branch resolves to
     canonical; votes below root ignored.
   - Feed-level: the 952→{953 dead, 957 canonical} scenario resolves to 957 with
     953–956 never committed; the healthy linear case is byte-identical to today
     (no added latency, same order).
   - Guard the fidelity path: a deep-catch-up scenario where confirmations are
     already buffered must select the same slots in the same order as the current
     lowest-first code.

---

## 6. Risks / open questions

- **Near-tip latency.** Once caught up, the frontier becomes `confirmed`-lagged
  (~1–2 slots + propagation). Acceptable and arguably desirable (`confirmed`
  commitment), but it changes steady-state semantics from `processed`. Decide
  whether to expose both commitment levels (replay at `processed`, gate
  *rooting/irreversible commit* at `confirmed`) — that is the fuller validator
  model and likely a later step; the overlay/lattice being irreversible blocks a
  true `processed`-with-rollback today.
- **2× deshred** for vote peeking — measure; if it dents throughput, harvest votes
  at completion (single deshred) and cache only the extracted `(voter, slot,
  hash)` triples.
- **Sparse votes near the tip** could stall the gate; need a sane bound + the
  backstop so bm warns rather than hangs silently.
- This does **not** address the separate replay-throughput ceiling (~1.2 slots/s
  execute-bound vs cluster ~2.5; `parallelism_ceiling ≈ 3.6×` hot-account chain).
  Fork choice fixes correctness, not speed.

---

## 7. Summary

The dead-fork wedge is the no-fork-choice limitation surfacing on a real skipped
slot. The faithful fix is **vote-driven, confirmation-gated replay selection**:
commit a child only once 52% stake confirms it, choosing the heaviest subtree
under contention — agave's `HeaviestSubtreeForkChoice` reduced to a replay-only
client (no Tower), fed by votes peeked from buffered descendant blocks, reusing
bm's existing 52% oracle logic. It skips dead/abandoned branches by construction,
preserves the validated bit-for-bit fidelity path during deep catch-up, and
replaces the current "lowest child wins" trap.

---

## 8. Implementation as landed

The reframe that drove the build: bm is a **duplicate-confirmed linear
replayer**. Because the overlay + lattice are forward-only (no rollback), the
only state bm can correctly emit at speed is state selected by bm's 52% latch,
so confirmation gating is not a bolt-on; it is the natural completion of the
existing vote oracle. bm replays only that selected chain and emits each slot's
bank hash after replay and selection. This is not Solana's `confirmed`
commitment, and P0-2 remains open because the catch-up vote source is not
execution-verified.

### What was built

- **`lib/shred/src/fork_choice.rs` (new).** Slot-keyed `ForkChoice`: latest-vote
  subtree weight with subtract-on-change + lower-slot tiebreak, plus a monotone
  per-`(slot, hash)` 52% duplicate-confirmation tally mirroring `oracle.rs`
  *(historical — the landed gate is hash-agnostic/slot-only; see the as-built
  corrections banner above)*. API:
  `insert`, `add_vote`, `set_root`, `confirmed_child`, `heaviest_child`,
  `is_confirmed`, `confirmed_chain_from_root`, `confirmed_tip`. 10 unit tests.
- **`lib/shred/src/window.rs`.** `peek_entries(slot)` decodes a complete slot
  WITHOUT consuming it (the ~2× deshred for vote harvest). `repair_targets` gained
  a `confirmed_chain` arg: it excludes the provably-skipped interior of confirmed
  edges and anchors the frontier probe **above the confirmed tip** instead of
  `root + 1` — this is what stops repair endlessly chasing skipped slots.
- **`lib/replay/src/feed.rs`.** Confirmation-gated selection (`select_next` +
  `harvest_votes`): peek buffered descendants in `(frontier, frontier+128]`,
  feed votes to fork choice, commit only `confirmed_child` (else wait). Wedge
  detection is non-fatal under fork choice (waiting is expected); `trim_slots`
  drops the highest (not lowest) buffered slot so a fork candidate is never
  stranded. New metrics: `bm_forkchoice_confirmed_tip`,
  `bm_forkchoice_tracked_slots`, `bm_replay_gate_waiting`.
  Landed correction `57a62d0` additionally retains harvest dedup only for slots
  that survive `set_root`; pruned disconnected slots are reparsed after repair
  relink. The worker/inline behavior is automatic; no harvest selector remains.
- **`bin/bm/src/vote_listener.rs` + `tip.rs` (2026-07-14 supplement,
  `b5ea3ca`).** The phase-5 listener owns an independent CRDS cursor and drains
  it at agave's 100 ms cadence. It accepts only a sanitized legacy simple-vote
  transaction with an exact required-signature count of 1 or 2 and exactly one
  vote-program instruction; it then full-sigverifies the transaction, requires
  an available frozen catalog context for the vote slot's epoch, requires that
  context's authorized voter to be a signer, and applies only votes in
  `(root, root+128]`. Unsupported-epoch and out-of-window votes are dropped and
  counted, so they cannot be weighted with stale stakes or pin `latest_vote`
  above a lagging catch-up frontier. The independently-cursored tip proxy also
  samples CRDS every 100 ms, while the feed's idle selection timeout rechecks
  the gate every 100 ms so asynchronous confirmations do not wait for another
  `SlotComplete`. Listener outcome counters are
  `bm_votelistener_{drained,sigverify_failed,parse_failed,unauthorized,unsupported_epoch,applied,out_of_window,heartbeat}_total`.
  The launch-smoke evidence is the
  [2026-07-14 verified gossip-vote report](../reports/2026-07-14-verified-gossip-vote-smoke.md).
- **`lib/replay/src/oracle.rs`.** `vote_bank_hash_versioned` — ALT-free vote
  extraction from a raw `VersionedTransaction` (votes carry the vote account in
  static keys; v0 vote txs are skipped as a documented approximation).
- **`lib/shred/src/repair.rs` + `bin/bm/src/main.rs`.** Steady-state repair and
  the feed share one `Arc<Mutex<ForkChoice>>`; repair snapshots the confirmed
  chain (lock fork choice, clone, release — never nested with the window lock).
  `shred-probe` / `fork-probe` passed `None` (blind probe was correct there;
  both probes are deleted now — zero-RPC line). bm's only repair is the
  fork-choice-driven steady-state one.

### Deviations from the plan above

- **Placement.** `ForkChoice` lives in `lib/shred`, not `lib/replay` (§5.1), so
  the repair thread (in `lib/shred`) can share it without a dependency cycle
  (`lib/replay` already depends on `bm-shred`).
- **Confirmation tally is self-contained** in `fork_choice.rs` rather than
  factored out of the oracle, leaving the validated oracle byte-untouched
  (§5.5).
- **Optional, not mandatory.** *(Obsolete — fork choice and the manifest are
  mandatory today; the legacy lowest-child fallback was removed.)* Fork choice
  was `Option`: when stake/bank-hash data was absent (no manifest), the feed
  fell back to legacy lowest-child selection and repair to the blind probe.
- **Vote source.** Buffered descendant blocks remain the primary/catch-up source;
  the bounded verified gossip supplement described above now reduces tip-hold
  confirmation latency. Agave itself uses gossip votes in confirmation tallies
  but only replayed votes in `HeaviestSubtreeForkChoice`. bm combines those
  confirmation-tally and subtree-weight roles in one tracker, so verified gossip
  votes also affect subtree weights and steer repair prioritization. This is a
  deliberate architectural difference, not evidence that P0-2 is closed: raw,
  execution-unverified descendant-block harvest still weights the same tracker
  and remains the catch-up source. Streaming confirmed-state output remains out
  of scope; the core workspace has no wire/protobuf crate.

### Remaining follow-ups

Cross-epoch stake/leader refresh is implemented through the shared epoch catalog
and generated schedules but remains live-exact-match-unvalidated under P0-6.
Duplicate-slot/equivocation representation (bare-`Slot` keying, with the
two-parents guard as a backstop) and heaviest-fork repair *prioritization* remain
open; only the safe skip-exclusion + confirmed-tip probe anchoring has landed.
