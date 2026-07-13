# Bank-hash divergence RCA: base-index jump-table silently drops accounts (2026-07-03)

> **Correction (2026-07-13,
> `2026-07-13-full-implementation-audit.md` P0-1):** the "Fallout" claim below
> that the durable seal is deferred past oracle reconciliation — "a divergent
> slot is **never committed**" — does not describe the code as it stands. Seal
> can precede reconciliation (reconcile is retroactive when votes arrive late),
> a slot can seal without ever being reconciled, and computed-only hashes are
> pruned silently. The RCA itself (the jump-table account-loss bug + the `narrow`
> fix) stands unchanged.

A Jito-ingress cold-start replay **halted on a bank-hash mismatch at slot
`430321630`** (`actual=75iaq…`, `expected=5pwy4…`). The divergence is
**deterministic** — it reproduced the identical wrong hash on every re-replay —
and traced end-to-end to a **silent account-loss bug in the mmap base index**
(`lib/store/src/base.rs`): the in-RAM jump table returns a search window that
**excludes a present, correctly-sorted account** when its 8-byte pubkey prefix is
shared by more than `JUMP_STRIDE` (1024) consecutive accounts across a block
boundary. The account reads back as absent, and replay diverges the first time a
transaction loads it.

The bug is present on **both `main` and `wip-storage`** (it shipped with the mmap
base store), and is invisible to the incremental lattice bank-hash — a dropped,
unmodified account is baked into the manifest seed and never re-hashed, so the
hash matches for every slot that does not *read* the account.

## TL;DR

- **Root cause:** `base.rs::Jump::narrow` assumes each 8-byte pubkey prefix maps
  to a single 1024-entry jump-block. A prefix shared by >1024 consecutive
  accounts spans multiple blocks; `partition_point(|k| *k <= target)` skips past
  the boundary sample, so `lo` starts *after* the target entry → the shard bisect
  never sees it → `get()` returns `None` for a present entry. **Silent account
  loss.**
- **Trigger account:** `ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1sMaC9jnFbT` — a 0-byte,
  rent-exempt System wallet (172.2 M lamports) whose prefix `88f1ffa3a2dfe617` is
  shared by 195 consecutive accounts spanning 2 jump-blocks. bm loaded it as
  **empty**; the block's `+100000` System transfer then left it below the
  rent-exempt minimum (890,880) → `InsufficientFundsForRent` → the pump-AMM
  transaction reverted → wrong balances → wrong accounts-lattice → wrong bank
  hash.
- **Fix:** widen `narrow` — `lo` from the first sample `>= target` minus one
  block, `hi` past the last sample `<= target` — so a prefix run spanning block
  boundaries is fully covered. Validated by a unit test **and end-to-end on the
  live store** (the previously-invisible account now reads back at 172.2 M).
- **Scope:** affects `main` too. Any account whose 8-byte prefix collides across a
  jump-block boundary is unreadable until a tx touches it, then diverges.

## The divergence

```
ERROR bm_replay::feed: replay feed halted — fatal divergence
  error=bank hash mismatch for slot 430321630:
  actual=75iaqhG3WJaiv19s1NJpKuj8gUR2kVi2e1GAvz34UsS6
  expected=5pwy4Pa2gnsWkg1AzrGwf5eYAGRB3cjJamQNjYjBpVHF
```

Reconciled retroactively by the vote oracle once slot 630 crossed 52%. Reproduced
three times (deterministic), including via a reused-store re-replay that computed
the same `75iaq…`.

## Diagnostic chain

1. **Deterministic, lattice-side.** Per-slot digest instrumentation showed the
   bank-hash scalar inputs all correct — `signature_count=1480` (matches
   canonical exactly), `last_blockhash`, `parent_hash` — so the divergence is in
   the **accounts lattice**, not the hash preimage.
2. **Exactly one divergent transaction.** Diffing bm's per-tx failure set against
   the canonical block (Triton RPC) — bm had 309 failures vs the cluster's 308,
   with an identical `Custom(*)` histogram — isolated a single tx bm fails that
   the cluster succeeds: `34CmTxf6…` (index 317), a pump.fun AMM Sell.
3. **The error is a rent check, not a program error.** Per-tx logging on the
   check slot: `Err(InsufficientFundsForRent { account_index: 5 })`. Account 5 is
   `ADaUMid9…`, a 0-byte System wallet with 172.2 M lamports on-chain — trivially
   rent-exempt. bm rejects the tx because it computes the account as rent-paying.
4. **The account is missing from bm's store.** A direct `AccountsStore::get`
   (via a `peek` example) returned **NOT PRESENT**. With the account absent, bm
   loads it as empty (0 lamports); the tx's inner `+100000` System transfer lands
   it at 100,000 < 890,880 (rent-exempt min for 0 bytes) → the rent-state check
   fails → the whole tx reverts.
5. **It existed at the snapshot.** `getSignaturesForAddress` shows 812 txs before
   the snapshot slot — a long-lived, funded account that *should* be in the base.
6. **1:1 agave check — the parser is faithful.** `STORE_META_OVERHEAD=136` and
   `ACCOUNT_META_OFFSET=48` match agave exactly (agave asserts
   `136 == size_of::<StoredMeta>() + size_of::<AccountMeta>()`), the stride
   `u64_align(136 + data_len)` matches, and the zero-marker
   (`lamports==0 && pubkey==default`) is **agave's own end-of-append-vec heuristic**
   (`append_vec.rs:1222`). Replaying bm's exact parse loop over the append-vec
   holding the account reached it cleanly (record 165 of 328, `lamports=172200000`)
   — no early break, no misalignment.
7. **It was landed and indexed.** A raw scan of the 520 GB of landed append-vecs
   found the pubkey in two files; the higher-slot one (`430320387.8463614`) holds
   the live 172.2 M version. The pubkey is present **and in correct sorted
   position** in `base/shard_136.idx` (0 inversions), and a standard bisect finds
   it at entry 4,186,109.
8. **The lookup is broken.** So the account is landed, indexed, and sorted — yet
   `get()` can't find it. The defect is the jump table.

## Root cause: `base.rs::Jump::narrow`

The jump table samples every 1024th entry's **leading 8 bytes** and narrows the
per-shard bisect to one block. For `ADaUMid9`:

- prefix `88f1ffa3a2dfe617` is shared by 195 consecutive entries
  `[4185983, 4186177]`, spanning **2 jump-blocks** (4087 and 4088);
- the boundary sample (`keys[4088]`, entry 4186112) equals the target prefix;
- old `narrow`: `k = partition_point(|k| *k <= target) = 4089`, so
  `lo = (k-1)*1024 = 4186112`, `hi = 4187136`. The window **`[4186112, 4187136)`
  excludes entry 4186109** — `lo` starts past the account.

`get()` bisects an empty-of-target window → returns `None`. The account is
silently unreadable despite being correctly stored.

Why it hid for 1000+ slots: the incremental lattice bank-hash only re-mixes
*modified* accounts; an unmodified, dropped account is part of the manifest
`accounts_lt_hash` seed and never re-hashed, so the hash matches for every slot
that does not *read* the account. Slot 630 is the first slot whose transactions
load `ADaUMid9`.

## The fix

`narrow` must account for prefix runs spanning block boundaries:

- `hi` = `partition_point(|k| *k <= target) * stride` (past the last equal sample);
- `lo` = `(partition_point(|k| *k < target) - 1) * stride` (one block before the
  first sample `>= target`, since a run can begin in the block before the first
  equal sample).

For the trigger case this yields `[4185088, 4187136)`, which contains entry
4186109. The run cannot begin more than one stride before the first equal sample
(else that earlier block's sample would itself equal the target), so the widened
`lo` is always sufficient regardless of run length.

### Validation

- **Unit test** `base::tests::narrow_covers_prefix_run_spanning_jump_blocks`:
  constructs a prefix run of `3*JUMP_STRIDE + 7` entries and asserts every entry
  — the whole run included — is inside `narrow`'s window and found by a bisect
  over it.
- **End-to-end on the live store** that exhibited the bug: with the fixed
  `base.rs`, `peek ADaUMid9…` now returns `lamports=172200000, data_len=0,
  owner=System, rent_epoch=u64::MAX, rent_exempt=true` (previously NOT PRESENT).
  With the account present, tx#317's `+100000` leaves it at 172,300,000
  (rent-exempt) → the tx succeeds → the bank hash matches.

## Fallout / related changes

- **Persist at the last valid slot on a fatal halt.** Previously a bank-hash
  mismatch did `process::exit(1)` and discarded the entire run's replay progress,
  forcing a ~1000-slot re-grind to inspect the failing slot. The durable seal is
  now **deferred past oracle reconciliation** (`driver.rs::finalize_slot` returns
  the checkpoint; `feed.rs` seals only after `reconcile_oracle` passes), so a
  divergent slot is **never committed**, and the fatal path routes through main's
  graceful shutdown — the store persists at slot `S-1` and a resume re-replays
  the bad slot instantly.
- **RCA instrumentation (removed after the fact).** A per-slot divergence-digest
  ring (bank-hash inputs + per-account lattice deltas), per-tx `CHECK-TX`
  logging, a `BM_CHECK_SLOT` sprint dump, a `BM_SPRINT_GATE_BYPASS` fork-choice
  bypass, and a `peek` store-inspection example were used to isolate the bug.
  These were **stripped** before landing — the digest ring in particular pushed a
  blake3-hashed delta for every modified account every slot (hot-path overhead),
  and the gate bypass violates the confirmation-gate discipline. They live in the
  git history of the investigation, not the tree.

## Host validation

A reuse-replay of the exact store that exhibited the bug (`bank_slot
430320616`), rebuilt with the fix, **replayed straight through the previously
divergent slot `430321630` and kept going** — `mismatched=0` across all 1045
slots reconciled against cluster votes, including slot 630:

```
RESULT=PASS  crossed 430321630 at cur=430321661  matched=1045  mismatched=0
```

Because the feed hard-halts on the first reconciled mismatch, advancing *past*
630 is itself the proof: the oracle reconciled slot 630's bank hash as a
**match** (previously `actual=75iaq… vs expected=5pwy4…`). The full RCA chain is
closed — the readable account → tx#317 succeeds → correct lattice → matching
bank hash.

## Action items

- [x] Land the `base.rs` `narrow` fix on `wip-storage` (`5df34ef`). — **still to
  cherry-pick to `main`** (the bug is on both).
- [x] Validate on the host: replay crosses slot `430321630` with `mismatched=0`
  (above).
- [ ] Consider a base-extraction self-check: the lattice cannot catch a dropped,
  unmodified account, so extraction correctness needs independent verification
  (e.g., a sampled `get()` round-trip over known-present pubkeys, or an account
  count cross-checked against the manifest).
- [ ] Longer soak to the live tip to confirm zero mismatches across a full run.
