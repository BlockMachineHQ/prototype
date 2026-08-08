# Resumable replay checkpoint

> **2026-08-09 schema-v10 `wip-fast` supersession:** the current throughput cut
> deliberately supports clean-shutdown resume only. Ordinary replay performs no
> checkpoint serialization or state publication. A controlled exit stops between
> slots, queues one resume checkpoint after all sealed account batches, drains the
> canonical writer, msyncs segments, streams a checksummed `state.bin`, atomically
> renames it, writes a tiny clean-checkpoint sentinel, and clears `delta/dirty`
> last. The sentinel prevents a lost `state.bin` from being mistaken for a
> pristine extraction. A crash, interrupted checkpoint,
> bank-hash mismatch, dirty open, or old schema forces a fresh network snapshot;
> `--fresh-snapshot` requests the same path. There is no WAL, generation rollback,
> poison protocol, store identity, or backward compatibility. Opening a clean
> checkpoint does not dirty it; the first canonical mutation fsyncs dirty before
> touching delta state. The feed returns typed checkpoint authorization, and main
> refuses publication on every fatal exit even if a request was accidentally
> queued. Delta slot reuse is immediate after shard-lock reader quiescence. Local
> deterministic restart tests pass; host acceptance remains open.
>
> **2026-08-07 schema-v9 integration:** integrated `wip` replaces the nested
> v8 envelope with a fixed header and streams the bincode payload directly from
> held delta-index shard guards through a BLAKE3 hashing writer. Checkpoint writes
> no longer flatten the index or allocate payload/envelope-sized byte vectors.
> Delta-only deletes leave no tombstone. v8 stores rebuild rather than migrate;
> the exact cold run published 442 generations but failed the 32-GiB memory
> envelope, which remains open under Backlog #34/#36.
>
> **2026-07-27 memory-envelope qualification:** the schema-v8 crash contract
> remains correct, but its current publication implementation is not memory
> bounded on the 32-GiB host. Both observed OOMs ended exactly at
> `durable + 512-slot threshold + 64-request queue + 1`; the latest dashboard
> showed the queue full. For its 903-MB state, `persist_state` flattens a
> 20.19M-entry index and holds two full serialization buffers before opening
> `state.bin.tmp`, an estimated ~3.5-GiB transient. `wip-oom` must preserve the
> existing checksum/fsync/rename/pin-release ordering while preallocating the
> snapshot, serializing directly to the temporary file, removing semantically
> unnecessary base-absent tombstones, and exposing checkpoint-stage bytes →
> [terminal report](../reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).
>
> **2026-07-13 Phase-2 update:** the mmap-store durability qualification below is
> superseded. Store schema v8 now publishes periodic COW generations (default
> threshold: 512 slot IDs): superseded delta Locs and drained segments stay pinned until
> the next generation's `state.bin` is synced + atomically renamed. `commit_slot`
> reserves/writes all records before infallible index publication. A dirty reopen
> restores the last valid generation and replays the bounded later suffix; the
> 64-request flush queue can add sealed blocks beyond the threshold, and skipped
> slots widen slot-ID distance. Invalid dirty state discards the delta, while clean
> corruption fails closed. Pending
> oracle hashes/tallies are checkpointed in the same envelope. The older RocksDB
> and Ctrl+C-only narrative remains below as design history.

> **Status: LANDED, then partly SUPERSEDED by the mmap store**
> (`bm-accounts-store.md`). A restart still resumes from the persisted lattice
> checkpoint in seconds (vs a ~17 min re-extract). But the **durability mechanism
> below is obsolete**: the per-slot atomic rocksdb `WriteBatch` carrying
> `{accounts(K), checkpoint(K)}` is gone with rocksdb. The mmap store persists the
> checkpoint blobs + delta snapshot in a single atomic `<db>/state.bin`. That
> Ctrl+C-only mechanism was replaced by the Phase-2 COW contract above. The
> historical failure was tracked as P0-4 in
> `../reports/2026-07-13-full-implementation-audit.md`: with the bounded
> slab/free-list delta, slot reuse + segment unlink mutate the mmap state
> underneath any older `state.bin`, and `commit_slot` is not failure-atomic — so
> after an unclean exit the prior `state.bin` was stale/unsafe. The ~9 s clean
> restart figure is a
> **warm-cache** measurement; a cold reopen still eagerly maps ~500 k files.
> Store schema is now **v9** (bounded slab + COW generations; the "v4" note
> below, the v5 reference, and the whole §"Design" `WriteBatch`/CF-keys plan are historical).
> Since 2026-07-15 the guarded epoch candidate in `wip` also checkpoints replay
> stake-cache state and content-addressed generated epoch-artifact references,
> and reconstructs active partitioned rewards. The "single-epoch resume"
> constraint below is historical; live boundary exact-match validation remains
> open under P0-6.
> The *resume seed selection* (checkpoint vs pristine vs fail-fast, §5) survives
> unchanged.

## Schema-v9 mechanism (historical)

- `commit_slot` first reserves and writes every live record without changing the
  index. Any allocation/I/O failure releases all reservations. Only after every
  write succeeds does the infallible publish phase repoint/tombstone index keys and
  advance `bank_slot` plus the in-RAM checkpoint.
- A generation flushes segment mmaps, holds all index-shard read guards, and
  streams the delta index plus checkpoint through a hashing writer into
  `state.bin.tmp`. A fixed schema/store-identity/slot/length/checksum header is
  patched before sync, rename, and directory sync. The checksum covers the
  serialized payload, not segment contents; segment bytes are synced first.
- Superseded Locs named by the current durable generation cannot enter free-list
  reuse or segment unlink. Publishing the replacement generation releases those
  pins into epoch reclamation.
- `delta/dirty` exists throughout a writable lifetime. A dirty reopen restores a
  valid generation; an invalid dirty generation discards the mutable delta and
  returns to the immutable snapshot base. A clean missing/corrupt generation fails
  closed. `meta/generation` distinguishes that case from a never-checkpointed base.
- A retroactive bank-hash mismatch first blocks all future persistence. If the bad
  slot is already generation-durable, independent dirty/meta/state poison paths are
  attempted and any durable refusal marker makes future open fail.
- An outer lock under `extracted/` covers the empty-probe → destructive bootstrap
  → reopen lifecycle. The inner `db/meta/lock` covers an opened store. This avoids
  both concurrent extract and concurrent mutation.
- Schema v7 is intentionally incompatible: there is no in-place migration. Rebuild
  the mutable store/re-extract rather than reinterpret an unenveloped state file.

Host evidence: [2026-07-13 Phase-2 fault smoke](../reports/2026-07-13-phase2-cow-oracle-smoke.md)
and [2026-07-25 checkpoint-pressure OOM](../reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).
The clean and literal-SIGKILL paths passed; the exhaustive fsync-step/Nth-write,
ENOSPC, and induced-mismatch matrix remains a promotion gate.

## Objective

Make `bm` restarts resume bit-faithfully: reopening an existing extracted store
continues replay at `bank_slot + 1` in seconds — no re-extract, no re-replay —
by persisting the bank-hash checkpoint atomically with each slot's account
writes.

The same change makes durable commits **slot-granular** (collapsing the current
~285 `commit_slot` batches per slot down to 1), which is independently the replay
catch-up throughput win: the replay feed is the single hot thread and most of its
time goes to per-entry execution + per-write durable staging.

## Problem

`bm` mutates the rocksdb accounts store in place: the overlay flush worker calls
`AccountsStore::commit_slot`, which advances the `bank_slot` meta on every commit.
After a soak the store sits at a forward slot (e.g. `428097757`), not the snapshot
slot.

The bank-hash machinery, however, is **in-memory only** and seeded from the
snapshot archive's manifest at the *snapshot* slot:

- the accounts-lattice `accumulator` (`[u16; 1024]`, 2 KiB) —
  `ReplayDriver::new` seeds it via `AccountsLtHash::from_seed(manifest.accounts_lt_hash)`;
- the `bank_hashes` parent-hash chain — seeded only with
  `(snapshot_slot, manifest.bank_hash)`;
- the 151-entry blockhash-validity window (`recent_blockhashes`) — seeded from the
  manifest's `blockhash_queue` window, or (no manifest) the deprecated 150-entry
  sysvar account.

On reuse, the reuse gate fires on `bank_slot != 0` with no check that the store
slot equals the manifest slot, so the forward store gets paired with a
snapshot-slot seed. The lattice base no longer matches the store's account state,
and the manifest hash is misfiled under the advanced slot, poisoning the vote
oracle. Replay halts on the first finalized slot:

```
slot replayed slot=428097758
ERROR bm_replay::feed: replay feed halted — fatal divergence
  bank hash mismatch for slot 428097757:
  actual=HypMxGxSQb4WrZNKebxofU6ZxY5VXijkRs822wJe67qs
  expected=45wF8vj9XSKVApnPVEmnkoqeWVWqWbMFgu3yHHNJ8M9N
```

Ctrl-C itself is **clean, not corrupting**: `commit_slot` is a single atomic
rocksdb `WriteBatch`, and the single ordered flush worker keeps the durable store
a consistent prefix `[snapshot..K]`. The store is fine — it is simply **not
resumable**, because the lattice / chain / window are never persisted. (A
short-term fail-fast guard already refuses to pair a forward store with a stale
manifest seed; this design replaces "refuse" with "resume".)

### The core constraint

The accumulator, chain, and window are updated in the **feed thread** as each
slot finalizes, but durability happens later in the **async flush worker**. If the
checkpoint and the slot's account writes land in *different* rocksdb batches, a
stop between them leaves durable accounts at K but the checkpoint at K-1. On
restart replay would re-execute slot K using post-K state as its input — and
since SVM writes are absolute post-state, re-replaying from the wrong pre-state
diverges.

**Therefore the checkpoint for slot K must commit in the same atomic `WriteBatch`
as the accounts for slot K.** Today a single slot emits ~285 `commit_slot` calls
(one per entry-batch in `commit_results`, plus the finalize sysvar/fee writes),
and `bank_slot` advances on each — so durable `bank_slot` can even land mid-slot.

### The convergence

Making the overlay commit **slot-granular** — buffer a slot's writes in the hot
map and emit one `FlushRequest` per slot at finalize, carrying
`{ accounts(K), checkpoint(K) }` in one atomic `commit_slot` `WriteBatch` —
simultaneously:

1. makes durable `bank_slot` always a full-slot boundary (resume-safe even on a
   hard kill);
2. persists the checkpoint atomically with accounts (faithful resume in seconds);
3. collapses ~285 commits/slot to 1 (the write-amplification throughput win).

## Accepted constraints

- **Single-epoch resume.** Resume is valid only within the snapshot's epoch.
  There is no epoch-stakes / leader-schedule refresher today, so crossing an
  epoch boundary still requires a fresh snapshot. This matches the current
  one-epoch design.
- **Schema bump.** Adding checkpoint keys bumps the store `SCHEMA_VERSION`, which
  forces one more pristine re-extract from the **local** archive (no re-download).
  After that, restarts resume in seconds. Snapshot archives are untouched.

## Design

### 1. `lib/store` — schema + atomic checkpoint

- Bump `SCHEMA_VERSION` `2 → 3` (`store.rs`).
- Add `meta` CF keys: `checkpoint_slot`, `lt_hash` (2048 B), `bank_hashes`
  (serialized chain), `recent_blockhashes` (serialized window).
- Extend `commit_slot(..., checkpoint: Option<Checkpoint>)` to write those keys in
  the **same `WriteBatch`** as accounts + owner-index + `bank_slot` + `len`. Keep
  a no-checkpoint path for callers/tests that don't track bank hashes.
- Add read accessors: `checkpoint_slot() -> Option<Slot>`, `lt_hash_blob()`,
  `bank_hashes_blob()`, `recent_blockhashes_blob() -> Option<Vec<u8>>`.
- On open, if a checkpoint exists, assert `checkpoint_slot == bank_slot` (else
  refuse — a torn store).

### 2. `lib/replay/bankhash.rs` — lattice serialization

- Add `AccountsLtHash::to_bytes() -> [u8; 2048]` (reuse the existing `lt_bytes`)
  and `from_bytes(&[u8]) -> Self`, with a round-trip unit test against the
  existing golden vectors.

### 3. `lib/replay/overlay.rs` — slot-granular durable commit

- Keep the synchronous hot-map insert per write, so intra-slot read-after-write
  across entries is unchanged.
- Defer durability: accumulate a slot's writes/deletes and emit **one**
  `FlushRequest { slot, writes, deletes, checkpoint }` at slot seal;
  `flush_request` calls `commit_slot(..., Some(checkpoint))`.
- `mark_durable_and_evict` runs once per slot. Eviction still only targets
  `durable` entries, so a slot's un-sealed writes are never evicted (same
  invariant as today).

### 4. `lib/replay/driver.rs` — capture + resume seed

- The write path keeps mixing the lattice + hot-map per write (synchronous) and
  accumulates the slot's durable write-set.
- `finalize_slot`, after computing `bank_hash(K)`, builds
  `Checkpoint { lt_hash = accumulator.to_bytes(), bank_hashes = serialize(bank_hashes), recent_blockhashes = serialize(window) }`
  and issues the single per-slot commit.
- Add a resume constructor (e.g. `ReplayDriver::new_resume`, or a `seed` enum
  variant): seed `accumulator` / `bank_hashes` / `recent_blockhashes` from the
  persisted blobs instead of the manifest. Epoch stakes + leaders still come from
  the (kept) manifest. Skip `self_check` on resume — it validates the manifest
  snapshot seed, which is irrelevant when seeding from a persisted checkpoint.
- Sysvars (Clock / SlotHashes / SlotHistory) already reconstruct from the store's
  sysvar accounts at startup — no change.

### 5. `bin/bm/src/main.rs` — resume wiring

Phase 3 seed selection:

- `checkpoint_slot == bank_slot` and all blobs present → **resume**: build the
  driver from the checkpoint; set replay start slot, prefilter root, and window
  root to `bank_slot`; seed the oracle from the chain head.
- `bank_slot == manifest.bank_slot` (pristine) → fresh manifest seed (today's
  path).
- else → the existing fail-fast guard.

Relax the guard added earlier: allow `bank_slot != manifest.bank_slot` **iff** a
valid checkpoint at `bank_slot` exists.

### 6. Shutdown determinism (fold in)

- Clean ctrl-c: explicitly drop `flush_tx` and join the flush worker (replace
  reliance on implicit drop-ordering, with a comment), so the latest sealed slot
  is durable on exit.
- `fatal_halt` keeps exiting immediately. The durable prefix is consistent, and
  resume re-replays only the few slots that were staged but not yet sealed.

## Correctness invariants

Encoded as asserts, per the fidelity discipline:

- Durable `bank_slot == checkpoint_slot` always (single atomic batch).
- A slot's accounts + checkpoint commit all-or-nothing → no torn slot, no
  double-replay on resume.
- On resume: `current_slot = bank_slot`; accumulator / chain / window restored
  from the store; replay continues at the first child of `bank_slot`; the oracle
  is re-seeded from the chain head so subsequent votes cross-check the resumed
  hash.

## Testing

- **Unit:** store checkpoint round-trip inside one `WriteBatch`; `AccountsLtHash`
  byte round-trip; overlay emits exactly one checkpointed `FlushRequest` per slot.
- **Integration (local, synthetic):** replay N slots → stop → reopen → assert the
  accumulator / chain / window are byte-identical to pre-stop → continue with
  `bankhash_mismatched = 0`.
- **Remote:** pristine extract → replay to slot K (oracle matched,
  `mismatched = 0`) → ctrl-c → restart → confirm resume at K+1,
  `bankhash_mismatched = 0` over a few hundred slots, no re-extract, flush backlog
  bounded.

## Rollout

1. Land workstreams 1–6 on `investigate-replay-catchup` with local `cargo fmt` +
   `cargo check` + unit tests.
2. Deploy to the remote host; the `SCHEMA_VERSION` bump triggers one re-extract
   from the local archive.
3. Validate resume on the remote (criteria above).
4. Resume the original catch-up measurement — slot-granular commit should already
   lift replay throughput, measured via the per-stage replay-timing metrics
   already added (`bm_replay_*_ns_total`).

## Risks & mitigations

- **Checkpoint / account skew** → both in one `WriteBatch`; asserted by
  `bank_slot == checkpoint_slot`.
- **Intra-slot read-after-write after deferring the flush** → preserved; hot-map
  inserts stay synchronous, only durability is batched.
- **Hot eviction of un-sealed writes** → eviction only touches `durable` entries;
  unchanged invariant.
- **Per-slot checkpoint blob cost** (~27 KB/slot: 2 KB lattice + ~20 KB chain +
  ~5 KB window) → negligible at slot rates; written once per slot.

## Out of scope

- Cross-epoch resume (needs an epoch-stakes / leader-schedule refresher).
- Shred-window persistence — the window is wiped on open by design; repair refills
  forward from `bank_slot`.
- Replay throughput optimizations beyond slot-granular commit (per-slot bankhash
  aggregation, conflict-safe entry batching, repair forward-probing) — follow-ups
  informed by the per-stage replay-timing metrics.
