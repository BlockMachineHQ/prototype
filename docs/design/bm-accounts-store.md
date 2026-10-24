# Fast-start account store: mmap base + append delta (replacing the rocksdb unpack)

> **Historical design:** see [current architecture](../architecture.md) for the
> observer-bank/rooted-write runtime. Clean-only reuse restricts reusable checkpoint
> publication, not live rooted account writes. The append-only and older recovery
> schemes below are superseded; source and tests define current persistence.

> **New proposal:** [RAM-first account store](ram-first-account-store.md) owns the
> September 22 eviction-driven writeback and shared-payload design requirements.
> Its isolated experiment contract describes the opt-in implementation;
> sequencing and acceptance remain in STATUS.

> **Current work boundary:** account-layer optimization is RA-5 in
> [Agave replay alignment](agave-replay-alignment.md), after the post-alignment
> assessment and explicit design approval recorded in [STATUS](../../STATUS.md).
> This historical storage design is not authorization to redesign account views,
> lookup caches, ancestry indexes or layout during earlier replay/root work.

> **Status:** landed rationale plus historical plan. Current store layout,
> schema, ordering, and failure behavior are defined only by `lib/store/src/`
> and its tests. Historical implementation steps and host measurements below
> are not current instructions, sizing guidance, or authorization.
>
> **Observer-bank history:** the earlier extension proposal and subsequent
> decisions are recorded in [observer-bank rationale](agave-observer-bank-parity.md).
> Current root/durability behavior comes from code; current acceptance and design
> approvals live in [STATUS](../../STATUS.md), not this historical proposal.
>
> **Historical 2026-08-16 schema-v10 `v0.1` baseline:** the store at that date is the
> immutable snapshot append-vec base plus the bounded slab/free-list delta and one
> checksummed clean-shutdown state file plus a tiny sentinel that distinguishes
> a pristine extraction from a lost state file. There are no periodic generations,
> generation pins, crash rollback, poison/store-ID protocols, per-slot checkpoint
> blobs, or backward compatibility. Flushed overlay values seed the read cache and
> leave the hot map immediately. Read-only startup preserves clean resumability;
> the first canonical mutation fsyncs dirty before changing delta state. Dirty or
> incompatible state is rejected; a fresh network snapshot must be explicitly
> selected rather than silently replacing the store.
>
> **2026-08-07 schema-v9 integration:** integrated `wip` preserves each
> account's real modification slot, removes delta-only keys instead of retaining
> useless tombstones, and streams checksummed state directly from the sharded
> index to `state.bin.tmp`. There is deliberately no v8 compatibility or
> migration; stores rebuild. The exact cold run validated publication and clean
> shutdown but failed the host memory envelope, which remains open under Backlog
> #34/#36.
>
> **2026-07-13 Phase-2 update:** schema v8 introduced the immutable base +
> bounded slab/free-list delta + periodic checksummed COW generations. The sparse
> base jump table is persisted as a tiny checksummed `.jump` sidecar, avoiding the
> cold reopen's eager multi-GB index stride scan. `commit_slot` is transactional,
> outer-lifecycle + inner-store flocks prevent concurrent bootstrap/mutation, and
> dirty/poison markers make crash recovery fail closed. The append-only/
> clean-exit-only design below is historical.

> **Original landing status (historical): LANDED** (one-shot cutover, branch `wip-mmap-accounts-store`; code
> merged + 69 tests pass; host-validation in progress). Replaced the
> rocksdb-of-accounts store **and** the `scatter → sort → SST → ingest` unpack with
> an mmap'd **snapshot append-vec base + a per-shard sorted location index + an
> append-only delta**. Goal: cut **time-to-first-replay**, make steady read/write
> faster, keep disk bounded, and **remove rocksdb**. This is a **bm-only** store —
> not agave-bit-faithful, no interop, no versioning.
>
> **Historical as built at the original landing** (vs the plan below): the delta lives **inside `AccountsStore`** (not
> the overlay), so the overlay's 3-method contract is unchanged; durability is a
> single atomic `<db>/state.bin` (bank_slot + checkpoint blobs + delta snapshot)
> written **only at SIGINT** (`persist_on_shutdown`), with `meta/` marker files for
> the reuse probe; the manifest is persisted as a raw blob to `<db>/manifest.bin`.
> `bin/store-lt-check` was deleted; rocksdb survives only as
> a transitive `solana-ledger` dep (the `=0.24.0` pin stays, now inert).
>
> **Superseded since (2026-07-13):** the **append-only delta described below is
> retired** — it grew unbounded (419 GB SIGBUS) and was replaced by the **bounded
> slab/free-list delta** (`bounded-slab-delta.md`), which reuses slots in place
> and unlinks drained segments. The later Phase-2 COW generation contract pins
> state-referenced locations until replacement, closing the old P0-4 stale-state
> failure. Also note: the "pure-pipe" streaming extract is the **network**
> path; the local-archive path still lands and deletes archives.

## Historical schema-v9 layout

`<extract>/` owns the process-lifetime `.store.lock`; this survives replacement of
the child `db/` during bootstrap. The completed store contains:

- `db/accounts/` immutable snapshot append-vecs;
- `db/base/shard_<NNN>.idx` immutable sorted pubkey locators plus checksummed sparse
  `.jump` accelerators (a missing sidecar is rebuilt atomically; a corrupt one is
  refused);
- `db/delta/seg_*.dat` mutable class-homogeneous slabs plus the preallocated `dirty`
  marker;
- `db/meta/{version,bank_slot,store_id,generation,lock}` lifecycle metadata;
- `db/state.bin` fixed-header, checksummed, identity-bound streamed delta index +
  replay/oracle checkpoint; and
- `db/manifest.bin` the mandatory snapshot manifest (still trusted, P0-5).

The state checksum does not cover mmap segment contents. Segment bytes are synced
before generation publication, while Loc pinning prevents the previous generation's
records from being reused or unlinked. Full publication/reopen ordering and the
schema-v9 rebuild rule are in `resumable-replay-checkpoint.md`.

## The problem

Today ~30 minutes elapse before replay even starts: ~5 min download + ~25 min
unpack. The unpack (`lib/snapshot`) streams append-vec blobs out of the
`.tar.zst`, **scatters all account data** into `shard_*.data`
(`av.rs`), then **re-reads + LZ4-compresses** every winning blob into rocksdb SSTs
(`merge.rs`) and **ingests** them (`bm_store::bulk_load`). That is two+ full passes
over ~300 GB of account data plus a compression pass — pure rewrite the moment
replay doesn't need.

We want replay to begin shortly after the download finishes, with the **fastest
read/write account path** and **bounded disk** (continuous cleanup of superseded
state).

### Bounded catch-up (the load-bearing assumption)

Because we download + extract *first* and only then start replay, the slots we
have to catch up are just the **~5–10 minutes of shreds produced during the
download/extract window** — and those are already **spooled to disk** by the
parallel-bootstrap spool (`docs/design/fast-catchup-bootstrap.md`). At a
replay rate above the cluster's ~2.5 slots/s the gap closes in a few minutes, and
catch-up is replay-throughput-bound over the spool, not network-bound. So the
**delta written during catch-up is small** — which is what makes the design below
viable without heavyweight index machinery.

## Goals / non-goals

**Goals:** minimize time-to-first-replay · fastest read/write · bounded disk
(shrink superseded state) · simple **Ctrl+C-only** restart · remove rocksdb.

**Non-goals (explicit):** agave bit-faithfulness for the DB (bm-only, no cross-version
interop) · crash / torn-write recovery on an invalid kill · backward compatibility ·
fork / multi-version / rollback machinery · ancient-storage packing (until a long
run forces it) · any fallback / recovery mode. *If bm doesn't specifically need it,
we don't have it.*

## Why not just use agave's `AccountsDb`?

agave's storage is *multi-version + fork-aware*: a `SlotList` per pubkey
(`accounts_index.rs:77`), `Ancestors`-resolved reads, `clean` (GC versions below
the root), `shrink` (compact append-only churn). All of it exists for **one**
reason — a validator executes optimistically on **unfinalized competing forks** and
must be able to **roll back** the loser. That requirement is architectural, not a
configuration: the versioning lives in the *types and the load API*, so no flag
removes it (knobs like `--accounts-index-memory-limit-mb` only tune the disk index;
the model stays). agave's own offline replayer (`ledger-tool verify`) still carries
the whole engine and merely idles it.

bm's 52% duplicate-confirmation-style monotone latch
(`lib/shred/src/fork_choice.rs`) hands the store one irreversible bm-selected
linear sequence and **never reorgs it**. So bm needs exactly **one version per
pubkey** — and the entire fork/rollback/clean tower collapses to a single-version
store. This storage invariant does not claim that the current vote inputs prove
cluster canonicality: the verified gossip supplement exists, but raw
descendant-block harvest votes remain execution-unverified (P0-2). We build the
single-version thing directly because of the irreversible store interface, not
because the store establishes fork-choice correctness.

## The index-won't-fit-RAM constraint

At mainnet scale the pubkey→location index is tens of GB (pubkeys alone are 32 B ×
hundreds of millions), so it **cannot live fully in RAM** — agave keeps it in a
disk-backed mmap'd `BucketMap`. We exploit bm's structure for something simpler:
the **base index is immutable** (built once from the snapshot), so it can be a
**per-shard sorted mmap'd array** (binary search) rather than a mutable hash; only
the small, bounded **delta** needs a mutable (in-RAM) index.

## Architecture

Two tiers, single-version, no rocksdb:

- **Base (immutable, built once).** The **landed, mmap'd snapshot append-vec files**
  + a **per-shard sorted `(pubkey → av_id, offset)` index**. A read shards by
  `pubkey[0]`, binary-searches the shard's mmap'd sorted array (a ~32 MB in-RAM
  sparse jump-table cuts the search to a couple of cache lines), then reads the
  account directly off the mmap'd append-vec and parses it (the agave layout
  `av.rs` already decodes). Immutable ⇒ lock-free reads, no rebalancing.
- **Delta (mutable, replay writes).** Each slot's writes append to a bm delta
  append-vec (sequential mmap write) + an in-RAM `HashMap<Pubkey → delta loc>`.
- **Read tier** (slots into `overlay.get`, `lib/replay/src/overlay.rs`): hot map →
  **W2 read cache (unchanged — the 88%-warm Arc-clone path)** → delta hash → base
  index → mmap. A cold read parses **once** into an `Arc` (no decompress) and W2
  caches it.
- **Write path:** `seal_slot` → flush worker → append delta record + update the RAM
  hash. **No LSM, no compaction** on the hot path.

This is faster than rocksdb on **both** sides: cold reads are zero-decompress mmap
slices instead of LSM block reads + LZ4 inflate + `to_vec()`; writes are sequential
appends instead of LSM puts + background compaction write-amp.

## Bootstrap (the headline change)

Replace `av.rs` data-scatter + `merge.rs` SST build + `bulk_load`:

1. download → decompress → untar → **land** `accounts/<slot>.<id>` files **and
   scan** each for `(pubkey, av_id, av_offset, slot)` rows, scattered by `pubkey[0]`
   (no `shard.data` — *no account-data copy*). Fuse the decompress with the download
   so extraction finishes near download-end.
2. per-shard **sort + dedup** rows (max-slot wins across full + incremental) → emit
   the per-shard **sorted location index**. No blob read, no SST, no rocksdb ingest.
3. mmap the landed append-vecs + the index → replay starts.

Account data is written to disk **once** (the landed files) instead of ~twice plus
compressed. The post-download cost collapses from ~25 min toward "sort + finalize
over small rows."

## Cleanup (bounded disk)

A per-delta-storage **alive-byte** counter; an overwrite/delete decrements the old
storage. **Shrink**: repack the live accounts out of a dead-heavy storage into a new
one and free the old file; a 100%-dead storage is dropped outright. Shrink is needed
for **sustained tip-tracking** (every slot appends), not for the brief catch-up.

The **base** append-vecs are read-only — a fixed cost (the snapshot), not "old
state." Base compaction (reclaiming base accounts shadowed by the delta) is
**deferred**; it only matters on multi-day runs, and is agave's "ancient packing"
analog.

Disk ≈ base (fixed, ~300 GB) + bounded delta.

## Restart (Ctrl+C only)

- **SIGINT:** finish the in-flight slot → flush the delta append-vec + fsync →
  persist the delta hash + the lattice / bank-hash / blockhash-window checkpoint +
  a durable-slot marker, all as plain files. Clean exit.
- **Restart:** reload the base index (persisted file), the delta, and the
  checkpoint; resume from the durable slot.
- **`kill -9` / crash: no recovery.** If the markers don't reconcile on the next
  start, re-extract. No WAL, no fsync-ordering machinery, no torn-write detection.

## Record format

- **Base:** parse the agave append-vec byte layout (mandatory — the snapshot *is*
  agave-format; `av.rs` already decodes 48 B StoredMeta + 56 B AccountMeta + 32 B
  legacy hash + data + 8 B align).
- **Delta:** bm's own lean record (`bm_store::encode`) — 56 B header + data, **no**
  32 B legacy `AccountHash`, no `write_version`. Two trivial parse paths, both
  already in the tree.

Reuse agave bytes where they're free (the base, which we don't rewrite); use the
compact bm record where agave's would waste delta space. Diverge only on a measured
cost (the legacy-hash field is the first sanctioned divergence if delta write/space
ever shows up on a long run).

## Fidelity

The store redesign does **not** touch replay fidelity. The bank hash is the accounts
lattice over account **values**, not storage layout, so storage layout does not
change `bm_bankhash_mismatched_total`. The vote oracle
(`lib/replay/src/oracle.rs`) checks bank hashes among oracle-reconciled slots
(P0-1); it does not validate fork-choice vote inputs or close P0-2.

## Historical disk budget measurement

Host: **665 GB free** (1 TB, 32 % used). Today: **159 GB** rocksdb (LZ4) + **108 GB**
`tar.zst`. The uncompressed mmap base ≈ **~300 GB** (≈2× the LZ4 store). It fits with
large headroom — even transiently during the swap (old rocksdb 159 + new base ~300 +
tar 108 ≈ 567 GB < 665) — and post-cutover we delete the tar + rocksdb, landing at
~300 GB base + a small index + delta.

## Historical build order (one-shot cutover, then live debug/fix)

Implemented as a single change set (layered only for review), then validated by
running live and iterating — not as incremental flag-gated A/B phases.

1. **`bm-accounts`** (extend `bm-store`): mmap AppendVec read (agave records) +
   append (bm records) · per-shard sorted base index (build + mmap + bisect + jump
   table) · in-RAM delta hash + delta storages · unified `get` / `commit_slot` ·
   delta **shrink** · **Ctrl+C** persist/reload (index + delta hash + checkpoint +
   durable-slot marker as files). Unit tests: round-trip, read-parity vs rocksdb.
2. **Bootstrap** (`lib/snapshot`): keep the scatter-by-`pubkey[0]` + per-shard sort
   skeleton, but **land** append-vecs + scatter **rows only**, then sort/dedup →
   **sorted index** (replaces `merge.rs` SST + `bulk_load`). Fuse decompress with
   download; delete the tar post-extract.
3. **Overlay** (`lib/replay/src/overlay.rs`): swap the base `AccountsStore` →
   `bm-accounts`; add the delta/base read tier; flush worker → delta append +
   shrink. W2 untouched.
4. **Wiring** (`bin/bm/src/main.rs`, `lib/replay/src/driver.rs`): open store,
   file-based checkpoint, SIGINT handler, remove the rocksdb open/checkpoint paths.
5. **Remove rocksdb**: delete the rocksdb store code + the `rocksdb = "=0.24.0"` dep
   once nothing references it.

**Live validation loop:** host run → watch `bankhash_mismatched_total = 0`,
time-to-first-replay, slots/s, the read/write split, and disk growth → debug/fix.

## Deferred / known risks

- **delta→base fold** — on indefinite tip-tracking the in-RAM delta hash grows with
  distinct accounts touched; the eventual fix is a periodic fold of the delta into a
  fresh sorted base (resetting the hash). Not built until a long run shows RAM
  pressure.
- **base compaction** — reclaiming base accounts shadowed by the delta on very long
  runs (agave's "ancient" analog). Deferred.
- **fd / `vm.max_map_count`** for many delta mmaps — bounded by shrink; watch.
- **Concurrency** — base is immutable (lock-free reads); the delta hash is
  single-writer (flush worker) + concurrent readers (exec pool), so an `RwLock` or
  sharded map; shrink must re-point the index atomically and free a storage only
  once no reader can be on it.
