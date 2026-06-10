# BlockMachine — incremental snapshot ingestion

**Subject:** close the bootstrap-staleness gap that prevents `bm`'s TVU phase from keeping any live shreds today. Pull and apply agave incremental snapshots into the `bm_store::AccountsStore`, optionally on a continuous cadence after the snapshot is loaded. (The `apply_incremental` API previously landed but was removed in the post-rocksdb simplification — no caller — and will be re-added shaped for the discovery/fetch front-end when that work begins.)

**Status:** proposal, no code yet. Awaiting design approval.

**Author:** —

**Revision history:**
- v1 — initial draft.

**Scope:** `lib/snapshot/{discover,fetch,unpack,merge,reader,server}.rs`, the `bm-snap` binary loop, possibly a new `lib/snapshot/src/apply.rs`. No wire-protocol change is *required*, but a `GetInfo` extension that surfaces the applied incremental slot is worth considering.

**Driven by:** the empirical staleness observation from the 2026-05-19 mainnet run. From snapshot `bank_slot` to "TVU sockets bound" was ~28 min (20 min extract + 8 min `scan_by_owner(stake)`). At 400 ms/slot that's ~4200 slots of advancement on the live network; the `bm_shred` prefilter cutoff is `bank_slot + 1024`, so **every live shred is discarded by prefilter** with the current bootstrap path. The full-snapshot loop cannot catch up by itself.

---

## TL;DR

Agave produces `incremental-snapshot-<full_slot>-<inc_slot>-<hash>.tar.zst` every 100 slots (default). Each one carries only the accounts that changed since `full_slot` — typically tens of MB to a few hundred MB instead of 50+ GB. Applying the latest one on top of our existing extracted store lets `bank_slot` jump forward by tens to hundreds of thousands of slots in seconds, closing the gap that the full-snapshot path leaves open.

Six approaches considered:

| # | Approach | Where it runs | Complexity | Catches up? | Steady state? |
|---|---|---|---|---|---|
| **A** | Bootstrap-only: download full + latest incremental, scatter both in Phase A | pre-server | low | partial (still pays ~20 min build) | no |
| **B** | Versioned-shards apply, in-process, post-server | background thread in `bm-snap` | medium | yes | yes (poll + apply) |
| C | In-place mmap mutation | pause server, mutate, resume | low–medium | yes | yes (with stalls) |
| D | Overlay store per incremental | reader walks newest→oldest | medium | yes | grows unbounded |
| E | Replace columnar store with `heed3` (LMDB) | rewrite of `lib/snapshot/` | high | yes (MVCC native) | yes |
| F | Replace columnar store with RocksDB | rewrite of `lib/snapshot/` | high | yes (snapshots native) | yes |

**Recommendation: ship A first (closes the bootstrap gap immediately, ~1 day of work). Add B next when continuous freshness becomes a need.** Reject C (breaks long scans), D (unbounded), E and F (wrong layer — see §7).

The heed3 / RocksDB question reframes once you separate read-mostly bootstrap state (the snap server's job) from mutable AccountStore (the future bm-replay's job). KV engines belong in the latter, not the former. §7 makes this case.

---

## 1. Background

Skip if you've read `docs/bm-store-architecture.md`.

### 1.1 The current pipeline (one paragraph)

`bm-snap` joins gossip, discovers a consensus snapshot, downloads it, then `bm_snapshot::unpack` streams the tar/zstd into `av::Store::run` which scatters records across 256 shards by `pubkey[0]`. `merge::finalize` runs three sequential passes (B sort+dedup, C owner-index scatter, D per-owner sort) and `SnapshotReader` mmap-loads the 1025 resulting shard files. `SnapshotServer` is a blocking TCP accept loop that serves `GetInfo`, `GetAccounts`, `ScanByOwner` per `lib/wire/src/snapshot.rs`. The single consumer today is `bm-desh`; the paused `bm-replay` would be the second.

### 1.2 Agave incremental snapshots (just the relevant facts)

- Default cadence: one every 100 slots (`--incremental-snapshot-interval-slots`).
- Filename: `incremental-snapshot-<full_slot>-<inc_slot>-<hash>.tar.zst`.
- HTTP redirect endpoint on an RPC peer: `/incremental-snapshot.tar.bz2` (mirrors `/snapshot.tar.bz2` — agave still uses the `.bz2` URL path even when the underlying archive is `.tar.zst`).
- Same tar/zstd structure inside as a full snapshot: `snapshots/<inc_slot>/...` for the bank manifest plus `accounts/<slot>.<id>` append-vecs.
- The accounts inside are *only those whose state changed* between `full_slot+1` and `inc_slot`. Pubkeys not present in the incremental are unchanged; the reader must still resolve them against the base full snapshot.
- The incremental references its parent by `full_slot`. Applying an incremental against a full snapshot at a *different* `full_slot` is undefined.
- A given full snapshot is typically valid as a base for ~24 h of incrementals before agave rotates the full.

### 1.3 Where incrementals live in CRDS

Agave validators advertise `SnapshotHashes` CRDS entries containing both the full-snapshot `(slot, hash)` and a list of incremental `(slot, hash)` tuples derived from the same full. Today our `bm_snapshot::discover` HEAD-probes `/snapshot.tar.bz2` per RPC peer; for incrementals we have two equivalent paths:

- HEAD-probe `/incremental-snapshot.tar.bz2` per peer (symmetric with current code).
- Parse `SnapshotHashes` directly from the CRDS table (richer, faster, avoids per-peer HTTP).

The first is the smaller diff. The second is the right answer for continuous polling because it surfaces *all* incrementals a peer holds, not just the latest.

---

## 2. Problem

### 2.1 The staleness math, written down once

Observed on the 2026-05-19 mainnet run (see `docs/bm-store-architecture.md` §11):

```
snapshot bank_slot                       = 420610532
extract done                             T+584 s   (Phase A 584 + B 119 + C 95 + D 377 = 1175 s)
SnapshotReader::open                     T+1175 s
bm-desh GetInfo + sysvar fetch           T+1175 s + 1 s
bm-desh scan_by_owner(stake) finished    T+1175 s + 470 s   (1.52M accounts over the wire)
bm-desh leader schedule built            T+1175 s + 482 s
TVU sockets bound                        T+1175 s + 485 s   ≈ T+1660 s   (~28 min)

current mainnet tip at T+1660 s          ≈ 420610532 + (1660 / 0.4) ≈ 420614682
prefilter cutoff (bank_slot + 1024)      = 420611556
gap                                      = 3126 slots short
```

Every incoming shred has `slot > cutoff`. `should_discard_shred` marks them. Sigverify sees them already-discarded. Decode never gets anything. `kept=0` forever.

### 2.2 What a single incremental buys us

The 2026-05-19 run was against a snapshot stored locally. A live incremental for `full_slot=420610532` published, say, at `inc_slot=420810000` (~22 min of network time later) contains only the diff. At a rough estimate, ~5% of accounts touch each minute on mainnet, so ~25% of accounts change over 22 min — call it 285M accounts at ~200 B each ≈ 57 GiB tar.zst (probably less after dedup-during-window). Download at 100 MiB/s ≈ 10 min. Apply on top: see §4.

Even with a conservative 15 min total for one incremental apply, the **new** `bank_slot` is 420810000 and prefilter cutoff is 420811024. By the time apply finishes, the network has moved another ~15 min × 150 slots ≈ 2250 slots. We're now ~1250 slots short — *still* outside cutoff, but the prefilter window is much closer to the tip.

This is what makes the choice between A (one-shot at boot) and B (continuous) load-bearing: A closes most of the gap; B closes all of it.

### 2.3 Side effect: `scan_by_owner` over the wire is itself slow

The 8-min stake scan (470 s for 1.52M accounts ≈ ~3.2k accounts/s, network-bound at ~1.5 MiB/s on the snap host's `eth0`) is its own latency floor. Incrementals don't help this directly, but if `scan_by_owner` returned only owners changed in the incremental, `bm-desh` could refresh its leader schedule incrementally instead of re-scanning every stake account. That's an optional v0.2 extension; not in scope here.

---

## 3. Goals and non-goals

### Goals

- **G1.** `bm-snap`'s effective `bank_slot` advances after server startup so `bm-desh`'s prefilter window covers live shreds.
- **G2.** No wire-protocol break. `bm-desh` continues to work against the existing `GetInfo` / `GetAccounts` / `ScanByOwner` surface.
- **G3.** Long-running reader requests (`scan_by_owner` taking minutes) are not invalidated by an in-flight apply.
- **G4.** No new heavy dependency. (Specifically: no LMDB, no RocksDB at this layer. §7.)
- **G5.** Boot-only path works on a host that has only the full snapshot cached (i.e. apply must run during the initial extract pipeline, not require a separate operator step).

### Non-goals

- **NG1.** Continuous parity with the network tip. Replay-from-shreds is the right primitive for that, not snapshot polling.
- **NG2.** Cross-full-snapshot upgrade. When agave rotates the base full, we re-bootstrap from the new full; we don't try to chain incrementals across full-snapshot boundaries.
- **NG3.** Bit-for-bit equivalence with agave's incremental-load path. Last-write-wins semantics across full + incremental(s) is preserved; bank-hash verification is not.
- **NG4.** Multiple incrementals stacked atomically at boot. Apply at most *one* incremental at startup (the latest); further incrementals are §B's job.

---

## 4. Approaches considered

For each approach: mechanism, what it does to disk, what it does to active readers, what code changes, and why it is or isn't a fit.

### 4.A — Bootstrap-only (full + latest incremental at extract time)

**Mechanism.** Modify `discover` to find both a full snapshot and the latest incremental whose `full_slot` matches. `fetch` downloads both. `unpack` is invoked twice — once for the full archive, once for the incremental — both feeding the same `av::Store::run` over the same scatter channel. Phase A's behavior is unchanged: records are scattered by `pubkey[0]`. Because Phase B's sort key is `(pubkey ASC, slot DESC, av_id DESC, av_offset DESC)`, incremental records — which carry higher `slot` values — automatically win the dedup. The existing pipeline does MVCC for free; we just feed it more rows.

**Disk.** Adds the incremental's `accounts/*` records to `shard_X.row.tmp` and `shard_X.data` during Phase A. Total scatter volume goes up by maybe 5–20% depending on how many accounts changed in the window. Final shard sizes change by less than that (most accounts in the incremental supersede a row in the full, so net account count grows only by genuinely new pubkeys).

**Active readers.** None to consider — server isn't up yet.

**Code changes.**
- `lib.rs::unpack`: change signature to accept `Vec<PathBuf>` instead of a single archive; iterate; close scatter channel after the last archive's tar walk completes.
- `discover.rs`: add `discover_incremental(full_slot) -> Option<(inc_slot, hash, peers)>`. Either by adding a second HEAD probe to `probe_peer` or by parsing CRDS `SnapshotHashes` (see §1.3). Simplest first: HEAD probe.
- `fetch.rs`: needs no changes if we just call it twice. The throughput-probe re-runs against the same peers, which is fine.
- `bin/snap/src/main.rs`: extend the §3 boot decision tree to also locate / fetch / pass the incremental.

**Fit.** Smallest possible diff. Closes most of the gap (new `bank_slot` is the incremental's `inc_slot` instead of the full's `full_slot`). Doesn't reduce the ~20 min merge wall-clock — extract is dominated by phases A and D regardless of input row count, because the row count isn't the bottleneck (see architecture §11.2). **Recommended as v1.**

### 4.B — Versioned-shards apply (in-process, post-server)

**Mechanism.** After `SnapshotServer::run` has been spawned, a background thread runs an "incremental loop":

```
loop {
    sleep N seconds
    let inc = discover_latest_incremental(current_full_slot)?
    if inc.inc_slot > current_inc_slot {
        fetch inc into staging_dir
        scatter inc accounts into NEW per-shard files: shard_X.row.tmp.v{n+1}
        for each affected shard X:
            run Phase B over (existing shard_X.{keys,meta} ∪ shard_X.row.tmp.v{n+1})
            write shard_X.{keys,meta,data}.v{n+1}
            for each owner shard Y touched by X's deltas:
                rebuild shard_Y.owner_index.v{n+1}
        open NEW SnapshotReader against the v{n+1} fileset
        Arc::swap(reader, new_reader)
        sleep grace_period (allows in-flight scans on v{n} to finish)
        GC shard_*.v{n} files
        current_inc_slot = inc.inc_slot
    }
}
```

**Disk.** Approximately 2× the affected-shard size during apply (old + new exist concurrently). Affected shards are the subset touched by the incremental — likely tens of MiB to a few GiB per apply.

**Active readers.** Survive the swap. Each `SnapshotReader` holds its own `Mmap` handles; once a request acquires its `Arc<SnapshotReader>`, the mmaps stay valid for the request's lifetime regardless of what happens to the files on disk (Linux mmap survives `unlink`). The Arc swap is atomic; new requests bind to the new reader. The grace period before GC is just defensive — `unlink` is safe immediately, but holding the files for a few seconds makes debugging easier.

**Code changes.**
- `lib/snapshot/src/apply.rs` (new): orchestrator for the loop, scatter-into-version, per-shard re-merge.
- `merge.rs`: factor Phase B into `merge_shard(existing_keys: &[u8], existing_meta: &[u8], new_rows: &[Row]) -> (Vec<u8>, Vec<u8>, Vec<u8>)` that's callable per-shard outside the full pipeline.
- `reader.rs`: `SnapshotReader::open_versioned(dir, version: u64)` so multiple versions can coexist.
- `server.rs`: take `Arc<ArcSwap<SnapshotReader>>` instead of `Arc<SnapshotReader>`; each request loads the current pointer at the start.
- `bin/snap/src/main.rs`: spawn the apply loop after `server.run` returns control to background.
- `lib/wire/src/snapshot.rs`: optionally extend `GetInfo` to surface `applied_inc_slot` so `bm-desh` can `set_max_slot` accordingly. Backward compatible if we append a trailing field that older clients ignore.

**Fit.** Right answer for continuous freshness. Material complexity (~600–900 LoC), depends on `arc_swap` (already a small dep, no transitive bloat). The hard parts are: per-shard merge isolation (Phase B currently assumes it owns all shards), the version-naming scheme on disk, and ensuring the `Mmap` lifetime in `AccountView` actually outlives the Arc swap (the borrow checker should already enforce this, but worth a verification test). **Recommended as v2, after A is in.**

### 4.C — In-place mmap mutation

**Mechanism.** Quiesce the TCP accept loop. Wait for in-flight connections to drain. Re-open `shard_X.keys`/`.meta`/`.data` as `mmap_mut`. Merge incremental records in. Resume accept.

**Why rejected.**
- Reader pause is the killer: `bm-desh`'s stake scan takes 8 min. Pausing every N minutes for an apply that takes seconds is fine; pausing in the middle of an 8-min scan is not. Drop-the-connection-and-let-the-client-retry is a reasonable fallback for `get` but rebuilds the stake scan from scratch.
- `AccountView::data` borrows the mmap directly. An in-place rewrite is a torn-read under the borrow. We'd have to introduce per-request reference-counting, at which point we've reinvented the Arc-swap of (B) without the disk overhead but with worse failure modes.
- The "no disk overhead" win is real but small — apply touches a fraction of shards.

### 4.D — Overlay store (per-incremental mini-store)

**Mechanism.** Each incremental builds into its own 1025-file mini-store under `extracted_inc<n>/`. `SnapshotReader::get(pk)` walks overlays newest → oldest, falling back to base; `scan_by_owner` does a merge-sort across overlays' `owner_index` shards.

**Why rejected.**
- `get` cost scales linearly with overlay count: 1 binary search in base + 1 per overlay. With a polling cadence of 30 s and incrementals every 100 slots (~40 s), we'd accumulate one overlay per apply with no built-in compaction.
- `scan_by_owner` is worse: each owner-shard's entries are sorted within an overlay, but across overlays a merge is needed. The N+1-lookup pattern already noted in architecture §10 multiplies by overlay count.
- A "compact overlays into base" step is just (B) with extra steps.

(D) could work as a transient state between applies in a (B)-style design — but in (B) we just rebuild the affected shards directly, which is simpler.

### 4.E — Replace columnar store with `heed3` (LMDB)

**Mechanism.** Drop the 1025-file mmap layout. Put accounts in an LMDB env: `accounts: pubkey → AccountRecord`, secondary `owner_index: owner → Vec<pubkey>` (or a duplicate-keys database `(owner, pubkey) → ()`). Phase A becomes a stream of `put`s. Incremental apply is just more `put`s under a write txn.

**Properties.**
- **Reads:** LMDB readers run lock-free against a consistent MVCC snapshot held by `RoTxn`. `bm-desh`'s 8-min stake scan opens one `RoTxn` and the writer can update concurrently — no Arc-swap dance, no versioned files. This is the genuinely attractive property.
- **Writes:** single-writer. Phase A's current 1.96M accts/s falls to ~100k–300k accts/s under LMDB's B+tree (estimate, bulk-load mode). Build time goes from ~20 min to ~1–2 h.
- **Database size:** LMDB stores keys+values inline in B+tree pages. 1.14B accounts × (~32 K + ~200 V + B+tree overhead) ≈ 400–600 GiB. Map size must be declared up front; sizing too small panics, sizing too large reserves virtual address space but not disk. 1 TiB map is fine on 64-bit.
- **`scan_by_owner`:** with a duplicate-keys index `(owner, pubkey) → ()`, this is a prefix range scan — clean, fast, no N+1. Materially better than the current design.
- **Concurrency:** one writer at a time. Apply is serial. Reads are fully concurrent with writes (MVCC).

**Why rejected for `bm-snap`.**
- The build-time regression (5–10×) is bad. Phase A's 670 MB/s scatter has been carefully tuned; LMDB's bulk loader cannot match it. We'd be paying for a feature (MVCC) we can buy more cheaply with arc-swap.
- The dependency surface is acceptable (heed3 is a small pure-Rust wrapper over the LMDB C lib, ~150k lines of C compiled in). It does NOT pull in tokio, accounts-db, or anything that affects the workspace pin discipline.
- **But:** see §7 — this is the right answer for `bm-replay`'s mutable AccountStore, *not* for `bm-snap`'s read-mostly bootstrap store.

### 4.F — Replace columnar store with RocksDB

**Mechanism.** Same shape as (E) but with RocksDB's LSM tree and column families. Bootstrap uses `SstFileWriter` to build sorted sstables externally then `IngestExternalFile` to atomically add them — agave's accountsdb tiered storage uses this exact pattern.

**Properties.**
- **Reads:** snapshot-based MVCC (`db.snapshot()` + iterator), comparable to LMDB's `RoTxn`.
- **Writes:** much better than LMDB at high write throughput (LSM batching). Bulk-load via SST ingest is potentially competitive with our current Phase A — agave has measured 1.5–2 M accts/s with this path on similar hardware.
- **Compactions:** background, can stall p99 read latency. Tunable but adds operational surface.
- **Memory:** block cache + memtable + bloom filters. Typically 2–8 GiB resident for our scale.
- **Dependency weight:** the killer. `rocksdb` crate pulls a ~500k-line C++ library, ~3 min compile-from-scratch the first time, bumps `cargo check` time meaningfully, and breaks cross-compilation cleanly. This is the kind of dep our CLAUDE.md "verify before changing" rules push back hardest against.
- **`scan_by_owner`:** column-family `(owner, pubkey) → ()` with prefix iterator — same shape as LMDB, fast.

**Why rejected for `bm-snap`.** Same reason as (E): we'd be replacing a fast, tuned, read-mostly store to buy a feature (live updates) that arc-swap delivers cheaper. The dep weight is materially worse than heed3.

---

## 5. KV-engine evaluation summary

For the incremental-snapshot problem in `bm-snap`, neither heed3 nor RocksDB pulls its weight.

| concern | columnar + arc-swap (B) | heed3 (E) | RocksDB (F) |
|---|---|---|---|
| Build wall-clock (1.14B accts) | ~20 min (measured) | ~60–120 min (est.) | ~15–25 min (est., SST ingest) |
| Steady-state read p50 (`get`) | ~1 binary search in mmap, ~hundreds of ns warm | 5–7 page hops in B+tree | block cache hit, comparable; miss = bloom + sstable seek |
| `scan_by_owner` cost shape | partition_point + N×`get`s (architecture §10) | range scan, single iterator | range iterator on CF |
| MVCC for live apply | Arc swap + grace period | native (`RoTxn`) | native (`Snapshot`) |
| Apply complexity | per-shard re-merge | single write txn | batched put + flush |
| Disk size at rest | 608 GiB (measured) | 400–600 GiB (B+tree overhead) | ~400 GiB after compaction |
| Dependency footprint | none (own code) | +heed3 + LMDB C | +rocksdb + RocksDB C++ |
| Cross-compile / build time impact | none | minor | significant |

The columnar store wins on three axes that matter most for the snap server: build throughput, read latency, no new heavy deps. The KV engines win on MVCC, but arc-swap closes that gap without the other regressions.

**Where the KV engines do belong: §7.**

---

## 6. `bm-desh` requirements (interaction with each approach)

What `bm-desh` actually needs from the snap server:

- **One-shot calls at startup**: `GetInfo`, `GetAccounts([CLOCK_ID, EPOCH_SCHEDULE_ID])`, two `ScanByOwner` calls (stake, vote). These all complete during bootstrap and don't repeat.
- **Knowledge of effective `bank_slot`**: drives `filter.set_root(bank_slot)` and `filter.set_max_slot(bank_slot + 1024)`. Set once at startup, never updated.
- **No live re-reads**: once the leader schedule is built and TVU is bound, `bm-desh` is done talking to the snap server. The connection lifecycle is "open, fetch, close".

Implications:

- **For (A) bootstrap-only**: zero `bm-desh` change. `GetInfo` returns the incremental's `inc_slot` as `bank_slot`. Prefilter window is wider out of the box.
- **For (B) versioned-shards apply**: `bm-desh` still does its one-shot bootstrap. It doesn't see the live updates because it's not polling. *However*, the gap-narrowing benefit of (B) only kicks in if `bm-desh` re-bootstraps when started fresh — meaning (B)'s value is for the *next* `bm-desh` restart, not the currently-running one. For (B) to be useful to a running `bm-desh`, we'd need a "snap server advanced; recompute schedule" notification, which is its own feature (and crosses into NG1 territory).
- **For (C)/(D)**: same as (B) for bm-desh — bootstrap is one-shot regardless.
- **For (E)/(F)**: same as (B).

So `bm-desh` doesn't pull strongly on the approach choice. The strongest force from the desh side is for the *future* desh restart: every time desh restarts (operator action, crash, deploy), it should see a snap server whose `bank_slot` is as close to tip as possible. (A) ensures that at *snap* startup; (B) ensures it continuously.

There is one subtle wire concern: today `GetInfo` returns `(bank_slot, total_accounts)`. Under (B), `total_accounts` becomes a moving target — fine, the field is informational. `bank_slot` becoming a moving target between successive `GetInfo` calls is also fine because `bm-desh` only calls it once. If a future consumer cares about consistency across multiple calls, we'd add a monotonic apply-generation field and let the client pin.

---

## 7. `bm-replay` requirements (and why the KV engines belong here, not in `bm-snap`)

`bm-replay` is paused (see CLAUDE.md "Status of bm-replay" and memory `svm_direct_architecture.md` / `ms4_svm_driver.md`). When it ships, its shape is:

- **`src/state/store::AccountStore`**: mutable `Pubkey → AccountSharedData` map, currently `RwLock<HashMap<...>>`.
- **Bootstrap**: load initial state from the snap server (one-shot fetch, like `bm-desh` does for sysvars + stake + vote — but for *every* account, or at least every account a replayed transaction loads).
- **Per-transaction hot path**: `StoreCallback::load_account(pubkey)` reads from `AccountStore`; commit phase writes updated accounts back.
- **Per-slot cadence**: thousands of small reads and writes per slot.

The problem the `HashMap<Pubkey, AccountSharedData>` design has at mainnet scale:

```
1.14B accounts × ~200 B avg per account = ~230 GiB minimum
hashbrown overhead at 2³⁰ slots × ~32 B per slot = ~32 GiB just for the table
                                                              ─────
                                                             ~262 GiB
```

This is the same fundamental problem the *old* `SnapshotTable` had before the columnar rewrite (`bm-store-proposal.md` §2.2): full-RAM resident pubkey-keyed maps don't fit on commodity hardware. `bm-snap` solved it by going to a read-only mmap layout. `bm-replay` can't do that because it needs writes.

**This is exactly what heed3 or RocksDB is for.**

| concern | `bm-snap` | `bm-replay` |
|---|---|---|
| Read pattern | mostly bootstrap, then idle | sustained random reads at TPS rate |
| Write pattern | once at build, occasionally on incremental apply | every transaction commit |
| Working set | bounded (snapshot at one slot) | grows by all touched accounts since boot |
| Concurrency | many readers, one writer (rarely) | many readers, ideally many writers (parallel tx execution) |
| MVCC need | "nice to have" (arc-swap suffices) | **required** (read txns must see consistent state during tx execution) |
| Storage size constraint | ~600 GiB on disk, no RAM constraint | mutable working set has to fit on disk; RAM doesn't matter once paged |
| Best fit | bespoke columnar mmap (shipped) | LMDB (heed3) or RocksDB |

For `bm-replay` specifically:

- **heed3 (LMDB)** suits its single-writer model — agave-style transaction execution already serializes writable-account access via locks. The 100k–300k put/s write ceiling is more than enough for any realistic replay rate (mainnet does ~3–5k TPS; even at 100 writable accounts per tx that's 500k account-writes/s, in range).
- **RocksDB** wins if we ever want concurrent writers across slot batches. More headroom, more operational surface.

This is its own proposal and should not gate the incremental-snapshot work. But it materially changes the heed3 / RocksDB question's answer: **yes, we will need one of them — for `bm-replay`'s `AccountStore`, not for `bm-snap`'s server**.

Concrete consequence for this proposal: don't reach for E or F here even if they look attractive on the MVCC axis. Save the KV-engine dependency budget for `bm-replay`, where it pays for itself.

---

## 8. Recommendation

**Phase 1 (now): land (A) bootstrap-only.**

- `discover_incremental(full_slot)` — HEAD-probe `/incremental-snapshot.tar.bz2` per known RPC peer; parse `incremental-snapshot-<full_slot>-<inc_slot>-<hash>.tar.zst`; pick the largest `inc_slot` whose `full_slot` matches.
- `fetch` reused as-is.
- `unpack`: extend to accept `&[PathBuf]` and feed each archive's tar entries into the same scatter channel.
- Boot decision tree: if a local incremental exists for the resolved full, apply it; otherwise discover + fetch one.
- `bm-snap --re-use` semantics: if `extracted/bank_slot` exists, treat it as the full's bank_slot and look for the latest local-or-remote incremental matching it.

Expected outcome: bootstrap `bank_slot` moves from "snapshot age at download time" (~22 min cold + 20 min build = 42 min effective lag) to "latest incremental + 20 min build" (~10 min effective lag). Still doesn't close the gap completely with current bootstrap times, but a typical incremental is < 1 min behind tip when downloaded — so the dominant remaining cost is the 20-min merge, not snapshot freshness. Tackling phase-A disk bandwidth and phase-D shard skew (architecture §11.2) then becomes the next-largest lever.

**Phase 2 (later): land (B) versioned-shards apply, optional.**

Gated on a real "snap server stays up for days, must not go stale" requirement, which we don't have today. If `bm-desh` restarts often enough that bootstrap (A) is sufficient, we can defer (B) indefinitely.

**Phase 3 (independent, future): introduce heed3 or RocksDB inside `bm-replay`'s `AccountStore` rewire.** Out of scope for this proposal but called out so we don't accidentally adopt one at the wrong layer.

---

## 9. Sketch of the recommended design (Phase 1)

```mermaid
flowchart TD
    Start(["bm-snap main"]) --> S0{"extracted/bank_slot exists?"}
    S0 -->|"yes"| Local{"local incremental-snapshot-<bank_slot>-*<br/>in archives_dir?"}
    Local -->|"yes"| Reload["SnapshotReader::open<br/>(no merge needed, already applied at last shutdown)"]
    Local -->|"no"| GossipInc["GossipTable::connect<br/>discover_incremental(bank_slot)"]
    GossipInc -->|"found"| FetchInc["fetch incremental archive"]
    FetchInc --> UnpackInc["unpack incremental into existing scatter"]
    UnpackInc --> ReMerge["merge::finalize (rebuilds shards)"]
    ReMerge --> WriteSidecar["write bank_slot = inc_slot"]
    WriteSidecar --> Reload
    GossipInc -->|"none"| Reload

    S0 -->|"no"| Archive{"newest snapshot-*.tar.zst<br/>in archives_dir?"}
    Archive -->|"yes"| FetchIncMatching["discover_incremental(<full_slot from local>)"]
    Archive -->|"no"| Gossip["GossipTable::connect"]
    Gossip --> Discover["discover full + matching incremental"]
    Discover --> FetchBoth["fetch full, fetch incremental"]
    FetchBoth --> UnpackBoth["unpack(full); unpack(incremental)<br/>both feed same scatter channel"]
    FetchIncMatching --> FetchInc2["fetch incremental"]
    FetchInc2 --> UnpackOne["unpack(local full); unpack(incremental)"]
    UnpackBoth --> Merge["merge::finalize"]
    UnpackOne --> Merge
    Merge --> WriteSidecar2["write bank_slot = inc_slot"]
    WriteSidecar2 --> Reload
    Reload --> Bind["SnapshotServer::bind"]
    Bind --> Run["server.run"]
```

Key invariant: the sidecar file `extracted/bank_slot` always stores the **effective** slot — full's if no incremental applied, incremental's if one was. There is no separate "full_slot" sidecar in v1 because we don't yet need to apply multiple incrementals; if/when (B) lands, we add a `full_slot` sidecar and an `applied_inc_slot` sidecar separately.

API additions (all `pub(crate)` or `pub` re-exports as needed):

```rust
// discover.rs
pub(crate) fn discover_incremental(
    cluster_info: &Arc<ClusterInfo>,
    rpc_peers: &[(Pubkey, SocketAddr)],
    full_slot: Slot,
) -> anyhow::Result<Option<(Slot, Hash, Vec<(Pubkey, SocketAddr)>)>>;

// lib.rs
pub fn unpack_many(
    archives: &[PathBuf],
    extracted_dir: &Path,
    archives_keep: usize,
) -> anyhow::Result<SnapshotReader>;
```

`unpack` becomes a thin wrapper over `unpack_many(&[archive])`. The scatter consumer in `av::Store::run` stays unchanged — it doesn't care that records arrive from two tar walks instead of one.

`find_archive` extends with `find_incremental_archive(archives_dir, full_slot)` returning the newest local incremental for that full.

---

## 10. Open questions and decision asked

**Open questions:**

1. **Discovery via CRDS vs HEAD probe?** HEAD probe is symmetric with current code, ~50 LoC. CRDS `SnapshotHashes` parsing is richer but adds gossip-table coupling. Start with HEAD probe; revisit if continuous polling (B) lands.
2. **Cap on incremental age?** If the latest incremental is, say, > 2 h old, the full snapshot may have rotated underneath. Should `discover_incremental` fall back to "no incremental available, use full only"? Yes — recommend a sanity check `inc_slot < full_slot + max_age_slots`, log + skip if exceeded.
3. **What about `bm-desh`'s scan latency?** Orthogonal to this proposal but worth flagging — the 8-min stake `scan_by_owner` over the wire is its own bottleneck. Compression on the wire, or a "fetch only stake accounts changed since slot S" extension to the wire protocol, would address it. Not in scope here.
4. **Should incremental apply happen post-server (B) eventually?** Only if a real freshness requirement materializes that bootstrap doesn't satisfy. Defer.

**Decision asked:**

1. Approve **Phase 1 = approach A** (bootstrap-only, full + latest matching incremental, smallest diff).
2. Confirm **rejection of E/F** for `bm-snap`. Reserve heed3 / RocksDB choice for the eventual `bm-replay` `AccountStore` rewire.
3. Defer Phase 2 (approach B) until a continuous-freshness requirement is articulated.

---

## 11. References

- `docs/bm-store-architecture.md` — current columnar store design and §11 empirical timings.
- `docs/bm-store-proposal.md` — the design discussion that produced the current store; §2.2 covers the in-RAM index sizing argument relevant to bm-replay.
- `/Users/aniket/Projects/Solana/agave/gossip_to_accounts_pipeline.md` — agave's incremental snapshot production, CRDS `SnapshotHashes` advertisement, snapshot loader.
- `lib/snapshot/src/discover.rs` — current full-snapshot HEAD-probe pattern.
- `lib/snapshot/src/{unpack,av,merge}.rs` — Phase A / B / C / D pipeline that an incremental's accounts ride through unchanged.
- `lib/wire/src/snapshot.rs` — wire-protocol contract; `GetInfo` is the natural surface for any future "applied incremental slot" field.
- Memory: `svm_direct_architecture.md`, `ms4_svm_driver.md` — `bm-replay`'s `AccountStore` shape and why it needs a KV engine.
