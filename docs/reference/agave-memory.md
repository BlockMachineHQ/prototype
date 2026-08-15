# Agave validator — RAM footprint analysis

**Subject:** Where agave's ~200–500GB of resident memory actually goes on mainnet, and what BlockMachine's replay process can skip by construction.

**Scope:** mainnet steady-state. Numbers are order-of-magnitude. Cites are against the agave tree at `/Users/aniket/Projects/Solana/agave` (release-tracking branch); file:line will drift across releases but the structural costs are stable.

> **Stale bm-specific framing (preserved):** this note predates the consolidation
> into a single `bm` binary — the `bm-desh` / `bm-snap` / "future bm-replay" names
> no longer exist, and the shipped replayer is a **full linear replayer** over an
> `OverlayStore` + mmap base/delta store, not the watched-tx-filtered "Mode B" model in §12–13.
> The agave-side RAM analysis (the substance of this doc) is unaffected.

## TL;DR

| Configuration | RAM | Why |
|---|---|---|
| Vanilla validator (no secondary indexes, no plugins) | **~130–240GB** | AccountsIndex + AppendVec page cache dominate |
| RPC node (`--account-index program-id spl-token-mint spl-token-owner`) | **~250–500GB** | Secondary indexes add 30–60GB; geyser buffers add another 5–50GB |
| BlockMachine replay (`bm-desh` / future `bm-replay`) | **~3–7GB** | No AccountsIndex, no Bank, no blockstore, filter-scoped JIT cache |

The single dominant line item is the **in-RAM `AccountsIndex` over ~500M mainnet accounts** (~50–60GB primary, +30–60GB if secondary indexes are enabled). Everything else is a fraction of that.

---

## 1. AccountsDb — the index that eats half the box

**File:** `accounts-db/src/accounts_index.rs`

`AccountsIndex<T, U>` (line 230) is a `Pubkey → SlotList<AccountInfo>` map kept fully in RAM by default. Two design choices set the cost floor:

- **`AccountInfo` is 8 bytes** (`accounts-db/src/account_info.rs:83`) — packed `(store_id: u32, packed_offset_and_flags: u32)`. The actual `AccountSharedData` lives in the mmap'd AppendVec; the index only stores the pointer.
- **`SlotList` is `Vec<(Slot, AccountInfo)>`** — 16 bytes per slot entry. Most pubkeys carry 1–3 entries until the cleaner runs.

Per-entry math (one pubkey):

```
32 B  pubkey key
24 B  Vec header (ptr/len/cap)
16 B  × ~2 slot entries (until cleanup)
~16 B  HashMap bucket / RwLock / wrapper overhead
──────
~88 B / pubkey, realistic ~80–120 B with allocator slack
```

At ~500M mainnet accounts: **~50–60GB primary index**.

### 1.1 Disk-backed bucket option

`accounts-db/src/in_mem_accounts_index.rs` plus the bucket map allows the index to spill to mmap'd disk buckets when `accounts_index_config.index_limit_mb` is set. Mainnet operators sometimes run a hybrid (hot in RAM, cold on NVMe) to fit on 256GB boxes. Trade-off: cold lookups go from ~ns to ~µs.

### 1.2 Secondary indexes

`accounts-db/src/accounts_index.rs:233`:

```rust
program_id_index:        SecondaryIndex<RwLockSecondaryIndexEntry>,
spl_token_mint_index:    SecondaryIndex<RwLockSecondaryIndexEntry>,
spl_token_owner_index:   SecondaryIndex<RwLockSecondaryIndexEntry>,
```

Each is a `key → HashSet<Pubkey>` reverse lookup. Enabled only with `--account-index` flags; RPC nodes turn them on to serve `getProgramAccounts` and the SPL Token RPC endpoints.

Rough sizes on mainnet:

| Index | Approx entries | Memory |
|---|---|---|
| `program_id_index` | ~10k programs, but SPL Token alone owns ~50M+ accounts → 50M entries in that bucket | **15–25GB** |
| `spl_token_mint_index` | ~5M mints, each pointing to N token accounts | **10–20GB** |
| `spl_token_owner_index` | ~10–20M owners | **10–20GB** |

All three enabled: **~30–60GB extra**. This is the line that separates "validator RAM" from "RPC RAM."

### 1.3 AccountStorage (AppendVecs)

**File:** `accounts-db/src/append_vec.rs:158`, `accounts-db/src/account_storage_entry.rs:21`

`AccountsDb.storage` is `HashMap<Slot, Vec<Arc<AccountStorageEntry>>>`. Each `AccountStorageEntry` wraps an `AppendVec` — a memory-mapped append-only file (one per slot per account-path).

- On-disk size: **~50–100GB** for current mainnet state.
- Resident set: whatever the kernel page cache decides. Hot accounts stay in, cold pages out. No app-level cache logic — agave deliberately delegates to the kernel.
- Realistic resident: **~30–80GB** on a warm validator.

This is "free-ish" in the sense that it can't malloc-OOM the process — Linux just pages out under pressure. But it does count against the box.

### 1.4 Accounts write cache

`AccountsDb.accounts_cache` (`accounts-db/src/accounts_cache.rs`) is the in-memory staging area for accounts written by the current/recent banks before they're flushed to AppendVecs by `AccountsBackgroundService`.

Sized by the flush policy in `runtime/src/accounts_background_service.rs` (`CLEAN_INTERVAL = 50s`, `INTERVAL_MS = 100ms`). On mainnet steady-state: **5–20GB**.

---

## 2. BankForks and Bank-internal caches

**File:** `runtime/src/bank_forks.rs:76`

```rust
pub struct BankForks {
    banks: HashMap<Slot, BankWithScheduler>,
    descendants: HashMap<Slot, HashSet<Slot>>,
    ...
}
```

One `Bank` per unrooted slot. Tower BFT prunes losing forks via `set_root()`; in steady-state mainnet, ~30–50 banks live simultaneously (root + immediate descendants).

Each `Bank` carries:

- **Blockhash queue** (`MAX_RECENT_BLOCKHASHES = 300`) — small.
- **Sysvar cache** — Clock, EpochSchedule, Rent, Fees, etc. Few KB.
- **Builtin programs** registry — pointers; small.
- **Feature set** — bitset; small.
- **Vote accounts cache** — `VoteAccountsHashMap`. ~3k–5k validators × ~4KB vote account = **~20MB**.
- **Stake cache** — stake delegations indexed by voter. ~hundreds of MB on mainnet.
- **Rent collector**, status cache reference, etc.

Per-bank: **~50–200MB**. Across ~30 live banks (with Arc-sharing of the static-ish bits): **~5–10GB combined**.

---

## 3. StatusCache — signature dedup

**File:** `runtime/src/status_cache.rs:24`

```rust
const MAX_ROOT_ENTRIES: usize = MAX_RECENT_BLOCKHASHES; // 300
```

Keeps `(signature, slot, result)` tuples across the last 300 rooted slots. At ~50k–200k txs/slot:

```
300 slots × 100k txs/slot × ~100B per entry  =  3GB
```

Range: **3–6GB**. Second-biggest single thing after the index. Operators sometimes forget about this and are surprised when "just signature dedup" eats multi-GB.

---

## 4. BPF program cache (JIT'd)

`LoadedProgramsCache` / `ProgramCache` holds JIT-compiled BPF programs. Each compiled program is **5–50MB of native code** (depending on program size and the rbpf JIT's expansion factor).

Default cache holds **~200–500 entries** with LFU eviction. Steady-state mainnet: **~5–15GB**.

The "cache miss" cost is real — recompiling a complex program is in the high-ms range — so operators rarely shrink this below default.

---

## 5. Blockstore (RocksDB)

**Column families:** `data_shred_cf`, `code_shred_cf`, slot meta, blocktime, transaction status, address-signatures, etc.

RocksDB memory:

- **Block cache:** configurable, commonly **20–30GB** (set via `--rocksdb-fifo-shred-storage-size` and related). Stores recently-read SSTable blocks.
- **Memtables:** active write buffers, typically **~1–2GB**.
- **Bloom filters + index blocks:** **~1–3GB** for a multi-TB blockstore.
- **SSTable mmap:** RocksDB also mmaps tables, adding to OS page cache pressure (separate from the block cache).

Total RocksDB resident: **~20–35GB** for a validator with default ledger retention.

---

## 6. Pipeline buffers — TPU / TVU / banking / replay

### 6.1 TVU (shred ingest)

**File:** `turbine/src/shred_fetch_stage.rs:52`

```rust
const SHRED_FETCH_CHANNEL_SIZE: usize = 1024 * 64;  // 64k packet batches
```

Per-packet-batch: up to ~64 packets × ~1280B = ~80KB. Worst-case queue depth: 64k × 80KB = **~5GB peak**. Backpressure keeps steady-state well under that — typically **a few hundred MB**.

- `ReedSolomonCache` (`accounts-db`-adjacent in turbine): 128 entries, small.
- Sigverify LRU (`turbine/src/sigverify_shreds.rs:16`): `LruCache<(Signature, Pubkey, Hash), ()>` — ~64k entries × ~80B = **~5MB**.
- `ShredDeduper`: dual `Deduper` over common header + `(ShredId, dup_count)`. Bounded Bloom-style; **~tens of MB**.

### 6.2 Banking stage (TPU)

Packet forwarders, sigverify queues, write-lock tracking, leader-bank state. **~1–3GB**.

### 6.3 Replay stage

Entry buffers, slot-processing queues, fork-choice tracking. **~1–2GB**.

### 6.4 Repair

Outstanding repair requests, last-known-slot maps, repair peer ranking. **~few hundred MB**.

Combined pipeline working set: **~5–10GB steady-state**.

---

## 7. Gossip — smaller than reputation suggests

**File:** `gossip/src/cluster_info.rs:127`

```rust
const CRDS_UNIQUE_PUBKEY_CAPACITY: usize = 8192;
```

`gossip/src/protocol.rs:23`: `MAX_CRDS_OBJECT_SIZE = 928` bytes.

These constants do **not** imply an `8192 × 928 B` table bound.
`CRDS_UNIQUE_PUBKEY_CAPACITY` limits unique pubkeys, while one pubkey can own
multiple indexed vote, epoch-slot, duplicate-shred, and other values;
`MAX_CRDS_OBJECT_SIZE` is a serialized-object limit, not an in-memory allocation
size. Secondary indices (`nodes`, `votes`, `epoch_slots`, `duplicate_shreds`,
`entries`, `records`, `purged`) and the inbound packet buffer add further
overhead. Treat CRDS memory as a measured runtime quantity; deriving a hard byte
cap from these two constants is incorrect.

> **Resolved/obsolete bm action:** the former "CRDS keeps growing ~140MB/min"
> diagnosis was never isolated to CRDS and is not a current CRDS-memory claim.
> The remaining wording in `../design/fast-catchup-bootstrap.md` is preserved
> only as historical bootstrap discussion. It must not be read as an open action,
> as evidence of unbounded current growth, or as proof of a 7.6 MB hard cap.

---

## 8. Geyser plugins

Highly variable, depending on what's loaded and how the plugin handles backpressure.

`runtime/src/bank.rs` calls `AccountsUpdateNotifier::notify_account_update()` **synchronously** on the banking thread — the plugin author decides whether to queue, drop, or block. A Yellowstone gRPC plugin streaming all accounts to thousands of subscribers can buffer **10–50GB** of pending updates if subscribers fall behind.

This is the most operator-dependent line item. Validators with no plugin: **0GB**. RPC nodes streaming Yellowstone: **5–50GB**.

---

## 9. Snapshot generation buffers

`AccountsBackgroundService` flushes the accounts cache, runs clean + shrink, and assembles a `SnapshotPackage` for the packager thread (`core/src/snapshot_packager_service.rs:50`). The packager tars + zstd's to disk on a separate thread.

Working memory during snapshot creation: **~5–10GB** peak, transient. Doesn't add to steady-state.

---

## 10. Misc

- **Allocator overhead / thread stacks:** ~50–100 threads × 2MB default stack = 100–200MB. Plus jemalloc/tcmalloc slack: **~2–5GB**.
- **Compute budget tracking, vote tower, fork choice:** small (<500MB combined).
- **TLS / QUIC connection state for TPU + repair:** thousands of connections × small per-connection state = **~500MB–1GB**.

---

## 11. Roll-up

### Vanilla validator (no `--account-index`, no plugins)

| Bucket | Low | High |
|---|---|---|
| AccountsIndex (primary) | 50 | 60 |
| AppendVec page cache (resident) | 30 | 80 |
| Accounts write cache | 5 | 20 |
| BankForks (~30 live banks) | 5 | 10 |
| StatusCache (sig dedup, 300 slots) | 3 | 6 |
| BPF program cache (JIT) | 5 | 15 |
| Blockstore (RocksDB block cache + index + memtables) | 20 | 35 |
| Pipeline (TVU + banking + replay + repair) | 5 | 10 |
| Gossip + CRDS | 0.2 | 0.5 |
| Allocator / thread stacks / misc | 5 | 10 |
| **Total (GB)** | **~130** | **~250** |

### RPC node (`--account-index program-id spl-token-mint spl-token-owner`)

Add to the validator total:

| Bucket | Low | High |
|---|---|---|
| Secondary indexes (program_id + 2× SPL Token) | 30 | 60 |
| Geyser plugin buffers (if Yellowstone or similar) | 5 | 50 |
| **Extra (GB)** | **~35** | **~110** |
| **RPC total (GB)** | **~250** | **~500** |

The commonly-cited "560GB" sizing tracks an RPC node with all secondary indexes and an active geyser stream. Pure validators are typically provisioned for 256GB; the headroom above 250GB is for snapshot generation spikes and to keep the AccountsIndex from forcing the disk-backed bucket path.

---

## 12. What BlockMachine replay deletes by construction

The whole reason `bm-desh` / future `bm-replay` lands in single-digit GB is that we throw out the dominant cost centers, not because we're tighter on the same ones.

| Agave bucket | Size | BlockMachine equivalent |
|---|---|---|
| AccountsIndex (primary) | 50–60GB | **None.** `AccountStore` holds only watched-tx-touched accounts (<1GB). |
| Secondary indexes | 30–60GB | **None.** Never built. |
| AppendVec page cache | 30–80GB | **Bounded by bm's mmap base access pattern and the host page cache.** The retired standalone cache did not own replay's extracted base. |
| Accounts write cache | 5–20GB | **None.** No flush pipeline; in-memory writes are the durable form. |
| BankForks + Bank caches | 5–10GB | **None.** No Bank, no fork tracking. `SingleForkGraph` returns `Unknown`. |
| StatusCache (sig dedup) | 3–6GB | **None.** We sigverify shreds (small LRU) but don't dedup banked txs. |
| Blockstore (RocksDB) | 20–35GB | **None.** Shreds are decoded → entries → executed → discarded. |
| BPF program cache | 5–15GB | **Filter-scoped: ~0.2–0.8GB.** Only programs invoked by watched txs. |
| Pipeline buffers | 5–10GB | **~0.3–0.5GB.** Same shape (sigverify → FEC → entries), smaller channels. |
| Gossip CRDS | 0.2–0.5GB | **~0.1–0.3GB.** Same protocol, smaller working set. |
| Geyser plugin | 0–50GB | **N/A for replay.** Future gRPC binary will pay its own buffer cost. |

What we **do still pay**, scaled by chain activity since snapshot:

- `AccountStore` (watched-tx touched accounts): **<1GB** for a 5-pool filter.
- Dirty-write set (HashSet<Pubkey> of every account written since S, used to gate lazy-fetch safety): **1–3GB per epoch**. This is the only monotonically-growing bucket and sets the re-snapshot cadence.
- Decoded entry channel + JIT cache + leader schedule + misc: **~1–2GB**.

**Replay-process total: 3–7GB.** Roughly **1/30 to 1/50 of an agave validator**, dominated by the structural deletions above rather than by any tightness in our own code.

---

## 13. Levers that move the BlockMachine number

In rough order of impact:

1. **Keep or drop the dirty-write set.** Keep → safe Mode B, 3–7GB. Drop → closed-system Mode B with documented divergence cases, 1–2GB. This is the biggest single decision.
2. **Re-snapshot cadence.** Every few hours holds the dirty set under 1GB; full-epoch runs reach 3GB. Cheap lever if reset is cheap.
3. **Filter scope.** A 5-pool CLOB filter vs. a 50-program "watch all DEXes" filter changes the JIT cache (0.2GB → 1GB) and the `AccountStore` (0.05GB → 1GB+). Not the dominant cost but observable.
4. **Snapshot-base residency.** bm maps the extracted append-vec base directly; workload locality and kernel reclaim determine resident pages. The retired `bm-snap` experiment is not part of this memory boundary.

The structural choice that wasn't a lever, just a decision: **no Bank, no AccountsDb, no blockstore**. That's where 80% of agave's RAM lives, and we don't pay any of it.
