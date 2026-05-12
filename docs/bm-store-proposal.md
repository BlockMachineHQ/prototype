# BlockMachine — owned snapshot store (`bm-store`)

**Subject:** Replace the in-RAM `SnapshotTable` over agave-owned append-vec files with an on-disk format BlockMachine owns end-to-end.

**Status:** proposal, no code yet. Awaiting design approval before Phase 1.

**Author:** —

**Revision history:**
- v1 — initial draft.
- v2 (2026-05-12) — incorporated review feedback: committed to two-pass transcode (eliminates ~130 GiB shard-data waste), reordered record fields for u64 alignment, per-thread per-shard pending files (no second mutex), per-thread per-shard data buffers (lock contention ~1000× lower), `meta.bin` adds `format_crc32`, Phase 2.5 added (mainnet subset), §7.3 disk math reworked with lockstep deletion proof, ulimit deployment requirement documented, §8.1 callback shape resolved against pinned agave source.
- v3 (2026-05-12) — §2.3 gains an empirical confirmation: live `bm-snap --re-use` on a 31 GiB + 16 GiB-swap Hetzner box reproduces the predicted swap-thrash failure mode (RES 30 GiB, swap 68 % used, vda write 319–581 MiB/s, sustained CPU iowait 21–48 %). Settles the "could we just add a swap file?" question empirically.

**Scope:** `lib/snapshot/`, new `lib/store/`, and the `bm-snap` binary. No wire-protocol changes — `bm-desh` and `lib/wire/src/snapshot.rs` are unaffected.

**Driven by:** two problems that share a single fix —
1. `solana_accounts_db::AppendVec` deletes its underlying file when dropped, breaking any post-build re-open path.
2. A fully-RAM-resident pubkey index doesn't fit on commodity (32 GiB) hardware at mainnet scale.

---

## TL;DR

Build a new on-disk store layer (`lib/store/`) that ingests agave-format append-vecs in two passes (metadata scan → data extraction), writes BlockMachine's own format, and lets the append-vecs delete. Serving runs entirely against mmap'd `bm-store/` files. Heap RSS during build drops from >87 GiB to ~30 GiB peak; heap RSS during serve drops from ~49 GiB to under 1 GiB; the LRU re-open path (silently broken today) goes away.

| | current | with `bm-store` |
|---|---|---|
| Build peak heap RSS | ~87 GiB (sharded winners) | ~30 GiB (dominated by `winners_by_file`, §5.3.3) |
| Resident heap after build | ~49 GiB (`pk_index` dominant) | <1 GiB (mmap'd indexes are kernel page cache, not heap) |
| Disk peak during build | ~470 GiB (extracted only) | ~508 GiB (lockstep AV delete, §7.3) |
| Final `bm-store/` size | n/a (in-RAM) | ~378 GiB (two-pass writes only winners, no compaction debt) |
| Survives AppendVec drop | ❌ files unlinked, LRU dead | ✅ no AV dependency at serve |
| 31 GiB box | ❌ OOM during build | ✅ fits build and serve |
| `bm-desh` wire compat | — | unchanged |
| Deployment delta | — | `ulimit -n ≥ 500k` (§7.4) |
| Code size | ~315 LoC (`table.rs`) | ~+800 LoC new, `table.rs` removed |

---

## 1. Background

This section is for reviewers without prior context on the BlockMachine prototype. Skip if you've read `CLAUDE.md`.

### 1.1 The workspace

BlockMachine is a Rust workspace prototyping a Solana data-plane substrate. Two binaries today:

- **`bm-snap`** — joins gossip, downloads + extracts a Solana mainnet snapshot, builds a `Pubkey → AccountSharedData` lookup over the extracted append-vec files, serves it over a hand-rolled TCP wire protocol.
- **`bm-desh`** — joins gossip, fetches sysvars + stake/vote accounts from a running `bm-snap` (over the wire protocol), builds a leader schedule, advertises a TVU socket, and runs verified shred ingest → FEC → entries.

`bm-snap` is the only producer; `bm-desh` is the only consumer today. A future paused `bm-replay` consumer is documented but out of scope.

### 1.2 What an append-vec is

The Solana validator (`agave`) stores accounts in **append-vec** files under `accounts/<slot>.<id>`. Each file holds many account records, written in append-only fashion as the validator flushes the accounts cache. A snapshot tarball ships all the append-vec files for a frozen bank slot plus a manifest. The crate `solana-accounts-db` provides `AppendVec` for reading these files.

`AppendVec` was designed to live inside a validator that owns and rewrites its `accounts/` directory continuously. Several of its lifecycle behaviors (notably: delete-on-drop) reflect that assumption.

### 1.3 Current build flow

`bm-snap`'s main does:

1. **Download** — `bm_snapshot::fetch` streams `snapshot-<slot>-<hash>.tar.zst` from a mainnet RPC peer.
2. **Unpack** — `bm_snapshot::unpack` 2-thread tar/zstd extraction into `<ledger_dir>/extracted/`.
3. **Build** — `bm_snapshot::table::SnapshotTable::build` opens every `accounts/<slot>.<id>` via `AppendVec::new_from_file`, scans for `(pubkey, owner, offset)`, reduces across all files (last-write-wins on `(slot, id, offset)`), materializes a HashMap-based pubkey index and an owner index in RAM. The mmap'd `AppendVec`s are kept alive in an LRU keyed by `file_id`.
4. **Serve** — `bm_snapshot::SnapshotServer::run` accepts TCP connections, handles three request kinds (`GetInfo` / `GetAccounts` / `ScanByOwner`).

Steps 3 and 4 are the parts this proposal rewrites.

### 1.4 Snapshot scale today (mainnet)

| quantity | observed / estimated |
|---|---|
| extracted size | ~470 GiB |
| append-vec files (`accounts/<slot>.<id>`) | ~420k (observed: `append_vecs=420918` from a recent build log) |
| unique accounts | ~450–500M (estimated; agave-published metrics) |
| total scanned (incl. duplicates) | ~1.3× unique = ~600M (estimated) |

The 31 GiB host this needs to fit on is a Hetzner-class box: `vda4` SSD, 12 cores at 2.30 GHz, 31.3 GiB RAM, 0 swap, ~600 GiB free disk after extraction.

---

## 2. Problem

### 2.1 AppendVec deletes its files on drop

**Citation** (`solana-accounts-db 4.0.0-beta.7`, file `src/append_vec.rs`):

- Field `remove_file_on_drop: AtomicBool` at line 175.
- Defaulted to `true` in `new_from_file_info_unchecked` (line 474), the constructor reached by both `new_from_file` (line 397) and `new_for_startup` (line 417).
- `Drop` impl at lines 201–231 calls `std::fs::remove_file(&self.path)` whenever the flag is `true`.
- The only setter that toggles the flag to `false` is `pub(crate) fn reopen_as_readonly_file_io` (line 349). It is not part of the public API.

Today's `lib/snapshot/src/table.rs:136-148`:

```rust
let scanned: Vec<Vec<(Pubkey, Pubkey, usize)>> = paths
    .par_iter()
    .map(|(path, size)| -> anyhow::Result<...> {
        let (av, num_accounts) = AppendVec::new_from_file(path, *size, ...)?;
        let mut acc = Vec::with_capacity(num_accounts);
        av.scan_accounts_without_data(|offset, info| { ... })?;
        Ok(acc)
    })
    .collect::<...>()?;
```

Each `av` opens a file, scans, and drops at the end of the closure. With `remove_file_on_drop = true` (the default), the file is unlinked. By the time `SnapshotTable::build` returns, every `accounts/<slot>.<id>` is gone.

The LRU re-open path at line 296–313 is therefore dead: `AppendVec::new_from_file(path, ...)` on the first `get` or `scan_by_owner` call will fail with `No such file or directory`. The current code "works" today only because it has not yet completed a full mainnet build (it OOMs first; see §2.2). A successful build on a larger machine would surface this bug immediately on first serve.

There is no public escape. Options considered and rejected — see §4.

### 2.2 The in-RAM index doesn't fit on a 31 GiB box

Observed: on a 31 GiB host, `bm-snap` was killed by the OOM-killer during `SnapshotTable::build` Phase 1. The build log ended at:

```
17:30:19  extract done files=420921 mb=470017
17:30:19  snapshot bank slot identified bank_slot=419008463
17:30:24  bm_snapshot::table: scanning append vecs append_vecs=420918
[killed; bm-snap at 30.7 GiB resident, MEM 97.8%, SWAP 0%]
```

The kill happened during the parallel scan at `table.rs:136-149`, before any of `winners` / `pk_index` / `entries` had been allocated. We never reached Phase 2/3.

#### Why the resident set doesn't fit even if Phase 1 did

hashbrown's `HashMap` allocates a table sized to `next_pow2(ceil(N × 8/7))` slots and resizes when load crosses 87.5%. At mainnet's ~470M unique pubkeys we sit 0.05% past the 2²⁹ threshold (469.76M items), forcing 2³⁰ = 1.074B slots.

| structure | per-slot bytes | slots | sizes |
|---|---|---|---|
| `pk_index: HashMap<Pubkey, u32>` | 37 (32 K + 4 V + 1 ctrl) | 2³⁰ = 1.074B | **~40 GiB** |
| `entries: Vec<(u32, usize)>` | 16 (4 + 4 pad + 8) | 470M | ~7.5 GiB |
| `owner_index: HashMap<Pubkey, Vec<u32>>` | varies | ≤500 owners, 470M u32 total | ~1.9 GiB |
| **resident total** | | | **~49 GiB** |

`pk_index` alone exceeds the box's RAM. The 32-byte `Pubkey` key is the dominant cost; hashbrown's next-pow2 sizing approximately doubles the bytes vs. a 1.14× load (the lucky case where N lands just *before* a threshold instead of just after).

#### Why the transient peak is even larger

Phase 1 (parallel scan): `Vec<Vec<(Pubkey, Pubkey, usize)>>` materializes all per-file scan results before any reduce can drop them. 600M raw entries × 72 B = **~43 GiB**.

Phase 2 (reduce): a global `winners: HashMap<Pubkey, (Slot, u64, Pubkey, u32, usize)>` is built. With a 97 B/slot entry and the same 2³⁰ table, that's **~104 GiB**.

`scanned` and `winners` co-exist during the reduce: peak transient **~143 GiB**.

#### After the memory reductions just landed

A streaming sharded fold (committed) eliminates `scanned` and trims the winner value from 64 B → 48 B. New transient peak: **~87 GiB** (256 mutex-protected `HashMap` shards, each at ~340 MiB). Still over 31 GiB. The resident floor of ~49 GiB is unchanged because `pk_index`'s 32-byte keys dominate.

### 2.3 Why swap doesn't rescue this

Phase 1+2's transient memory is HashMap-shaped: every account hashed routes to a pseudo-random shard, every shard is touched every few hundred scanned accounts. There is no working set the kernel can identify as "cold" and page out without immediately needing it back.

Numerical estimate of thrash if swap activates during Phase 1+2:

```
total writes (incl. duplicates):    ~600M
pages over the 87 GiB sharded winners: ~22M (4 KiB each)
RAM headroom for winners:           ~7M pages on a 31 GiB box
fraction of writes that hit a swapped page (uniform): ~75%
swap-in latency on NVMe:            ~100 µs/page

≈ 600M × 0.75 × 100 µs ≈ 14 hours
```

On any non-NVMe disk, multiply by 50–100×. Build effectively never finishes. Adding swap as a small cushion (~16 GiB) does not absorb the pressure either — measured directly below.

#### Empirical confirmation on a 16 GiB swap box (2026-05-12)

After the §2.2 zero-swap OOM, the obvious "just add a swap file" hypothesis was tested directly. A 16 GiB swap file was added to the same 31.3 GiB Hetzner host and `bm-snap --re-use` was re-run against the previously-extracted snapshot at `bank_slot=419008463`. The process logged

```
bm_snapshot::table: scanning append_vecs append_vecs=332656 bank_slot=419008463
```

and entered the parallel scan at `table.rs:136-149`. Two `glances` samples ~15 s apart, both well into Phase 1, well before any reduce:

| metric | sample 1 | sample 2 |
|---|---|---|
| `bm-snap` RES | 30.4 GiB | 30.3 GiB |
| MEM total used | 99.7 % | 99.2 % |
| swap used | 10.9 / 16.0 GiB (68 %) | 6.91 / 16.0 GiB (43 %) |
| vda read | 171 MiB/s | 130 MiB/s |
| vda write | 319 MiB/s | 581 MiB/s |
| CPU iowait | 34.2 % | 21.0 % |
| process CPU | 188 % | 390 % |

The sustained hundreds-of-MiB/s write column is the kernel paging anonymous Phase-1 state (`scanned: Vec<Vec<(Pubkey, Pubkey, usize)>>` shards) out to swap; the read column is the same pages — plus evicted AV page-cache pages — being faulted back in as the next `par_iter` worker touches a previously-evicted region. This is exactly the "no working set the kernel can identify as cold" pattern predicted by the math above: the scan is uniform random over the address space of the in-flight scanned vec, so every fault is a true miss. `glances` raised `CRITICAL on CPU_IOWAIT (Min:36.1 Mean:43.4 Max:48.1)` earlier in the run and held an ongoing `MEM (Min:70.7 Mean:96.5 Max:99.7)` alert for the duration.

Two things this confirms:

1. **Phase 1 alone exhausts the box.** RES is already 30 GiB before any of `winners` / `pk_index` / `entries` are allocated. The 31 GiB ceiling is hit by the parallel scan's transient `scanned` vec, not by the resident HashMap predicted in §2.2. With 16 GiB of swap the process stays alive instead of getting OOM-killed, but it does not progress.
2. **Swap converts an OOM into an IO-bound wedge, not into a working build.** Process CPU oscillates between 188 % and 390 % out of 1200 % available — the rest is waiting on swap-fault round-trips. There is no version of this where Phase 2 (the ~87 GiB sharded-winners peak) starts, because Phase 1 never drains.

Adding more swap doesn't change the conclusion: the failure is not pressure that swap can shape, it's a working set that exceeds RAM. Only owning the on-disk format (this proposal) collapses the working set below RAM.

### 2.4 The two problems share a solution

- Anything that keeps depending on `AppendVec` lifecycle inherits §2.1.
- Anything that keeps `pk_index` fully resident hits §2.2.
- Owning the on-disk format ends both: agave is free to delete its files because we no longer need them post-build, and the pubkey index lives mmap'd with bounded RSS.

---

## 3. Goals and non-goals

### Goals

- **G1.** `bm-snap` builds and serves a mainnet snapshot on a 31 GiB box without swap.
- **G2.** No dependency on `AppendVec` lifecycle at serve time.
- **G3.** `bm-desh`'s wire-level behavior is unchanged. `lib/wire/src/snapshot.rs` is untouched.
- **G4.** The current `SnapshotTable` API surface (`get`, `scan_by_owner`, `get_info`, `bank_slot`, `len`) is preserved.
- **G5.** Each input append-vec is *opened* exactly once. The two-pass transcode reads from it twice (metadata in Pass 1, winners-only data in Pass 2) without closing in between; the file deletes only after Pass 2 has flushed all its winners.

### Non-goals

- **NG1.** Bit-for-bit equivalence with agave's snapshot loader. Last-write-wins semantics preserved; bank-hash verification is not.
- **NG2.** Incremental snapshot deltas.
- **NG3.** Validator-grade durability. `bm-store/` is a derived artifact; loss of it means re-extract from the original `.tar.zst` (or re-download).
- **NG4.** A new wire protocol.
- **NG5.** Mid-serve mutability. `bm-store/` is read-only after the rename that finalizes a build.

---

## 4. Alternatives considered

### 4.1 Bigger RAM box (Hetzner AX102 with 128 GiB)

**Cost:** ~€80/month, no code change.

**Rejected because:** it moves cost from labor to ops indefinitely, and mainnet account growth pushes the resident set past 64 GiB within months. The fix would need to land eventually anyway. Also doesn't solve §2.1 — a 128 GiB box's first successful build would still hit the delete-on-drop bug.

### 4.2 Fork `solana-accounts-db` to expose `remove_file_on_drop`

Add a `pub fn set_remove_file_on_drop(&self, value: bool)` and call it from us.

**Rejected because:** the agave dep is pinned at `=4.0.0-beta.7` (`Cargo.toml` comment block) precisely to avoid divergence. A fork is a perpetual maintenance tax: every beta bump in mainnet's release cycle (every ~6 weeks) drags us into a rebase. Doesn't solve §2.2.

### 4.3 Hardlink shuffle to keep files alive

Before opening, `hard_link(path, safe_dir.join(...))` so the inode survives `AppendVec::Drop`'s `remove_file` (which only unlinks the original path). At serve time, hardlink again to a fresh path before opening.

**Rejected because:** every serve-time open repeats the hardlink dance, gross filesystem churn for what should be a hot path. Doesn't solve §2.2. Couples our serve performance to the cost of `hard_link(2)` syscalls.

### 4.4 Off-the-shelf KV store (sled / lmdb / rocksdb)

Use an embedded KV for `pubkey → AccountSharedData` and `owner → [pubkey]`.

**Rejected because:**
- `sled`: pre-1.0, performance unpredictable at 470M keys, MVCC overhead we don't need.
- `lmdb`: B-tree with a writer lock; bulk-load of 470M keys takes hours.
- `rocksdb`: ~2 GiB of LSM-tree write buffers + bloom filters during load; pulls a C++ dep and adds 30 MB to the binary; tuning for write-once / read-many is non-trivial.

All three are over-engineered for a write-once / read-many / bounded-key-size workload. We can ship a flat-file format in less code than the wrapper around any of them.

### 4.5 No full index — scan-on-demand

Build only `owner_index` for stake + vote (the only owners `bm-desh` queries). Drop `pk_index` entirely. Lookups by arbitrary pubkey become a linear scan.

**Rejected because:** the future `bm-replay` consumer needs arbitrary `get(pubkey)` for SVM execution. Designing the store around today's narrow consumer locks out the documented next consumer. The `bm-store` design serves both with no per-consumer branching.

### 4.6 Hash-prefix key + collision side-table

`HashMap<u64_prefix, u32>` (8-byte key) + `Vec<(Pubkey, u32)>` for the collision verification side-table. Cuts `pk_index` from ~40 GiB to ~21 GiB.

**Rejected (deferred) because:** doesn't solve §2.1, doesn't help during Phase 1's transient peak, and adds collision-handling complexity to every lookup. The on-disk format saves more memory at lower complexity. Could revisit as a layer above `bm-store` if `bm-replay`'s hot-path latency demands it.

---

## 5. Design

### 5.1 Pipeline

```
download → unpack → transcode → serve
  ureq      tar/zstd   new!       SnapshotServer
                       │
                       ├── reads accounts/<slot>.<id> via AppendVec ONCE
                       ├── streams records into bm-store/shard_NNN.{data,idx}
                       ├── builds bm-store/owner.idx in one final pass
                       └── lets AVs drop + delete accounts/<slot>.<id>
```

`unpack` is unchanged. `transcode` is the new phase. After it completes, `accounts/` is empty (agave reclaimed it) and `bm-store/` is the source of truth. `SnapshotServer::run` reads only `bm-store/`.

### 5.2 On-disk format

All integers little-endian. No compression in v1. No per-record checksums.

#### 5.2.1 Directory layout

```
bm-store/
├── meta.bin                     ← 64 B header. Written last; presence indicates a valid store.
├── owner.idx                    ← 40 B/entry, sorted by (owner, shard, data_offset).
├── shard_000.data               ← variable-length account records, append-only.
├── shard_000.idx                ← 40 B/entry, sorted by pubkey.
├── shard_001.data
├── shard_001.idx
├── …
├── shard_255.data
└── shard_255.idx
```

Total: **514 files**. Shard suffix is 3-digit zero-padded so `ls` sorts naturally.

Shard selection: `pubkey.to_bytes()[31] as usize`. Uniform because ed25519 pubkeys and PDA derivations are well-distributed. Fixed at 256 in v1; `meta.bin.shard_count` plus `meta.bin.version` make this discoverable for future variants.

During transcode the directory is `bm-store.partial/`; final `rename(2)` makes the publication atomic on any single filesystem.

#### 5.2.2 `meta.bin` — 64 bytes, fixed

| off | size | field | notes |
|---|---|---|---|
| 0 | 8 | `magic` | ASCII `"BMSTORE\0"` = `42 4D 53 54 4F 52 45 00` |
| 8 | 4 | `version` | `u32`, currently `1` |
| 12 | 4 | `shard_count` | `u32`, currently `256` |
| 16 | 8 | `bank_slot` | `u64`, the snapshot's bank slot |
| 24 | 8 | `total_pubkeys` | `u64`, sum of all `shard_NNN.idx` entry counts |
| 32 | 8 | `total_owners` | `u64`, `owner.idx` entry count |
| 40 | 8 | `build_unix_ts` | `u64`, seconds since epoch when transcode finished |
| 48 | 4 | `format_crc32` | CRC32C of bytes 0..48. Cheap integrity check; catches torn writes that survive an interrupted directory `rename(2)` (rare on ext4/xfs but observed on networked block stores). |
| 52 | 12 | `_reserved` | zeros |

`SnapshotTable::open` validates `magic`, `version`, and `format_crc32` before mmapping the rest. Mismatch → `Err`, caller decides whether to re-transcode or bail.

#### 5.2.3 `shard_NNN.data` — variable-length records, append-only

Records appear in transcode-arrival order (whatever order rayon workers happened to flush). The data file has no ordering guarantee — it's a backing blob addressed by byte offsets from the idx files. Each record start is 8-byte aligned because the previous record's trailing pad enforces it.

| off (relative) | size | field |
|---|---|---|
| 0 | 4 | `record_total_len: u32` — includes header + data + trailing pad |
| 4 | 4 | `data_len: u32` |
| 8 | 8 | `lamports: u64` — 8-aligned ✓ |
| 16 | 8 | `rent_epoch: u64` — 8-aligned ✓ |
| 24 | 32 | `pubkey: [u8; 32]` |
| 56 | 32 | `owner: [u8; 32]` |
| 88 | 1 | `executable: u8` |
| 89 | 3 | `_pad: [u8; 3]` |
| 92 | `data_len` | `data: [u8]` |
| 92+`data_len` | 0..7 | `_pad` to align next record start to 8 |

Constraint: `record_total_len == align_up(92 + data_len, 8)`. Walking the file is "read 4 bytes, jump by that count" — no separate framing needed.

The u64 fields (`lamports`, `rent_epoch`) sit at relative offsets 8 and 16 — both 8-aligned within the record, and because every record's start offset in the file is 8-aligned (enforced by the trailing pad), the u64s are 8-aligned in the file too. That keeps the format friendly to future `bytemuck::cast_slice` views and avoids ARM unaligned-access penalties.

What we deliberately dropped from agave's `StoredMeta`/`AccountMeta`/`AccountHash`:
- per-record `hash` (32 B) — we don't verify bank hashes, ever.
- `write_version: u64` (8 B) — used only by agave's last-write-wins compare, applied once during transcode and then meaningless.
- `data_hash` — same reasoning as `hash`.

Savings: ~40 B/record × 470M ≈ **~17 GiB of disk** vs. shipping agave's record format verbatim.

Zero-lamport accounts ARE included — `get` returning a 0-lamport `AccountSharedData` is the truthful answer for a closed account, same semantics as the current `table.rs`.

#### 5.2.4 `shard_NNN.idx` — 40 B/entry, sorted ascending by pubkey

| off (relative) | size | field |
|---|---|---|
| 0 | 32 | `pubkey: [u8; 32]` |
| 32 | 8 | `data_offset: u64` — byte offset into `shard_NNN.data` |

Sort key: `pubkey` as `[u8; 32]` lex order (same as `Ord for [u8; 32]`).

Entry count = `file_size / 40`. No header.

Rust side, mmap'd directly:

```rust
#[repr(C)]
struct ShardIdxEntry {
    pubkey: [u8; 32],
    data_offset: u64,
}
// natural size = 40 B, no internal padding
// alignment = max(1, 8) = 8 → entire file is 8-aligned

let slice: &[ShardIdxEntry] = bytemuck::cast_slice(&mmap[..]);
slice.binary_search_by_key(target_pubkey, |e| &e.pubkey)
```

~21 probes on a 1.8M-entry shard; ~30 cache lines random-access.

#### 5.2.5 `owner.idx` — 40 B/entry, sorted by `(owner, shard, data_offset)`

| off (relative) | size | field |
|---|---|---|
| 0 | 32 | `owner: [u8; 32]` |
| 32 | 8 | `offset_word: u64` |

`offset_word` packs `(shard, data_offset)`:

```
bits 56..63 (high byte): shard (u8)
bits  0..55 (low 56):    data_offset within shard_NNN.data
```

56 bits of `data_offset` = max 64 PiB per shard data file. Real `shard_NNN.data` is ~1.8 GiB.

Sort order: `(owner ascending, offset_word ascending)`. Because `shard` lives in the high byte of `offset_word`, secondary-then-tertiary sort by `(shard, data_offset)` falls out of a single `u64` compare.

```rust
#[repr(C)]
struct OwnerIdxEntry {
    owner: [u8; 32],
    offset_word: u64,
}

impl OwnerIdxEntry {
    fn shard(&self) -> u8 { (self.offset_word >> 56) as u8 }
    fn data_offset(&self) -> u64 { self.offset_word & 0x00FF_FFFF_FFFF_FFFF }
}
```

`scan_by_owner(owner)`:
1. `slice.binary_search_by_key(owner, |e| &e.owner)` → first matching index.
2. Walk forward while `e.owner == owner` → read `shard_(e.shard()).data` at `e.data_offset()`, decode, emit.
3. Stop at first mismatch.

The contiguous range IS the list. No per-owner `Vec<u32>` materialization.

#### 5.2.6 Cross-file invariants

- For every `(pubkey, data_offset)` in `shard_NNN.idx`, the record at `shard_NNN.data[data_offset..]` has `pubkey == pubkey`.
- For every `(owner, offset_word)` in `owner.idx`, the record at `shard_{shard}.data[data_offset..]` has `owner == owner`.
- `sum(file_size(shard_NNN.idx) / 40 for N in 0..256) == meta.bin.total_pubkeys`.
- `file_size(owner.idx) / 40 == meta.bin.total_owners`.
- `meta.bin.total_owners == meta.bin.total_pubkeys` (one owner entry per winning account).

Invariants are checked at transcode finalization. Violation → abort transcode, clean `bm-store.partial/`. They are NOT re-checked at serve time — serve trusts `bm-store/` because the rename only happens after successful finalization. There is no in-place repair; corruption → re-transcode.

#### 5.2.7 Disk sizing at mainnet (~470M winners, ~600M total writes)

| file | size | notes |
|---|---|---|
| `meta.bin` | 64 B | constant |
| `shard_NNN.data` × 256 | ~340 GiB | only winning records (two-pass transcode, §5.3.4); no superseded waste |
| `shard_NNN.idx` × 256 | ~18.8 GiB | 470M × 40 B, sum across shards |
| `owner.idx` | ~18.8 GiB | 470M × 40 B |
| **total** | **~378 GiB** | |

Per-record average is `~340 GiB / 470M ≈ 760 B` — matches the agave snapshot's per-account average (~1 KB raw) minus the ~40 B/record we dropped (hash + write_version + data_hash, §5.2.3).

#### 5.2.8 Versioning

Any of these triggers a `version` bump:
- record layout changes (field add / remove / reorder / resize)
- idx entry layout changes
- shard count or shard selection function changes
- endianness change

`SnapshotTable::open(bm_store_dir)` reads `meta.bin`, checks magic + version, mmaps everything else. Mismatch → `Err`. Backward compatibility is not promised — `bm-store/` is a derived artifact, not a long-lived database.

#### 5.2.9 Not in v1

- **No record compression.** zstd on `data` would save 30–50% on the variable-length payload; defer.
- **No checksums.** We lean on atomic rename + ext4/xfs integrity.
- **No incremental transcode.** Each snapshot → full re-transcode.
- **No mutability.** `bm-store/` is read-only after rename, period. A future replay-checkpoint operation (§8 risk 6.6 in earlier drafts; out of scope here) writes a *new* generation atomically.

### 5.3 Transcoder

Two-pass design. Pass 1 is metadata-only (fast, parallel) and produces the dedup decision per pubkey. Pass 2 reads `data` only for *winning* records, so we never write a byte we'll later throw away. The trade is that AppendVec instances stay alive between the two passes — see §7.4 for the `ulimit -n` consequence.

#### 5.3.1 Pseudocode

```rust
fn transcode(accounts_dir: &Path, out_dir: &Path, bank_slot: Slot) -> Result<()> {
    let partial = out_dir.with_extension("partial");
    fs::create_dir_all(&partial)?;

    // (A) Open 256 shard data writers (Mutex<File>, used by Pass 2 only).
    //     Per-thread per-shard pending files are opened lazily inside (B).
    let writers: [Mutex<File>; 256] = open_shard_data_writers(&partial)?;

    // ── Pass 1 ──────────────────────────────────────────────────────────
    // (B) Parallel metadata scan. Each rayon worker:
    //     - opens its assigned AVs via AppendVec::new_from_file
    //     - DOES NOT drop them (held in `avs` for Pass 2)
    //     - emits (pubkey, owner, slot, id, source_off, lamports,
    //              rent_epoch, executable, data_len) to per-thread per-shard
    //       buckets, which spill to per-thread per-shard pending files when
    //       FLUSH_BATCH entries accumulate.
    //
    // Per-thread per-shard pending file naming:
    //     bm-store.partial/shard_NNN.pending.t_TID
    // where TID is the rayon thread id (stable for a worker's lifetime).
    // No mutex on these files — each file is single-writer by construction.
    let avs: Vec<OnceLock<AppendVec>> = (0..paths.len()).map(|_| OnceLock::new()).collect();

    paths.par_iter().enumerate().try_for_each(|(file_id, (path, size))| {
        let av = AppendVec::new_from_file(path, *size, StorageAccess::File)?;
        let (slot, id) = file_slot_ids[file_id];

        // Per-thread state: a Vec of 256 buckets, plus 256 per-thread
        // append-only pending files (lazy-opened on first spill).
        let mut local_buckets: [Vec<Pending>; 256] = ...;
        let mut local_pending_files: [Option<File>; 256] = ...;

        av.scan_accounts_without_data(|src_off, info| {
            let shard = info.pubkey.to_bytes()[31] as usize;
            local_buckets[shard].push(Pending {
                pubkey: *info.pubkey,
                owner:  *info.owner,
                slot, id,
                source_file_id: file_id as u32,
                source_offset:  src_off,
                lamports:    info.lamports,
                rent_epoch:  info.rent_epoch,
                executable:  info.executable,
                data_len:    info.data_len as u32,
            });
            if local_buckets[shard].len() >= FLUSH_BATCH {
                spill_thread_pending(
                    &partial, shard, rayon::current_thread_index(),
                    &mut local_pending_files[shard],
                    &mut local_buckets[shard],
                )?;
            }
        })?;
        // Final drain at AV-end.
        for shard in 0..256 {
            spill_thread_pending(
                &partial, shard, rayon::current_thread_index(),
                &mut local_pending_files[shard],
                &mut local_buckets[shard],
            )?;
        }

        // Hold AV alive — Pass 2 needs to read data from it. The AV is NOT
        // dropped here; the source file stays on disk.
        avs[file_id].set(av).map_err(|_| anyhow!("av set twice"))?;
        Ok(())
    })?;

    // ── Dedup ───────────────────────────────────────────────────────────
    // (C) Per-shard reduce: read all per-thread pending files for this shard
    //     (glob shard_NNN.pending.t_*), apply last-write-wins, group winners
    //     by source_file_id so Pass 2 can drop AVs progressively.
    let winners_by_file: Vec<Vec<(u8 /* shard */, Winner)>> = {
        let mut acc: Vec<Vec<(u8, Winner)>> = vec![Vec::new(); paths.len()];
        let shard_winners: Vec<Vec<Winner>> = (0..256).into_par_iter()
            .map(|shard| {
                let pendings = read_thread_pendings(&partial, shard)?;
                let winners = dedup_last_write_wins(pendings); // ~1.8M entries
                Ok(winners)
            })
            .collect::<Result<_>>()?;
        for (shard, winners) in shard_winners.into_iter().enumerate() {
            for w in winners {
                acc[w.source_file_id as usize].push((shard as u8, w));
            }
        }
        acc
    };

    // Delete pending files now that dedup is done. Frees ~38 GiB of disk
    // before Pass 2 starts growing shard data.
    for shard in 0..256 { delete_thread_pendings(&partial, shard)?; }

    // ── Pass 2 ──────────────────────────────────────────────────────────
    // (D) Read data for each winner from its (still-alive) source AV; write
    //     the record into the corresponding shard data file. Drop the AV
    //     immediately after its winners are flushed — its source file
    //     deletes, disk pressure relieves.
    //
    // Per-thread buffering: a worker accumulates record bytes per shard
    // into a 1 MiB local Vec<u8>. When full, it locks writers[shard],
    // captures the file's current size as base_offset, writes the buffer,
    // releases the lock, and emits (pubkey, owner, data_offset) entries
    // to per-shard idx + owner output streams. Lock acquisitions per
    // shard ≈ shard_data_size / 1 MiB ≈ 1.3k (instead of ~1.8M per-account).
    let shard_idx_outs: [Mutex<Vec<ShardIdxEntry>>; 256] = ...;
    let shard_owner_outs: [Mutex<Vec<OwnerIdxEntry>>; 256] = ...;

    winners_by_file.into_par_iter().enumerate().try_for_each(|(file_id, winners)| {
        if winners.is_empty() {
            // AV had no surviving writes (all superseded). Drop it now.
            let _ = avs[file_id].take();
            return Ok(());
        }
        let av = avs[file_id].get().unwrap();

        let mut local_buf: [Vec<u8>; 256] = ...;          // 1 MiB cap each
        let mut local_pendings: [Vec<(Pubkey, Pubkey, usize)>; 256] = ...;

        for (shard, w) in &winners {
            av.get_stored_account_callback(w.source_offset, |stored| {
                let local_off = local_buf[*shard as usize].len();
                encode_record_into(&mut local_buf[*shard as usize], stored);
                local_pendings[*shard as usize].push((w.pubkey, w.owner, local_off));
            })?;
            if local_buf[*shard as usize].len() >= LOCAL_FLUSH_BYTES {
                flush_local_to_shard(
                    &writers[*shard as usize],
                    &mut local_buf[*shard as usize],
                    &mut local_pendings[*shard as usize],
                    &shard_idx_outs[*shard as usize],
                    &shard_owner_outs[*shard as usize],
                    *shard,
                )?;
            }
        }
        // Final drain.
        for shard in 0..256u8 {
            flush_local_to_shard(
                &writers[shard as usize],
                &mut local_buf[shard as usize],
                &mut local_pendings[shard as usize],
                &shard_idx_outs[shard as usize],
                &shard_owner_outs[shard as usize],
                shard,
            )?;
        }

        // Done with this AV. Drop it → source file deleted, disk pressure
        // relieves immediately.
        let _ = avs[file_id].take();
        Ok(())
    })?;

    // ── Finalize ────────────────────────────────────────────────────────
    // (E) Per-shard: sort idx entries by pubkey, write shard_NNN.idx.
    // (F) K-way merge per-shard owner runs by (owner, offset_word) → owner.idx.
    //     Each shard's owner run is already sorted-by-owner because we sort
    //     at emit time; merge across the 256 runs with bounded RAM.
    // (G) Write meta.bin (last), fsync, rename bm-store.partial → bm-store.
}

fn flush_local_to_shard(
    writer: &Mutex<File>,
    local_buf: &mut Vec<u8>,
    local_pendings: &mut Vec<(Pubkey, Pubkey, usize)>,
    shard_idx_out: &Mutex<Vec<ShardIdxEntry>>,
    shard_owner_out: &Mutex<Vec<OwnerIdxEntry>>,
    shard: u8,
) -> Result<()> {
    if local_buf.is_empty() { return Ok(()); }
    let base_offset = {
        let mut w = writer.lock();
        let off = w.seek(SeekFrom::End(0))?;
        w.write_all(local_buf)?;
        off
    };
    // Emit idx + owner entries with the now-known absolute data_offset.
    let mut idx_guard = shard_idx_out.lock();
    let mut own_guard = shard_owner_out.lock();
    for (pubkey, owner, local_off) in local_pendings.drain(..) {
        let data_offset = base_offset + local_off as u64;
        idx_guard.push(ShardIdxEntry { pubkey, data_offset });
        own_guard.push(OwnerIdxEntry::pack(owner, shard, data_offset));
    }
    local_buf.clear();
    Ok(())
}
```

#### 5.3.2 Step ordering on disk

```
1. mkdir bm-store.partial/
2. open 256 writers for shard_000.data … shard_255.data (Mutex<File>)
3. Pass 1 (parallel, B):
     for each AppendVec in parallel:
       - open via AppendVec::new_from_file, hold alive in `avs[file_id]`
       - scan_accounts_without_data → per-thread per-shard buckets
       - spill full buckets to bm-store.partial/shard_NNN.pending.t_TID
     end of Pass 1: 420k AVs alive (FDs open), ~38 GiB pending on disk
4. Dedup (C):
     per shard in parallel:
       - read all shard_NNN.pending.t_* files for this shard
       - dedup by pubkey using (slot, id, source_offset) max-key
     produce winners_by_file[file_id] = Vec<(shard, Winner)>
     delete all pending files (frees ~38 GiB)
5. Pass 2 (parallel by file_id, D):
     for each file_id:
       - if winners empty: drop avs[file_id] immediately
       - else: read data for each winner via get_stored_account_callback,
         per-thread per-shard 1 MiB buffer flushes under writers[shard] lock
       - after all of this file_id's winners flushed: drop avs[file_id]
         (source file unlinks)
     end of Pass 2: 0 AVs alive, shard_NNN.data files complete
6. fsync + close all 256 writers
7. per shard (parallel, E):
     - sort shard_idx_outs[shard] by pubkey, write shard_NNN.idx (fsync)
     - sort shard_owner_outs[shard] by (owner, offset_word), keep in RAM
       OR spill to bm-store.partial/owner_NNN.run
8. k-way merge 256 owner runs → owner.idx (fsync) (F)
9. write meta.bin with format_crc32 (G), fsync
10. fsync bm-store.partial directory
11. rename bm-store.partial → bm-store
```

Crash semantics: `meta.bin` is the last file written; its presence inside `bm-store/` indicates a valid store, and its `format_crc32` catches torn writes of the header itself. `bm-store.partial/` left behind from a crash is ignored on next boot (caller wipes + re-transcodes). The rename in step 11 is the atomicity point.

#### 5.3.3 Memory budget per phase

The "resident" column below is *heap-only RSS* — kernel page cache from mmap'd AVs is excluded because it's reclaimable under memory pressure. Past versions of this proposal headlined a "~20 GiB peak" number that conflated heap with page cache; the actual heap pressure is dominated by the per-file inverted winners list during the dedup→Pass 2 handoff (~26 GiB) and bounded total to ~30 GiB.

| step | heap RSS | page cache (reclaimable) | notes |
|---|---|---|---|
| (A) writers + avs Vec setup | <100 MiB | — | 256 `Mutex<File>` handles + 420k `OnceLock<AppendVec>` slots |
| (B) Pass 1 scan | + ~3 GiB | ~5-15 GiB (active AV mmaps) | per-thread buckets ~20 MiB × 12 threads ≈ 240 MiB; pending file BufWriters ~256 KiB × 12 × 256 ≈ 800 MiB; rest is AppendVec struct overhead × 420k held alive (~2 GiB) |
| (C) dedup | + ~4 GiB | — | reading pending files (~38 GiB sequential streams, ~256 KiB buffer each); per-shard winners HashMap ~80 MiB × 12 parallel threads ≈ 1 GiB; output `winners_by_file` ~470M × 56 B ≈ 26 GiB ← largest single allocation |
| (D) Pass 2 data flush | + ~4 GiB | ~5-15 GiB | per-thread local data bufs 256 × 1 MiB × 12 ≈ 3 GiB; shard_idx_outs + shard_owner_outs growing to ~38 GiB total but pre-allocated + filled, not over-allocated |
| (E) idx sort + write | reuses (D)'s buffers | — | 256 × 72 MiB sort buffers, 12 in parallel |
| (F) k-way merge | <100 MiB | — | 256 × 256 KiB read buffers + 8 MiB write buffer |
| (G)–(rename) | ~0 | — | |
| **peak heap RSS** | **~30 GiB** | n/a | dominated by `winners_by_file` (26 GiB) during dedup→Pass 2 handoff |

The `winners_by_file` allocation is the real ceiling. At 470M winners × `(pubkey: 32, owner: 32, slot+id+source_offset: 24, shard: 1, _pad: 7) = 96 B` ≈ 43 GiB if we packed it naively — actual layout uses 56 B/entry by reusing `Pending` minus the duplicate slot/id (recoverable from file_slot_ids) — ~26 GiB.

If `winners_by_file` proves too large in Phase 3 testing, the fallback is to write it to disk as a per-file-id index between (C) and (D) (one append-only file `winners.by_file.bin`, ~26 GiB, read sequentially in Pass 2). That trades ~30 GiB heap for ~30 GiB disk; the budget stays under 31 GiB heap either way.

Compare to current `table.rs`: ~87 GiB transient + ~49 GiB resident, both pure heap. **Heap peak drops ~3×.** Steady-state heap after transcode is effectively zero — everything lives in mmap'd files which the kernel will page on demand.

#### 5.3.4 Why two passes instead of one

Single-pass alternative (writing every scanned record straight into shard data and deduping at idx-build time) was the v1 draft of this proposal. Reviewers correctly flagged it as wasting ~130 GiB of disk *and* write bandwidth on records that get superseded — at mainnet's ~30% duplicate rate, that's ~28% of total transcode write time spent on garbage. Two-pass adds the cost of holding AVs alive between passes (see §7.4) but eliminates the waste entirely. The final `bm-store/` is ~378 GiB instead of ~508 GiB, and no compaction debt is created.

#### 5.3.5 Re-reading data from the AV

`scan_accounts_without_data` yields `(offset, StoredAccountInfoWithoutData { pubkey, lamports, owner, data_len, executable, rent_epoch })` (`solana-accounts-db 4.0.0-beta.7` `src/append_vec.rs:953-969`). All the metadata we need; no `data` payload.

In Pass 2 we then call `av.get_stored_account_callback(source_offset, |stored| ...)` once per winning record to fetch `stored.data`. The AV is the same instance held alive since Pass 1 — its file is still mmap'd (or `BufReader<File>` under `StorageAccess::File`); the read either hits page cache (if recent) or pulls a single page from disk.

### 5.4 Serve

`SnapshotTable` rewritten as a thin facade over the mmap'd `bm-store/` files:

```rust
pub struct SnapshotTable {
    bank_slot: Slot,
    total_pubkeys: u64,
    shards: [ShardMmap; 256],
    owner_idx: OwnerIdxMmap,
}

struct ShardMmap {
    data: Mmap,            // shard_NNN.data, read-only
    idx_slice: &'static [ShardIdxEntry],  // typed view into mmap'd shard_NNN.idx
}
```

API preserved verbatim from `lib/snapshot/src/table.rs`:

- `get(pubkey)` — `shard = pubkey[31]; shards[shard].idx_slice.binary_search_by_key(...)` → decode record at `data_offset`.
- `scan_by_owner(owner, callback)` — binary-search `owner_idx`, walk forward over matching entries, **partition by `shard` and process each shard's slice in ascending `data_offset` order**. The `owner.idx` sort key `(owner, offset_word)` already places all entries for a given owner contiguously and, within that, sorts by `(shard, data_offset)`. Reading the data file in `data_offset` order keeps the read pattern sequential within each shard's data file — important because a `scan_by_owner(stake::id())` touches ~600k records and a random-order walk would defeat readahead.
- `len()`, `is_empty()`, `contains()`, `bank_slot()` — read from `meta.bin` fields cached in `SnapshotTable` at open.

No LRU. Mmap is the LRU — the kernel evicts cold pages on memory pressure. 513 open files for the lifetime of the process (256 × 2 + 1), well within any reasonable `ulimit -n`.

### 5.5 What `lib/snapshot/src/table.rs` becomes

Deleted. Its responsibilities split:

- Build-phase logic → `lib/store/src/transcode.rs`.
- Serve-phase logic → `lib/store/src/serve.rs`.
- `lib/snapshot/src/lib.rs` exports `pub fn transcode(...)` and `pub use bm_store::SnapshotTable`.

`bm-snap`'s main calls `transcode` between `unpack` and `SnapshotServer::run`.

---

## 6. Implementation plan

Phased so each phase ends at a runnable checkpoint.

### Phase 0: design freeze

This document gets reviewed and merged. Decisions to lock in before Phase 1:
- 256 shards, fixed. (Not configurable in v1.)
- Drop the per-record `hash` field. (See §8.3.)
- Endianness: little-endian. (Magic byte order will detect mismatches if we ever need BE.)

### Phase 1: new crate scaffolding

- Create `lib/store/` workspace member.
- Public surface:
  - `pub fn transcode(accounts_dir: &Path, out_dir: &Path, bank_slot: Slot) -> Result<()>`
  - `pub struct SnapshotTable { ... }` — same trait shape as today's `lib/snapshot::SnapshotTable`.
- Compile-only stubs; no tests beyond `cargo check`.

### Phase 2: correctness on devnet-shape data

- Implement transcode end-to-end against a small synthetic snapshot (~1k accounts in ~10 AVs).
- Round-trip tests: write N accounts, mmap, point-lookup all of them via `get`, scan-by-owner.
- Last-write-wins test: feed two AVs with overlapping pubkeys at different `(slot, id)`, verify the higher one wins.

### Phase 2.5: mainnet subset shake-out

Before committing a multi-hour mainnet run on the production 31 GiB host, run transcode against a **1–5% slice of a real mainnet snapshot** (e.g. 4,000–20,000 randomly sampled append-vec files from a captured `accounts/` directory). Purpose: catch scaling pathologies that synthetic data won't reveal —

- `FLUSH_BATCH` / `LOCAL_FLUSH_BYTES` tuning. Buffer sizes that look fine at 1k accounts may pessimize at 5M.
- K-way merge fan-in for `owner.idx` — verify 256 sorted runs merge cleanly at the larger scale.
- Per-shard sort buffer sizing. Real-world owner distribution is heavily skewed (system program dominates); confirm the sort step handles the skew.
- `winners_by_file` allocation pattern — confirm the ~26 GiB heap estimate holds, and if not, fall back to the on-disk variant before Phase 3 wastes wall time.

Pass criteria: wall time scales linearly with slice fraction, peak heap RSS stays under 1.05× linear projection, on-disk output is bit-identical to a re-run on the same slice.

### Phase 3: mainnet-scale validation

- Run transcode against a real mainnet snapshot on the 31 GiB host.
- Measure: wall time, peak RSS, peak disk usage, output file sizes.
- Validate: `meta.bin.total_pubkeys` matches agave-published account-count metrics within reasonable bounds.
- Validate: `scan_by_owner(stake::id())` returns the same count `bm-desh` got from the current `table.rs` (~600k stake accounts).

### Phase 4: serve path

- Implement `SnapshotTable` over mmap'd `bm-store/`.
- Bench: cold/warm `get`, cold/warm `scan_by_owner`.

### Phase 5: wire into `bm-snap` + `--re-use`

- `bin/snap/src/main.rs`: call `transcode` after `unpack` returns.
- `--re-use` semantics: if `bm-store/` exists and `meta.bin.version` matches, skip download + unpack + transcode; serve directly.

### Phase 6: delete old `table.rs`

- Remove `lib/snapshot/src/table.rs` and the LRU.
- The `dev-context-only-utils` feature flag on `solana-accounts-db` stays (transcode still needs it), but is gated to `lib/store/` only.
- Update `CLAUDE.md` workspace map.

### Phase 7: hardening

- `meta.bin` versioning gates as documented in §5.2.8.
- Atomic transcode (rename + fsync) wired in production paths.
- Brief README in `lib/store/`.

Estimated effort: **1.5–2 weeks** focused; ~800–1000 LoC new, ~315 deleted.

---

## 7. Migration and interop

### 7.1 Existing extracted snapshots on disk

`bm-snap` today writes `~/.blockmachine/ledger/extracted/`. With this change:

- First boot after upgrade with no `bm-store/`: run `transcode` against the existing `extracted/accounts/`. AVs delete as we go. Produce `bm-store/`. Serve.
- `--re-use` semantics: if `bm-store/` exists and `meta.bin.version` matches, skip everything. If version mismatches: re-transcode if `extracted/` is still present, else re-download.

### 7.2 Wire protocol

No changes. `bm_wire::snapshot` is the contract; `bm-desh` doesn't observe how `bm-snap` stores anything internally.

### 7.3 Disk space

The two-pass design (§5.3) deletes each AV's source file at a *known* point — immediately after Pass 2 has flushed all of its winning records into shard data. This is structural, not a fallback. The math below proves the peak fits the 600 GiB budget by construction.

#### Pass 1 (metadata scan)

Disk during Pass 1:

```
accounts/ (input)        470 GiB (all AVs alive; not deleted yet)
shard_NNN.pending.t_*    grows 0 → ~38 GiB (per-thread per-shard, sequential appends)
shard_NNN.data           0 (not touched until Pass 2)
peak at end of Pass 1    ~508 GiB
```

#### Dedup (between passes)

Pending files are read sequentially per shard, dedup runs in heap, then **all pending files are deleted before Pass 2 starts**. Disk after dedup:

```
accounts/                470 GiB
pending                  0
shard_NNN.data           0
total                    ~470 GiB
```

This is the bottleneck moment for disk — we still have all AVs alive but pending is gone. **470 GiB peak between passes**, well under 600 GiB.

#### Pass 2 (data extraction, with progressive AV delete)

Pass 2 processes winners grouped by `source_file_id`. After all winners from `file_id = N` are flushed into shard data files, `avs[N]` is explicitly dropped → its source file unlinks. Let:

- `S(t)` = bytes of shard data written so far. Grows 0 → ~340 GiB.
- `A(t)` = bytes of source AVs still on disk. Shrinks 470 GiB → 0.

In steady state, both move at the same rate × the inverse of the duplicate ratio. With ~30% superseded records, writing 1 byte of shard data corresponds to deleting ~1/0.7 = 1.43 bytes of source AV. So:

```
A(t) = 470 GiB - 1.43 × S(t)
disk(t) = A(t) + S(t) = 470 - 0.43 × S(t)
```

Disk *shrinks* monotonically during Pass 2. Peak at the start (S=0): 470 GiB. End (S=340): 470 - 0.43 × 340 ≈ 324 GiB.

#### Finalization

After Pass 2, idx + owner.idx are written:

```
shard_NNN.data           ~340 GiB
shard_NNN.idx × 256      ~19 GiB
owner.idx                ~19 GiB
meta.bin                 64 B
total final              ~378 GiB
```

#### Summary

| moment | disk used |
|---|---|
| start of transcode (post-unpack) | 470 GiB (`accounts/`) |
| end of Pass 1 | ~508 GiB (`accounts/` + ~38 GiB pending) |
| between passes (after dedup, before Pass 2) | ~470 GiB (pending deleted) |
| Pass 2 start | ~470 GiB |
| Pass 2 end | ~324 GiB |
| transcode complete | ~378 GiB |

**Hard peak: ~508 GiB** at end of Pass 1. On the target 1 TB box with ~600 GiB free, that's ~92 GiB headroom — comfortable.

The aggressive AV deletion is the *only* delete path; there is no "fallback" mode. Risk vector: a single rayon worker stuck partway through Pass 2 could leave its AVs alive longer than needed. Bounded by `rayon::current_num_threads()` (12) × avg AV size (~1.1 MiB) ≈ 13 MiB of straggler pressure. Negligible vs. the 508 GiB envelope.

### 7.4 Deployment requirements

The two-pass transcode holds all ~420k `AppendVec` instances alive between Pass 1 and Pass 2. Each holds one file descriptor (`StorageAccess::File` backing — no mmap, so `vm.max_map_count` is *not* a concern). Default Linux `RLIMIT_NOFILE` is 1024 (user) / 4096 (system). `bm-snap` must raise it before opening AVs.

**Two ways, pick one per environment:**

**Per-service (systemd):**

```ini
[Service]
LimitNOFILE=524288
```

**Per-binary (Rust startup):**

```rust
// at the top of bm-snap's main, before any AV opens
let mut rlim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) };
rlim.rlim_cur = rlim.rlim_max.min(524_288);
unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) };
// log final rlim_cur; abort if < ~500_000.
```

Kernel hard limit (`/proc/sys/fs/nr_open`) is 1M+ on modern distros, so we never hit a true ceiling. If `setrlimit` is denied (e.g. running unprivileged with `LimitNOFILE` already capped low), `bm-snap` should abort with a clear error pointing at this section — failing later on `EMFILE` mid-build wastes a 30-minute Pass 1.

Kernel memory for 420k open fds: ~1 KiB per `struct file` ≈ 420 MiB of kernel slab. Accounted for in `/proc/meminfo`'s `Slab:` but does not show up in the process's RSS.

---

## 8. Risks and open questions

### 8.1 `scan_accounts_without_data` callback shape — RESOLVED

`solana-accounts-db 4.0.0-beta.7` `src/append_vec.rs:953-969`:

```rust
pub fn scan_accounts_without_data(
    &self,
    mut callback: impl for<'local> FnMut(Offset, StoredAccountInfoWithoutData<'local>),
) -> Result<()> {
    self.scan_stored_accounts_no_data(|stored_account| {
        let offset = stored_account.offset();
        let account = StoredAccountInfoWithoutData {
            pubkey:     stored_account.pubkey(),
            lamports:   stored_account.lamports(),
            owner:      stored_account.owner(),
            data_len:   stored_account.data_len() as usize,
            executable: stored_account.executable(),
            rent_epoch: stored_account.rent_epoch(),
        };
        callback(offset, account);
    })
}
```

All six fields we need (`pubkey, owner, lamports, rent_epoch, executable, data_len`) are present. Only `data: [u8]` requires the `get_stored_account_callback` second-call pattern, used in Pass 2 only.

### 8.2 Variable-length `data` size distribution

Account `data` is empty for most non-program accounts, ~200 B for stake/vote, and up to `MAX_PERMITTED_DATA_LENGTH = 10 MiB` for BPF program accounts. Sequential writes handle this fine; the per-thread `Pending` bucket entries carry metadata only (data flows directly from AV via `get_stored_account_callback` in Pass 2 to the shard data file).

### 8.3 Superseded records — RESOLVED by two-pass design

Earlier draft of this proposal used single-pass transcode and wrote every scanned record into shard data, leaving ~130 GiB of superseded records as dead weight in `shard_NNN.data` files. Reviewers flagged this as wasted write bandwidth in addition to wasted disk.

Two-pass design (§5.3) eliminates this: Pass 1 determines winners on metadata alone; Pass 2 writes data only for winners. No superseded records are ever written. Final `bm-store/` is ~378 GiB instead of ~508 GiB, and no compaction debt accrues.

The cost (held AVs between passes → `ulimit -n` bump) is documented in §7.4.

### 8.4 Crash recovery mid-transcode

If `bm-snap` crashes during transcode, `accounts/` is partially deleted and `bm-store.partial/` is partially written. Recovery: detect partial state on next boot, clean `bm-store.partial/`, re-download. Painful but unambiguous. No half-published `bm-store/` is ever exposed because the rename is atomic.

### 8.5 Binary-search probe latency at serve time

`shard_NNN.idx` at ~1.8M entries × 40 B = ~72 MiB per shard. Binary search is ~21 probes. Cold mmap: 21 × ~100 µs = ~2 ms per `get`. Warm: ~tens of µs.

Acceptable for `bm-desh`'s bootstrap (handful of `get`s) and for `scan_by_owner` (one binary search to find the range, then sequential reads). Not acceptable for hypothetical high-QPS lookups — but no consumer demands that today.

### 8.6 Concurrent `bm-desh` clients

Mmap is shared-read across threads with no locking. Multiple connections can `scan_by_owner` concurrently with no contention. Same property as the current `SnapshotTable` (which used a `Mutex<LruCache>` only for AV reopens — that path is gone).

### 8.7 Future `bm-replay` consumer

`bm-replay` (paused per `CLAUDE.md`) will need point lookups by pubkey at SVM execution time. The mmap-based `get(pubkey)` is fast enough for cold-start sysvar reads; for hot-path execution, `bm-replay` will likely want its own in-RAM hot overlay layered above `bm-store`. **That layer is a separate proposal**; this proposal preserves the `SnapshotTable` API so the overlay can be additive.

### 8.8 Mainnet account growth

Mainnet's account count grows by tens of millions per quarter. Today's ~470M unique → ~600M within 2 years. At 600M:
- `pk_index` (current) would hit ~50 GiB. Worse.
- `bm-store/` `shard_NNN.idx` would grow proportionally: 600M × 40 B = 24 GiB. Same on-disk pattern, kernel page cache absorbs the working set.

`bm-store/` scales linearly with N; the current in-RAM approach scales discontinuously across hashbrown's power-of-2 thresholds. The on-disk path is the future-proof one.

---

## 9. What this is not

- Not a new wire protocol. `lib/wire/src/snapshot.rs` is unchanged.
- Not a writable store. `bm-store/` is read-only after rename. A replay-layer overlay is separate work.
- Not validator-grade infrastructure. Same non-goals as the rest of the prototype — see `CLAUDE.md` "What's intentionally NOT here."
- Not blocked on `bm-replay`. `bm-replay` is paused and will resume against whatever `SnapshotTable` API exists at that point. This proposal preserves the API.

---

## 10. Decision asked

Approve:

1. The on-disk format in §5.2.
2. The transcoder shape in §5.3.
3. The phased plan in §6.

Anything else (compression, checksums, compaction, replay overlay) is follow-on work tracked in §5.2.9 / §8 / §9.

If approved, Phases 0–1 land in the same week; Phase 2 is correctness-first against devnet; Phase 3 is the first time we run on real mainnet hardware.

---

## 11. References

### In-repo

- `CLAUDE.md` — workspace overview, current build flow, intentionally-omitted features.
- `lib/snapshot/src/table.rs` — current implementation being replaced.
- `lib/snapshot/src/unpack.rs` — tar/zstd extractor, unchanged by this proposal.
- `lib/wire/src/snapshot.rs` — wire protocol, unchanged by this proposal.
- `docs/agave-memory-footprint.md` — memory analysis of agave's `AccountsDb`; useful for understanding why we don't copy that design.

### External

- `solana-accounts-db 4.0.0-beta.7`, `src/append_vec.rs` — `AppendVec`, `StorageAccess`, `remove_file_on_drop` semantics. Line numbers cited in §2.1 are pinned to this version.
- `~/Projects/SolanaValidators/agave/gossip_to_accounts_pipeline.md` — agave's snapshot loader and `AccountsDb` lifecycle (control plane). File:line citations there explain why agave's deletion-on-drop is correct for agave and wrong for us.

### Data points

- OOM log lines cited in §2.2 are from a real `bm-snap` run on the 31 GiB Hetzner host; full transcript available on request.
- The hashbrown sizing math in §2.2 can be reproduced with `cargo expand` on a small `HashMap<[u8; 32], u32>` and the constants in `hashbrown 0.14+` `src/raw/mod.rs::bucket_mask_to_capacity`.
