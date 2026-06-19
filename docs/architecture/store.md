# BlockMachine snapshot store — current architecture

**Subject:** as-shipped architecture of the columnar snapshot store that lives in `lib/snapshot/`. This is the runtime that replaced the in-RAM `SnapshotTable` over agave-owned append-vecs; the design discussion that led here is in `docs/bm-store-proposal.md`, which the implementation **diverges from in mechanics** (see §10).

**Scope:** `lib/snapshot/src/{lib,unpack,av,merge,reader,server}.rs` and the `bm-snap` binary glue in `bin/snap/src/main.rs`.

**Status:** shipping. Reflects the tree at branch `wip`, commit `2f83a55` ("columnar snapshot store").

---

## 1. One-screen summary

```mermaid
flowchart LR
    A["snapshot-*.tar.zst"] -->|"tar/zstd stream"| B["unpack::unpack_archive"]
    B -->|"(slot, av_id, Vec u8)"| C["av::Store::run<br/>Phase A scatter"]
    C -->|"256 shard_X.data<br/>256 shard_X.row.tmp"| D[("extracted/")]
    D --> E["merge::finalize"]
    E -->|"Phase B<br/>sort+dedup"| F["shard_X.keys<br/>shard_X.meta"]
    E -->|"Phase C<br/>scatter"| G["shard_X.owner.tmp"]
    G -->|"Phase D<br/>sort"| H["shard_X.owner_index"]
    F --> I["bank_slot sidecar"]
    H --> I
    I --> J["SnapshotReader::open<br/>mmap all 1025 files"]
    J --> K["SnapshotServer<br/>TCP accept loop"]
    K -->|"wire protocol"| L["bm-desh / future bm-replay"]

    style C fill:#eef
    style E fill:#eef
    style J fill:#efe
    style K fill:#efe
```

- **No `accounts/<slot>.<id>` on disk.** AV bytes flow tar → channel → scatter; never staged.
- **No `solana-accounts-db::AppendVec`.** Custom byte parser in `av.rs`.
- **One scatter pass + three merge phases.** Not the two-pass design from the proposal.
- **Serve = pure mmap.** No LRU, no HashMap, no agave types at the read path.

---

## 2. Crate / module layout

```mermaid
flowchart TB
    subgraph lib_snapshot["lib/snapshot/src/"]
        lib["lib.rs<br/>discover · find_archive · fetch · unpack"]
        discover["discover.rs<br/>RPC peer probing"]
        fetch["fetch.rs<br/>single-source HTTP download"]
        unpack["unpack.rs<br/>tar/zstd to AV bytes channel"]
        av["av.rs<br/>Phase A: parse + scatter"]
        bytes["bytes.rs<br/>read_u64_le · read_pubkey · u64_align"]
        merge["merge.rs<br/>Phases B · C · D"]
        reader["reader.rs<br/>SnapshotReader · AccountView"]
        server["server.rs<br/>SnapshotServer"]
    end

    subgraph external["external consumers"]
        snap_bin["bin/snap/src/main.rs"]
        desh_bin["bin/desh/src/main.rs<br/>via bm_wire::snapshot"]
    end

    lib --> discover
    lib --> fetch
    lib --> unpack
    lib --> reader
    lib --> server
    unpack -->|"channel"| av
    av --> bytes
    av --> merge
    merge --> reader
    reader --> server
    snap_bin --> lib
    snap_bin --> reader
    snap_bin --> server
    desh_bin -->|"TCP"| server
```

Public API surface of the crate:

| Re-export | Purpose |
|---|---|
| `bm_snapshot::discover` | gossip-aware consensus snapshot probe |
| `bm_snapshot::find_archive` | newest local `snapshot-*.tar.zst` |
| `bm_snapshot::fetch` | throughput-probed HTTP download |
| `bm_snapshot::unpack` | full extract → scatter → merge → open reader |
| `bm_snapshot::SnapshotReader` | mmap-based account/owner lookups |
| `bm_snapshot::SnapshotServer` | blocking TCP serve loop |

`av`, `merge`, `bytes`, `unpack`, `discover`, `fetch`, `server` are all `pub(crate)` or private — there is no `lib/store/`, no separate transcoder crate.

---

## 3. Boot path (bin/snap)

`bin/snap/src/main.rs:30-66`:

```mermaid
flowchart TD
    start(["fn main"]) --> S0{"extracted/bank_slot<br/>exists?"}
    S0 -->|"yes"| Open["SnapshotReader::open<br/>skip gossip · download · unpack"]
    S0 -->|"no"| S1{"newest snapshot-*.tar.zst<br/>in archives_dir?"}
    S1 -->|"yes"| Unpack["bm_snapshot::unpack<br/>skip gossip · download"]
    S1 -->|"no"| Gossip["GossipTable::connect<br/>wait_for_peers"]
    Gossip --> Disc["bm_snapshot::discover"]
    Disc --> Shutdown["gossip_table.shutdown<br/>release ~140 MB/min CRDS leak"]
    Shutdown --> Fetch["bm_snapshot::fetch"]
    Fetch --> Unpack
    Unpack --> Open
    Open --> Bind["SnapshotServer::bind"]
    Bind --> CtrlC["install ctrl-c handler"]
    CtrlC --> Run["server.run · blocks"]
```

Three idempotent shortcuts gate the work: bank_slot sidecar present → straight reopen; local archive present → re-extract; otherwise full gossip + discover + download.

---

## 4. Phase A — parse + scatter (`av::Store::run`)

Single-producer single-consumer streaming. Producer is the tar walker; consumer is one OS thread holding 512 `BufWriter<File>` handles.

```mermaid
sequenceDiagram
    autonumber
    participant Tar as unpack_archive (main thread)
    participant Chan as crossbeam bounded 8
    participant AV as av Store run (bm-snap-scatter)
    participant Disk as shard_X.data and shard_X.row.tmp

    Tar->>Tar: iterate tar entries
    alt path is an accounts entry
        Tar->>Tar: entry.read_to_end into Vec u8
        Tar->>Chan: send (slot, av_id, bytes)
    else path is a snapshots entry
        Tar->>Tar: bank_slot = max(bank_slot, slot)
    else other
        Tar-->>Tar: ignore
    end

    loop while channel open
        Chan->>AV: recv (slot, av_id, bytes)
        AV->>AV: consume_av walks records
        loop per account record
            AV->>AV: shard = pubkey first byte
            AV->>Disk: data_writer shard write_all data
            AV->>Disk: row_writer shard write_all Row 120B
            AV->>AV: data_offset shard += data_len
        end
    end

    Tar->>Chan: drop sender
    AV->>Disk: flush all 512 BufWriters
    AV-->>Tar: return total account count
```

**Channel bound (`lib.rs:109`):** `bounded(8)` caps in-flight AV byte buffers at ~8 × avg_av_size (a few hundred MiB) so zstd backpressures if scatter falls behind.

**Per-record parse loop (`av.rs:167-253`)** walks agave's on-disk AV layout directly — no `solana-accounts-db` dependency at parse:

```mermaid
flowchart TD
    R0["off = 0"] --> R1{"off + 136B<br/>fits in buf?"}
    R1 -->|"no"| Done(["break"])
    R1 -->|"yes"| R2["read StoredMeta:<br/>data_len · pubkey"]
    R2 --> R3["read AccountMeta:<br/>lamports · owner · executable<br/>skip rent_epoch"]
    R3 --> R4{"lamports == 0<br/>AND pubkey == 0?"}
    R4 -->|"yes"| Done
    R4 -->|"no"| R5["bounds-check<br/>off + 136 + data_len"]
    R5 --> R6["stored_size =<br/>u64_align 136 + data_len"]
    R6 --> R7["shard = pubkey first byte<br/>write data to shard.data<br/>write Row to shard.row.tmp"]
    R7 --> R8["off += stored_size"]
    R8 --> R1
```

The zero-lamport / zero-pubkey check (`av.rs:202-204`) is the end-of-data marker — AppendVec files are preallocated and the unused tail reads back as zeros.

### 4.1 On-disk record types written in Phase A

```mermaid
classDiagram
    class DiskMetadata {
        +u64 lamports
        +bytes32 owner
        +u8 executable
        +bytes7 _pad1
        +u64 blob_offset
        +u32 blob_len
        +bytes4 _pad2
    }
    note for DiskMetadata "64B fixed, repr C align 8. Final shard_X.meta entry."

    class Row {
        +bytes32 pubkey
        +DiskMetadata meta
        +u64 sort_slot
        +u64 sort_av_id
        +u64 sort_av_offset
    }
    note for Row "120B transient. Written to shard_X.row.tmp; sort key drops out after Phase B."

    class OwnerIndexEntry {
        +bytes32 owner
        +bytes32 account
    }
    note for OwnerIndexEntry "64B. Final shard_X.owner_index entry."

    Row --> DiskMetadata : embeds
```

`rent_epoch` is dropped here — it is never re-derivable from the store and is served as `0` on the wire (`server.rs:36`). `pubkey` lives only in `Row` during Phase A and in the final `shard_X.keys` after Phase B; it is *not* duplicated into `meta`.

---

## 5. Phase B / C / D — merge (`merge::finalize`)

Three sequential passes, each fanned across 256 shards by an 8-thread rayon pool (`SORT_PARALLELISM = 8`, `merge.rs:46`).

```mermaid
flowchart TD
    subgraph PhaseB ["Phase B - per-account-shard sort + dedup"]
        B0["for shard 0..256 in parallel (pool of 8)"]
        B0 --> B1["mmap_mut shard_X.row.tmp"]
        B1 --> B2["rows.sort_unstable_by<br/>pubkey ASC, slot/id/off DESC"]
        B2 --> B3["walk; first row per pubkey wins<br/>last-write-wins across AVs"]
        B3 --> B4["append pubkey to shard_X.keys<br/>append meta to shard_X.meta"]
        B4 --> B5["unlink shard_X.row.tmp"]
    end

    subgraph PhaseC ["Phase C - owner_index scatter"]
        C0["open 256 BufWriter+Mutex<br/>over shard_Y.owner.tmp"]
        C0 --> C1["for shard X 0..256 in parallel"]
        C1 --> C2["mmap shard_X.keys + shard_X.meta"]
        C2 --> C3["walk pairs;<br/>owner_shard = first byte of meta.owner"]
        C3 --> C4["batch OwnerIndexEntry per owner_shard<br/>flush at 4096 entries"]
        C4 --> C5["lock Mutex; write_all batch"]
        C5 --> C6["flush + drop all 256 writers"]
    end

    subgraph PhaseD ["Phase D - per-owner-shard sort"]
        D0["for shard Y 0..256 in parallel"]
        D0 --> D1["mmap_mut shard_Y.owner.tmp"]
        D1 --> D2["entries.sort_unstable_by_key owner"]
        D2 --> D3["rename to shard_Y.owner_index"]
    end

    PhaseB --> PhaseC --> PhaseD --> Side["write bank_slot sidecar<br/>8B little-endian"]
```

### 5.1 Why two shard namespaces

The number `256` shows up twice and means two different things:

- **Account shard X** = `pubkey[0]`. Drives `shard_X.{data, keys, meta, row.tmp}`. Owns the account's data bytes.
- **Owner shard Y** = `owner[0]`. Drives `shard_Y.{owner.tmp, owner_index}`. A given owner's accounts cluster in **one** owner shard, regardless of which account shards their pubkeys live in.

```mermaid
flowchart LR
    AcctPK["account pubkey 0xA3...82"] -->|"first byte = 0xA3"| AS["account shard 163"]
    AcctPK -->|"via Row.meta"| OwnerPK["owner pubkey 0x07...11"]
    OwnerPK -->|"first byte = 0x07"| OS["owner shard 7"]
    AS --> Files1["shard_163.keys<br/>shard_163.meta<br/>shard_163.data"]
    OS --> Files2["shard_007.owner_index"]
```

`scan_by_owner(owner)` only ever opens one `shard_Y.owner_index`. The follow-up `get(account)` then bounces to whichever account shard owns the pubkey — typically scattered across many.

### 5.2 Sort key

Phase B sort comparator is `(pubkey ASC, (slot, av_id, av_offset) DESC)` so the first row of every pubkey-group is the most recent write across all AVs that touched it. The `Row` is 120 B precisely so this sort fits in mmap memory rather than needing an external sort.

### 5.3 Acknowledged debt

`merge.rs:9-12` is explicit:

> Orphaned data bytes from dropped duplicates stay in `shard_X.data`; dedup rate within one snapshot is low and a compaction pass is a v0.2 concern.

i.e. the single-pass design (vs the proposal's two-pass) writes every record's `data` to disk even if a later record supersedes it. The `keys`/`meta` files drop the dup; the data bytes stay as orphan padding.

---

## 6. On-disk layout

```
extracted/
├── bank_slot                       8B raw u64 LE · sidecar; "valid store" marker
├── shard_000.keys                  N × 32B pubkeys · sorted asc
├── shard_000.meta                  N × 64B DiskMetadata · lockstep with .keys
├── shard_000.data                  variable · raw account payloads only
├── shard_000.owner_index           M × 64B OwnerIndexEntry · sorted asc by owner
├── shard_001.keys
├── shard_001.meta
├── shard_001.data
├── shard_001.owner_index
├── …
├── shard_255.keys
├── shard_255.meta
├── shard_255.data
└── shard_255.owner_index
```

**Total file count: 1025** (`256 × 4 + 1`). All read-only after Phase D rename + sidecar write. No `meta.bin`, no magic, no version field, no CRC — `--re-use` keys off the presence of `bank_slot` (`main.rs:30`).

Transient files that exist only during build:

| name | written by | unlinked by |
|---|---|---|
| `shard_X.row.tmp` (120 B rows) | Phase A | end of Phase B |
| `shard_Y.owner.tmp` (64 B entries) | Phase C | end of Phase D (renamed in place) |

---

## 7. Serve path (`SnapshotReader` + `SnapshotServer`)

### 7.1 Reader

```mermaid
flowchart LR
    Open["SnapshotReader::open"] -->|"read 8B"| BS["bank_slot"]
    Open -->|"for X in 0..256"| K["mmap shard_X.keys"]
    Open --> M["mmap shard_X.meta"]
    Open --> D["mmap shard_X.data"]
    Open --> O["mmap shard_X.owner_index"]
    K --> R[("SnapshotReader<br/>4 x 256 Mmaps<br/>bank_slot<br/>total_accounts")]
    M --> R
    D --> R
    O --> R
```

Zero-length files (empty shards) map to `None` since Linux mmap rejects 0-byte maps. `total_accounts` is summed from `keys.len() / 32` across shards (`reader.rs:69-75`).

### 7.2 get(pubkey)

```mermaid
sequenceDiagram
    participant C as caller
    participant R as SnapshotReader
    participant K as keys mmap
    participant M as meta mmap
    participant D as data mmap

    C->>R: get pubkey
    R->>R: pick shard from first pubkey byte
    R->>K: cast_slice to bytes32 array
    K-->>R: binary_search returns idx
    R->>M: cast_slice to DiskMetadata array
    M-->>R: load metas at idx
    R->>D: slice from blob_offset of length blob_len
    D-->>R: data bytes
    R-->>C: AccountView with pubkey lamports owner executable data
```

`AccountView::data` borrows the underlying mmap directly — zero-copy for the lifetime of `&self`.

### 7.3 scan_by_owner(owner, callback)

```mermaid
sequenceDiagram
    participant C as caller
    participant R as SnapshotReader
    participant O as shard_Y.owner_index mmap
    participant G as get account

    C->>R: scan_by_owner owner f
    R->>R: shard_Y = owner first byte
    R->>O: cast_slice to OwnerIndexEntry array
    R->>O: lo = partition_point e.owner less than target
    loop entries from lo while owner matches
        R->>G: get entry.account
        G-->>R: AccountView
        R->>C: f view
        alt f returns false
            R-->>C: stop early
        end
    end
```

Note the **N+1 pattern**: one binary search to find the owner range, plus one `get` per hit (which is itself a binary search into another shard). The proposal's `owner.idx` packed `(shard, data_offset)` into the entry to avoid the second lookup; the shipped design trades that for a simpler 4-file layout.

### 7.4 Server

`SnapshotServer` is a blocking TCP accept loop with a thread per connection (`server.rs:64-98`). One request per connection. Three kinds, all defined byte-level in `bm_wire::snapshot`:

```mermaid
flowchart TD
    A["accept loop<br/>200ms shutdown poll"] -->|"new conn"| B["spawn thread<br/>bm-snap-tcp"]
    B --> C["read 1B kind"]
    C --> D{"RequestKind"}
    D -->|"GetInfo"| E["write bank_slot u64<br/>write total_accounts u64"]
    D -->|"GetAccounts"| F["read u32 count<br/>loop: read pubkey<br/>reader.get<br/>write 0 or 1 + body"]
    D -->|"ScanByOwner"| G["read pubkey owner<br/>read u8 include_data<br/>scan_by_owner<br/>stream 1+record then 0"]
    E --> H["flush + drop"]
    F --> H
    G --> H
```

`rent_epoch` is always written as `0` (`server.rs:36`) since it's not stored on disk. Wire keeps the field for forward compat.

---

## 8. Memory model

```mermaid
flowchart LR
    subgraph Build ["build path"]
        B1["BufWriter 256KiB x 512 handles<br/>approx 128 MiB"]
        B2["bounded 8 channel<br/>up to 8 x avg AV; hundreds MiB"]
        B3["Phase B mmap_mut row.tmp<br/>~320 MiB/shard x 8 parallel ~ 2.5 GiB RSS"]
        B4["Phase D mmap_mut owner.tmp<br/>~175 MiB/shard x 8 ~ 1.4 GiB RSS"]
    end

    subgraph Serve ["serve path"]
        S1["1024 mmap regions read-only<br/>page-cache backed; not heap"]
        S2["heap RSS at steady state<br/>tens of MiB"]
    end

    Build -.handoff.-> Serve
```

**Build:** dominated by the rayon-bounded mmap_mut sorts in Phases B/D (`SORT_PARALLELISM = 8` in `merge.rs:46`). All work happens in mmap memory; no in-RAM `HashMap` of `pubkey → meta`.

**Serve:** heap is effectively empty; everything is the kernel's page cache. Cold `get` is one shard's keys-binary-search worth of faults (~21 probes ≈ tens of µs warm, low ms cold). 1024 FDs open transiently during `open` then closed (memmap2 holds the mapping independently of the FD).

---

## 9. Wire boundary (unchanged)

`lib/wire/src/snapshot.rs` is the contract — three request kinds, hand-rolled length-delimited framing, no protobuf, no tokio. `bm-desh` is the only consumer today; the future `bm-replay` would also bind here. The wire format predates this rewrite and was not modified.

```mermaid
sequenceDiagram
    participant Desh as bm-desh
    participant Snap as bm-snap server

    Desh->>Snap: TCP connect, RequestKind GetInfo
    Snap-->>Desh: bank_slot u64, total_accounts u64

    Desh->>Snap: TCP connect, RequestKind GetAccounts (CLOCK_ID, EPOCH_SCHEDULE_ID)
    Snap-->>Desh: 2 records (present + body)

    Desh->>Snap: TCP connect, RequestKind ScanByOwner stake id, include_data=1
    loop until terminator
        Snap-->>Desh: present 1 + pubkey + body
    end
    Snap-->>Desh: present 0
```

---

## 10. Divergences from `bm-store-proposal.md`

For the proposal-vs-shipped diff in detail, see the side-by-side in the proposal review notes. Headline deltas:

| concern | proposal | shipped |
|---|---|---|
| crate | new `lib/store/` | folded into `lib/snapshot/` |
| AV ingest | extract to disk, open via `AppendVec` | parse tar-byte AVs directly, never staged |
| passes | two-pass (winners-only data write) | single-pass scatter + 3-phase merge |
| `ulimit -n` requirement | yes (≥500k FDs) | none |
| shard selector | `pubkey[31]` | `pubkey[0]` |
| files per shard | 2 (`data`, `idx`) | 4 (`keys`, `meta`, `data`, `owner_index`) |
| header | 64B `meta.bin` w/ magic, version, CRC32C | 8B raw `bank_slot` |
| owner index | one global `owner.idx`, packed `(shard,offset)` u64 | 256 per-owner shards, `(owner, account)` 64B; resolve via second `get` |
| record framing | self-describing 92B header per record | external (`keys[i]` + `meta[i]` + slice of `data`) |
| `rent_epoch` | stored | dropped; wire returns 0 |
| dedup debt | none (winners-only Pass 2) | orphan data bytes in `shard_X.data` |

What we gave up to get here: no version gate / torn-write detection, slower `scan_by_owner` (extra binary search per hit), unrecoverable `rent_epoch`, accumulating dedup orphan bytes.

What we got: zero `solana-accounts-db` dependency at runtime, no `accounts/<slot>.<id>` staging step (~470 GiB write avoided), no `ulimit` ops requirement, simpler single-producer/single-consumer scatter dataflow.

---

## 11. Empirical timings (1.14B-account mainnet, 12-core Debian)

Captured on `wip @ 1371022` ("revert phase D to mmap-rw sort"). Host: 12 vCPU / 31.3 GiB RAM / single `vda4` volume (1 TB). Snapshot already present locally — gossip + download skipped, extract started from `bm_snapshot::unpack`.

| Phase | Wall | Dominant bottleneck | CPU usage | Disk | Notes |
|---|---|---|---|---|---|
| A scatter | 584 s | disk write (~670 MB/s sustained on vda4) | 1 core (~83%) | 808 MB/s logged scatter throughput; vda peak 1.92 GB/s; iowait → 39% | Process RSS 1.7 → 4.2 GiB as the 512 `BufWriter`s fill |
| B sort+dedup | 119 s | rayon-bound 8-core sort | 8 cores (85–97%) | vda 884 MB/s during write-back | Process RSS 4.2 → 7.0 GiB (per-shard `mmap_mut row.tmp` sorts); dedup dropped 3.9M of 1.144B rows (~0.34%) |
| C owner-index scatter | 95 s | disk write (smaller payload than A) | mixed; workers in `D` | vda 952 MB/s; vda4 occupancy 543 → 608 GiB (~65 GiB of `*.owner.tmp`) | |
| D owner-shard sort | 377 s | **single-thread sort on a skewed mega-shard** | 1 core at 99%, 7 idle | 467 MB/s write-back; iowait → 0% once mmap resident | Process VIRT 46.9 GiB, RSS 27.3 GiB (page-cache-backed `mmap_mut`); the largest shard's sort time *is* phase D's wall time |

End-to-end extract: **1176 s (~19.6 min)** → ~969k accounts/s amortized. `merge::finalize` (B + C + D) reported `elapsed_s=592` (matches 119 + 95 + 377). Peak vda4 occupancy during build: 608 GiB (baseline 126 GiB + ~482 GiB transient + final shard files).

### 11.1 Where the time goes

```mermaid
pie
    title Wall-clock share (1176 s total)
    "Phase A scatter" : 584
    "Phase B sort+dedup" : 119
    "Phase C owner scatter" : 95
    "Phase D owner sort" : 377
```

Phases A and D together account for ~82% of wall time. Both are single-resource bottlenecks: A is bandwidth-bound on one volume, D is compute-bound on one core. Neither benefits from adding cores or RAM under the current design.

### 11.2 Headroom

- **Phase A:** 11 idle cores throughout. Only lever is disk bandwidth — NVMe stripe, or splitting the 256 scatter targets across two volumes. Adding CPU does nothing.
- **Phase D:** 7 idle cores throughout the long tail. Two candidate fixes:
  - `par_sort` on the `mmap_mut` slice of the big shard (smallest diff; would roughly halve D wall time on its own).
  - Pre-split oversized owner shards during Phase C so D's existing parallelism actually engages (larger surgery; subsumes the `par_sort` case and absorbs any future skew).

Phase B already saturates the rayon pool. Phase C is bounded by the same disk as A but moves ~10× less data, so it doesn't matter much.

### 11.3 Mmap balloon in Phase D

The skewed big shard's `mmap_mut` page-cache footprint grew to 27.3 GiB during sort — well past the per-shard estimate in §8 (`~175 MiB/shard × 8 ≈ 1.4 GiB total`). That estimate assumed roughly uniform shard sizes; under realistic owner skew (system program, SPL token) the largest shard alone runs ~20× the per-shard budget. On this 31.3 GiB host it fit comfortably in page cache; a 16 GiB host would page-thrash through phase D.

---

## 12. File:line reference

| concern | location |
|---|---|
| Boot decision tree | `bin/snap/src/main.rs:30-66` |
| Pipeline orchestrator | `lib/snapshot/src/lib.rs:97-135` |
| Tar walker + bank-slot derivation | `lib/snapshot/src/unpack.rs:25-92` |
| AV byte parser (custom; no `solana-accounts-db`) | `lib/snapshot/src/av.rs:167-253` |
| Phase A scatter writers | `lib/snapshot/src/av.rs:104-165` |
| `Row` / `DiskMetadata` / `OwnerIndexEntry` types | `lib/snapshot/src/av.rs:45-78` |
| Phase B sort + dedup | `lib/snapshot/src/merge.rs:111-182` |
| Phase C owner_index scatter | `lib/snapshot/src/merge.rs:184-242` |
| Phase D owner-shard sort | `lib/snapshot/src/merge.rs:244-286` |
| `SnapshotReader::open` + mmap matrix | `lib/snapshot/src/reader.rs:54-90` |
| `get` (binary search keys → meta → data slice) | `lib/snapshot/src/reader.rs:108-120, 153-166` |
| `scan_by_owner` (partition_point + N+1 get) | `lib/snapshot/src/reader.rs:122-151` |
| TCP accept loop | `lib/snapshot/src/server.rs:64-98` |
| Per-request handlers | `lib/snapshot/src/server.rs:100-223` |
| Wire format contract | `lib/wire/src/snapshot.rs` |
