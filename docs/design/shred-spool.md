# BlockMachine - shred spool pipeline

**Subject:** architecture for a temporary shred spool that absorbs verified TVU shreds while replay or another consumer is not ready to read them at line rate.

**Status:** SUPERSEDED / NOT BUILT — preserved as history. The FIFO spool
described here was not implemented; the shipped path is decode →
`lib/shred/src/window.rs` (`ShredWindow`). Vote-driven fork choice has since
landed (the "no fork-choice database" framing below is stale).

**Scope:** `lib/shred` and `bin/bm`. The spool sits between sigverify and FEC decode. It is not a replacement for agave blockstore and does not introduce a permanent ledger database.

**Related:** `docs/design/shred-storage.md` compares this FIFO spool shape with a slot-indexed landing store and Agave Blockstore. Read that first if the target is replay correctness rather than only a temporary lag buffer.

---

## 1. One-screen summary

```mermaid
flowchart LR
    R["UDP TVU sockets"] --> Recv["receiver<br/>PacketBatch"]
    Recv --> Pre["prefilter<br/>discard bad version/root/window"]
    Pre --> Sig["sigverify<br/>verified PacketBatch"]
    Sig --> Spool["shred spool writer<br/>RAM buffer + active append file"]
    Spool --> Seal["sealed segment queue"]
    Seal --> Read["segment reader"]
    Read --> Dec["FEC decode<br/>recover + deshred + entries"]
    Dec --> Replay["replay / placeholder drain"]

    Spool -. "append full RAM buffers" .-> Disk[("shred-spool/*.open")]
    Spool -. "seal for read" .-> Sealed[("shred-spool/*.sealed")]
    Read -. "delete after consume" .-> Gone(("unlink"))

    style Spool fill:#eef
    style Read fill:#efe
    style Dec fill:#efe
```

The writer owns exactly one mutable segment at a time. Incoming verified shreds first append to a bounded RAM buffer. When that RAM buffer fills, the writer appends the whole buffer to the active file with one sequential write and clears RAM. The active file stays writer-only until a reader asks for backlog. At that point the writer flushes RAM, closes the file, renames it from `.open` to `.sealed`, starts a new `.open` file, and hands the sealed segment to the reader. The reader parses the sealed file, feeds decode, and deletes the file after successful handoff.

### 1.1 Agave comparison

Agave does not handle this situation with a temporary spool between sigverify and decode. Its TVU path is:

```text
ShredFetchStage -> sigverify_shreds -> WindowService -> Blockstore -> ReplayStage
```

The important difference is that Agave makes Blockstore the source of truth immediately after shred signature verification. Wakeup channels into replay can be bounded and lossy because replay can always re-read `SlotMeta`, shreds, roots, and dead-slot state from Blockstore. The BlockMachine spool is intentionally narrower: it is a lag buffer for verified raw shreds, not a fork-aware ledger database.

| Area | BlockMachine spool | Agave |
|---|---|---|
| Purpose | Temporary catchup buffer | Validator ledger substrate |
| Placement | After sigverify, before local FEC decode | After sigverify, before replay, via `WindowService` |
| Storage | Sequential segment files | RocksDB Blockstore column families |
| Source of truth | Segment files until lossless handoff | Blockstore until rooted cleanup |
| Read model | Sequential sealed-file reader | Random access by slot/index/range |
| Replay unit | v1 emits per-FEC-set decoded entries | Replay reads completed data ranges/full slots |
| Erasure recovery | Downstream decoder only | During Blockstore insertion; recovered data shreds are inserted |
| Retransmit/repair | Out of scope | Integrated with retransmit and repair services |
| Forks/duplicates | Out of scope | SlotMeta, duplicate proofs, dead slots, alternate blocks |
| Restart | Requeue sealed files, drop stale open files | Durable ledger replay from Blockstore metadata |

This proposal should preserve Agave's most relevant invariant for this narrower component: verified shreds must not disappear silently while a correctness-mode consumer still needs them. It should not copy Agave's full Blockstore responsibilities unless BlockMachine later needs repair lookup, fork rollback, duplicate proofs, or durable ledger replay.

---

## 2. Problem

Today `bm_shred` has a straight in-memory path:

```text
receiver -> prefilter -> sigverify -> decode -> drain
```

That is enough for a smoke test, but it has two hard limits:

- If replay is not ready yet, verified shreds are dropped once bounded channels fill or once the placeholder drain consumes them without preserving them.
- If replay falls behind temporarily, RAM buffering is the only cushion. The current decode stage caps in-flight FEC sets, so pressure eventually means dropping the oldest sets.

The spool gives the process a sequential disk-backed buffer without adopting agave's full RocksDB blockstore. It preserves verified shreds long enough for a consumer to catch up, then deletes them.

This is weaker than Agave's durability model by design. Agave can crash and replay from Blockstore metadata. The v1 spool only promises a bounded lag buffer inside this process, with optional reuse of already sealed files after restart.

---

## 3. Goals and non-goals

### Goals

- **G1.** Store only verified, non-discarded shreds.
- **G2.** Bound RAM usage with a fixed-size append buffer.
- **G3.** Use sequential disk writes and sequential disk reads only.
- **G4.** Let the writer continue ingesting while the reader consumes older files.
- **G5.** Delete consumed files automatically.
- **G6.** Preserve enough shred metadata to feed FEC recovery and replay ordering.
- **G7.** Make overflow behavior explicit and observable.

### Non-goals

- **NG1.** No RocksDB blockstore.
- **NG2.** No repair service or random shred lookup API.
- **NG3.** No permanent ledger retention.
- **NG4.** No fork-choice database.
- **NG5.** No transaction status, address-signature, blocktime, rewards, or BigTable-style indexes.
- **NG6.** No attempt to replay unverified shreds after restart.

---

## 4. Placement in the current code

Current code in `lib/shred/src/lib.rs` wires:

```text
receiver::spawn
  -> prefilter::spawn
  -> sigverify::spawn
  -> decode::spawn
```

The spool should be inserted after sigverify:

```text
receiver::spawn
  -> prefilter::spawn
  -> sigverify::spawn
  -> spool::spawn
  -> decode::spawn_from_stored_shreds
```

This placement matters:

- Before sigverify, disk would fill with invalid packets and wrong-leader shreds.
- After decode, the spool would no longer contain code shreds and could not help FEC recovery.
- Between sigverify and decode, the spool sees raw verified shred payloads, including both data and code shreds.

The first implementation can keep the existing no-spool path available behind config, but the storage path should become the default once stable.

---

## 5. Segment lifecycle

### States

| State | File suffix | Owner | Reader visible? | Mutation allowed? |
|---|---:|---|---:|---:|
| Active | `.open` | writer | no | yes |
| Sealed | `.sealed` | reader | yes | no |
| Consumed | deleted | none | no | no |

### Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Open: create seq.open
    Open --> Open: append RAM buffer
    Open --> Sealed: flush RAM + close + rename
    Sealed --> Reading: reader opens file
    Reading --> Deleted: parsed + handed to decode
    Deleted --> [*]

    Open --> Deleted: startup recovery deletes stale open
    Sealed --> Sealed: startup recovery requeues existing sealed
```

### Normal flow

1. Writer creates `000000000000000123.open`.
2. Writer appends frames into RAM.
3. Once RAM reaches `ram_buffer_bytes`, writer writes that RAM chunk to the active file and clears RAM.
4. A consumer requests backlog, or active file reaches `max_segment_bytes`.
5. Writer flushes remaining RAM into the active file.
6. Writer closes the file.
7. Writer renames `000000000000000123.open` to `000000000000000123.sealed`.
8. Writer starts `000000000000000124.open` before doing any slow reader work.
9. Reader parses `000000000000000123.sealed`.
10. Reader deletes the sealed file after all records have been handed downstream.

The writer never appends to a file that a reader can open.

---

## 6. On-disk layout

Use a small custom binary format. It should be cheap to parse and should avoid serializing `solana_ledger::shred::Shred` directly.

### Segment header

```text
bytes[8]  magic = "BMSHRED\0"
u16       format_version = 1
u16       header_len
u64       segment_seq
u64       created_unix_ms
u64       min_slot_seen, or u64::MAX if empty
u64       max_slot_seen, or 0 if empty
u64       record_count
u64       payload_bytes
u32       header_crc32, optional in v2
```

For v1, the writer can reserve the header space at file creation and rewrite it before sealing. If we want strictly append-only writes, keep the summary in a sidecar `000...sealed.meta`, but the header rewrite is simpler and only happens once per segment.

### Record frame

```text
u32       frame_len, bytes after this field
u64       slot
u32       index
u32       fec_set_index
u8        shred_type      // 0=data, 1=code
u8        flags           // data_complete, last_in_slot bits if known
u16       payload_len
bytes[N]  raw shred payload
```

`payload_len` fits in `u16` for Solana shreds today, but `frame_len` stays `u32` to make forward-compatible skipping easy.

### Why raw payloads

The raw payload is what `Shred::new_from_serialized_shred` consumes and what `Shredder::deshred` eventually needs. Storing `Shred` structs would couple the file format to Rust enum internals and crate version details. Raw payloads keep the spool as a wire-level artifact.

---

## 7. Metadata extraction

The writer should avoid full shred deserialization on the hot path when possible. It can extract the record metadata from `solana_ledger::shred::layout`:

| Field | Source |
|---|---|
| `slot` | `layout::get_slot(payload)` |
| `index` | `layout::get_index(payload)` |
| `fec_set_index` | `layout::get_fec_set_index(payload)` |
| `shred_type` | `layout::get_shred_id(payload).shred_type()` or equivalent public access |
| `flags` | `layout::get_flags(payload)` for data shreds |

If the public layout helpers do not expose one field cleanly, v1 can deserialize `Shred` once in the spool writer and reuse the parsed values. The extra parse is acceptable for the first version because sigverify is already the expensive stage.

---

## 8. RAM buffer and active file behavior

The writer has two buffers:

- `ram: Vec<u8>` for framed records that have not been written to disk yet.
- `file: BufWriter<File>` for the active `.open` segment.

Algorithm:

```text
for verified shred:
    frame = encode_record(shred)
    if ram.len() + frame.len() > ram_buffer_bytes:
        active_file.write_all(ram)
        ram.clear()
    ram.extend_from_slice(frame)
    active_segment_stats.observe(shred)
    if active_file_bytes + ram.len() >= max_segment_bytes:
        seal_active_segment()
```

The active file is not opened by the reader. RAM is not visible to the reader until a seal. This gives the writer simple ownership and avoids locking around a file that is being appended and read concurrently.

---

## 9. Reader behavior

The reader consumes immutable sealed files. It should parse records sequentially and send them downstream as `StoredShred` values or directly into the FEC buffer.

```mermaid
flowchart TD
    A["sealed segment path"] --> B["open File"]
    B --> C["read and validate header"]
    C --> D{"next frame?"}
    D -->|"yes"| E["decode StoredShred"]
    E --> F{"slot <= root?"}
    F -->|"yes"| D
    F -->|"no"| G["send to decode"]
    G --> D
    D -->|"EOF"| H["delete segment"]
```

Delete after lossless handoff, not merely after a best-effort send. In correctness mode, the reader must either block until the downstream accepts every `StoredShred`, or use an explicit acknowledgment boundary from the downstream stage. `try_send` followed by deleting the segment would make the bounded decoder channel the source of truth and would silently weaken the spool into best-effort mode.

Delete after handoff, not after decode finalizes. The spool's responsibility is durable handoff from ingress to the decode/replay pipeline. If decode later drops an unrecoverable FEC set after accepting the records, retaining the raw segment would turn the spool into a repair/blockstore system, which is out of scope. Best-effort mode may choose to delete after a lossy send, but it must emit gap metrics and must not be used by replay correctness.

---

## 10. Commands and handles

`spool::spawn` should return a handle and a downstream receiver.

```rust
pub struct ShredSpoolConfig {
    pub dir: PathBuf,
    pub ram_buffer_bytes: usize,
    pub max_segment_bytes: u64,
    pub max_spool_bytes: u64,
    pub fsync_on_seal: bool,
}

pub struct StoredShred {
    pub slot: Slot,
    pub index: u32,
    pub fec_set_index: u32,
    pub shred_type: StoredShredType,
    pub flags: u8,
    pub payload: Vec<u8>,
}

pub struct ShredSpool {
    pub downstream: Receiver<StoredShred>,
    pub handle: ShredSpoolHandle,
    pub threads: Vec<JoinHandle<()>>,
}
```

The handle should expose small control operations:

```rust
impl ShredSpoolHandle {
    pub fn seal_for_read(&self);
    pub fn set_root(&self, root: Slot);
    pub fn stats(&self) -> ShredSpoolStats;
}
```

Internally, use a command channel:

```text
SealForRead
SetRoot(Slot)
Shutdown
```

`SealForRead` is idempotent. If the active segment is empty, it should not create an empty sealed file.

---

## 11. Decode integration

The current decoder consumes `PacketBatch` and parses `layout::get_shred(pkt)`. With the spool, decode should be split into two pieces:

- `FecDecoder`: owns the `(slot, fec_set_index) -> FecSetBuffer` map and recovery logic.
- Input adapters: `PacketBatch` adapter for no-spool mode and `StoredShred` adapter for spool mode.

Agave's replay-facing unit is not a FEC set. Agave stores data and code shreds, updates `SlotMeta.completed_data_indexes`, and replay reads contiguous completed data-shred ranges or full slots from Blockstore. BlockMachine v1 can keep the current per-FEC-set `DecodedFecSet` output because the immediate goal is buffering and smoke replay substrate work, but a future replay driver may want a completed-data-range or per-slot adapter instead.

Agave also performs erasure recovery during Blockstore insertion and inserts recovered data shreds before replay sees the slot. In this proposal, recovery stays in the downstream decoder. That means recovered shreds are not persisted back into the spool and are not retransmitted to the network. That is acceptable for a no-repair substrate, but it should remain an explicit divergence from Agave.

The FEC buffer should also fix one correctness issue before it becomes storage-backed. Today `FecSetBuffer.shreds` is keyed by `index` only. Data and code shreds can share index values in broader Solana semantics, and agave's identity is `ShredId(slot, index, shred_type)`. The buffer key should be:

```rust
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct BufferedShredKey {
    index: u32,
    shred_type: StoredShredType,
}
```

The parent map remains keyed by `(slot, fec_set_index)`.

---

## 12. Backpressure and overflow

The spool must not silently hide data loss. There are two valid policies.

| Policy | Behavior | Fit |
|---|---|---|
| Correctness | block, pause, or fail when `max_spool_bytes` is exceeded | default for replay |
| Best effort | delete oldest sealed segments and emit gap metrics | optional streamer mode |

Recommended v1 policy: correctness.

Implementation details:

- Use bounded channels between sigverify and spool.
- Prefer `send_timeout` over `try_send` on the sigverify-to-spool boundary when storage is enabled.
- Use blocking send, `send_timeout` with failure shutdown, or explicit acknowledgments on the spool-reader-to-decode boundary in correctness mode.
- Do not delete a sealed segment after a failed or lossy downstream handoff in correctness mode.
- Track total sealed bytes plus active file bytes plus RAM bytes.
- If `max_spool_bytes` would be exceeded, set an overflow flag and return an error through logs/metrics. For the first binary, shutting down is better than pretending replay can be correct after a gap.

The existing `try_send` pattern is acceptable for the smoke drain, but storage mode is explicitly about not dropping verified shreds.

Agave's closest boundary is stricter than the current BlockMachine path: verified shreds are sent into `WindowService` over an unbounded channel and then written to Blockstore. Later replay wakeups may be dropped because Blockstore remains authoritative. The spool should copy the first property, not the second: before deleting a segment, the next stage must have accepted the records losslessly.

---

## 13. Root and pruning

The spool does not need to retain shreds at or below root.

Root updates should come from the same place that updates `ShredFilterState::set_root`.

Pruning rules:

- Do not write incoming shreds with `slot <= root`.
- Reader skips records with `slot <= root`.
- Sealed segment can be deleted without reading if `segment.max_slot <= root`.
- Active segment is pruned only after seal; do not rewrite an active `.open` file to remove old records.

This keeps pruning sequential and simple.

---

## 14. Startup recovery

On startup, scan the spool directory before opening the first active file.

| Existing file | Action |
|---|---|
| `*.open` | delete or move to `lost/`; never trust partial active files |
| `*.sealed` | validate header and enqueue by sequence number |
| unknown suffix | ignore or move to `lost/` |

The recovery choice for `.open` should be delete in v1. Recovering partial frames is possible, but it adds code for a case that only matters if we promise crash-durable backlog. The first spool is a lag buffer, not a durable ledger.

If `fsync_on_seal = true`, the writer should:

1. flush `BufWriter`.
2. call `File::sync_data` or `sync_all`.
3. rename `.open` to `.sealed`.
4. fsync the directory if the target platform path is available.

Default should be `false` for throughput.

---

## 15. Metrics

Add a `ShredSpoolStats` snapshot and log it every 5-10 seconds.

| Metric | Meaning |
|---|---|
| `ram_bytes` | current unsynced RAM frame bytes |
| `active_file_bytes` | bytes already appended to `.open` |
| `sealed_segments` | number of files waiting for reader |
| `sealed_bytes` | total bytes waiting for reader |
| `records_written` | verified shreds written in the window |
| `records_read` | stored shreds handed downstream in the window |
| `segments_sealed` | active files sealed in the window |
| `segments_deleted` | files deleted after consume in the window |
| `old_root_skips` | records skipped because `slot <= root` |
| `overflow_events` | max-spool violations |
| `write_mib_s` | payload plus frame bytes written per second |
| `read_mib_s` | sealed bytes parsed per second |

Segment-level logs should include `seq`, `records`, `bytes`, `min_slot`, `max_slot`, and seal reason.

---

## 16. Configuration

Recommended CLI flags in `bin/bm/src/cli.rs` under the TVU heading:

| Flag | Default | Meaning |
|---|---:|---|
| `--shred-spool-dir` | `<ledger_dir>/shred-spool` | directory for segment files |
| `--shred-spool-ram-bytes` | `67108864` | 64 MiB RAM append buffer |
| `--shred-spool-segment-bytes` | `1073741824` | 1 GiB segment target |
| `--shred-spool-max-bytes` | `68719476736` | 64 GiB total spool cap |
| `--shred-spool-fsync-on-seal` | `false` | crash-resilient seal mode |
| `--no-shred-spool` | `false` | keep direct sigverify-to-decode path for smoke tests |

The defaults favor throughput and a bounded catchup window. Operators running on smaller disks can lower `max_bytes`; replay correctness then depends on staying under that cap.

---

## 17. Operating modes

### Buffering mode

Writer stores shreds. Reader is not running or is intentionally paused. This is useful while a snapshot/replay driver initializes.

### Catchup mode

Reader repeatedly requests seals and consumes sealed files while writer appends to newer files. This is the main mode for bridging from bootstrap to replay.

### Live mode

Once catchup reaches the active edge, there are two options:

| Option | Behavior | Recommendation |
|---|---|---|
| One-file lag | keep sealing and reading immutable files | v1, simpler |
| Tee live shreds | send to decode immediately while also spooling a short safety window | v2, lower latency |

Use one-file lag for the first implementation. It adds latency up to `max_segment_bytes / write_rate`, but it keeps ownership simple and avoids a split-brain live/backlog decoder.

Agave has no equivalent segment-seal latency because inserted shreds are immediately queryable by slot/index. If one-file lag becomes too visible, add a time-based seal trigger before adding a live tee. A small `max_segment_age_ms` keeps v1 ownership simple while bounding latency independently of write rate.

---

## 18. Implementation plan

### Step 1 - add stored-shred types

Create `lib/shred/src/spool.rs` with:

- `ShredSpoolConfig`
- `StoredShred`
- `StoredShredType`
- frame encoder/decoder
- segment filename helpers

Unit-test frame round trips with hand-built payload bytes or existing shred test fixtures if available.

### Step 2 - writer thread

Implement a writer that consumes verified `PacketBatch` from sigverify. It should skip discarded packets, extract raw shred payload bytes, frame them, buffer in RAM, append to the active file, and seal on command or size threshold.

Storage mode should use a non-lossy send path into the writer. If the writer cannot keep up and the spool cap would be exceeded, correctness mode should shut down rather than dropping verified shreds.

### Step 3 - reader thread

Implement a reader that consumes sealed segment paths, parses frames, skips old-root records, sends `StoredShred` downstream, and deletes files after EOF only after lossless downstream acceptance. A bounded downstream channel is fine, but a full channel must block the reader or trigger correctness failure; it must not cause segment deletion after a partial handoff.

### Step 4 - refactor decode input

Extract the current FEC buffering and `try_finalize` logic into an input-agnostic helper. Add a `decode::spawn_stored(Receiver<StoredShred>, exit)` entry point. Keep `decode::spawn(PacketBatch, exit)` for no-spool smoke mode if useful.

Keep the per-FEC-set output for v1, but isolate it enough that a later replay driver can switch to a completed-data-range or per-slot interface. That later interface would be closer to Agave's `CompletedDataSetInfo` and `get_slot_entries_with_shred_info` model.

### Step 5 - wire `bm_shred::spawn`

Change `bm_shred::spawn` to accept an optional `ShredSpoolConfig`. If present, wire `sigverify -> spool -> decode`. If absent, preserve `sigverify -> decode`.

### Step 6 - add CLI config

Add the spool flags to `bin/bm/src/cli.rs`. Default `--shred-spool-dir` from `ledger_dir.join("shred-spool")` in `main.rs`, since clap defaults cannot easily depend on another argument.

### Step 7 - integrate root updates

When `main` calls `stage.filter.set_root(bank_slot)`, also call `stage.spool.set_root(bank_slot)` if the spool is enabled. Future replay root advancement should update both handles together.

---

## 19. Failure modes

| Failure | Desired behavior |
|---|---|
| disk full | stop ingest or shut down with explicit error |
| reader slower than writer | spool grows until `max_spool_bytes`, then correctness failure |
| process crash with `.open` | delete stale `.open` at next startup |
| process crash with `.sealed` | requeue sealed files at next startup |
| malformed frame | stop reading that segment, move it to `lost/`, emit error |
| downstream channel full | block reader or fail correctness mode; do not delete segment after partial handoff |
| decode channel disconnected | stop reader and leave remaining sealed files intact |
| root jumps past sealed segment | delete segment without parsing |

Correctness mode should never silently skip a non-rooted segment.

---

## 20. Why not RocksDB blockstore

Agave blockstore is a validator ledger subsystem. It stores data shreds, code shreds, erasure metadata, slot metadata, duplicate proofs, transaction statuses, address signatures, blocktime, rewards, roots, orphans, and cleanup state. That is the right shape for a validator, but too broad for this substrate.

The BlockMachine spool needs only one primitive:

```text
preserve verified shred bytes until the local consumer catches up
```

A sequential segment spool gives that primitive with lower memory, lower write amplification, simpler deletion, and no new RocksDB instance. If future milestones need repair lookup or long ledger retention, that should be designed as a separate blockstore-like component rather than smuggled into this temporary spool.

---

## 21. Open questions

1. Should storage mode be mandatory once implemented, or should direct decode stay as a CLI option for latency smoke tests?
2. Should `fsync_on_seal` ever default to true on machines that use the spool for long bootstrap windows?
3. Should best-effort overflow mode exist, or should all spool users fail closed on gaps?
4. Should sealed segments be compressed? Initial answer: no. Shreds are small, latency-sensitive, and already network-shaped; compression adds CPU and delays catchup.
5. Should live mode tee directly into decode after catchup? Initial answer: defer until replay exists and needs lower latency.
6. Should v1 add a `max_segment_age_ms` seal trigger to bound one-file-lag latency under low shred rates?
7. Should downstream handoff be blocking sends or an explicit ack protocol? Initial answer: blocking sends are simpler for v1.
8. Should recovered data shreds be written back into the spool or a future store? Initial answer: no for the temporary spool; yes only if BlockMachine adds repair/blockstore responsibilities.
