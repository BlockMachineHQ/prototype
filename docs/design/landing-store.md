# BlockMachine - sharded shred landing store discussion

**Subject:** open design discussion for capturing TVU shreds during snapshot bootstrap, storing them in-process, and feeding future replay without depending on an external time-series database or Agave Blockstore.

**Status:** SUPERSEDED design discussion — preserved as history. The landing
store was implemented as `lib/shred/src/window.rs` (`ShredWindow`, slot-indexed
disk segments), and vote-driven fork choice has since landed (always-on). Claims
below that fork choice is "deferred" are stale.

**Related:** `docs/design/shred-spool.md` describes a simpler FIFO spool. `docs/design/shred-storage.md` argues that replay needs a slot-indexed landing store rather than FIFO segment handoff. `docs/reference/turbine-repair.md` explains the Turbine, shred, FEC, repair, and replay concepts behind these decisions.

---

## 1. Current Direction

The current direction is a **sharded, slot-indexed shred landing store**.

```text
receiver
  -> prefilter
  -> sigverify
  -> sharded landing store
       append segment files
       in-memory shred index
       slot metadata
       FEC metadata + recovery
       duplicate/conflict detection
       ready-range notifications
  -> decode / replay
```

The important distinction:

```text
physical unit: append-only segment files
logical unit:  slot / FEC set / (slot, index, shred_type)
```

The store should not behave like:

```text
read next sealed file -> emit next slot
```

It should behave like:

```text
insert verified shreds by slot
track whether slot/FEC ranges became usable
notify replay that a logical range is ready
keep the store authoritative until root/prune
```

---

## 2. Requirements Driving This

- Capture TVU shreds while the snapshot is downloading.
- Avoid making repair responsible for a 30-minute bootstrap hole.
- Keep everything inside the `bm` binary for now.
- Avoid an external time-series database or streaming store.
- Avoid one file per slot.
- Preserve raw signed shred payloads.
- Use bounded RAM.
- Make disk overflow explicit.
- Give replay slot/range access, not only arrival-order access.
- Detect duplicate/conflicting shreds before they can be mixed.
- Make repair a gap filler, not the primary catchup path.
- Keep Agave Blockstore as a reference point, not an immediate dependency.

---

## 3. Why Early TVU Ingest Matters

If `bm` starts TVU only after snapshot download and unpack, it misses the entire download window.

At about 400 ms per slot:

```text
30 minutes ~= 4,500 slots
```

Depending on slot size, this can be hundreds of thousands to millions of shreds.

If those shreds are missed, repair must reconstruct:

```text
missing data shreds
missing code shreds
missing parent links
orphan ancestry
possibly duplicate-correct variants
```

That makes repair the main ingestion path. We do not want that. Repair should fill gaps caused by packet loss, FEC incompleteness, schedule uncertainty, or short startup delays.

---

## 4. Early Leader Schedule Bootstrap

Post-sigverify storage needs this map:

```text
slot -> expected leader identity pubkey
```

Today `bm` builds that map from the extracted snapshot store. That is too late for early TVU ingest.

Current bootstrap decision:

```text
use gossip to discover RPC peers
use getSlotLeaders(start_slot, limit <= 5000)
query multiple peers
accept a chunk when peers agree
mark this schedule as tentative
confirm later with the snapshot-derived local schedule
```

`getSlotLeaders` is preferred first because it returns the exact absolute-slot window sigverify needs.

Fallback note:

```text
If production RPC peers rate-limit chunked getSlotLeaders calls too aggressively,
switch this bootstrap path to getLeaderSchedule(Some(slot)) and derive the
needed slot window locally from the epoch-wide schedule.
```

Expected call volume with `getSlotLeaders`:

| Window | Approx slots | Calls per peer | 3-peer quorum |
|---|---:|---:|---:|
| 30 minutes | 4,500 | 1 | 3 |
| 1 hour | 9,000 | 2 | 6 |
| 20,000 slots | 20,000 | 4 | 12 |
| full epoch | 432,000 | 87 | 261 |

Do not fetch a full epoch with `getSlotLeaders` unless forced. If full-epoch fetch is needed, `getLeaderSchedule` is probably the better RPC shape.

---

## 5. Tentative Verification Model

RPC-derived leader schedules are not authoritative. They are useful for early filtering, but they are not a permanent trust root.

Proposed verification states:

```rust
enum VerificationState {
    TentativeRpc,
    LocalConfirmed,
    Rejected,
}
```

Early flow:

```text
RPC quorum schedule
  -> live TVU sigverify
  -> insert as TentativeRpc
```

After snapshot extraction:

```text
snapshot accounts
  -> local leader schedule
  -> confirm or reject TentativeRpc shreds
  -> replay only consumes LocalConfirmed data
```

This reduces raw unverified disk intake without permanently trusting RPC peers.

Contradiction:

```text
We want early verified storage, but the only early schedule source is external RPC.
```

The compromise is tentative verification plus later local confirmation.

---

## 6. Sharding Model

Shard by slot:

```text
shard_id = slot % shard_count
```

This gives one owner for all shreds in a slot.

Each shard owns:

```text
one active append segment
sealed segments
in-memory shred index
slot metadata
FEC metadata
segment metadata
```

Example layout:

```text
shred-store/
  shard-00/
    segments/
      000000000000000001.open
      000000000000000001.sealed
  shard-01/
    segments/
      000000000000000001.open
      000000000000000002.sealed
```

Why slot modulo sharding:

- All shreds for a slot are handled by one shard.
- FEC state for a slot does not need cross-shard locking.
- Slot duplicate detection stays local.
- File count scales with bytes and shard count, not with slot count.

What this does not solve:

- Global replay order still needs parent/slot metadata.
- Root pruning still has to handle mixed-slot segments.
- Hot leaders or slot bursts can skew shard load.
- Changing shard count after data exists is awkward.

---

## 7. Segment Record Shape

Store raw shred payloads, not Rust `Shred` structs.

Reason:

```text
raw payload is the signed wire artifact
Shred structs are crate-version internals
repair and duplicate proof logic need original signed bytes
```

Record fields should include:

```text
magic/version
slot
index
fec_set_index
shred_type
flags
parent_slot or parent_offset
verification_state
payload_hash
payload_len
payload bytes
```

Segment metadata should include:

```text
segment_id
min_slot
max_slot
record_count
live_record_count
payload_bytes
created_at
sealed_at
```

The record must be self-describing enough to rebuild indexes by scanning segment files after restart.

---

## 8. In-Memory Indexes

Minimum index:

```text
(slot, index, shred_type) -> ShredLocation
```

```rust
struct ShredLocation {
    segment_id: u64,
    offset: u64,
    payload_len: u16,
    payload_hash: [u8; 32],
    verification_state: VerificationState,
}
```

Slot metadata:

```rust
struct SlotMetaLite {
    slot: Slot,
    parent_slot: Option<Slot>,
    consumed: u32,
    received: u32,
    last_index: Option<u32>,
    completed_data_ranges: Vec<Range<u32>>,
    is_duplicate: bool,
    is_dead: bool,
}
```

FEC metadata:

```rust
struct FecSetMeta {
    slot: Slot,
    fec_set_index: u32,
    data_present: BitSet,
    code_present: BitSet,
    num_data_shreds: Option<u16>,
    num_code_shreds: Option<u16>,
    recovered: bool,
}
```

Technical explanation:

```text
consumed means the highest contiguous data shred index available from zero.
received means the highest observed data shred index, even if there are gaps.
last_index is the leader-declared final data shred index for the slot.
```

A slot is full when:

```text
last_index is known
and every data shred from 0..=last_index is present or recovered
```

---

## 9. Insert Path

For each verified shred:

```text
parse metadata
discard if slot <= root
route by slot to shard
dedup identical payload for same (slot, index, shred_type)
detect conflicting payload for same key
append record to segment
update shred index
update slot metadata
update FEC metadata
attempt FEC recovery if enough pieces exist
emit ready-range notification if contiguous data advanced
```

Critical rule:

```text
never let downstream channel acceptance be the correctness boundary
```

The correctness boundary is store insertion plus recoverability from disk and index rebuild.

---

## 10. FEC Recovery In The Store

FEC means Forward Error Correction. Data shreds carry block bytes. Code shreds carry parity bytes. If enough pieces of one FEC set arrive, missing data shreds can be reconstructed.

The store should track FEC sets and recover inside the store:

```text
for each (slot, fec_set_index):
    track data shreds present
    track code shreds present
    track erasure config
    if present_data + present_code is enough:
        recover missing data shreds
        insert recovered data shreds into the store
        update completed ranges
```

Do not rely only on `DATA_COMPLETE_SHRED`. If that shred is missing but recoverable, waiting for it can stall progress.

Contradiction:

```text
We want the store to be simple, but useful replay wants FEC recovery before replay sees the slot.
```

---

## 11. Ready Notifications

The store should expose a bounded notification channel, but that channel should carry readiness, not authority.

Preferred event:

```rust
struct ReadySlotRange {
    slot: Slot,
    parent_slot: Slot,
    start_index: u32,
    end_index: u32,
    is_slot_full: bool,
}
```

Replay/decode then asks the store for the data shreds in that range.

Why not send whole payload batches first:

- Payload batches make the channel feel like the source of truth.
- A full channel can tempt lossy `try_send` behavior.
- Replay may need to re-read ranges after rollback or fork changes.
- Repair and recovered shreds update the store, not an already-sent batch.

Contradiction:

```text
Payload batches are simpler to wire into today's decoder.
Ready-range notifications are closer to the replay substrate we actually need.
```

---

## 12. Backpressure And Overflow

Storage mode should not silently drop verified shreds after sigverify.

Preferred behavior:

```text
bounded channels
blocking send or send_timeout
disk append or explicit failure
disk cap hit -> fail closed or pause ingest
```

Avoid:

```text
try_send on critical storage path
delete oldest segment to make room without gap accounting
delete segment after partial downstream handoff
```

Technical caveat:

```text
UDP itself has no backpressure. Once our userspace pipeline stalls, packets can still be lost in kernel/socket/streamer buffers. The goal is not zero loss at the network boundary. The goal is no silent loss after a shred has been accepted into the verified storage path.
```

---

## 13. Repair Role

Repair should fill holes detected by the landing store.

Repair should not be required to reconstruct the whole snapshot-download window.

Repair API shape later:

```rust
missing_data_shreds(slot) -> Vec<u32>
missing_code_shreds(slot, fec_set_index) -> Vec<u32>
get_shred(slot, index, shred_type) -> Option<Vec<u8>>
insert_repaired_shred(payload) -> InsertOutcome
```

Repaired shreds must enter through the same path:

```text
verify leader signature
dedup
conflict detection
append/index
FEC recovery
ready notification
```

Tradeoff if we depend on repair too much:

- Simpler bootstrap now.
- Much harder catchup later.
- More peer load.
- More retry/rate-limit logic.
- More duplicate/fork conflict exposure.
- Replay stalls on missing parent chains.

---

## 14. Duplicates And Forks

A normal fork is usually different chains of slots. A duplicate is conflicting contents for the same slot or shred identity.

Minimum safe rule:

```text
same (slot, index, shred_type), same payload hash -> duplicate, ignore
same (slot, index, shred_type), different payload hash -> conflict, mark slot duplicate
```

Once conflicted:

```text
do not emit the slot as replay-ready
retain enough evidence for later policy
do not mix FEC pieces across variants
```

Technical explanation:

```text
signature verification only proves the scheduled leader signed the shred.
It does not prove this is the only valid version the leader produced.
```

Contradiction:

```text
We want to think about forks later, but duplicate detection has to exist before FEC recovery or replay can be trusted.
```

---

## 15. Rooting And Pruning

Root updates should come from replay later. Before replay exists, the snapshot bank slot can be used as an initial root.

Rules:

```text
do not insert slot <= root
skip or prune slot <= root
delete index entries for rooted slots
delete segment files only when every record in the segment is rooted/dead/unneeded
```

Mixed-slot segments make pruning harder. A segment may contain:

```text
rooted slot A
unrooted slot B
dead duplicate slot C
```

This means whole-file deletion will lag logical pruning unless segments are compacted or segment assignment becomes slot-range-aware.

Contradiction:

```text
Append segments are write-efficient, but root pruning wants slot-local reclamation.
```

---

## 16. Startup Recovery

If segment files are the source of truth, startup must rebuild memory state.

Recovery flow:

```text
scan shard directories
ignore or quarantine stale .open files unless we support truncation
read sealed segments in order
validate frame headers and payload hashes
rebuild shred index
rebuild slot metadata
rebuild FEC metadata
re-emit ready ranges if needed
```

Index checkpoints can come later if scan time is too high.

Contradiction:

```text
In-memory indexes keep writes fast, but restart cost grows with retained bytes.
```

---

## 17. What Will Bite Us Later

- Gossip currently has a known long-running RSS growth issue in this prototype. Early TVU ingest during snapshot download may require gossip to stay alive longer.
- RPC leader schedules are not authoritative. Tentative verification must not leak into replay as final truth.
- `getSlotLeaders` chunking is low-volume, but production RPC peers may still rate-limit it. Keep `getLeaderSchedule` fallback in the design.
- Epoch boundaries complicate schedule windows. The bootstrap refresher must fetch the next epoch before the current window expires.
- The current leader schedule builder approximates stake warmup/cooldown. Local confirmation could disagree with RPC at edges until this is tightened.
- Slot modulo sharding keeps slot-local state simple, but global replay order still needs parent-chain coordination.
- Segment files with mixed slots make pruning and compaction non-trivial.
- Duplicate conflicts cannot be ignored safely. Even if fork choice is deferred, conflicts must stop replay readiness.
- FEC recovery inside the store increases CPU and memory pressure in the write path.
- Backpressure after sigverify is controllable, but UDP packet loss before userspace acceptance is still possible.
- If root does not advance, disk cap eventually becomes a correctness failure.
- If a slot never receives `last_index`, the store needs a policy: wait, repair, mark dead, or time out. Each choice can be wrong.
- If we add sidecar checkpoints, crash consistency becomes a real storage protocol.
- If we avoid checkpoints, restart scan time may become unacceptable for large retention windows.
- If repair arrives before duplicate handling is solid, repaired shreds can inject conflicting variants into partially built slots.
- If the landing store grows too close to Agave Blockstore semantics, we should re-evaluate whether reusing Blockstore is cheaper than rebuilding a partial one.

---

## 18. Still Open

- Exact shard count and whether it should be static forever.
- Exact disk cap and whether overflow pauses ingest or terminates the process.
- Whether `TentativeRpc` and `LocalConfirmed` live in the same segment files or separate directories.
- Whether local schedule confirmation rewrites metadata or appends confirmation records.
- Whether ready notifications should be per completed data range, per FEC set, or per full slot.
- How much duplicate evidence to store before full duplicate proof handling exists.
- Whether recovered data shreds should be distinguishable from received data shreds in the public API.
- Whether startup recovery should trust sealed files without fsync-on-seal.
- Whether segment compaction is required before root advancement exists.
- Whether early TVU can run while snapshot download deliberately shuts gossip down today.

---

## 19. Agave Comparison

Agave's TVU storage path is roughly:

```text
ShredFetchStage
  -> sigverify_shreds
  -> WindowService
  -> Blockstore
  -> ReplayStage
```

Agave stores verified shreds immediately in Blockstore. Replay wakeups can be lossy because Blockstore remains authoritative.

BlockMachine's proposed path is narrower:

```text
receiver
  -> prefilter
  -> sigverify
  -> sharded landing store
  -> ready-range notifications
  -> replay/decode
```

Comparison:

| Area | BlockMachine landing store | Agave Blockstore |
|---|---|---|
| Purpose | In-process replay substrate and bootstrap buffer | Validator ledger substrate |
| Physical storage | Append segment files | RocksDB column families |
| Logical identity | `(slot, index, shred_type)` | `(slot, index, shred_type)` plus richer metadata |
| Replay source of truth | Landing store until root/prune | Blockstore until rooted cleanup |
| Early bootstrap | RPC-derived tentative leader schedule, later local confirmation | Bank/leader schedule cache inside validator |
| Read model | Ready ranges plus store reads | Slot entries, slot meta, subscriptions |
| FEC recovery | Should happen in store | Happens during blockstore insertion |
| Repair | Planned as gap filler | Integrated repair services |
| Forks | Parent metadata + vote-driven fork choice (landed) | Full replay/fork machinery |
| Duplicates | Detect conflicts, with full policy deferred | Duplicate/dead-slot handling and proofs |
| Restart | Rebuild in-memory index from segments or checkpoints | Durable blockstore metadata |
| Pruning | Root-based logical prune plus later compaction | Rooted cleanup over ledger database |
| External DB | None | Embedded RocksDB |

What we want to copy from Agave:

- Store shreds immediately after signature verification.
- Make storage, not a channel, the correctness boundary.
- Track slot metadata, not just raw bytes.
- Recover FEC before replay depends on the data.
- Treat repair as a store-driven hole filler.
- Do not silently mix duplicate variants.

What we are intentionally not copying yet:

- Full RocksDB Blockstore.
- Transaction status/address-signature indexes.
- Rewards, blocktime, perf samples, BigTable-like history.
- Repair serving to peers.
- Gossip duplicate proof protocol.
- Full validator fork choice.

Main risk:

```text
The useful subset of Blockstore may be larger than it looks.
```

If the landing store keeps accumulating slot meta, FEC recovery, repair lookup, duplicate state, root cleanup, restart metadata, and fork APIs, then it is no longer a spool. It is a small Blockstore. That may still be the right local design, but we should notice when we cross that line.

For the conceptual background behind these tradeoffs, see `docs/reference/turbine-repair.md`.
