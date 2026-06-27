# BlockMachine - shred storage comparison

**Subject:** comparison of storage shapes for verified TVU shreds while BlockMachine moves from a smoke-test decoder toward a replay-capable substrate.

**Status:** SUPERSEDED design note — preserved as history. Verified shreds land
in `lib/shred/src/window.rs` (`ShredWindow`, slot-indexed disk segments), and
vote-driven fork choice has since landed (the "Full fork-choice support: no"
matrix row below is stale).

**Scope:** future `lib/shred` storage stage, possible future `lib/ledger` or `bm_ledger`, and the `bin/bm` TVU/replay handoff.

---

## 1. Decision summary

The right target is not a pure FIFO spool and not one file per slot. The useful middle ground is:

```text
logical unit:  slot / FEC set / (slot, index, shred_type)
physical unit: bounded append-only segment files
```

That gives replay-friendly slot access without creating hundreds of thousands of files per day. It also avoids turning the decoder channel into the correctness boundary.

Recommended direction:

- Keep Agave's core invariant: once a shred passes sigverify, it should not silently disappear while replay may still need it.
- Do not implement physical file-per-slot sharding.
- Do not make sealed FIFO segment handoff the final source-of-truth model.
- Build a slot-indexed shred landing store over append segments if BlockMachine needs replay correctness.
- Use Agave Blockstore or a deliberate `bm_ledger` design if repair, fork rollback, duplicate proofs, or durable restart replay become requirements.

Short version:

```text
FIFO spool = good lag buffer
slot-indexed landing store = useful replay substrate
Agave Blockstore = full validator ledger subsystem
RocksDB = one possible storage engine, not the design itself
```

---

## 2. Terms

### Shred

A Solana shred is a small network fragment of a leader's slot output. Shreds are verified against the expected slot leader and then fed into FEC recovery and replay.

Shred identity is:

```text
(slot, index, shred_type)
```

`index` alone is not enough because data and code shreds can share index values.

### FEC set

FEC means Forward Error Correction. A FEC set is one erasure-coding group inside a slot:

```text
(slot, fec_set_index) -> data shreds + code shreds
```

Data shreds carry the block bytes. Code shreds are parity/recovery bytes. If enough data+code pieces arrive, missing data shreds can be reconstructed.

### Blockstore

Blockstore means Agave's ledger storage layer for shreds. It is not just a disk format. It includes the semantic API and metadata needed to answer questions like:

```text
Do we have shred (slot, index, type)?
Which data ranges are complete for this slot?
Is the slot full?
What is the parent slot?
Is this slot dead or duplicate?
Can repair serve this missing shred?
What can replay process from a root?
What can cleanup safely prune?
```

### RocksDB

RocksDB is an embedded key-value database. Agave implements Blockstore on top of RocksDB column families, but RocksDB is only the storage engine.

```text
Blockstore = ledger/shred storage semantics
RocksDB    = durable sorted key-value engine
```

BlockMachine can build Blockstore-like primitives without using RocksDB, but it cannot avoid the underlying semantic requirements if it wants validator-grade replay behavior.

---

## 3. Candidate designs

### A. Direct in-memory decode

Current `bm_shred` path:

```text
receiver -> prefilter -> sigverify -> decode -> drain
```

This is fine for smoke testing. It is not a storage design.

Strengths:

- Minimal code.
- Lowest latency.
- No disk IO.

Failures:

- Drops when bounded channels or decoder buffers fill.
- Cannot bridge snapshot/replay initialization time.
- Current decoder can drop old FEC sets under capacity pressure.
- No restart, no slot-indexed access, no repair, no replay correctness boundary.

### B. FIFO shred spool

The spool proposal in `docs/design/shred-spool.md`:

```text
sigverify -> RAM buffer -> append file -> sealed segment queue -> reader -> decode
```

Strengths:

- Simple sequential writes and reads.
- Bounded RAM.
- Good temporary lag buffer.
- Avoids a RocksDB ledger.

Failures:

- Arrival order is not replay order.
- Segment handoff can become the correctness boundary unless deletion waits for lossless downstream acceptance.
- FEC recovery state lives downstream, not in the store.
- Random access by `(slot, index, type)` requires scanning unless an index is added.
- Once indexes, slot metadata, recovery metadata, and roots are added, it starts becoming a small Blockstore.

### C. Physical file-per-slot sharding

Naive slot-wise storage:

```text
shred-store/slots/<slot>/shreds.log
shred-store/slots/<slot>/meta
```

Strengths:

- Easy mental model.
- Slot deletion is simple.
- Slot-local recovery reads are simple.

Failures:

- File count explodes. At roughly 400 ms per slot, mainnet produces about 216,000 slots per day.
- If each slot has `log + meta + index`, that is hundreds of thousands of files per day.
- Directory scans, fsyncs, file creation, open-file management, and startup recovery become their own bottleneck.
- Many slots are small or skipped, making per-slot files wasteful.

Conclusion: slot should be the logical unit, not the physical file unit.

### D. Slot-indexed landing store over append segments

Recommended middle design:

```text
receiver
  -> prefilter
  -> sigverify
  -> landing store
       append payload records to segment files
       update durable/in-memory index
       update slot metadata
       update FEC metadata
       recover missing data shreds when possible
  -> replay/decode reads by slot
```

Physical files scale with bytes, not slots:

```text
shred-store/
  segments/
    000000000000000001.log
    000000000000000002.log
    000000000000000003.log
  index/
    ...
```

Logical access is slot-based:

```text
insert_verified_shred(payload)
get_shred(slot, index, shred_type)
get_fec_set(slot, fec_set_index)
get_completed_data_ranges(slot, start_index)
slot_meta(slot)
mark_root(root)
prune_roots(root)
```

Strengths:

- Preserves sequential writes.
- Avoids file-per-slot explosion.
- Gives replay random access by slot/index.
- Allows FEC recovery to happen before replay owns the data.
- Gives a real correctness boundary: inserted into store and indexed.
- Can remain much smaller than Agave Blockstore if repair/RPC/fork-proof features stay out of scope.

Failures:

- More complex than FIFO spool.
- Needs metadata rebuild or metadata persistence.
- Needs conflict handling for same `(slot, index, type)` with different payload.
- Needs careful prune/compaction design because old segments may contain mixed rooted and unrooted slots.

### E. Agave Blockstore

Agave's full validator ledger storage path:

```text
ShredFetchStage -> sigverify_shreds -> WindowService -> Blockstore -> ReplayStage
```

Strengths:

- Battle-tested validator behavior.
- Durable restart and replay.
- Random lookup by slot/index/type.
- Slot metadata, completed data ranges, full-slot detection.
- Erasure recovery during insertion.
- Duplicate proof and dead-slot handling.
- Repair service integration.
- Rooted cleanup.

Failures for BlockMachine's current shape:

- Brings a broad validator ledger subsystem.
- Adds another RocksDB-backed store unless we reuse Agave's ledger path directly.
- Includes many responsibilities BlockMachine does not yet have: repair serving, duplicate handling protocols, blocktime/rewards/transaction status indexes, alternate blocks, and validator fork machinery.

---

## 4. Requirements matrix

| Requirement | Direct decode | FIFO spool | File per slot | Slot-indexed segments | Agave Blockstore |
|---|---:|---:|---:|---:|---:|
| Absorb verified shreds while consumer is paused | no | yes | yes | yes | yes |
| Bound RAM | partial | yes | yes | yes | yes |
| Sequential disk writes | n/a | yes | mostly | yes | no, LSM writes |
| Avoid huge file count | yes | yes | no | yes | yes |
| Read by `(slot, index, type)` | no | no | yes | yes | yes |
| Track FEC set completeness | decoder only | decoder only | yes | yes | yes |
| Recover missing data shreds before replay | no | no | possible | yes | yes |
| Persist recovered data shreds | no | no | possible | yes | yes |
| Completed data range API | no | no | possible | yes | yes |
| Slot full detection | no | no | possible | yes | yes |
| Root-based pruning | no | coarse | yes | yes | yes |
| Durable restart replay | no | weak | possible | possible | yes |
| Duplicate/dead-slot state | no | no | possible | minimal possible | yes |
| Repair serving | no | no | possible | possible but not included | yes |
| Full fork-choice support | no | no | no | no | yes |

---

## 5. Why Agave does not use only a FIFO spool

Agave's exact need is not simply:

```text
buffer shreds until replay catches up
```

It is:

```text
turn verified shreds into a durable, indexed, fork-aware ledger immediately
```

That requires semantic operations a FIFO spool does not provide:

- Replay reads by slot and data range, not arrival order.
- Repair asks for specific shreds by `(slot, index, type)`.
- Forks, orphan slots, duplicate slots, and dead slots are normal validator states.
- Erasure recovery should insert recovered data shreds before replay tries to process the slot.
- Restart must rebuild replay state from durable slot metadata.
- Cleanup must know root boundaries and avoid deleting needed fork data.

Agave could put a FIFO spool before Blockstore, but it would still need Blockstore. If the FIFO spool gained slot indexes, `SlotMeta`, erasure metadata, duplicate handling, roots, and repair lookup, it would effectively become Blockstore.

---

## 6. What BlockMachine needs next

The next storage layer should be designed around this narrower but replay-relevant primitive:

```text
preserve verified shreds by slot until they are rooted, abandoned, or explicitly discarded by policy
```

That is stronger than the FIFO spool's original primitive:

```text
preserve verified shreds until the local consumer catches up
```

Minimum capabilities for a non-toy replay substrate:

- Insert verified data and code shreds by `(slot, index, shred_type)`.
- Deduplicate identical shreds.
- Detect conflicting payloads for the same key.
- Track `parent_slot` from data shreds.
- Track data shred `consumed`, `received`, `last_index`, and completed data indexes.
- Track FEC set data/code presence and erasure config.
- Recover missing data shreds when enough data+code shreds exist.
- Persist or rebuild enough metadata after restart.
- Prune slots at or below root.
- Expose slot/range APIs to replay or decode.

Explicit non-goals unless the product target changes:

- Serving repair to peers.
- Gossiping duplicate proofs.
- Maintaining RPC transaction status/address-signature indexes.
- Blocktime, rewards, perf sample, and BigTable-style history indexes.
- Full Agave fork-choice database.

---

## 7. Recovery implications

The FIFO spool design can preserve raw shreds, but recovery remains fragile if recovery is only attempted downstream.

Correct storage-backed recovery should be driven by FEC metadata:

```text
for each (slot, fec_set_index):
    track data shreds present
    track code shreds present
    track erasure config
    if present_data + present_code >= required_data_count:
        recover missing data shreds
        insert recovered data shreds into the store
        update completed data ranges
```

Do not rely only on observing a `DATA_COMPLETE` data shred. If that shred is missing but recoverable from code shreds, a `DATA_COMPLETE` trigger can prevent recovery from ever running.

Recovery terms to keep separate:

| Term | Meaning |
|---|---|
| FEC recovery | Reconstruct missing data shreds from data+code shreds in one FEC set |
| Startup recovery | Rebuild indexes/metadata from persisted segment files after process restart |
| Network repair | Ask peers for missing shreds or serve missing shreds to peers |

The landing store should handle FEC recovery and startup recovery. Network repair can stay out of scope until BlockMachine needs validator-like liveness across gaps.

---

## 8. File layout implications

Do not use one file per slot.

Use append segment files with record headers:

```text
record {
  magic/version
  slot
  index
  fec_set_index
  shred_type
  flags
  payload_len
  payload_crc
  payload bytes
}
```

Maintain an index:

```text
(slot, index, shred_type) -> (segment_id, offset, payload_len)
```

Segment sizing should be based on write throughput and recovery scan cost, not slot boundaries. Reasonable starting points to evaluate:

```text
segment size: 256 MiB to 1 GiB
active segment shards: 1 to N, if one writer becomes a bottleneck
index checkpoint interval: every segment seal or every fixed byte threshold
```

Mixed-slot segments complicate pruning because a segment may contain both rooted and unrooted records. Options:

- Mark rooted slots dead in the index and reclaim bytes during background compaction.
- Use coarse slot-range segment assignment to increase whole-segment delete probability.
- Keep segment files append-only and accept temporary dead bytes up to a configured cap.

The invariant should be:

```text
logical unit is slot; physical unit is segment
```

---

## 9. Index engine choices

| Engine | Pros | Cons |
|---|---|---|
| In-memory index + segment replay | Simple, fastest writes | Restart scan cost grows with retained bytes |
| Sidecar checkpoint files | Keeps sequential IO, faster restart | Custom crash-consistency work |
| Custom mmap/hash index | High control and speed | Highest correctness burden |
| RocksDB custom CFs | Durable sorted lookup, mature | New RocksDB instance and write amplification |
| Agave Blockstore | Complete validator semantics | Broad dependency and subsystem scope |

RocksDB should be treated as an implementation choice, not as the architecture. If the architecture needs Blockstore semantics, use or build Blockstore semantics explicitly. If the architecture only needs a landing store, a custom append-segment layout may be enough.

---

## 10. Proposed direction

Replace the FIFO spool design target with a slot-indexed landing store if the next milestone is replay correctness.

Shape:

```text
lib/shred
  receiver
  prefilter
  sigverify

lib/ledger or lib/shred/store
  append segment writer
  shred index
  slot metadata
  FEC metadata + recovery
  root pruning
  startup rebuild/checkpoint

replay/decode
  reads completed data ranges by slot
```

Initial public API should look closer to Blockstore's useful subset than to a queue:

```rust
insert_verified_shred(payload) -> InsertOutcome
get_shred(slot, index, shred_type) -> Option<Vec<u8>>
get_fec_set(slot, fec_set_index) -> Vec<StoredShred>
get_completed_data_ranges(slot, start_index) -> Vec<Range<u32>>
get_entries_in_data_range(slot, range) -> Vec<Entry>
slot_meta(slot) -> Option<SlotMetaLite>
set_root(root)
prune(root)
```

The correctness boundary should be:

```text
payload record is durable enough for configured mode, and index/metadata can be recovered
```

Not:

```text
payload was sent to the decoder channel
```

---

## 11. Decision checkpoints

Answer these before implementation:

1. Is BlockMachine trying to survive process restart with unrooted shred backlog intact?
2. How many minutes or GiB of unrooted shreds must be retained?
3. Is network repair out of scope, or must missing FEC sets trigger repair eventually?
4. Should recovered data shreds be persisted into the store immediately? Recommended answer: yes.
5. Should duplicate conflicts only mark local slot state, or should duplicate proof handling be designed now?
6. Is a custom append-segment index acceptable, or should we use Agave Blockstore to avoid rebuilding validator semantics?
7. What is the deletion policy when root does not advance and disk cap is reached: fail closed, pause ingest, or best-effort gap mode?

Default stance for correctness-oriented replay:

```text
fail closed before introducing an unobservable gap
```
