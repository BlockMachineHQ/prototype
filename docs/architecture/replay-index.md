# BlockMachine — replay index requirements

**Subject:** what indexes a replay stage actually needs from a shred store, expressed as pseudo-code over the read path. This is the requirement that motivated the shred-store design — but pinned down to the *minimum* replay touches, so we don't rebuild more of Agave's Blockstore than replay needs.

**Status: SUPERSEDED — archived as the index-requirements rationale**
(2026-07-13). The durable shred store this note motivated was retired: the
current window (`lib/shred/src/window.rs`, the frontier-anchored resident ring —
`../design/frontier-anchored-shred-ring.md`) is **ephemeral** — it deletes its
`--shreds-dir` directory on open and persists nothing across restarts. The
*index requirements* distilled below remain valid and are implemented by
`ShredWindow`; fork choice and rooting — listed below as "a later milestone" —
have since landed (always-on, `lib/shred/src/fork_choice.rs`). Pseudo-code is
illustrative, distilled
from Agave 4.x (`agave/ledger/src/blockstore.rs`, `blockstore_meta.rs`,
`core/src/replay_stage.rs`). File:line citations are to the local agave checkout.

**Related:** `docs/reference/turbine-repair.md` (shred/FEC/replay concepts). The shred store these requirements shaped is implemented in `lib/shred/src/window.rs`.

---

## 1. The requirement in one sentence

Replay needs **slot-keyed random access**: given a slot, read its metadata, and read the contiguous run of data-shred payloads `[cursor, consumed)` chunked on data-complete boundaries, then deshred into entries. Nothing about that requires physical sharding — it requires an index keyed by slot plus a `(slot, index) -> payload` lookup.

Concretely, two capabilities:

```text
(A) per-slot metadata     slot -> { parent_slot, next_slots, consumed,
                                    completed_data_indexes, last_index }
(B) payload random access (slot, data_index) -> raw shred payload
                          must return the contiguous run [start, consumed)
```

Everything else Agave stores (coding shreds, erasure meta, merkle-root meta,
dead/duplicate/root CFs, the transaction-status family) serves FEC recovery,
duplicate/fork handling, RPC history, or cleanup — **not** the replay entry read.

---

## 2. Index structures

### Agave (durable, RocksDB column families)

```text
SlotMeta CF    slot              -> SlotMeta           (blockstore_meta.rs:116)
ShredData CF   (slot, index)     -> data shred payload
Index CF       slot              -> { data: bitvec, coding: bitvec }  (insert/repair accel)
ErasureMeta CF (slot, fec_set)   -> ErasureConfig      (FEC recovery)
ShredCode CF   (slot, index)     -> coding shred       (FEC recovery)
```

```rust
// blockstore_meta.rs:116 — the one struct replay actually depends on
struct SlotMeta {
    slot: Slot,
    consumed: u64,                 // # consecutive data shreds from index 0;
                                   // also the index of the first MISSING shred
    received: u64,                 // highest received index + 1 (gap detection)
    last_index: Option<u64>,       // set when LAST_SHRED_IN_SLOT seen
    parent_slot: Option<Slot>,     // fork ancestry
    next_slots: Vec<Slot>,         // children (fork descent)
    completed_data_indexes: BTreeSet<u32>, // indices flagged DATA_COMPLETE_SHRED
    // ... connected_flags, parent_block_id, replay_fec_set_index (V3) ...
}
```

### Our shred store (as shipped in `lib/shred/src/window.rs`)

```rust
// in-memory; rebuilt from segment scan on restart (no RocksDB)
struct SlotMetaLite {
    slot: Slot,
    parent_slot: Option<Slot>,
    consumed: u32,
    received: u32,
    last_index: Option<u32>,
    completed_data_ranges: Vec<Range<u32>>, // == derived from completed_data_indexes
    is_duplicate: bool,
    is_dead: bool,
}

// (B): the payload lookup
struct ShredLocation { segment_id: u64, offset: u64, payload_len: u16, /* ... */ }
type ShredIndex = HashMap<(Slot, u32 /*index*/, ShredType), ShredLocation>;
type SlotIndex  = HashMap<Slot, SlotMetaLite>;
```

`SlotMetaLite` is `SlotMeta` minus the fields replay doesn't read (`received` is
kept for repair). `ShredLocation` is our equivalent of the `ShredData` CF value
— a pointer into a segment file instead of a RocksDB value.

---

## 3. How the index gets populated (insert path)

The metadata replay depends on is a *byproduct of insertion*. This is why the
store — not a channel — must be the correctness boundary: `consumed` and
`completed_data_indexes` only become correct once every shred is durably indexed.

```rust
fn insert_data_shred(store, shred) {
    let (slot, index) = (shred.slot, shred.index);

    // (B): persist payload, record location
    let loc = append_to_active_segment(store, &shred.payload);
    store.shred_index.insert((slot, index, Data), loc);

    // (A): update per-slot metadata
    let m = store.slot_index.entry(slot).or_insert_with(|| SlotMetaLite {
        parent_slot: Some(shred.slot - shred.parent_offset),
        ..default()
    });

    m.received = max(m.received, index + 1);

    if shred.flags.contains(DATA_COMPLETE_SHRED) {
        m.completed_data_indexes.insert(index);   // marks END of an entry batch
    }
    if shred.flags.contains(LAST_SHRED_IN_SLOT) {
        m.last_index = Some(index);
    }

    // advance `consumed` across any contiguous run now present from index 0
    while store.shred_index.contains_key(&(slot, m.consumed, Data)) {
        m.consumed += 1;
    }

    // FEC recovery may synthesize missing data shreds, which re-enters here;
    // recovered shreds advance `consumed` exactly like received ones.

    maybe_notify_ready_range(store, slot, m);
}
```

Key invariant (Agave `get_completed_data_ranges`, blockstore.rs:4910):

```text
consumed is the first MISSING data index, so it is never itself a
completed_data_index. completed_data_indexes only ever holds indices < consumed
(once recovery has filled the gap) or in (consumed..received) (not yet replayable).
```

---

## 4. Replay read path 1 — fork-graph descent

Replay discovers which slots to replay by walking `next_slots` from a known
slot (Agave `get_active_descendants`, replay_stage.rs:1908; `get_slots_since`).

```rust
// "what children of `slot` exist and aren't dead?"  -> needs (A) only
fn active_descendants(store, slot) -> Vec<Slot> {
    let Some(m) = store.slot_index.get(&slot) else { return vec![] };
    m.next_slots.iter()
        .filter(|s| !store.slot_index.get(s).map_or(false, |c| c.is_dead))
        .copied()
        .collect()
}
```

`next_slots` is the only field here we don't strictly *have* to store: it is the
inverse of `parent_slot` and can be maintained as a side-index, or recomputed.
Agave materializes it; we can too, or derive it.

---

## 5. Replay read path 2 — entry fetch (the core dependency)

This is the function replay calls every pass to pull executable entries. It is a
near-verbatim distillation of Agave's `get_slot_entries_with_shred_info`
(blockstore.rs:4778) -> `get_completed_data_ranges` (4903) ->
`get_slot_data_in_block` (4936).

```rust
// replay's cursor `start_index` = how many shreds of this slot it already executed.
fn get_slot_entries(store, slot, start_index: u32) -> (Vec<Entry>, num_shreds, is_full) {
    // ---- (A): read metadata ----
    let Some(m) = store.slot_index.get(&slot) else { return (vec![], 0, false) };

    // ---- derive contiguous, data-complete ranges in [start_index, consumed) ----
    // each range ends at a DATA_COMPLETE index; chunks are back-to-back.
    let ranges = completed_data_ranges(start_index, &m.completed_data_indexes, m.consumed);
    if ranges.is_empty() {
        return (vec![], 0, m.is_full());   // nothing new contiguously available yet
    }

    // ---- (B): read payloads for those index ranges, deshred each chunk ----
    let mut entries = vec![];
    let mut num_shreds = 0;
    for r in &ranges {                      // r = start..=end (inclusive end)
        let payloads: Vec<&[u8]> = (r.start..=r.end)
            .map(|i| read_payload(store, slot, i, Data)) // ShredLocation -> bytes
            .collect();
        num_shreds += payloads.len();
        // deshred = strip headers, concat data regions, bincode-decode Vec<Entry>
        entries.extend(deshred_and_decode(&payloads));
    }
    (entries, num_shreds, m.is_full())
}

// blockstore.rs:4903 — the exact range logic replay depends on
fn completed_data_ranges(start: u32, completed: &BTreeSet<u32>, consumed: u32)
    -> Vec<RangeInclusive<u32>>
{
    debug_assert!(!completed.contains(&consumed)); // consumed is first missing
    if start >= consumed { return vec![]; }        // nothing contiguous past cursor
    let mut cur = start;
    completed.range(start..consumed).map(|&end| {
        let out = cur..=end;        // [cur, end] is one data-complete batch
        cur = end + 1;
        out
    }).collect()
}

// meta.rs:520
fn is_full(m: &SlotMetaLite) -> bool {
    match m.last_index { Some(li) => m.consumed == li + 1, None => false }
}
```

What this proves about the index:

- Replay never scans the whole slot — it reads `[start_index, consumed)` only.
  So the index must expose **`consumed` per slot** and **point-lookup payloads**.
- Replay reads in **data-complete chunks**, not raw shred-by-shred, so the index
  must track **`completed_data_indexes`** (our `completed_data_ranges`).
- Replay re-reads ranges (rollback, fork switch, recovered shreds), so the store
  must stay authoritative — the payload lookup (B) cannot be a one-shot channel
  send. (This is the §11/§12 "channel carries readiness, not authority" rule.)

---

## 6. What replay does NOT need (so we don't build it)

```text
ShredCode / ErasureMeta     -> only FEC recovery feeds (A)/(B); not the entry read
Index (per-slot bitvecs)    -> insert/repair accelerator; consumed+completed cover replay
MerkleRootMeta              -> duplicate detection input, not the read
DuplicateSlots / DeadSlots  -> gate readiness (is_dead/is_duplicate flags), not the read
Orphans / Root / BankHash   -> fork choice + rooting (has since landed)
TransactionStatus / AddressSignatures / Rewards / Blocktime / PerfSamples / BlockHeight
                            -> RPC + history; never replay
```

Of these, only **ErasureMeta/ShredCode (FEC)** and the **duplicate/dead flags**
are load-bearing for *correct* replay output, and both feed the same `(A)/(B)`
index rather than adding a separate replay read.

---

## 7. The real tradeoff (not sharding)

Agave's index *is* RocksDB: durable, authoritative, survives restart. Ours is
in-memory (`SlotIndex` + `ShredIndex`), rebuilt by scanning segments on restart
(`lib/shred/src/window.rs`). The decision that actually
matters is **how much of `(A)` we recompute from a cold segment scan vs.
checkpoint to disk** — `consumed` / `completed_data_indexes` / `last_index` per
slot are cheap to recompute but grow with retained bytes.

Physical layout (single-lane log vs. `slot % N` shards) is orthogonal: both
satisfy `(A)` via the in-memory `SlotIndex` and `(B)` via `ShredLocation`. The
replay index requirement does not ask for sharding.
