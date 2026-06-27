# BlockMachine - shred, Turbine, and repair concepts

**Subject:** concise background for the Solana shred ingestion concepts that matter when designing BlockMachine's spool, landing store, repair, and replay path.

**Status:** reference note (evergreen agave background). This document is not an implementation plan. It explains the concepts that drive the design decisions in `docs/design/landing-store.md`. Note: the bm-specific framing (the unbuilt "landing store", deferred fork choice) predates the shipped `lib/shred ShredWindow` and the now-landed always-on fork choice — read the concepts, not the bm status.

---

## 1. One-Screen Model

Solana's data plane turns a leader's slot output into small signed network fragments called shreds, pushes them through Turbine, verifies them at receivers, repairs gaps, reconstructs entries, and feeds replay.

```text
leader for slot
  -> entries
  -> data shreds + code shreds
  -> Turbine broadcast tree
  -> TVU receive sockets
  -> shred version/root/window filter
  -> leader signature verification
  -> storage/index/FEC recovery
  -> completed data ranges
  -> replay
```

Important split:

```text
Turbine = live push path
Repair  = missing-shred pull path
Store   = local source of truth between both paths and replay
```

BlockMachine's core decision is where to place the durable-enough boundary. The current answer is:

```text
after sigverify, before replay/decode, inside a slot-indexed landing store
```

---

## 2. Control Plane vs Data Plane

The control plane tells us who exists and who should lead.

```text
gossip
leader schedule
RPC peer discovery
EpochSlots / completed-slot advertisements
repair peer selection
```

The data plane carries block bytes.

```text
Turbine UDP shreds
repair responses
FEC recovery
deshred into entries
```

Why this matters:

```text
We cannot verify a shred without control-plane schedule data.
We cannot replay a slot from control-plane data alone.
```

---

## 3. Slot

A slot is a leader's time window to produce ledger entries.

```text
slot -> scheduled leader -> entries -> shreds
```

Slots can be skipped. Numeric order is not enough to know replay order. Replay follows parent links and roots.

Decision implication:

```text
Do not design the reader as "next numeric slot" only.
The store needs parent_slot and connected-chain metadata.
```

---

## 4. Entry

An entry is the replay-facing ledger unit. It contains either transactions or ticks.

```text
entries are serialized
serialized bytes are split across data shreds
replay executes entries in slot order on a connected fork
```

Decision implication:

```text
Receiving a shred is not enough.
Replay needs contiguous reconstructed entry bytes.
```

---

## 5. Shred

A shred is a small signed network fragment of a slot.

Useful identity:

```text
(slot, index, shred_type)
```

`index` alone is not enough because data and code shreds can share index values.

Important fields:

```text
slot             absolute slot number
index            shred index inside the slot
fec_set_index    erasure coding group start/index
shred_type       data or code
signature        leader signature over shred data/root
flags            data-complete / last-in-slot bits for data shreds
parent_offset    data shred field used to derive parent_slot
```

Decision implication:

```text
The store key must include shred_type.
FEC buffers keyed only by index are unsafe.
```

---

## 6. Data Shreds

Data shreds carry the actual serialized entry bytes.

```text
data shred payloads -> deshred -> Vec<Entry>
```

Data shreds also carry fields that matter for slot metadata:

```text
parent_offset
DATA_COMPLETE_SHRED flag
LAST_SHRED_IN_SLOT flag
```

`LAST_SHRED_IN_SLOT` tells us the leader-declared final data shred index for the slot.

Decision implication:

```text
Slot completeness depends on data shreds, not code shreds alone.
The store should track last_index and contiguous data coverage.
```

---

## 7. Code Shreds

Code shreds are parity/recovery shreds. They do not directly carry replay entries.

```text
data shreds + code shreds -> FEC recovery -> missing data shreds
```

Code shreds are still critical. A missing data shred may be recoverable if enough other data/code shreds from the same FEC set arrived.

Decision implication:

```text
Do not store only data shreds.
Code shreds are what make packet loss survivable without network repair.
```

---

## 8. FEC Set

FEC means Forward Error Correction. A FEC set is an erasure coding group inside a slot.

```text
(slot, fec_set_index) -> data shreds + code shreds
```

If enough pieces are present, missing data shreds can be reconstructed.

Important distinction:

```text
FEC set != slot
slot contains many FEC sets
FEC recovery produces data shreds, not replay decisions
```

Decision implication:

```text
The store should track FEC metadata and insert recovered data shreds back into the store.
Replay should not be the first component to discover recoverable gaps.
```

---

## 9. Turbine

Turbine is Solana's live block propagation mechanism.

Instead of every leader sending every shred to every validator, validators form a deterministic fanout tree. Each node retransmits received shreds to a small downstream set.

```text
leader
  -> root of Turbine tree
  -> layer 1 nodes
  -> layer 2 nodes
  -> ...
```

The tree is shuffled per shred. The seed uses values like:

```text
leader id
slot
shred index
shred type
```

Why this matters:

```text
Turbine is efficient, but packet loss compounds across hops.
FEC and repair exist because live push is not guaranteed delivery.
```

Decision implication:

```text
Early TVU ingest is valuable because Turbine is the cheapest way to receive most shreds.
Repair should fill holes, not replace the whole live path.
```

---

## 10. TVU

TVU is the receiver-side validator pipeline for shreds.

For BlockMachine, the relevant part is:

```text
UDP sockets
  -> packet batches
  -> prefilter
  -> sigverify
  -> store/decode/replay
```

`bm_shred` currently binds TVU sockets and advertises them in gossip. That makes peers able to send Turbine shreds to us.

Decision implication:

```text
If TVU starts after snapshot download, BlockMachine misses the live push path for that whole window.
```

---

## 11. Shred Version, Root, And Window Filtering

Before expensive signature verification, receivers drop shreds that are obviously unusable.

Examples:

```text
wrong shred version
slot <= root
slot too far beyond max window
malformed index/header
```

Root means the local node has finalized or accepted all state up to a slot boundary. For this prototype, the snapshot bank slot is the initial anchor.

Decision implication:

```text
Filtering reduces junk, but it is not authority.
It does not prove the shred is from the correct leader.
```

---

## 12. Leader Schedule

The leader schedule maps each slot to the expected leader identity pubkey.

```text
slot -> leader identity
```

Sigverify needs this map. A shred signed by the wrong leader for its slot must be discarded.

BlockMachine has two schedule sources:

```text
RPC getSlotLeaders during early bootstrap
snapshot-derived local schedule after accounts store is ready
```

Decision implication:

```text
RPC-derived schedule should be tentative.
Snapshot-derived schedule should confirm or reject stored tentative shreds before replay consumes them.
```

---

## 13. Sigverify

Sigverify checks that a shred's signature matches the expected leader for that slot.

It proves:

```text
the expected leader signed this shred-shaped payload
```

It does not prove:

```text
the leader did not sign another conflicting version
the slot is complete
the parent chain is usable
the slot will win fork choice
```

Decision implication:

```text
Post-sigverify is the right place to store, but not enough to replay blindly.
```

---

## 14. Deshred

Deshred reconstructs serialized entry bytes from ordered data shreds.

```text
data shreds sorted by index -> deshred -> bytes -> bincode Vec<Entry>
```

Deshred assumes the data shreds belong to one coherent version of the slot/range.

Decision implication:

```text
Do not mix duplicate variants before deshred.
Duplicate/conflict detection must happen earlier.
```

---

## 15. Slot Completion

A slot is not complete just because we saw some high-index shred.

Useful metadata:

```text
received: highest observed data shred index
consumed: highest contiguous data shred index from zero
last_index: leader-declared final data shred index
```

A slot is full when:

```text
last_index exists
and data shreds 0..=last_index are present or recovered
```

Decision implication:

```text
The landing store should emit ready ranges based on contiguous coverage, not arrival order.
```

---

## 16. Completed Data Range

A completed data range is a contiguous sequence of data shred indexes that can be deshredded into entries.

```text
slot 100 data shreds 0..31 present -> range 0..32 ready
slot 100 data shreds 32..63 missing index 40 -> not fully ready
```

Replay may process ranges incrementally, but full slot checks still matter because ticks and last shred validation determine whether the slot is valid.

Decision implication:

```text
Ready notifications should probably be ranges, not whole segment files.
```

---

## 17. Fork

A fork is a competing parent chain.

Example:

```text
root 100
  -> 101 -> 103 -> 106
  -> 102 -> 104 -> 107
```

Forks are normal. Replay chooses which chain to build on using bank/fork-choice logic.

Decision implication:

```text
Storage should preserve shreds and parent links for multiple branches.
The landing store should not assume numeric slot order equals replay order.
```

---

## 18. Duplicate

A duplicate is conflicting data for the same slot/shred identity.

Example:

```text
(slot=120, index=5, type=data) -> payload A
(slot=120, index=5, type=data) -> payload B
```

Both can be signed by the scheduled leader. Signature verification alone does not reject this.

Minimum safe behavior:

```text
same key + same payload -> ignore duplicate
same key + different payload -> mark slot conflicted
```

Decision implication:

```text
Even if full duplicate proof handling is deferred, conflict detection cannot be deferred.
```

---

## 19. Dead Slot

A dead slot is a slot that replay determines cannot be valid.

Reasons can include:

```text
bad ticks
invalid entry stream
missing last shred after enough evidence
duplicate/conflict policy
wrong parent assumptions
```

Decision implication:

```text
The store may detect conflicts, but replay usually decides semantic death.
The store should expose enough evidence without pretending to be full fork choice.
```

---

## 20. Repair

Repair is the pull path for missing shreds.

Basic repair:

```text
store knows a slot/FEC set has holes
repair chooses peers likely to have the slot
repair requests specific missing shreds
responses go through verify + insert path
```

Repair should request specific objects:

```text
(slot, index, shred_type)
```

It should not be treated as:

```text
download this whole missing 30-minute ledger window
```

Decision implication:

```text
Repair needs slot/FEC gap metadata before it can be effective.
This is another reason the store cannot be a FIFO spool only.
```

---

## 21. EpochSlots

EpochSlots are gossip-advertised summaries of completed slots observed by validators.

Repair uses this signal to choose peers likely to have a requested slot.

```text
peer says it completed slot X
repair prefers that peer for missing shreds in slot X
```

Decision implication:

```text
Repair peer selection depends on gossip and slot-completion signals.
It is not just random HTTP-style fetching.
```

---

## 22. Orphan Repair

An orphan is a slot whose parent chain is not connected to any known fork/root.

Example:

```text
we have slot 700
slot 700 says parent is 698
we do not have 698 or enough ancestry to connect it
```

Orphan repair tries to discover parent relationships and missing ancestors.

Decision implication:

```text
If early ingest starts late, many live slots may look orphaned until historical gaps are repaired.
```

---

## 23. Snapshot Bootstrap

The snapshot gives BlockMachine an accounts state and a bank slot anchor.

Current issue:

```text
snapshot download takes time
TVU shreds continue during that time
waiting for snapshot before TVU creates a large missing window
```

Current design response:

```text
use RPC getSlotLeaders for tentative early sigverify
start TVU during snapshot download
store tentative verified shreds
confirm after local snapshot-derived schedule exists
```

Decision implication:

```text
Early schedule bootstrap reduces repair dependency but introduces tentative trust and reconciliation work.
```

---

## 24. Why FIFO Spool Is Not Enough

A FIFO spool preserves arrival order.

Replay needs logical order:

```text
parent chain
slot metadata
FEC recovery
completed data ranges
duplicate/dead state
root pruning
```

Arrival can look like:

```text
slot 105, slot 103, slot 106, slot 103, slot 104
```

Replay may need:

```text
slot 103 parent-connected and range-complete first
```

Decision implication:

```text
Use append segments as physical storage, but slot/FEC indexes as the logical model.
```

---

## 25. Why Not Depend On Repair For Bootstrap

Repair is slower and more stateful than live Turbine ingest.

Depending on repair for a 30-minute window means repair must handle:

```text
thousands of slots
large raw shred volume
peer selection
rate limits
timeouts
fork branches
orphan ancestry
duplicate variants
```

Decision implication:

```text
Capture live Turbine traffic early.
Use repair for holes after the landing store knows what is missing.
```

---

## 26. Key Decision Checklist

Use this checklist when evaluating a design change.

- Does it preserve raw signed shred payloads?
- Does it distinguish data and code shreds in keys?
- Does it avoid mixing duplicate variants?
- Does it keep storage as the authority instead of a channel?
- Does it support reading by slot/range rather than segment order?
- Does it let repair ask for specific missing shreds?
- Does it let FEC recovery write recovered data back into the store?
- Does it handle snapshot bootstrap without a large repair-only gap?
- Does it make overflow visible instead of silently deleting data?
- Does it have a root/prune story for mixed-slot segments?
- Does it still make sense if replay rolls back or switches forks?

---

## 27. Glossary

| Term | Meaning |
|---|---|
| Slot | Leader time window that may produce ledger entries |
| Entry | Replay-facing ledger record containing transactions or ticks |
| Shred | Signed network fragment of a slot |
| Data shred | Shred containing serialized entry bytes |
| Code shred | FEC parity shred used to recover missing data shreds |
| FEC set | Erasure coding group keyed by `(slot, fec_set_index)` |
| Turbine | Live UDP fanout tree for shred propagation |
| TVU | Receiver-side validator pipeline for shreds |
| Sigverify | Check that a shred was signed by the scheduled slot leader |
| Deshred | Reassemble data shreds into serialized entries |
| Repair | Pull protocol for missing shreds |
| EpochSlots | Gossip summary of completed slots used for repair peer choice |
| Root | Slot boundary at or below which data is finalized/prunable locally |
| Fork | Competing parent chain of slots |
| Duplicate | Conflicting payload for the same slot/shred identity |
| Dead slot | Slot replay determines cannot be valid |
| Landing store | BlockMachine's proposed local source of truth for verified shreds |
