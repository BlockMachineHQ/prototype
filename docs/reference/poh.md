# Proof of History (PoH) — deep concepts

**Subject:** what PoH actually is, how the hash chain works, how entries and ticks encode
it, how tx ordering is enforced, how PoH connects to shreds/slots/bank hash, and what PoH
does NOT do.

**Status:** learning note. All claims are cited to the Agave source identified by
the current `Cargo.toml` and `Cargo.lock` pins. Verify any checkout against those
pins before following file/line references. Read alongside
`docs/reference/turbine-repair.md` (shred/slot/fork vocabulary).

---

## 1. Why PoH exists

Classical distributed systems need clocks to agree on order. Wall-clock time is unreliable
across machines and can be manipulated. Solana's answer: replace global time agreement
with a **proof of sequential work** that every participant can independently verify in
parallel.

The key insight: SHA-256 is sequential. You cannot compute hash(hash(hash(seed))) by doing
the three calls in parallel — each depends on the previous output. So "how many hashes
were performed" becomes an honest, independently-verifiable elapsed-time signal.

```text
nobody can fake 100,000 sequential SHA-256 hashes faster than actually doing them
```

That is the entire cryptographic primitive. PoH is a public hash chain where:

- producing it requires sequential work (you cannot parallelize SHA-256 chains)
- verifying it is embarrassingly parallel across segments
- embedding data in it pins the data's position in time

---

## 2. The running hash chain

There is exactly one running hash value. The `Poh` struct (`entry/src/poh.rs:11-18`):

```rust
struct Poh {
    hash: Hash,                        // the current tip of the chain
    num_hashes: u64,                   // hashes done since the last entry was emitted
    hashes_per_tick: u64,              // cluster-wide constant: hashes between ticks
    remaining_hashes_until_tick: u64,  // countdown to the next tick
    tick_number: u64,
}
```

Three operations:

### hash(n) — let time pass

```rust
for _ in 0..n {
    self.hash = sha256(self.hash);  // plain sequential hash, no data
}
// poh.rs:64-75
```

This is pure "burning" of verifiable time with no data embedded. The leader calls this
during block production when there are no transactions ready to include.

### record(mixin) — stamp data into the chain

```rust
self.hash = hashv(&[self.hash, mixin]);  // mix in transaction signatures
let entry = PohEntry { num_hashes: self.num_hashes + 1, hash: self.hash };
self.num_hashes = 0;   // <-- reset to zero after every record
// poh.rs:77-91
```

This is how transactions get anchored into the chain. The `mixin` is a merkle hash of the
transaction signatures in this batch (`entry.rs:262-278`). The counter resets after every
record — this is the key to understanding `num_hashes` below.

### tick() — close a tick boundary

```rust
self.hash = sha256(self.hash);
let entry = PohEntry { num_hashes: self.num_hashes + 1, hash: self.hash };
self.num_hashes = 0;
// poh.rs:128-130
```

Ticks mark the passage of a fixed quantum of PoH time. A slot has a fixed number of ticks.

---

## 3. What an Entry is

Source: `entry/src/entry.rs:3,45-52`

```rust
struct Entry {
    num_hashes: u64,          // PoH hashes elapsed since the PREVIOUS entry
    hash: Hash,               // the chain tip at this point
    transactions: Vec<...>,   // 0 = tick entry; >= 1 = transaction entry
}
```

A block is a flat `Vec<Entry>`. Everything in the block is one of two kinds:

```text
tick entry        ->  transactions.is_empty()  (pure time marker)
transaction entry ->  carries >= 1 transaction
```

`is_tick()` is literally `transactions.is_empty()` (`entry.rs:257-259`).

### Critical: num_hashes is a TIME DELTA, not an index

Because `record()` and `tick()` **reset** `num_hashes` to 0 after every entry (`poh.rs:84`),
each entry's `num_hashes` records only the hashes done **since the previous entry**:

```text
entry 0 produced:  k0 hashes then record -> Entry { num_hashes: k0+1, hash: h0 }
  counter resets to 0
entry 1 produced:  k1 hashes then tick   -> Entry { num_hashes: k1,   hash: h1 }
  counter resets to 0
entry 2 produced:  k2 hashes then record -> Entry { num_hashes: k2+1, hash: h2 }
```

So `num_hashes` is a **time measurement between entries**, not a position counter. Position
comes from the entry's index in `Vec<Entry>` and the shred index it lives in.

---

## 4. How entries chain together

Each entry's `hash` is derived from the previous entry's `hash`:

```text
h[n] = sha256( h[n-1],  ...  [, mixin_n] )
           ^           ^
           previous     mixin = hash of this entry's tx signatures (for tx entries)
```

A concrete walk:

```text
seed = parent block's last_blockhash (or genesis seed)
tip  = seed

entry0 (txs A):  hash k0 times, then tip = sha256(tip, sigs(A))
   -> Entry { num_hashes: k0 + 1, hash: tip }      counter resets

entry1 (tick):   hash until next tick boundary
   -> Entry { num_hashes: k1,     hash: tip }       counter resets

entry2 (txs B):  hash k2 times, then tip = sha256(tip, sigs(B))
   -> Entry { num_hashes: k2 + 1, hash: tip }
```

This chain commits to:
- the exact order of entries
- the exact transactions in each entry (via the signature merkle mixin)
- the elapsed work between them (via num_hashes)

---

## 5. Why tx ordering cannot be messed up

Verification re-runs the exact hash chain and compares every tip:

```rust
Entry::verify(start_hash) -> bool {
    recompute sha256^num_hashes(start_hash) [+ mixin for tx entries]
    compare result to self.hash
}
// entry.rs:251-255
```

Replay calls this across a whole slot (`blockstore_processor.rs:1990-2010`, async PoH
verify path). If **anything** is different — reordered entries, changed transactions,
modified num_hashes — the recomputed tip diverges from `entry.hash`:

```text
InvalidEntryHash -> slot marked dead
```

There is **no way** to reorder entries or transactions inside an entry without detection.
The hash chain is a cryptographic lock on order.

One nuance: **within a single entry**, the set of transactions is committed by the
**signature merkle**, not by execution order. The Bank can therefore schedule
non-conflicting transactions from the same entry for parallel execution (account-lock-based
scheduling). What is committed is "these transactions were included here" — not
"transaction A executes before transaction B within this entry."

**Across** entries, execution order is strict and PoH-enforced.

```text
within entry:  order of txs is committed (by sigs merkle) but execution may parallelize
across entries: order is strict and hash-chain enforced
```

---

## 6. Ticks encode one slot of time

Two cluster constants control PoH timing:

```text
hashes_per_tick   — SHA-256 iterations between two tick entries
ticks_per_slot    — tick entries that constitute one slot
```

`verify_ticks` (`blockstore_processor.rs:1058-1105`) checks the accounting for a full slot:

```text
too many ticks           -> TooManyTicks
too few when slot full   -> TooFewTicks
slot does not end on tick -> TrailingEntry / InvalidLastTick
wrong hashes count       -> InvalidTickHashCount
```

Because both constants are cluster-wide, the sum of `num_hashes` values across all entries
in a slot equals `hashes_per_tick * ticks_per_slot` — **when the slot immediately
follows its parent**. The accounting is actually **cumulative tick height**, not a
fixed per-slot sum: a block built after K skipped slots carries the ticks for those
skipped slots too (its tick count covers `(K+1) * ticks_per_slot`), which is what
agave's `verify_ticks` checks against `bank.tick_height()`. (bm's S1 port originally
assumed the fixed per-slot sum and false-halted on a cluster-skipped slot; the fix
adopted the cumulative model — `lib/replay/src/feed.rs` `verify_ticks`.)

Timing is approximate — it is tuned so one slot ≈ 400 ms at mainnet. The hash rate of the
leader's CPU governs real latency, but correctness only cares about the cryptographic
count being consistent with the cluster constants.

---

## 7. The PoH producer vs verifier asymmetry

**Leader (producer):** single-threaded. SHA-256 is sequential; you cannot parallelize the
chain. The leader runs the Poh struct in a single thread (`poh_service`), recording
transactions as they arrive from BankingStage.

**Validators (verifiers):** can parallelize. Each entry depends only on the previous, so
the chain can be split into segments and each segment verified independently:

```text
segment 0: [entry0, entry1, entry2]   verify on core 0
segment 1: [entry3, entry4, entry5]   verify on core 1
...
```

Each segment starts from its anchor (the last hash of the previous segment), which is
known. This is the asymmetry that makes PoH practical — producing is slow (sequential),
but verifying is fast (parallel across segments).

---

## 8. PoH in the shred/slot/replay pipeline

Entries are the unit *inside* a block. Shreds are the *network transport* for those entries:

```text
leader produces entries
  -> serialize Vec<Entry> to bytes
  -> split bytes into DATA shreds (~1203 bytes payload each)
  -> erasure-code into groups: 32 data + 32 coding = 1 FEC set
  -> sign each shred (with shred_version in the header)
  -> broadcast via Turbine

validator receives shreds
  -> prefilter (version, root, window checks)
  -> sigverify (signed by scheduled leader for that slot?)
  -> store in Blockstore, track SlotMeta (consumed, received, last_index, etc.)
  -> FEC recovery: enough data+code in a set -> reconstruct missing data shreds
  -> when enough data ranges complete: deshred -> Vec<Entry>
  -> replay:  verify PoH chain, verify ticks, execute txs into Bank
  -> bank.freeze() -> compute bank_hash
```

---

## 9. PoH and the bank hash

Two hashes live downstream of PoH but are NOT the same thing:

### last_blockhash

The final PoH tip of the slot. Transactions include a `recent_blockhash` from this stream
to prove freshness and prevent replay across slots. The blockhash queue holds the last N
slot tips; a transaction referencing an expired blockhash is rejected.

### bank_hash

The slot's *state* commitment, computed when the bank freezes (`bank.rs:5083-5152`):

```rust
hash = hashv([
    parent_bank_hash,       // state chain: every slot builds on the last
    signature_count,        // number of signatures processed this slot
    last_blockhash,         // <- the final PoH tip
    accounts_lt_hash,       // <- lattice hash of all modified accounts
])
```

The `accounts_lt_hash` is an incremental hash that folds in every account state change
during the slot (using a lattice/XOR-like structure for efficient updates). It is the
state half; `last_blockhash` is the PoH half. Both are needed to reproduce the bank hash.

```text
PoH gives:      ordering + elapsed time + which txs were included
bank_hash gives: the resulting state after executing those txs in that order
```

A vote commits to the bank hash, which means agreeing on both the input order (PoH) and
the output state (account changes). Without PoH fixing the order, identical tx sets
executed in different orders could produce different account states — and validators would
disagree even with honest behavior.

---

## 10. What PoH does NOT do

PoH is only about **order and time within a single chain**. It does not:

- choose which fork wins (that is stake-weighted votes + Tower BFT)
- prevent equivocation (a leader can sign two conflicting slot variants; PoH doesn't stop that)
- prove the leader included all available transactions (censorship resistance is separate)
- prove transactions are valid (sigverify + SVM execution do that)

```text
PoH         -> within one block/chain: unforgeable order + elapsed time
fork choice -> across competing chains: stake-weighted votes (heaviest subtree)
sigverify   -> each shred signed by the correct slot leader
SVM         -> each transaction's signatures and account state changes are correct
bank_hash   -> the final state commitment after all of the above
```

---

## 11. Mental model summary

```text
                     ┌── seed (parent's last_blockhash)
                     │
hash(k0) ────────────┤    k0 plain hashes (time passes)
                     │
record(sigs(A)) ─────┤    mix in txs: tip = sha256(tip, sigs(A))
                     │    emit Entry { num_hashes: k0+1, hash: tip }
                     │    RESET counter to 0
                     │
hash(k1) ────────────┤    k1 plain hashes
                     │
tick() ──────────────┤    one hash, close tick boundary
                     │    emit Entry { num_hashes: k1, hash: tip }
                     │    RESET counter to 0
                     │
    ...
                     │
last tick ───────────┘    final PoH tip = last_blockhash

bank_hash = hashv([parent_bank_hash, sig_count, last_blockhash, accounts_lt_hash])
```

Key facts:

```text
Poh.hash         = the single running chain tip
num_hashes       = hashes since the PREVIOUS entry (a delta, resets every entry)
Entry.hash       = chain tip at this entry (the commitment)
tick entry       = transactions.is_empty()
tx entry         = has transactions; signature merkle is mixed into the chain
ordering         = hash chain; any change breaks the chain (InvalidEntryHash)
within-entry txs = execution may parallelize on non-conflicting accounts
ticks_per_slot   = how PoH encodes one slot of clock time
last_blockhash   = final PoH tip; used for tx expiry and feeds into bank_hash
bank_hash        = state + PoH commitment; what validators vote on
fork choice      = separate layer; stake-weighted, not PoH-derived
```

---

## 12. Questions asked

These are the exact questions asked while learning this material, with answers grounded in
the agave source. They expose the common confusions worth remembering.

---

### Q: "so num_hashes acts as an index? what do you mean PoH at the time of entry?"

**num_hashes is not an index.**

It is the count of sequential SHA-256 hashes performed since the **previous entry** was
emitted. Because `record()` and `tick()` reset the counter to 0 after every emission
(`poh.rs:84`), `num_hashes` accumulates only the work done since the last entry. It is a
**time delta**, not a position:

```text
num_hashes  -> elapsed hashes since last entry   (resets every entry)
position    -> Vec<Entry> index + shred index     (these are the actual ordering primitives)
```

**"PoH at the time of the entry"** means the current value of the running hash chain when
that entry was produced. The `Poh` struct holds one running `hash` (`poh.rs:12`). When
`record(mixin)` is called:

```rust
self.hash = hashv(&[self.hash, mixin]);   // chain tip mixed with tx signatures
```

`entry.hash` captures that tip. It cryptographically pins: *these transactions were
recorded at exactly this point in the hash chain, after exactly `num_hashes` more iterations
than the previous entry, and after every entry that came before it.*

---

### Q: "what are entries?"

An **entry** is the fundamental unit of the PoH stream — the thing that data shreds
actually carry once deshredded. Definition (`entry/src/entry.rs:45-52`):

```rust
Entry {
    num_hashes: u64,        // hashes since the previous entry (a delta)
    hash: Hash,             // the PoH chain tip at this point
    transactions: Vec<...>, // 0 = tick entry; >= 1 = transaction entry
}
```

A **block** is a flat ordered `Vec<Entry>`. There are two kinds:

```text
tick entry        ->  transactions.is_empty()   marks passage of PoH time
transaction entry ->  carries >= 1 transaction  embeds txs into the chain
```

The chain of `entry.hash` values is what enforces ordering — each hash derives from the
previous. Entries are what replay executes; shreds are just the UDP-sized transport
fragments carrying serialized entries across the network.

The path:

```text
entries  ->  serialize  ->  split into data shreds  ->  FEC-encode  ->  Turbine
                   (shreds are entries in transit)
receive shreds  ->  FEC recover  ->  deshred  ->  Vec<Entry>  ->  replay
```

---

### Q: "can we mess up the tx ordering?"

**No — not without immediate detection.**

PoH enforces ordering at three nested levels:

**1. Shred level.** Data shreds are index-ordered. `SlotMeta.consumed` tracks the highest
contiguous index from 0. Deshredding reconstructs bytes in shred-index order. You cannot
present shreds out of order.

**2. Entry level.** Each `entry.hash` chains from the previous entry's hash and mixes in
the signature merkle of that entry's transactions. Verification re-runs the chain:

```rust
Entry::verify(start_hash) {
    recompute sha256^num_hashes(start_hash) [+ mixin for tx entries]
    compare to self.hash
}
// entry.rs:251-255
```

Reorder entries → chain breaks → `InvalidEntryHash` → slot dead.

**3. Bank level.** The bank hash folds in `last_blockhash` (the final PoH tip) and the
accounts lattice hash. Any divergence in execution order that changed account state would
change the accounts hash and break the bank hash comparison.

One nuance: **within a single entry**, transactions are committed by their signature
merkle but the Bank may execute non-conflicting transactions from the same entry in
parallel (account-lock scheduling). The commitment is "this set of txs at this point in
the chain" — not "tx A ran before tx B inside this entry."

**Across** entries, order is absolutely strict and hash-enforced.

```text
within entry:    set committed by sig-merkle; execution may parallelize
across entries:  strict PoH-enforced order; any change breaks the hash chain
```

---

## 13. Source map (agave)

```text
entry/src/poh.rs:11-18           Poh struct (single running hash + counters)
entry/src/poh.rs:27-43           Poh::new
entry/src/poh.rs:64-75           hash(): iterate sha256, no data mixed
entry/src/poh.rs:77-91           record(): mix in tx signatures, emit entry, reset counter
entry/src/poh.rs:97-126          record_batches(): record multiple tx batches at once
entry/src/poh.rs:128-150         tick(): close tick boundary, emit tick entry
entry/src/entry.rs:3             "Entries cannot be reordered"
entry/src/entry.rs:45-52         Entry { num_hashes, hash, transactions }
entry/src/entry.rs:257-259       is_tick(): transactions.is_empty()
entry/src/entry.rs:251-255       Entry::verify(start_hash)
entry/src/entry.rs:262-278       hash_transactions / hash_signatures (merkle of tx sigs)
entry/src/entry.rs:280-312       next_hash / next_hash_with_signatures
entry/src/entry.rs:427-464       verify_entries_cpu / verify_entries_cpu_in_pool
ledger/src/blockstore_processor.rs:1058-1105   verify_ticks
ledger/src/blockstore_processor.rs:1972-2010   async PoH + tx verify in confirm_slot
ledger/src/shred.rs:121-132      DATA_SHREDS_PER_FEC_BLOCK, shred constants
runtime/src/bank.rs:2912-2938   bank.freeze()
runtime/src/bank.rs:5083-5152   hash_internal_state (bank hash inputs: parent, sigs, poh, accounts)
```
