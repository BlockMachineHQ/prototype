# bm: Owner Units as Fundamental Store Citizens — GPA Design v2.2

- **Status:** draft proposal. A design document explains rationale; it does not
  authorize implementation (CLAUDE.md authority order). Implementation requires
  an explicit operator decision against current code.
- **Date:** 2026-08-28 (v2.2); 2026-08-24 (v2.1); 2026-08-23 (v2).
- **Staging:** stage A = strong base + load-bearing consumers (incl. the
  §12 rewire); stage B = the streaming/query layer, landing only after a
  clean v11 schema run (§0.14, §16).
- **Derived against:** branch `v0.1-gpa` working tree, commit `857073c` —
  code-identical to the v2.1 derivation base `075604b` on `main` (the two
  intervening commits touch only this document). All bm file/line references
  verified against that tree, and the v2.2 corrections were re-verified
  directly against it. Agave-side behavior is background rationale from
  crate-level knowledge, **not** verified against a pinned checkout (identity
  is defined by `Cargo.toml`/`Cargo.lock` pins; filter limits, error shapes,
  and dataSlice semantics must be pinned against the fork at implementation
  time).
- **Supersedes:** the unpublished 2026-08-23 owner-index architecture drafts
  (v1 and the pre-land v2 working copy) as the design of record for this
  surface. v1's base-side on-disk format (§6), publish protocol, and startup
  convergence (§7) survive into this document largely intact; everything
  around them is revised.
- **v2.2 (2026-08-28) — review hardening.** Revised after an adversarial
  review and an independent fact audit, both against commit `857073c`.
  Material changes: the §12 input contract is specified (the tombstone
  source the v2.1 wording omitted) and its witness redefined to post-seed
  cache state; §14.3/§14.4 zero-lamport claims are corrected (the base
  index drops zero-lamport winners at extraction; the claimed known problem
  does not exist); §4.1's `Loc` size becomes a required pre-merge
  measurement with both layout outcomes priced; §16.7 keeps
  `delta_accounts()` behind a debug cross-check through the first clean v11
  run instead of same-commit deletion; §3.2 gains an explicit
  copy-granularity contract, lock-free base-nomination extraction, and
  cold-path stall honesty; §6 records the accepted in-place-replacement
  residual; decisions 15–19 recorded.

---

## 0. Operator decisions recorded (2026-08-23/24, decisions 1–14; 2026-08-28, decisions 15–19)

1. **Prototype rules.** bm is completely re-designable; fundamental format
   changes are expected. `SCHEMA_VERSION` bumps to **11** are acceptable; a
   v10 store is refused at open (existing `FreshSnapshotRequired` behavior).
    Consequence accepted: the current clean D1 extraction at slot `441110966`
    becomes non-reopenable by a v11 binary; the next D1 run requires a fresh
    snapshot (independently of v11, that extraction is not authorized for
    reuse, and the INGRESS / 2026-09-05 deadline separately forces an
    ingress-source decision for any later run).
2. **Delta-side owner identity lives inside the delta index itself** (Option
   A″): a dense `owner_id: u16` in `Loc::Live`. Chosen over resident per-owner
   membership maps (zero-RSS fit wins under the 32-GiB envelope) and over
   persisted delta-side index files (unsatisfiable crash-consistency burden
   under clean-shutdown-only reopen; pure write-path cost).
3. **Owner set changes across restarts remap**, they do not refuse (§5).
4. **Unindexed owners are refused at query time.** There is no slow-path full
   scan. Config is the query ACL (§8).
5. **Config carries zero query semantics.** Filters exist only as query
   parameters. Materialized filter artifacts are rejected as unsound (§9.1).
6. **Query surface bindings (CLI/RPC) remain deferred**; the normative
   contract is the protobuf schema in §10, designed now.
7. **Phase-2 consumers (stakes-seeding rewire) are designed here,
   implemented only after a separate operator decision** (§12).
   *Superseded 2026-08-24 by decision 12.*
8. **GPA is store-scoped, not overlay-scoped.** It reads the durable
   committed tail (`delta ∪ base`), never the hot overlay. Frontier freshness
   is not required, but an ancient store is refused using binding-owned slot-
   lag and last-commit-age limits (§7). No overlay change is part of stage A.
9. **No ordering guarantee.** Emission order is unspecified — agave-parity
   (agave's GPA order is likewise unspecified). Candidates stream
   shard-by-shard through the resolver; **dedupe is the scoped per-shard
   collect** (§3.2): each shard's delta entries and base nominations are
   observed together under that shard's read lock, so exactly-once holds per
   shard by construction even against concurrent commits. No sort, no merge,
   no cross-shard seen-set, no O(matches) transient buffer (§3.3).
10. **Full base-side scope accepted**, including the one-time ~531 GiB cold
    base pass on the acceptance-clock path (the current clean extraction's
    scale; the historical 528 GiB figure belongs to the retired terminal
    store). Weighed against a delta-side-only
    split and chosen deliberately: this design is the precursor to the
    proposed gRPC surface, and consumers are expected once it lands — so the
    pre-provisioned stake/vote indexes and the first-build cost are priced
    and accepted rather than staged behind a later gate.
11. **No cursor/resume in v1.** A broken or abandoned stream restarts from
    scratch; a full 5 M-account re-read is seconds warm. Ordered, resumable
    iteration can be added later as a schema evolution if a consumer needs
    it — it was cut because ordering guarantees would force a per-shard
    sort/merge and its transient RAM for a benefit no current consumer
    needs.
12. **Phase 2 is in scope** (supersedes decision 7): the stakes-seeding
    rewire lands with the index work. Stake/vote indexes become
    load-bearing in the same change, and the startup walk becomes the
    debug-and-measure instrument for the new machinery.
13. **Base-first staging.** Stage A = the strong base plus its consumers:
    delta `owner_id`, schema v11, remap, base owner files, convergence,
    `--gpa-index`, the freshness watermarks (§7 — v2.2 addition; §7 and
    §16.3 place them in stage A), and the §12 rewire (with the decision-16
    cross-check flag). Stage B = the streaming/query layer
    (§9.2 engine, §10-conforming store API) built on top of ready, measured
    work. Rationale: build the strong base first, then add the query layer
    so each stage is independently debuggable and measurable.
14. **Stage B unlocks on a clean v11 schema run** — one full cycle on D1:
    fresh extraction → replay with exact matches → clean stop → reopen →
    ≥128 new exact matches → clean stop. The 48-hour duration requirement
    stays waived exactly as STATUS records it today; the proto schema (§10)
    documents query-side alignment only and no query-layer code lands
    before that cycle passes. *2026-08-28 dependency note:* the cycle's
    shred ingress source must be named per STATUS blocker 7 / INGRESS
    (post-2026-09-05 availability is unresolved); stage B stays gated
    regardless of when the cycle runs, and nothing here authorizes the
    cycle itself.
15. **Rewire input contract (2026-08-28; corrects the v2.1 §12 wording).**
    `live` := §3.2 owner-unit merge members for stake/vote; `tombstones`
    := a full delta `Tomb` scan — tombstones cannot ride the owner units
    (they carry no owner) and are load-bearing for removing manifest-seeded
    members. The §15.1 witness asserts **post-seed cache state** (maps +
    exception candidates + next checkpoint blob), not merge output.
16. **Witness retention (2026-08-28; amends §16.7 and the stage-A gate).**
    `delta_accounts()` is *not* deleted with the rewire: it survives behind
    a debug cross-check flag that runs both paths at startup and asserts
    equal derived live-member and tombstone sets. Deletion lands as a
    follow-up only after the §0.14 cycle passes. The v2.1 gate wording
    ("seeding counts identical old-vs-new") was unmeasurable across the
    v11 schema boundary — no old binary can open the same store — and is
    replaced by this in-process cross-check.
17. **`Loc` size is a measurement, not a given (2026-08-28).** Measure
    `size_of::<Loc>()` pre and post before merging §4.1; record both
    numbers in the doc. If `repr(Rust)` tail-packing makes it 20 B today,
    the change grows it to 24 B: +4 B per live entry (≈ +20 MB anon RSS at
    5 M live entries) is accepted and priced in §11, not designed around.
18. **In-place base replacement is out of contract (2026-08-28).**
    Replacing `base/` + `accounts/` while preserving `meta/` defeats
    `store_id` (§6) and is accepted as an undetected residual; the
    content-hash alternative stays rejected. Revisit only if a real
    in-place-recovery procedure ever exists.
19. **Bootstrap owner set (2026-08-28).** bm-snapshot's
    `AccountsStore::open` call-sites install the builtin `{stake, vote}`
    set; the replay binary computes `{stake, vote} ∪ --gpa-index` and the
    §5 remap pass covers the difference on first replay open. bm-snapshot
    is touched only for the `open` signature (§17 revised accordingly).

---

## 1. Problem and premise

The account store (`bm-store`) has a production read surface of point
lookups only. Enumerating
accounts by program owner (`getProgramAccounts`, GPA) today requires walking
every account in the store. This design makes the **configured set of owners a
fundamental unit of the store** — present in the delta index
format, persisted store identity, startup convergence, and query contract —
so that owner-scoped enumeration never hurts replay, stays bounded-fresh by
contract, and never grows RSS.

The original v1 motivations stand corrected and extended:

- `AccountsStore::accounts_by_owner` (`lib/store/src/store.rs:605`) and
  `OverlayStore::accounts_by_owner` (`lib/replay/src/overlay.rs:264`) have
  zero production callers (the store method has a test caller; the overlay
  method has no callers at all). The epoch recompute uses the
  manifest-seeded, incrementally maintained `ReplayStakesCache` plus a
  delta-only walk (`store.delta_accounts()`, `bin/bm/src/main.rs:1320-1366`).
- The operator's frame for this revision: the **256-way pubkey[0] sharding**
  is what made the 32-GiB-RAM theory viable ("what made bm innovative
  first"). Owner units must ride on that backbone, not replace it, and must
  not increase RSS ("we can't increase RSS a lot").
- Owner-scoped enumeration reads the current durable store tail. It may trail
  the replay frontier by design, but must refuse when that tail is too old and
  must never slow replay.

### 1.1 Requirements

- Repeatable `--gpa-index <program-id>` config flag; stake and vote programs
  always included. The configured set is the **query ACL**: queries against
  owners outside it are refused, loudly, with a remediation hint.
- Convergence invariant: after startup, disk holds exactly the stake/vote
  indexes plus the configured set — nothing more, nothing less.
- Zero replay-path cost: no new per-slot I/O, no flush-queue sliding, no
  meaningful per-write CPU beyond a cache-hot map lookup.
- Zero-or-priced RSS growth for the delta-side mechanism (decision 17:
  zero if `Loc` is 24 B today, else the accepted, measured +4 B/entry —
  §4.1).
- Queries answer against durable current state (delta ∪ base) with agave-parity
  semantics: zero-lamport exclusion, filters, dataSlice projection, streaming.
- Fail-closed everywhere: malformed anything or stale admission → loud
  refusal, never a silently successful partial answer.

---

## 2. The core invariants (extended from v1)

> **The index locates; the durable read path decides.**

Owner indexes store only locations and membership, never account bytes, never
a copy of the owner field. Current account state is resolved at query time
from the durable delta and immutable base.

> **Config accelerates; the query API decides.** (New in v2.)

`--gpa-index` is an admission + acceleration knob. It never carries filters,
projections, or any other query semantics. There is no slow path for
unindexed owners — refusal is the honest contract (§8) — but the *semantics*
of an answered query never depend on how the owner came to be indexed.

> **Membership is an attribute of the index atom, not a shadow structure.**

The delta index entry (`Loc`) carries owner identity for configured owners.
This is the most literal realization of "owners as fundamental units": the
per-pubkey atom of the store knows which owner-unit a live record belongs to,
at zero bytes of additional in-memory cost.

---

## 3. Layer architecture

```
        ┌─ Layer 2: PRESENT ──────────────────────────────────┐
        │ zero-lamport rule · filters · dataSlice · streaming │
        ├─ Layer 1: RESOLVE (per-pubkey, durable shadows) ────┤
        │ delta Loc (owner_id) ──► base via file              │
        ├─ Layer 0: LOCATE ──────────────────────────────────┤
        │ base: owner_index/<P>.idx   delta: index owner_id  │
        └─────────────────────────────────────────────────────┘
```

### 3.1 Layer 0 — Locate

- **Base half:** `owner_index/<owner-hex>.idx` — pubkey-ascending packed array
  of `base::IndexEntry` records with a checksummed header bound to base
  identity. Contains only GPA-eligible base records (`owner == P && lamports
  > 0`; per §14.3 the base index already excludes zero-lamport winners, so
  the filter is defense-in-depth). Immutable after build; can never go stale
  against the immutable base (v1 §6 carries over verbatim: format,
  `BMOWNIDX` envelope, validation rules, tmp+fsync+rename publish, §6 of
  this doc). Because the file is pubkey-ascending, one shard's nominations
  (entries with `pubkey[0] == shard`) form a **contiguous sub-range** —
  binary-searched and gathered with no shard lock held (§3.2).
- **Delta half:** no artifact. Delta candidates are found by scanning the
  existing 256-shard delta index filtering `owner_id == P` — a pure RAM scan
  touching ~64 B/entry; record bytes are touched only per the §3.2
  copy-granularity contract (header + filter ranges + returned range, never
  the whole record when the query does not need it).

### 3.2 Layer 1 — Resolve

**The scoped per-shard collect (exactly-once against a weakly live tail).**
The naive composition — probe each base nomination against the delta, and
separately scan delta entries — is NOT exactly-once under concurrent
commits: a commit landing between a base probe (`NotInDelta` → emit) and
the delta scan re-adds the key to the delta half (double-emit); dually, a
commit landing after a shard's delta scan but before a base probe of that
key shadows the nomination the delta half already declined to own (miss).
The fix is scoping: every pubkey belongs to exactly one shard, so the query
processes one shard at a time and, **under a single hold of that shard's
delta read lock**, collects BOTH (a) the shard's delta-live entries with
`owner_id == P` and (b) the shard's base nominations for P, probing each
nomination against the same locked shard view. Both halves then observed
identical shard state, and the resolution rules below compose to
exactly-once per shard. Details:

- **Delta bytes are copied under the lock, not after — at query
  granularity, not record granularity.** The delta's read protocol protects
  a record only while the shard read lock is held — after release the slot
  can be recycled — so delta bytes must be copied while locked (exactly
  what `get` does today), and no callback ever runs under the lock. But the
  copy is bounded by the query's byte ranges, never the record: the header
  fields the zero-lamport re-check and `data_size` need (§9.2 tier table),
  the memcmp filter ranges, and the dataSlice-returned range. An unfiltered
  full-data query copies matched bytes per shard — bounded by the owner's
  footprint, not the store's; a chunked per-shard collect is the stage-B
  escape hatch if a pathological owner (unfiltered + huge matched bytes per
  shard) ever stalls a shard commit beyond the flush queue's 64-slot slack.
- **Cold-path honesty (v2.2).** Segments are mmaps: the first query after a
  restart — or on a cold page cache — takes major faults **under the shard
  read lock**, so "no I/O under the lock" holds only warm. The stall is
  bounded to one shard's commit, downstream of which sit the single flush
  worker and its 64-slot queue; replay eventually blocks. Priced, not
  hidden: stage A's only consumer (§12 seeding) runs quiescent on small
  stake/vote records, and stage B documents the stall and may pre-warm or
  chunk. The base half reads only the immutable append-vec mmaps post-lock
  and is unaffected.
- **Base nominations are extracted before the lock.** The owner file is
  pubkey-ascending, so the shard's nominations are one contiguous sub-range
  (§3.1) — gathered lock-free; only the per-nomination delta probe happens
  under the shard read lock, never an owner-file mmap walk under it.
- **Offline mode and stage-A seeding are unaffected**: the offline store is
  quiescent, and seeding runs before the flush worker exists,
  single-threaded — the collect is simply a scan in both.

Resolution rules, per collected candidate:

1. **Delta, per base nomination:** `Lookup::Found` → the nomination is
   shadowed and the base path never emits — the delta half (rule 2) owns the
   pubkey, and its `owner_id` decides membership (owner transitions away
   from P are handled for free: the entry's id is no longer P's);
   `Lookup::Deleted` → excluded; absent from delta → the base record *is*
   current state (base is immutable), so the nomination stands and emits —
   no re-read of the owner field needed.
2. **Delta half:** every delta-live entry with `owner_id == P` emits from
   the collected copy — including accounts that exist in the base under a
   different owner and were re-owned to P after the snapshot: P's base file
   cannot nominate them (the base owner is immutable), so the delta half is
  their only path. Rules 1+2 under the scoped collect yield exactly one
  emission per qualifying pubkey — no cross-half key set, no dedupe pass.
  The proof obligations (one pubkey → one shard; writer repoints under the
  shard write lock and frees only after readers drain, `Delta::put` /
  `free_old`; base immutable) are carried into the code as a safety comment
  on the collect, so the exactly-once invariant is re-argued wherever the
  traversal is edited.

**Durable-tail freshness, by contract.** GPA does not observe unsealed or
queued overlay writes. It reads the latest values that the single FIFO flush
worker has committed to `AccountsStore`. A query may observe newer commits as
it advances and is not a frozen-slot snapshot. The binding refuses admission,
and aborts a long stream, when either replay-to-store slot lag or time since
the last successful store commit exceeds its configured limit (§7). GPA never
takes an overlay lock.

### 3.3 Layer 2 — Present

- **Zero lamports = nonexistent** re-applied at resolution (defense in depth
  on top of the build-time filter); the flag is already in the record header
  being read.
- **Account data is read through the ordinary store read path** at the
  candidate's resolved location — read caching, mmap parsing, and
  fatal-path diagnostics behave identically to every other account read.
- **Streaming, never materialized:** bounded batches, per-batch callback.
  Never a materialized `Vec<AccountView>`.
- **Ordering: unspecified** (agave's GPA order is likewise unspecified;
  §0.9). Candidates stream shard-by-shard through the scoped collect of
  §3.2 — no sort, no merge, no cross-shard seen-set, no O(matches)
  transient buffer (per-shard collect buffers only; ~matches/256, e.g.
  ~4 MB for a 5 M-account owner). Base owner files remain pubkey-sorted
  internally (build-time sort is free); only the stream contract is
  unspecified.

---

## 4. Delta-side owner identity (the core v2 change)

### 4.1 `owner_id` in `Loc::Live`

`delta.rs:91` today:

```rust
enum Loc {
    Live { seg: u32, slot: u32, size: u32, class: u16, slot_size: u32 },  // size unmeasured: see below
    Tomb,
}
```

The payload (`3 × u32`, `u16`, `u32`) leaves 2 bytes of padding. v2 adds:

```rust
Live { seg: u32, slot: u32, size: u32, class: u16, owner_id: u16, slot_size: u32 }
```

The zero-growth headline is **conditional on a measurement still to take**
(decision 17). The payload (`3 × u32`, `u16`, `u32` = 18 B, aligned 20 B)
has 2 bytes of tail padding. Under `repr(C)`-style reasoning `Loc` is 24 B
today and stays 24 B — but under the `repr(Rust)` layout rustc actually
emits, the one-byte discriminant of this two-variant enum can be packed
into that tail padding, making `size_of::<Loc>() == 20` **today**; in that
case `owner_id` fills the padding exactly, evicts the tag, and grows the
enum to 24 B: **+4 B per live entry, ≈ +20 MB anon RSS at 5 M live delta
entries** — 0.25% of the 32-GiB envelope, and still 2.5–3× under the
rejected Option A's 50–65 MB (§4.5). Before merging §4.1: measure
`size_of::<Loc>()` pre and post, record both numbers here; the static
assertion pins the post-change size, and the recorded pre-change number is
what makes "zero growth" a checked claim instead of a layout guess. Both
outcomes are accepted and priced in §11. `owner_id` semantics:

- `0` = not a member of the configured owner set (the overwhelming common
  case; a plain write of a non-member account costs one failed map lookup).
- `1..=k` = dense id into the configured set (sorted, deduplicated at parse).
- Tombstones carry no owner and need none — they only exclude.

### 4.2 Write path

`AccountsStore::commit_slot` already receives `owner: Pubkey` in every
`AccountWrite` (`store.rs:123`). It resolves `owner → owner_id` via a
`HashMap<Pubkey, u16>` (k ≤ a few entries, always cache-hot) and passes the
id into `Delta::put`. Cost: one lookup per write, nanoseconds against a flush
worker already encoding records and writing mmap. A new
`owner_index_update_ns` counter (swapped at the feed's metrics cadence, the
`flush_commit_ns` pattern) makes the cost visible; its steady-state value is
the acceptance evidence that replay is unhurt.

### 4.3 Persistence and crash consistency — free

`owner_id` serializes with `Loc` inside the existing `state.bin` delta index.
No new artifact, no section, no rebuild pass, no fsync choreography. The
persisted `StoredState` gains one mandatory field:

```rust
struct StoredState {
    bank_slot: u64,
    owner_set: Vec<Pubkey>,          // NEW, mandatory under v11
    checkpoint: Option<StoredCheckpoint>,
    delta: DeltaSnapshot,
}
```

A state.bin lacking `owner_set` fails at open (`reject_trailing_bytes` /
decode error → `FreshSnapshotRequired`), never a silent default. The
`(owner_set, ids)` pair is always internally consistent on disk because both
halves are written by the same clean-shutdown serialization.

### 4.4 Schema v11 ledger

| Change | Effect |
|---|---|
| `SCHEMA_VERSION` 10 → 11, `STATE_MAGIC` `"BMSTAT10"` → `"BMSTAT11"` | v10 stores refuse at open with the existing `FreshSnapshotRequired` path; extend `schema_mismatch_errors` / `older_schema_store_fails_open` coverage to v10 |
| `Loc::Live.owner_id` (u16) | +2 B per live delta entry in state.bin (~+10 MB on a 250 MB state.bin at 5 M entries); in-RAM growth 0 or +4 B/entry per the §4.1 measurement |
| `StoredState.owner_set` | mandatory; missing/corrupt → refuse, never remap-from-garbage |
| `AccountsStore::open(dir)` → `open(dir, owner_set)` | the store stays program-agnostic; main.rs resolves stake/vote via `solana_sdk_ids` and merges `--gpa-index`; bm-snapshot's two call-sites install the builtin set (decision 19) |

### 4.5 The rejected alternatives (recorded with reasons)

- **Resident per-owner membership maps (Option A):** +50–65 B per member,
  anon RSS, permanent and unswappable. Stake+vote ≈ 50–65 MB; pathological
  SPL Token ≈ 150–320 MB — 2–4% of the ~8 GiB headroom over the observed
  ~24 GiB live set, forever. Rejected under the RSS constraint. (If a future
  RPC-grade surface needs O(members) instead of O(delta-index) scans, this
  becomes a *derived cache* upgrade layered on top of `owner_id` — nothing in
  A″ is throwaway.)
- **Persisted delta-side index files updated during replay (Option B):**
  under clean-shutdown-only reopen, a crash makes the store terminal and the
  files are never read — incremental per-slot durable updates buy nothing on
  any reopen path while costing random writes + fsync per slot on the single
  flush worker (bounded 64-slot queue slides → replay hurts). The only
  surviving variant, "write at shutdown," is just §4.3's free serialization
  with extra files. Rejected.
- **Slow-path full scans for unindexed owners:** rejected as a product
  decision (§8) — it would make config semantics-fuzzy instead of
  admission-clear.

---

## 5. Owner-set lifecycle and the remap pass

The configured set is fixed for the process lifetime. At `open`:

1. Parse + normalize the configured set (dedupe, sort, base58 decode via
   the existing `parse_pubkey` machinery — it is base58-only; no hex parser
   exists and none is added). Loud config error if the set
   exceeds **65,535** entries (dense ids `1..=u16::MAX`; `0` is reserved for
   non-members) or any member fails to parse.
2. Fresh/never-bootstrapped store: install the set; it persists with the
   first checkpoint. Nothing to remap. (The bootstrap open itself happens
   inside bm-snapshot with the builtin `{stake, vote}` set — decision 19 —
   so the first replay open with `--gpa-index` additions is a set change
   and takes one remap pass.)
3. Restored store, stored set == configured set: ids are directly valid.
   Zero cost — the comparison is a memcmp of two sorted `Vec<Pubkey>`.
4. Restored store, set differs: run the **remap pass** before replay (store
   lock held, flush worker not yet spawned):
   - For each shard, for each live `Loc`: read the record's owner header
     (32 B at record offset `+24`, `encode.rs:24`), resolve new id, update
     `Loc` in place under the shard write lock.
    - Metadata-only (≤ 64 B touched per live entry); transient RAM bounded
      per shard. Near-sequential faults require grouping each shard's
      entries by `(seg, slot)` — one per-shard sort of the candidate keys;
      without it the pass still works but faults randomly across the
      segment set. Either way it is a full metadata walk of the delta
      (~5 M scattered 64-B touches across ~20 GB of segments), not a cheap
      patch — "seconds-to-minutes," honestly.
   - Logged (entries scanned, ids changed, duration); any I/O or decode
     error fails startup loud.
   - Uniform full remap on any change — no add/remove special-casing;
     removals and re-adds fall out for free.
   - Crash mid-remap: nothing durable happened; the next start re-runs it.
5. Base-side convergence (§6) runs after the set is settled: build missing
   owner files, prune removed ones, validate existing — never rebuild valid
   files.

**Remap vs refuse — the recorded weighing.** Refuse-on-change wins only code
volume (~10 lines vs ~100 + tests). Remap wins everything else: a change
costs one bounded, visible, seconds-to-minutes pass instead of a full fresh
snapshot + ~531 GiB re-extraction (hours on D1); the owner set stays a config
knob rather than becoming store identity (the perverse incentive under
refuse: never touch the list; a future builtin-set change would brick every
existing store); and it is coherent with the base-side rule the operator
already accepted — adding an owner already costs one full base pass, which
strictly dominates the delta remap pass the same flag change triggers. Set
flapping costs one pass per change, visible in the startup log — priced,
accepted.

---

## 6. Base-side on-disk design (carried from v1, unchanged in substance)

New sibling directory `<db>/owner_index/` — one flat file per owner, alongside
`base/`, `delta/`, `meta/`. Hex-encoded owner pubkeys as filenames. Never
touches `base/`, `meta/version`, `state.bin`, `dirty`, or `SCHEMA_VERSION`
(owner identity enters state.bin via §4, not via these files). Own version,
deletable at any time. One exception to "never touches `meta/`": the files
bind to **`meta/store_id`** — a random 32-byte store identity stamped once
at first open under the store's exclusive lock (same inertness class as the
owner files themselves: a derived, deletable artifact).

File layout — `BMOWNIDX` envelope:

```
offset  size  field
0       8     magic "BMOWNIDX"
8       4     version (u32 LE)
12      8     entry_count (u64 LE)
20      8     bootstrap_bank_slot (u64 LE)   — from meta/bank_slot
28      8     base_count (u64 LE)            — Base::count() at build time
36      32    owner ([u8; 32])              — the owner this file indexes
68      32    store_id ([u8; 32])           — from meta/store_id
100     32    blake3 checksum of payload
132     ...   payload: entry_count packed IndexEntry records, pubkey-ascending
```

**Why `owner` and `store_id` (identity holes in the v1 header).** The v1
header bound a file to a base shape but not to *whose* index or *which*
base: (a) the owner lived only in the filename, so a renamed or copied file
passed every check and silently served another owner's candidates; (b)
`bootstrap_bank_slot` + `base_count` do not pin base *content* — two
extractions of the same snapshot produce equal values but different
`(av_index, offset)` assignments, so a file copied across such stores
validates clean yet points at wrong records: in-bounds wrong records are
silent wrong answers. The in-header `owner` closes (a); `store_id` closes
(b) with zero recurring cost (a content-hash alternative — blake3 over the
registry + shard indexes each start — was weighed and rejected as
unnecessary given the store identity already implied by the flock).

**Residual, accepted (decision 18, recorded v2.2).** `store_id` binds the
directory's lifetime, not base content. Replacing `base/` + `accounts/`
in place while preserving `meta/` (a manual-recovery scenario) leaves
`store_id`, `bootstrap_bank_slot`, and plausibly `base_count` equal — every
check passes while entries point at different records, the same
silent-wrong-answer class §6 exists to close. This is out of contract and
**undetected**; the content-hash alternative was re-weighed at v2.2 and
stays rejected. The bootstrap slot + `base_count` + `store_id` binding
covers every scenario in which `meta/` does not survive — which is every
supported path (network extraction wipes `db/`).

Payload record = existing `base::IndexEntry` (48 B, bytemuck-castable,
`lib/store/src/base.rs:46`). Storing `(av_index, offset)` means a query reads
account records directly with no shard binary search.

Validation rules (a file failing any is deleted and rebuilt): magic/version
exact; `132 + 48 × entry_count == file_len`; blake3(payload) == header
checksum; `bootstrap_bank_slot == meta/bank_slot`; `base_count ==
Base::count()`; `owner ==` the filename-decoded pubkey; `store_id ==
meta/store_id`. The binding must be the **bootstrap** slot, never the live
`store.bank_slot()` (which advances every slot and would force perpetual
rebuilds — v1 gotcha 1, restated because it is the one mistake that silently
destroys the never-rebuild property).

Publish: `<owner>.idx.tmp` → fsync → rename → fsync directory (the
`CaptureWriter::finalize` / `persist_state` pattern. v2.2 citation note:
`write_jump_sidecar` was cited here in v2.1 but it omits the final
directory fsync — it is not the pattern to copy). A crash mid-build
leaves at most a stray `.tmp`, garbage-collected on next start.

Build: single pass over all 256 shard `.idx` mmaps; per entry a header-only
read of the append-vec record (`offset..offset+96`; owner at `+64..96`,
lamports at `+48..56`; new `appendvec` helpers with independent bounds checks
— truncated append-vec fails loud, never OOB). Partition per owner, filter
`lamports > 0`, sort by pubkey, publish. All missing owners built in **one**
pass (startup cost is per-startup, not per-owner); rayon across shards.
Zero-match owner still gets a count-0 file. Skip entirely when no base exists.

Startup convergence order (in `bin/bm/src/main.rs`, after `open`, before
driver/feed): desired set = `{stake, vote} ∪ --gpa-index` → delete strays +
`.tmp` → validate existing (invalid → warn + delete + rebuild; valid → never
rewritten) → build missing in the single pass → any I/O error fails startup
loud → per-owner disposition logged (`built`/`kept`/`pruned`, counts,
durations).

API: `AccountsStore::converge_owner_indexes(&self, owners: &[Pubkey]) ->
Result<ConvergeReport>` plus a minimal loader for validation and tests.

**Memory note:** the base-side files are mmap'd file cache — reclaimable,
invisible to the 32-GiB anon-RSS envelope. This is why Layer 0 is safe to be
file-backed while the delta side must be zero-RSS (§4). First-build cost
honesty (v1 gotcha 8): one cold pass over the ~531 GiB `accounts/` tree, tens
of minutes on D1-class NVMe, on the acceptance-clock path; log actuals.

---

## 7. Consistency and freshness

| Mode | Consistency | Mechanism |
|---|---|---|
| Offline CLI on a clean store | the checkpoint `bank_slot` | store is quiescent: index + delta are a frozen view |
| Replay-attached | weakly live durable tail | base is immutable; delta shards are scanned briefly and independently; no overlay access or cross-shard snapshot |

Replay-attached admission compares the store's last completed `bank_slot` and
last successful commit time with a binding-supplied replay frontier and
binding-owned `max_lag_slots` / `max_commit_age` policy. Both limits must pass;
otherwise the query is refused as `STALE_STORE`. The 64-message flush queue is
not itself the policy because queue depth and numeric slot distance differ.

The store exposes both watermarks — `completed_store_slot` (the existing
`bank_slot` atomic, advanced by the flush worker's `commit_slot`) and a
last-successful-commit timestamp (one new atomic, written on the same path) —
because the policy is binding-owned: a debug CLI and an RPC-grade gRPC
surface want different strictness, and the store must not pick for them.
Without these two numbers the gRPC surface this design feeds cannot enforce
its own freshness contract. **Both land in stage A** (§16): stage B must
then require zero store changes and arrive as a pure consumer, so the clean
schema run that unlocks it (§0.14) remains valid for the store stage B
builds on.

**Last-commit-age initialization and clock (specified v2.2).** The
timestamp is a process-monotonic `Instant`, **initialized at open** when
the store opens with a valid checkpoint, and rewritten by each successful
`commit_slot`. A just-resumed clean store reports age-from-open, never a
stale pre-shutdown wall-clock age — there is deliberately no cross-process
clock (the wall clock is unused; it jumps and breaks policies). A query
racing the flush worker's first post-open commit observes the
initialization, not zero-epoch.

The completed store slot is a freshness watermark, not a consistency slot:
an iteration may mix durable states as commits continue. There is no cursor
and no resume — a broken or abandoned stream restarts from scratch (§0.11,
§10).

---

## 8. Config as query ACL; refusal contract

`--gpa-index <PUBKEY>` — repeatable, env `GPA_INDEX`, comma-delimited; exact
mirror of `repair_validators` (`bin/bm/src/cli.rs:283-290`). Duplicates
dedupe silently. Help text states the honest costs: first build for a newly
listed owner is one full base pass; steady state is ~48 B/account indexed on
disk; SPL Token alone ≈ 190–240 MB; the System program is the pathological
"indexes every wallet" case; and — new in v2 — **owners outside the set are
not queryable**; the refusal names the flag and the restart.

- No slow path, no `--allow-unindexed`, no escape hatch. The refusal is the
  product boundary, deliberately: admission is config; semantics are the
  query schema; neither borrows from the other.
- **Promotion loop (operator workflow):** evidence for adding an owner comes
  from the converge log (entry counts, build durations) and from operational
  need; demotion is one config edit + restart (prune is one pass). The doc
  states this explicitly so no one later "fixes" the refusal with a slow
  path — that decision is recorded here, not merely omitted.
- Stake and vote are always in the set (resolved in main.rs via
  `solana_sdk_ids`; the store stays program-agnostic) — load-bearing from
  the moment this lands: stage A's rewire (§12) makes them the input of the
  replay stakes-cache seeding.

---

## 9. Filters

### 9.1 The category ruling

Filters are **only ever query parameters**, evaluated against durable current
bytes at
query time. Two categories are rejected permanently:

- **Materialized filter sub-indexes** (config filters driving pre-built
  filtered views): unsound. A memcmp is a predicate over live data; a view
  built from the immutable base goes stale the moment any member account is
  rewritten in the delta. Serving from it violates "the index locates; the
  durable read path decides," and repairing it costs more than it saves. Note
  the contrast that justifies owner indexes: **owner is stable in the base**
  (immutable tier ⇒ nomination can never go stale); filter outcomes are not.
- **Config-level filter declarations** (named filter library, warmup lists):
  rejected as product-limiting — config would carry query semantics, freezing
  at startup what must be ad hoc at query time. The operator's words:
  "config level filters limits the product."

### 9.2 Engine

Filters never reduce candidate count (enumeration is fixed by the owner
index + delta `owner_id`); they reduce bytes read and bytes returned.

Per candidate, cheapest-first with early exit:

```
1. collect (§3.2)         per shard, under its delta read lock:
                           delta owner_id==P entries + base nominations
                           probed against the same locked shard view
2. read record header     (needed anyway for the lamports>0 re-check)
3. apply filters:
     a. data_size         data_len lives IN the header → +0 bytes of I/O
     b. memcmp(O, L)      read only data[O..O+L]
     c. non-match         skip the data read entirely
4. dataSlice projection   read only the returned range — a projection,
                           NOT a filter (agave applies filters to FULL data;
                           the slice only shapes output)
```

Byte-range costs by tier:

| Tier | `data_len` location | data starts at | filter read |
|---|---|---|---|
| Base (append-vec mmap) | record `+8..16` | `+136` | `mmap[off+136+O .. off+136+O+L)`, page-granularity faults; a 10 MiB account with `memcmp(0,32)` touches 1 page instead of ~2,560 |
| Delta (slab segment) | `+60..64` | `+64` | `Segment::read(off+64+O, L)` — the needed ranges were copied out under the §3.2 collect lock per the copy-granularity contract (header + filter ranges + returned range); the filter runs on the copy, never holding a shard lock across the callback |

Cost model: `candidates × (1 header page-touch + Σ filter-range touches) +
matches × returned bytes`. At mainnet scale: SPL Token, no filters ≈ ~5 M
candidates ≈ ~1 GiB sequential → seconds warm, NVMe-bound cold — bounded by
the owner's footprint, not the ~531 GiB store. dataSize-only ≈ index-read
speed. Selective memcmp collapses output, not scan.

Semantics to pin against the Agave 4.2.1 fork at implementation (designed
here, verified there): filter count/length limits (expected 4 / 256 B);
AND-composition; `offset + bytes > data_len` → account **excludes** silently
(agave parity); structurally malformed filter (offset/length overflow) →
query **refused** before any I/O; memcmp encoding (base58/base64) at the
binding layer.

Store-level type:

```rust
pub struct GpaFilter {
    pub memcmp: Vec<(u64 offset, Vec<u8> bytes)>,   // AND-composed
    pub data_size: Option<u64>,                     // exact match
}
```

The engine operates on borrowed byte ranges and is tier-agnostic.

---

## 10. Query contract — normative protobuf schema

IDL only: the Rust store API need not depend on protobuf until a binding
lands; bindings translate. This schema is the contract artifact.

```protobuf
syntax = "proto3";
package bm.query.v1;

// GPA query contract. Streaming, UNSPECIFIED order (agave-parity; §0.9),
// zero-lamport-excluded, durable-current-state-only: bm holds exactly one
// durable version per pubkey (no fork/version machinery), so there is NO
// historical/slot-parameterized query by design. Offline queries observe
// the clean checkpoint. Replay-attached queries read the weakly live
// durable store tail and never consult the hot overlay. No cursor, no
// resume: a broken stream restarts from scratch (§0.11).

message GpaQuery {
  bytes owner = 1;                 // 32-byte program owner; must be indexed
                                   // (stake/vote + --gpa-index), else refused
  repeated GpaFilter filters = 2;  // AND-composed; limit pinned to agave
                                   // (expected 4 incl. data_size) at impl
  DataSlice data_slice = 3;        // OUTPUT projection only — never filters
}

message GpaFilter {
  oneof kind {
    Memcmp memcmp = 1;
    uint64 data_size = 2;          // exact data length match
  }
}

message Memcmp {
  uint64 offset = 1;               // into account data (u64: matches GpaFilter
                                   // and agave's RpcMemcmp)
  bytes bytes = 2;                 // length cap pinned to agave (expected 256)
  // offset + len > data_len  =>  account EXCLUDES silently (agave parity),
  // malformed filter (overflow)    => query REFUSED before any I/O
}

message DataSlice {
  uint64 offset = 1;
  uint64 length = 2;               // offset+length > data_len => REFUSED
}

enum AccountSource {               // diagnostic provenance only
  ACCOUNT_SOURCE_UNSPECIFIED = 0;
  ACCOUNT_SOURCE_DELTA = 1;
  ACCOUNT_SOURCE_BASE = 2;
}

message GpaAccount {
  bytes pubkey = 1;
  uint64 lamports = 2;
  bytes owner = 3;                 // echoes query owner by construction
  bool executable = 4;
  uint64 rent_epoch = 5;
  bytes data = 6;                  // sliced when data_slice set, else full
  uint64 modification_slot = 7;    // bm-specific: exact-replay debugging
  AccountSource source = 8;        // optional diagnostic
}

message GpaBatch {
  repeated GpaAccount accounts = 1;
  uint64 completed_store_slot = 2; // freshness floor at batch emission
  uint64 observed_frontier_slot = 3;
  uint64 last_commit_age_ms = 4;
}

service BmQuery {
  // Server-streaming; batch size is server policy (count- and byte-bounded).
  rpc GetProgramAccounts(GpaQuery) returns (stream GpaBatch);
}

// In-band refusal codes for bindings without status semantics (offline CLI):
//   UNINDEXED_OWNER      — not in stake/vote ∪ --gpa-index; hint: add flag,
//                          restart; converge log then reports entry counts
//   FILTER_LIMIT         — too many filters / memcmp bytes too long
//   SLICE_OUT_OF_RANGE   — data_slice beyond an account's data_len
//   STALE_STORE          — slot lag or last-commit age exceeds binding policy
// All refusals occur before any data I/O except SLICE_OUT_OF_RANGE, which is
// detected per-candidate against that account's header and aborts the stream
// fail-loud (agave errors the whole query — parity to verify at impl).
```

Design notes:

- **No slot parameter anywhere.** Single-version store; historical GPA is
  impossible, not merely unimplemented. The doc says this as a property.
- **`modification_slot` + `source` are deliberate bm-specific diagnostics**
  agave's RPC does not return — they are what make "interrogate
  exactly-replayed state" a wedge (e.g., spotting a stale delta entry during
  a mismatch investigation). Bindings wanting pure agave shape drop the
  fields at translation. (Parity-trim alternative was weighed and rejected;
  revisit only with the binding design.) Caveat recorded v2.2: for
  base-sourced accounts the value is the append-vec **file** slot parsed
  from the file name — the record's own `write_version` (`+0..8`) is
  ignored on read today — so it is file-granular unless the stage-B engine
  reads `write_version`; decide at implementation and document the
  granularity in the binding.
- **No cursor, no resume.** Streams that break restart from scratch; a full
  5 M-account iteration is seconds warm (§0.11). Ordered/resumable iteration
  is a possible schema evolution if a consumer ever needs it — cut because
  ordering guarantees would force a per-shard sort/merge and its transient
  RAM for a benefit no current consumer needs.
- **The store must expose its freshness watermarks.** `completed_store_slot`
  and a last-successful-commit timestamp (§7) are read by whatever binding
  owns `STALE_STORE` policy; without them the gRPC surface this design feeds
  cannot enforce its own freshness contract.

---

## 11. RSS ledger (the 32-GiB frame)

| Mechanism | Anon RSS | Notes |
|---|---|---|
| `owner_id` in `Loc::Live` | **0 or +4 B/entry** | conditional on the §4.1 measurement (decision 17): 0 if the enum is 24 B today; ≈ +20 MB at 5 M live entries if repr(Rust) tail-packing makes it 20 B today — measured pre-merge and recorded in §4.1 |
| Owner-id map (`Pubkey → u16`) | ~100 B per configured owner | k ≤ a few; cache-hot |
| Base owner files | 0 (file cache) | reclaimable; invisible to the envelope |
| state.bin growth | +2 B/live entry on disk | not RSS |
| Remap-pass transients (set change only) | per-shard, freed pre-replay | (seg, slot) sort keys + writer scratch; not steady-state (§5.4) |
| Query iteration | per-batch | per-shard collect buffers only (~matches/256, ~4 MB at 5 M); no sort/merge/seen-set (§0.9, §3.2) |
| Rejected: resident maps | +50–65 B/member | 150–320 MB pathological; permanent |
| Rejected: write-path files | ~0 RSS, replay slides | flush-queue cost is the disqualifier |

Observed D1 frame: ~24 GiB live of a 32-GiB envelope, ~8 GiB headroom, and
blocker 5 (stall envelope) consumes headroom under stress — which is why the
delta-side mechanism had to be structurally zero-RSS rather than tuned-small.

---

## 12. Phase 2 — the stakes-seeding rewire (stage A, in scope)

The rewire lands with the stage-A index work (§0.12):

1. **Startup stakes seeding** (`bin/bm/src/main.rs:1320-1366`): replace the
   full-delta `delta_accounts()` walk (which materializes full record
   copies of every live delta entry) with the owner-unit merge. Removes
   the heaviest O(delta) startup cost; stake/vote become load-bearing
   rather than pre-provisioned. The driver API
   (`initialize_stakes_cache_from_durable_delta`) keeps its shape; only
   its input source changes.
2. **Input contract (decision 15 — the v2.1 wording was underspecified
   here and, followed literally, silently corrupts the cache).**
   - `live` := the §3.2 owner-unit merge members for owner ∈
     {stake, vote} — delta-live entries with stake/vote `owner_id` plus
     surviving base nominations — resolved exactly as a GPA query resolves
     them.
   - `tombstones` := a **full delta `Tomb` scan** — every shard's index
     entries with `Loc::Tomb`. Tombstones cannot ride the owner units
     (they carry no owner, §4.1) and they are load-bearing: the manifest
     re-seeds every snapshot stake/vote account on every open, and the
     tombstone feed is what removes members closed after the snapshot
     (`apply_tombstone`; deletes of base-contained keys are retained as
     tombs precisely for this, `store.rs` `apply_delete`). Dropping the
     scan leaves phantom members with snapshot-era weights — silent
     fork-choice corruption, the failure the v2.1 wording invited. The
     scan is metadata-only (a RAM walk of the resident index; no record
     reads, no I/O) and replaces the old walk's full-record copies as the
     only remaining O(delta) term.
3. **Retire `accounts_by_owner`** (store + overlay) and the full-walk
   `scan_owned` vocabulary in favor of the owner-unit enumeration path.
   `delta_accounts()` is **not** deleted with the rewire — it survives
   behind a debug cross-check flag through the first clean v11 run
   (decision 16, §16.7).

**The true consumer contract (v2.2 correction).** The v2.1 premise "the
replay stakes cache consumes only accounts whose current owner is stake or
vote" was wrong. The driver API's contract is live values of **every
owner** — "so Agave's owner-directed replacement behavior is preserved"
(`driver.rs:1230-1234`) — and `check_and_store`'s owner-dispatch `else`
branch is a live, exercised path: when a re-owned pubkey still sits in
either map it records an `exception_candidates` entry (`stakes.rs:396-402`),
agave's stale-entry quirk. Live replay feeds it every loaded account of
every successful transaction, unfiltered by owner.

**Equivalence argument (why filtering the seed to stake/vote-owned merge
members is safe) — the invariants stated explicitly.** All three links
hold in the current tree; each was verified against it at v2.2:

1. **Map-state idempotence of the filtered-out class.** The `else`
   branch never mutates `vote_accounts`/`stake_accounts` — it only
   records an exception candidate. Non-stake/vote live accounts cannot
   change membership maps, whatever the old full walk fed through them.
2. **Zero-lamport dispatch is owner-keyed and survives filtering.** A
   merge member with zero lamports still reaches `check_and_store`'s
   lamports-zero removal path because its current owner IS stake/vote —
   identical behavior in both walks. (Delta-live zero-lamport records are
   rare — the flush path writes `Tomb` for deletes — but the path is
   behaviorally identical if one appears.)
3. **The lost exception marks are redundant by checkpoint
   reconstruction.** The one thing filtering drops is the else-branch
   exception mark for a manifest-seeded key whose final delta image is
   non-stake/vote-live. Every such transition was applied by live replay
   of the run(s) that produced the durable delta and marked at that
   moment; exception marks persist across clean shutdowns
   (`checkpoint_blob` serializes them; `restore_checkpoint` re-inserts
   them), `restore_checkpoint` runs after the seed inside the same
   `initialize_stakes_cache_from_durable_delta` call, and every
   reopenable store carries a checkpoint (`persist_state` refuses
   without one — `NoShutdownCheckpoint`). The old walk's else-branch
   re-mark and the blob's re-mark converge on the same set.

Any future change that breaks a link (e.g., an agave-parity tweak making
the else branch evict, or a persistence change permitting checkpointless
reopen) breaks this argument — the §15.1 witness exists to catch exactly
that.

**Mechanical witness (§15.1, redefined at v2.2).** The v2.1 witness
asserted merge-output membership — which a wrong wiring (missing
tombstones) passes while replay still diverges. The witness asserts
**post-seed cache state**: after randomized store state, running the full
rewire (merge members + full `Tomb` scan + checkpoint restore) must yield
vote/stake maps, `exception_candidates`, and the next `checkpoint_blob`
identical to an oracle that runs the old `delta_accounts()` contract over
the same store and checkpoint. When the old walk is finally deleted
(decision 16), this test remains as the permanent oracle.

---

## 13. Cost model (mainnet-scale store, ~531 GiB / ~5 M accounts)

| Owner | ~Entries | Base index size |
|---|---|---|
| SPL Token | 4–5M | ~190–240 MB |
| Token-2022 | 1–2M | ~50–100 MB |
| Stake | ~0.5–1M | ~25–50 MB |
| Vote | ~1–2k | < 1 MB |

- **First build** (newly listed owner): one cold pass over every record header
  across ~500k append-vec mmaps — tens of minutes on D1-class NVMe; log
  actuals; operator decides list contents with this cost visible.
- **Subsequent starts:** blake3 validation of kept files (seconds at GB/s);
  `owner_set` memcmp; remap pass only on set change (metadata-only, bounded
  by delta size).
- **Replay:** one cache-hot lookup per write (§4.2), visible as
  `owner_index_update_ns`; zero new I/O; zero RSS.
- **Queries:** §9.2 model; streaming batches bound RAM to KBs–MBs.

---

## 14. Gotchas and edge cases (v1 set, revised and extended)

1. **Never bind base-index validity to `store.bank_slot()`** — bind to
   bootstrap slot + `base_count` (§6). Perpetual-rebuild trap.
2. **Stale-but-valid index after same-path re-extraction** — the network path
   wipes `db/`, but local-archive and manual recovery can leave a well-formed
   index beside a different base; `bootstrap_bank_slot` + `base_count` alone
   do NOT catch a re-extraction of the same snapshot (equal values,
   different `(av_index, offset)` assignments) — `store_id` does (§6). The
   residual case `store_id` cannot catch — replacing `base/` + `accounts/`
   in place while preserving `meta/` — is out of contract and accepted
   undetected (§6, decision 18).
3. **Zero-lamport records never reach the base index (v2.2 correction —
   v2.1 claimed the opposite).** The extraction merge **drops**
   zero-lamport winners (`lib/snapshot/src/merge.rs:98-99`, module doc
   "drop zero-lamport accounts, matching agave's snapshot loader"); the
   evidence v2.1 cited proves it — `av.rs:368-370` shows the zero-lamport
   `closed` winner retained only in the stake-capture sidecar and
   **absent** from the base shard index (`read_index_entry(...).is_none()`).
   Zero-lamport bytes survive only in landed append-vec files and
   `stake-capture.bin`. The `lamports > 0` owner-file build filter and the
   Layer-2 re-check are therefore inert defense-in-depth today, not
   handling of a real population; `scan_owned`'s missing lamports filter
   is likewise vacuous. Make the exclusion a named store test so it stays
   true (§15).
4. **The v2.1 "zero-lamport known problem" does not exist (v2.2
   correction) — do not record it in STATUS.md.** The claimed path
   (`Base::get` / `get_with_location` returning zero-lamport base records
   as live) is unreachable: the base index cannot contain a zero-lamport
   winner (item 3), so a lamports check there would be dead code today.
   No STATUS.md entry is warranted unless a reproducing path is named.
5. **No duplicate-pubkey risk** — the extraction merge dedups on
   **pubkey**, last-write-wins by the `(slot, av_id, offset)` sort key
   (`merge.rs`); v2.1 misstated the dedup key. Regression-test anyway.
6. **`owner_at()`/`lamports_at()` are partial-header reads** — independent
   bounds checks, fail loud on truncation.
7. **Empty/absent base** — skip converge; the delta-side ids still function.
8. **`owner_index/` is inert to persistence** — `Delta::restore` scans
   `delta/` only; `state.bin` at the db root; the sibling directory is
   invisible to the persistence/restart contract.
9. **First build is cold and on the acceptance clock** — it evicts the page
   cache the base load just warmed; log actuals.
10. **Prune/rebuild churn on config flapping** — one full base walk each
    direction plus one delta remap pass; the invariant holds; never add a
    "background rebuild" later to "fix" this.
11. **mtime is the only observable "kept, not rebuilt" signal** — flaky;
    tests assert on the startup log/report instead.
12. **Checksum tests must cover the lying-header case** (valid payload, wrong
    `count`/`bank_slot`/`base_count`) separately from bit-flips — only the
    §6 cross-checks catch header lies.
13. **u16 dense-id limit** — > 65,535 configured owners is a loud config
    error at startup, not a truncation (dense ids `1..=u16::MAX`; `0`
    reserved for non-members).
14. **Stored `owner_set` unparseable** → corruption refusal, never a remap
    attempt from garbage.
15. **`SLICE_OUT_OF_RANGE` aborts mid-stream fail-loud** — no silent partial
    answers; verify agave's whole-query-error parity at implementation.
16. **Concurrent double-emit/miss under naive half-composition** — probing
    base nominations and scanning delta entries as independent halves races
    the flush worker (both bad interleavings spelled out in §3.2). The
    scoped per-shard collect is the structural fix; never "optimize" it
    back into per-candidate probing without re-proving exactly-once.
17. **A renamed or cross-store-copied owner file must be refused, not
    served** — the in-header `owner` + `store_id` (§6) exist precisely
    because filename and base-shape alone cannot catch it; both fail closed
    into delete + rebuild.
18. **`Loc` size is a measurement, not a given** (§4.1, decision 17) — the
    pre-change `size_of::<Loc>()` must be measured and recorded before
    merge; the post-change static assertion alone cannot witness "zero
    growth" without the pre-change number.
19. **The §12 tombstone input is load-bearing** — a merge that silently
    drops the full `Tomb` scan passes every merge-output test while
    corrupting the seeded stakes cache with phantom snapshot-era members
    (§12). The §15.1 witness asserts post-seed cache state precisely to
    make this wiring failure visible.

---

## 15. Test strategy

1. **Property (read-path oracle), two layers (redefined v2.2):** after
   randomized `commit_slot` traffic (multi-owner, transitions in and out,
   deletes, re-creates, base+delta overlaps):
   (a) *enumeration* — the expected set for owner P is computed by
   resolving EVERY known pubkey through the ordinary `get()` path and
   filtering (owner match, `lamports > 0`, tombstone exclusion) — the
   same read path §3.2's rules must mirror; the owner-unit enumeration
   must produce identical membership;
   (b) *rewire end-to-end (the §12 witness)* — the full rewire (merge
   members + full `Tomb` scan + checkpoint restore) applied to a
   manifest-seeded cache must yield vote/stake maps,
   `exception_candidates`, and the next `checkpoint_blob` identical to
   an oracle running the old `delta_accounts()` contract over the same
   store and checkpoint. Merge-output equality (a) cannot catch the
   missing-tombstone wiring failure; (b) is the gate.
2. **Remap:** set add/remove/change across persist/reopen; ids correct;
   unchanged set reuses ids with zero pass (assert via log/report).
3. **Freshness watermarks (stage A):** the store exposes
   `completed_store_slot` and last-commit age (§7); both advance on the
   flush path; stage B's admission/abort policy (§15.11) consumes them.
4. **v11 gate:** v10 store refused at open; checkpoint round-trips
   `owner_set`; missing field → corruption, never default.
5. **`Loc` layout:** record the measured `size_of::<Loc>()` pre and post
   in §4.1, then pin the post-change size with a static assertion; if
   growth occurred, the +B/entry RSS number is asserted against the §11
   acceptance figure (decision 17).
6. **Convergence exactness / kept-not-rebuilt / prune / self-heal / lying
   header vs bit-flip / zero-match owner / flag dedupe / no-base no-op /
   fail-loud on build+prune+remap I/O error** (v1 §12 items carried).
7. **Synthetic landed-AV fixture** (the `push_av_record` pattern): multiple
   owners across shards; partitioning, order, `lamports > 0` filter,
   `(av_index, offset)` tuples resolve through the ordinary read path.
8. **Merge semantics, executable:** delta write shadows base; owner
   transition away excludes AND transition in includes — base-owned by Q,
   delta-live under P, MUST be returned by P's query (the §3.2 delta-half
   rule; the case the old wording missed); tombstone excludes; delta-created
   included from the delta half; no double emission for a pubkey present in
   both halves.
9. **Filters:** memcmp/dataSize/dataSlice semantics on both record formats,
   including offset-at-end truncation → loud error; filter-order early exit;
   dataSlice-is-projection (filters see full data).
10. **Refusal contract:** unindexed owner refused with remediation hint;
    structurally malformed filter refused pre-I/O; stream restart-from-
    scratch after mid-stream `STALE_STORE` abort.
11. **Concurrent exactly-once (stage B):** enumeration concurrent with a
    controlled writer thread (owner transitions into and out of P, creates,
    deletes) emits no duplicates and no phantom members; targeted barrier
    fixtures reproduce BOTH bad interleavings of §3.2 (base-probe/commit/
    delta-scan double-emit; delta-scan/commit/base-probe miss) and prove
    the scoped collect closes them.
12. **Owner-file identity:** a renamed file (valid payload, wrong name)
    and a cross-store copy (valid payload, foreign `store_id`) are each
    deleted and rebuilt, never served (§6, §14.17).
13. **Cross-check flag (decision 16):** with the debug cross-check
    enabled, startup runs both walks (owner-unit merge and
    `delta_accounts()`) and asserts equal derived live-member and
    tombstone sets; exercised on synthetic stores in CI and on D1 through
    the first clean v11 run. Also: a named store test asserting a
    zero-lamport latest version is absent from the base shard index
    (§14.3) — today covered only incidentally by `av.rs` tests.

---

## 16. Implementation steps (when authorized)

Staged per §0.13; each step lands independently test-green in dependency
order.

### Stage A — strong base + load-bearing consumers

1. `lib/store/src/appendvec.rs` — header-only `owner_at`/`lamports_at` with
   independent bounds checks.
2. `lib/store/src/delta.rs` — `owner_id` in `Loc::Live` (+ static assert);
   `put`/`delete` signatures; `scan_by_owner` implementing the §3.2
   **lock-scoped-copy collect contract from day one** (stage A uses it
   single-threaded for seeding; stage B's concurrent traversal inherits
   correctness instead of retrofitting it); `remap_owner_ids(set)`.
3. `lib/store/src/store.rs` — `SCHEMA_VERSION = 11` and `STATE_MAGIC` →
   `"BMSTAT11"`; `StoredState.owner_set`;
   `open(dir, owner_set)`; `commit_slot` resolves ids; remap orchestration;
   `converge_owner_indexes` + `ConvergeReport`; freshness watermarks
   (`completed_store_slot` read + a last-commit-age `Instant` initialized
   at open and rewritten on the
   flush path) so stage B needs zero store changes (§7).
4. `lib/store/src/owner_index.rs` (new) — base-side format (§6, 132-B
   header incl. `owner` + `store_id`), writer, validator, single-pass
   builder; `meta/store_id` stamping at first open under the exclusive
   lock; exports via `lib.rs`.
5. `bin/bm/src/cli.rs` — `--gpa-index` flag + parse tests.
6. `bin/bm/src/main.rs` — desired-set construction; new `open`; remap →
   converge → seeding ordering before driver/feed; fail-loud; disposition
   logs; `owner_index_update_ns` metric plumbing.
7. **The §12 rewire:** stakes seeding via the owner-unit merge
   (live := merge members; tombstones := full `Tomb` scan) behind the
   existing driver API; `delta_accounts()` retained behind a debug
   cross-check flag that runs both paths at startup and asserts equal
   derived live-member and tombstone sets (decision 16 — deletion is a
   follow-up after the §0.14 cycle passes, replacing v2.1's same-commit
   deletion); retire `accounts_by_owner` / `scan_owned`; startup log line
   preserved verbatim for before/after comparison on D1.
8. Tests per §15.1–15.8, §15.12–15.13.
9. Docs: CLAUDE.md source-map row; STATUS.md (v11 note, D1-STATE
   consequence); CHANGELOG at land. (The v2.1 zero-lamport STATUS item is
   dropped — §14.4.)

**Stage A completion gate:** workspace tests green; the §15.1 property test
green on both layers (enumeration + post-seed cache equality); same-store
old-vs-new seeding equality observed via the cross-check flag (local and on
D1 — the v2.1 "counts identical" wording was unmeasurable across the v11
boundary, decision 16); measured `Loc` sizes recorded in §4.1;
remap/converge timings and `owner_index_update_ns` visible in startup logs.

### Stage B — streaming/query layer (gated on §0.14: clean v11 schema run)

10. `lib/store/src/store.rs` — streaming `gpa` API with `GpaFilter` engine
    (§9.2: cheapest-first, dataSlice-as-projection, borrowed ranges,
    scoped-collect traversal, no-sort streaming per §0.9).
11. Tests per §15.9–15.11 (filters, refusal, concurrent exactly-once).

Query-surface bindings (CLI, gRPC) remain future work beyond stage B.

## 17. Out of scope (explicit)

- Query-surface bindings (CLI, RPC, network service) — schema only (§10).
- The stage-B query layer itself before the §0.14 clean v11 schema run.
- Overlay changes or hot-state GPA visibility; replay-attached GPA reads only
  the durable `AccountsStore` tail (§7).
- Slow-path/ad-hoc owner queries (refused by design, §8).
- Ordered or resumable query streams — emission order is unspecified by
  contract (§0.9, §3.3); a broken stream restarts from scratch (§0.11).
- Config-level filters in any form (§9.1 category ruling).
- Materialized filter artifacts (unsound, §9.1).
- Delta-side or hot-side persisted index files (§4.5).
- Data caching inside any index (staleness must stay structurally
  impossible).
- Extraction-time building (no index work in bm-snapshot; its only change
  is the `AccountsStore::open` call-site signature installing the builtin
  set, decision 19 — `stake-capture.bin` untouched).
- Any store-schema change beyond §4 (no SCHEMA_VERSION bump beyond 11).
