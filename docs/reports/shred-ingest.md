# Shred Ingest: Disk Window + Repair

Last updated: 2026-06-18

Handoff note for the next agent. Intentionally concrete. Implement Phase 1 and
Phase 2 together; validate end-to-end before a single commit.

Implementation update:
- Disk window uses rolling segment logs under `<shreds_dir>/segments/`, not one
  file per slot. RAM holds the per-slot index from `(slot,index)` to
  `(segment,offset,len)`.
- TVU decode now writes verified data shreds into the disk window and emits
  `SlotComplete`; replay pulls whole slots with `ShredWindow::take_slot`.
- Minimal repair client is wired behind `--repair` / `--no-repair` and emits
  completions into the same slot-complete channel as TVU decode.

## Goal

Replace the fragile RAM per-FEC-set `recover()` path with a disk-backed,
recover-free shred window, and add a minimal repair client so genuine packet
loss (and the bootstrap gap) is filled by fetching missing shreds. Output a
contiguous, parent-linked, rooted slot stream into the existing replay feed.

This supersedes the "Remaining Shred Reception / Contiguity Work" item in
`docs/reports/replay-progress.md`.

## Locked Decisions

- No sharding for the shred store. Replay reads one whole slot at a time, in
  parent-chain order, exactly once, never re-reading (rooted-only). The store is
  a rolling segmented append log plus an in-RAM per-slot index; this avoids
  inode churn while preserving sequential writes and read-once whole-slot pulls.
- Recover-free happy path. Finalize a slot only when its data shreds are
  structurally complete; deshred directly. `recover()` is removed, coding
  shreds are dropped.
- Repair is the loss mechanism, not recover. Timing/buffering cannot conjure a
  dropped packet; the repair client fetches missing shreds.
- Ship both phases together, validate end-to-end, then one commit.
- Unstaked, best-effort repair. Expect server-side throttling; `--repair-validators`
  is the practical mitigation.
- Do NOT depend on `solana-core`. Re-declare the two repair request wire types
  locally (bincode-wire-compatible with beta.7), same approach as the snapshot
  manifest parser. Everything else is reused from already-pinned crates.
- Rooted-chain-only preserved. Backfill along parent links of leader-broadcast
  (turbine) slots; keep strict-halt-on-hash-mismatch as the backstop. No fork
  tracking.

## Replay Access Pattern (the study that drove the design)

From `lib/replay/src/feed.rs` + `driver.rs` and the Locked Decisions in
`docs/reports/replay-progress.md`:

- Strictly sequential by chain order. `replay_ready_slots` only ever wants the
  single slot whose `parent_slot == driver.current_slot()`.
- Read exactly once, then never again (no fork rollback, strict halt).
- Whole-slot, in-order consumption. The reader wants "slot N's entries, ordered."
- Replay (SVM execution) is the bottleneck, not I/O — completed slots queue
  waiting for replay; the buffer's real job is absorbing that lag at flat RSS.
- Shreds feed entries only; `driver.execute` reads accounts, never shreds.

Net pattern: write random by `(slot,index)` at high rate -> read once, full
slot, ascending chain order -> delete. A rolling FIFO of slots.

## Confirmed Reusable APIs (no solana-core)

- `solana_gossip::ping_pong::{Ping, Pong}` — serde-serializable; `Pong::new(&ping, kp)`,
  `ping.verify()` (via `Signable`). Repair uses `Ping<32>` (REPAIR_PING_TOKEN_SIZE = HASH_BYTES).
- `solana_gossip::cluster_info::ClusterInfo::repair_peers(slot) -> Vec<ContactInfo>`.
- `solana_gossip::contact_info::{ContactInfo, Protocol}`; `ContactInfo::serve_repair(Protocol::UDP) -> Option<SocketAddr>`,
  `set_serve_repair` (fallback if a peer requires advertisement).
- `solana_ledger::shred::{Nonce (=u32), SIZE_OF_NONCE (=4)}`,
  `shred::layout::get_shred_and_repair_nonce(packet) -> Option<(&[u8], Option<Nonce>)>`,
  and `layout::{get_slot, get_index, get_fec_set_index, get_flags}` for cheap
  indexing without a full `Shred` parse.
- `solana_ledger::sigverify_shreds` (already used by `lib/shred/src/sigverify.rs`)
  to verify repair responses.

Only `RepairProtocol` / `RepairRequestHeader` / `ShredRepairType` live in
`solana-core`; re-declare the first two locally.

### Repair wire facts (from agave-v4.0.0-beta.7 core/src/repair/serve_repair.rs)

- `RepairProtocol` enum, variant order (bincode u32 discriminant):
  `LegacyWindowIndex(0)`, `LegacyHighestWindowIndex(1)`, `LegacyOrphan(2)`,
  `LegacyWindowIndexWithNonce(3)`, `LegacyHighestWindowIndexWithNonce(4)`,
  `LegacyOrphanWithNonce(5)`, `LegacyAncestorHashes(6)`, `Pong(7)`,
  `WindowIndex(8)`, `HighestWindowIndex(9)`, `Orphan(10)`, `AncestorHashes(11)`.
  We only emit `WindowIndex` (8), `HighestWindowIndex` (9), and `Pong` (7).
- `RepairRequestHeader { signature: Signature, sender: Pubkey, recipient: Pubkey, timestamp: u64, nonce: u32 }`.
- `WindowIndex { header, slot: u64, shred_index: u64 }`, same shape for `HighestWindowIndex`.
- Signing (`repair_proto_to_bytes`): bincode-serialize the proto, sign over
  `[bytes[..4] ++ bytes[4+64..]]`, write the 64-byte signature into `bytes[4..68]`.
- Nonce: random `u32` per request, tracked nonce -> `(slot, index)` with expiry
  (DEFAULT_REQUEST_EXPIRATION_MS = 60_000). `verify_response` checks `shred_slot == slot`
  and (Window) `index == shred_index` / (Highest) `index >= shred_index`.
- Server requires ping/pong first: sends `RepairResponse::Ping(Ping)` of size
  `REPAIR_RESPONSE_SERIALIZED_PING_BYTES = 4 + 32 + 32 + 64 = 132`; client replies
  `RepairProtocol::Pong(Pong::new(&ping, kp))` to the source addr.
- Shred response framing: `shred_payload ++ nonce(4 bytes, bincode u32)`; receiver
  sets `PacketFlags::REPAIR` and strips the trailing nonce.

## Phase 1 — Disk Shred Window (recover-free)

New: `lib/shred/src/window.rs`. Replaces `lib/shred/src/decode.rs` buffering.

On disk (`<ledger_dir>/shreds/`):
- Rolling append-only segment files under `segments/<segment>.log`. Each record
  stores `(slot, index, flags, payload_len, raw data-shred payload)`. Reclaim =
  unlink whole segments once their referenced shreds are consumed/evicted.

In RAM, per buffered slot (small):
- `parent_slot: Slot`
- `last_index: Option<u32>` (set when `LAST_SHRED_IN_SLOT` flag seen)
- `received: BTreeSet<u32>` (dedup + completeness)
- `completed_data_indexes: BTreeSet<u32>` (indices with `DATA_COMPLETE_SHRED`)
- `locations: BTreeMap<u32, ShredLocation>` mapping shred index to segment offset
- byte size, last-seen instant

Write path:
- Parse each verified packet's payload with `layout::get_*` (slot, index,
  flags). Dedup via `received`. Append payload to the active segment and store
  its location in the per-slot RAM index. Update meta.
- Drop coding shreds at ingest.

Finalize = structural completion (no recover):
- A slot is ready the instant `received` covers `[0..=last_index]` contiguously.
- Deshred lazily on replay pull, per `DATA_COMPLETE`-delimited range (mirrors
  agave `Blockstore::get_completed_data_ranges` / `get_slot_entries`): for each
  range, `Shredder::deshred` -> bytes -> `wincode` decode `Vec<Entry>`; concat
  across ranges. This also removes today's per-FEC-set ordering approximation in
  `decode.rs`.

Output + lifecycle:
- Emit `SlotComplete { slot, parent_slot }`; replay calls back
  `take_slot(slot) -> Option<(parent_slot, Vec<Entry>)>`, then the store drops
  that slot's locations and reclaims fully-dead segments.
- Wipe `shreds/` on startup (transient window; replay root persists in bm-store).
- Prune slot metadata below the replay root; cap total segment bytes, evict
  oldest buffered slots when above the cap, and reclaim dead segments.

`lib/replay/src/feed.rs` simplifies: drop the `SlotBuffer` / FEC-set reassembly;
consume whole ordered slots, gate on `parent == current`, execute, advance the
prefilter root, prune the store.

## Phase 2 — Minimal Repair Client

New: `lib/shred/src/repair.rs`. A feedback loop around the window store.

Socket:
- Bind one UDP repair socket (own port). Send requests from it; responses +
  server pings arrive on it. No gossip advertisement needed (servers reply to
  the request source addr); `set_serve_repair` is a fallback.

Request generation (parent-link backfill):
- For each incomplete slot at/near the replay frontier:
  - `last_index` unknown -> `HighestWindowIndex(slot, highest_seen+1)` to discover
    the tail (handles a lost last-shred).
  - known missing index -> `WindowIndex(slot, index)`, rate-limited, prioritized
    by closeness to the replay frontier, with in-flight nonce tracking + per-index
    cooldown.
- Backfill ancestors: when a received slot `L` carries `parent_slot P` that isn't
  complete, request `P` down the chain to the replay frontier. Closes both
  steady-state loss and the bootstrap gap (the child of the snapshot slot that
  flew by before sockets came up).

Wire + signing:
- Locally-declared `RepairProtocol` / `RepairRequestHeader` (beta.7-exact order +
  fixint bincode). Sign per the scheme above; random `u32` nonce tracked with
  expiry. Byte-offset asserts in tests (sig at `[4..68]`, nonce trailing 4 bytes).

Ping/pong:
- Detect ping-sized packets on the repair socket, `ping.verify()`, reply
  `RepairProtocol::Pong(Pong::new(&ping, kp))` to source.

Response path:
- `get_shred_and_repair_nonce` strips trailing nonce -> validate nonce matches an
  outstanding `(slot, index)` -> self-verify with `sigverify_shreds` against our
  `SlotPubkeys` (repair volume is low; a small dedicated verify avoids surgery on
  the main sigverify channel) -> write into the window store -> re-check completion.

Unstaked best-effort:
- `--repair-validators` is the primary peer source; stake-weighted
  `cluster_info.repair_peers(slot)` sampling as fallback.
- Modest rate limits + peer rotation; servers budget repair by stake, so expect
  partial/slow fills. Document the expectation.

## bm Wiring

- CLI (`bin/bm/src/cli.rs`), Snapshot/TVU groups:
  - `--shreds-dir` (default `<ledger_dir>/shreds`)
  - `--shred-disk-cap` (default ~8 GiB)
  - `--repair` / `--no-repair`
  - `--repair-port`
  - `--repair-validators` (repeatable pubkeys)
- Start order (`bin/bm/src/main.rs`): snapshot -> leader schedule -> window store
  + replay driver -> TVU gossip -> TVU ingest + repair client.

## Parameters (defaults to start)

- Backstop `LAG = 2` slots (a slot is "should be done" once `max_slot_seen >= slot + LAG`).
- Repair tick ~100-200 ms; cap requests/tick; per-index cooldown ~500 ms.
- Wipe-on-start; prune-below-root; disk cap ~8 GiB.

## Risks / Caveats

- Re-declared repair wire types can only be fully confirmed against a live
  cluster (cannot unit-test against agave without solana-core). Mitigate:
  exact beta.7 layout + byte-offset asserts + live smoke (responses ingested ==
  wire correct).
- Unstaked repair is throttled (`dropped_requests_low_stake`); best-effort only.
  `--repair-validators` is the mitigation.
- Rooted-only preserved; strict-halt-on-hash-mismatch is the backstop. No fork
  tracking added.
- A genuinely-skipped slot (no leader / empty) has no shreds; parent-link
  backfill follows the actual chain, so this is handled by walking parent links,
  not by guessing slot numbers.

## Files

- `lib/shred/src/window.rs` (new) — disk store + completion; replaces `decode.rs` buffering.
- `lib/shred/src/repair.rs` (new) — socket, local wire types, request gen, ping/pong, response verify+ingest.
- `lib/shred/src/lib.rs`, `decode.rs` — rewire stage, change output to `SlotComplete` / `take_slot`.
- `lib/replay/src/feed.rs` — consume `SlotComplete`, drop FEC-set assembly.
- `bin/bm/src/{main,cli}.rs` — dirs, flags, start repair.
- `docs/reports/replay-progress.md` — record the slice when landed.

## Validation (all before any commit)

```sh
cargo fmt --all
cargo check -p bm-shred
cargo check -p bm-replay
cargo check -p bm
cargo test -p bm-shred        # window completion: out-of-order, dupes,
                              # missing-last-shred, multi-range deshred;
                              # repair request/nonce/ping serialization round-trips
cargo test -p bm-replay
cargo check --workspace
cargo tree -d 2>/dev/null | rg '^[a-z]' | sort -u | wc -l   # expect 173
git diff --check
```

Then a live smoke run: confirm repair responses are ingested and the replayed
chain advances past lossy slots. Then one commit.

## Hard Rules For Next Agent

- Do not add `solana-core` (or any crate that creates a new Solana/Agave version
  split). Re-declare the two repair wire types locally.
- Run `cargo tree -d` after dependency changes; compare against baseline 173.
- Use `/Users/aniket/Projects/Solana/agave-v4.0.0-beta.7` for ported repair logic.
- Keep the happy path recover-free; recover stays deleted.
- Update this file and `replay-progress.md` with short bullets after each slice.
