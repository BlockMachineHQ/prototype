# 2026-07-09 — Full-codebase cleanup & contention audit

> **Scope correction (2026-07-13):** the "**no fidelity bugs**" verdict below is
> scoped to what this audit examined (line-level protocol-port review of
> `fees.rs`/`bankhash.rs` etc. at `a429527`, pre-D1). It is superseded by
> `2026-07-13-full-implementation-audit.md`, which confirmed 10 P0 blockers —
> several fidelity-relevant (oracle coverage P0-1, unverified fork-choice votes
> P0-2, missing status cache P0-3) — that were outside this audit's
> cleanup/contention scope.

**Scope:** all ~23k lines on `wip` @ `a429527` (6 crate sweeps + a dedicated
concurrency deep-dive + a docs-vs-code audit), cross-referenced against
`/Users/aniket/Projects/Solana/agave-4.1` before judging any protocol path.
**Result:** **no fidelity bugs** — `fees.rs`/`bankhash.rs` verified
line-against-line vs agave 4.1.1; every finding is performance, hygiene, or doc
drift. This report is the landing plan; fixes ride the `wip-cleanup` branch.

**Verification bar for every change:** multi-hour host soak with
`bm_bankhash_mismatched_total = 0`, plus `replay_lag_slots` /
`replay_slots_per_sec` / stage-ns metrics for perf items. The established burst
stress harness is a Jito-proxy kill → repair-only catch-up.

---

## Top 10 highest-leverage findings

| # | Finding | Location | Cat | Effort |
|---|---------|----------|-----|--------|
| 1 | Overlay eviction: O(1M) scan + full sort under the hot-map WRITE lock, per flushed slot once `max_hot_accounts` (1M) saturates — the flush worker blocks every SVM account load; invisible in `flush_commit_ns` (timing stops before eviction). Fix: incremental eviction index / `select_nth_unstable`. | `lib/replay/src/overlay.rs:428-471` | B | M |
| 2 | Reed-Solomon `recover` + 2× `payload.to_vec()` per data shred INSIDE the window mutex (decode/repair producers vs the feed's `take_slot` on an unfair mutex). agave also recovers under its insert lock, but agave's readers don't share that lock — bm's do. Fix: detect + `mem::take` under the lock, recover outside, re-lock to record. | `lib/shred/src/window.rs:558-608, 682, 707, 743-813` | B | S/M |
| 3 | `sanitize_entry` deep-clones every tx of every entry on the serial feed prefix; agave's clone-free shape (`entries_to_verification_data` + whole-slot `validate_and_hash_transactions`, `blockstore_processor.rs:1925-1997`) is `pub` in the pinned fork and is also MORE agave-faithful (serial `verify_ticks` ordering). | `lib/replay/src/feed.rs:1407-1449` | B | M |
| 4 | Vote-tx parsing (~700-1500 deep clones/slot) inside the repair-shared fork-choice mutex; plus a dead `heaviest_chain_from_root()` walk under the same mutex every 100 ms whose result the callee discards (`window.rs: let _ = heaviest_chain`). Fix: parse-then-lock; delete the dead walk + param. | `lib/replay/src/feed.rs:863-877`; `lib/shred/src/repair.rs:612-620` | B | S |
| 5 | `is_complete()` O(received) per insert → O(n²)/slot for repair-backfilled slots (discovery probe lands `last_index` first), under the window mutex, exactly in the repair-only catch-up regime. Fix: port agave's `consumed` counter (`blockstore_meta.rs::is_full`). | `lib/shred/src/window.rs:1022-1035` | B | M |
| 6 | Zone C→H promotion does disk reads (+`writer.flush()`) under the window lock on the FEED thread per commit — active exactly during burst recovery with a spilled lead. Fix: collect candidates under the lock, promote on a non-feed thread (take_slot's fault path already tolerates the race). | `lib/shred/src/window.rs:419-439, 938-971` | B | M |
| 7 | `account_from_view` makes 3 passes over account data per store read (mmap→Vec copy, zero-fill alloc, re-copy). `AccountSharedData::from(Account{..})` MOVES the Vec — 1 memcpy total. Hits every read-cache miss (~12% of loads) + the per-epoch owner walk. | `lib/replay/src/overlay.rs:480-494` | A/B | S |
| 8 | `apply_writes` takes the global bankhash Mutex 1-2× per written account across all handlers (~5-10k lock ops/slot on the S2 commit path). Fix: batch per entry — safe by the documented same-account-never-concurrent scheduler invariant. | `lib/replay/src/driver.rs:1820-1839` | B | S |
| 9 | Repair→decode SPSC handoff (channel conversion): make decode the sole window inserter; repair floods then drop re-requestable shreds at a bounded channel (+`bm_repair_insert_dropped_total`) instead of stealing feed time on the window mutex. | `lib/shred/src/repair.rs:566-577` | B | M |
| 10 | Scheduler rebuilt from scratch every slot + SipHash on 32-byte pubkeys inside the measured S5 dispatch residual (`bm_replay_feed_dispatch_ns_total`). agave's pool retains `UsageQueue`s across sessions; FxHash is a drop-in on never-order-iterated internal maps. | `lib/replay/src/scheduler.rs:176, 194-204`; `lib/replay/src/locks.rs:62-63` | B | S/M |

Near-miss S wins: dead `shred.to_vec()` per repair response (`repair.rs:566`),
`mem::take` vs clone-all in FEC recovery (`window.rs:768-774`), read-cache
`store` double lookup (`read_cache.rs:165-173`), per-tx `epoch` RwLock in
`check_result` (`driver.rs:1543`), `alt.rs` `lookup()`→`lookup_iter` (agave
4.1's own shape), sysvar triple-alloc (`sysvars.rs:264-295`, 3×131 KB/slot for
SlotHistory).

## Channel-conversion redesigns (burst resilience)

Goal: minimum replay lag under shred storms / tx spikes / repair floods.

- **P1 ACCEPT — repair→decode SPSC** (finding 9). Single-inserter window;
  overflow drops at the channel (re-requested after the 500 ms cooldown), never
  at the feed.
- **P2 ACCEPT — promotion handoff** (finding 6). Feed sends slot ids over a
  bounded(256) SPSC; promoter reads disk unlocked; full channel ⇒ drop the hint
  (take_slot's disk fallback + `prefetch_faults_total` is the restoring force).
- **P3 ACCEPT (hygiene) — feed-owned ForkChoice + ArcSwap chain snapshot** for
  repair's 10 Hz read. NOT an MPSC vote channel — the feed is the only vote
  producer; a channel would add a hop to its own path.
- **P4 REJECT — channelizing the overlay hot map.** `get` must stay synchronous
  at ~100 ns; a request/response per load re-creates the pre-W2 87%-load world.
  The seal→flush handoff is already a clean ownership-moving channel; keep it
  unbounded deliberately (durability must never backpressure replay;
  `overlay_flush_backlog` + `flush_commit_ns` are the early-warning pair).
- **P5 REJECT — metrics/tip conversions.** Already atomics. Standing rule: never
  put a non-hoisted `counter!()` in a per-shred/per-account path (the registry
  Mutex becomes a global hot lock instantly).
- **P6 REJECT — take_slot request/response channel.** Would put channel latency
  on the most latency-sensitive op and invert the Zone-H priority.

Sequence for burst-held lag: 1 → 2+P1 (+5, Arc payloads) → P2/6 → 8, 4/P3.

## Locks verified FINE (do not "fix")

`processor`/`epoch` RwLocks (read-per-entry, write-between-slots);
`sysvars`/`recent_blockhashes`/`reward_status` Mutexes (feed-only);
read-cache 1024 shard Mutexes + sampled evictor (faithful agave port);
sigverify LRU under rayon (exact agave signature); delta shard index +
epoch-guarded readers (`read_retries=0` over 24 h; two tail hazards noted:
alloc-Mutex held across segment-create fallocate/mmap, and one deferred
reclaim closure per freed slot — batch per flush); `SharedSlotPubkeys`
snapshot-swap; tip proxy (atomics); ingest channel chain (bounded with counted
drops at every pre-decode hop; the unbounded `SlotComplete`/`FlushRequest`
channels are deliberate).

## Notable non-lock findings (by crate)

- **lib/replay:** latent stale-read-cache race (miss-path `cache.store` vs
  write-path invalidate; delete tombstones don't re-seed) — unreachable ONLY by
  scheduler conflict discipline; hard design input for S4 (`overlay.rs:172-178`
  vs `:275-277`/`:436-441`). Idle rayon `exec_pool` built on the default
  dataflow path (`feed.rs:405-412`). `advance_epoch` grows the `leaders` map
  ~432k entries/epoch without pruning (`driver.rs:685-687`). fees.rs RentState
  re-port is now duplication of public `solana_svm::rent_calculator` (4.1
  exports it; agave itself imports it) — a fork point to retire on the next
  bump.
- **lib/store:** dead `TornCheckpoint` variant; `Segment::open` silently
  zero-extends truncated segments (should fail loud); per-write `present()`
  probe feeds a log-only `len()`; commit path double-copies (encode buf → mmap).
- **lib/shred:** dead `probe` set in `repair_targets`; write-only spill record
  header (pre-ring leftover); peer pool rebuilt from full CRDS scan at 10 Hz
  (agave caches 10 s, `serve_repair.rs:79-81`); `cooldowns` GC'd only at 10 s
  log cadence.
- **lib/snapshot:** extract root-cause error shadowed by "extract sink closed"
  (`lib.rs:379-386`); mid-record AV truncation silently `break`s → surfaces as
  a distant bank-hash divergence (2026-07-03 RCA class, `av.rs:180-182`);
  untrusted tar `size` drives `Vec::with_capacity` (malicious peer aborts the
  process instead of failing over).
- **lib/metrics:** every emit locks the registry Mutex + clones the Key even on
  hit (metrics-0.24 macros re-register per emit); `/metrics` render formats
  under the family Mutex; unbounded `read_line` + slow-loris hold on the
  default-public `:9100` responder.
- **bins:** ~250-300 lines of verbatim copy-paste across the three binaries
  (CLI parse helpers, gossip/TVU arg groups, RPC bootstrap block ×3, shutdown
  block ×2); `fork-probe/votes.rs` is a verbatim copy of
  `oracle::vote_bank_hash_versioned` (drift trap on an oracle-input parser —
  relocate to `lib/shred/src/vote_tally.rs`); `leaders.rs` logs permanently-zero
  `stake_walked/decoded`.

## DO NOT TOUCH (looks like bloat, is required discipline)

The audit's full table lives in the session record; the traps a cleanup pass
would be tempted by:

- `repair.rs` `RepairProtocol`'s 7 never-sent `Legacy*` variants — **bincode
  positional discriminants; deleting them renumbers the wire protocol** (tests
  pin 7/8/9). Same for the sign-then-splice at bytes 4..68.
- `base.rs::Jump::narrow`'s two-partition-point window — the 2026-07-03
  silent-account-loss fix; regression test pins it.
- `delta.rs:816-820` optimistic Loc/generation recheck — the designed second
  safety layer of `bounded-slab-delta.md`; removing it requires rewriting the
  proof.
- `store.rs` `AccountView.data: Vec<u8>` owned — the mechanism that lets the
  epoch pin drop before the value escapes; fix the downstream copy (finding 7),
  never borrow this.
- `window.rs:775` recovered shreds not re-sigverified — agave's own documented
  invariant (`merkle.rs:834-838`).
- All fail-loud guards/asserts (`self_check`, reward feature gates, seal-after-
  reconcile, `catch_unwind`→fatal, `SelfConflict`), the fully-spelled
  `TransactionProcessingConfig`, the manifest's positional `Snapshot*` structs
  incl. `_unused` fields, `fees.rs`'s "sloppy"-looking verbatim arithmetic,
  `timestamp.rs`'s dead-looking unfixed branch, the three "duplicate" sysvar
  readers, and `leaders.rs`'s redundant-looking zero-stake filter.

## Docs corrections (landed with this report)

CLAUDE.md: E2b `delay_commission_updates` marked PORTED (`a429527`, awaiting a
999+ boundary soak; remaining gate `stake_minimum_delegation_for_rewards`);
intro now describes E0–E2 boundary crossing; `bm_phase` 0→9; shred-window
metric family updated to the resident-ring names (`_cap_evicted_total` removed);
fork-choice metric family added; delta record header 56 B; CLI groups
Gossip/Snapshot/TVU/Spool/Observability; layout gains `rewards.rs`,
`discover.rs`/`unpack.rs`, `receiver.rs`; documentation map completed; the two
standalone agave pipeline-map files are recorded as missing on disk.
Also: `epoch-boundary-replay.md` E2b → LANDED; `agave-4.1-migration.md` →
host-soaked PASS; `continuous-spool-to-tip.md` → LANDED; PROGRESS.md one-liner
→ 4.1.1 on `wip`; `bm-accounts-store.md` 48→56 B; stale in-code comments fixed
(driver.rs E2b NOTE, feed.rs Phase-2/bounded-channel comments, beta.7 module
headers refreshed with 4.1.1 verification notes, sigverify 64k-vs-256Ki cache
comment, receiver.rs citation, repair.rs heaviest-first, fetch.rs
`download_full`, lib/store append-only/CF docs, `write_record` "Append" doc,
wire/build.rs, delta.rs "Readers never touch it",
`*_COMPLETION_DROPPED`/`DECODE_IGNORED` descriptions).

## Landing order

1. Docs batch (this report + all corrections above) — zero risk. **[landed]**
2. Dead code + trivial S wins — build/tests gate.
3. Hot-path S batch (findings 4, 7, 8 + near-misses) — one `mismatched=0` soak.
4. Window/burst M redesigns (findings 1, 2, 5, 6, 9 + P1/P2) — one soak each,
   with the Jito-kill stress harness.
5. Feed restructures (findings 3, 10) — alongside the S4 design; the
  stale-read-cache race is a mandatory S4 design input.
