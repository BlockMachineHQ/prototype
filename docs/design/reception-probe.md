# Plan: `shred-probe` — a TVU shred-reception diagnostic binary

**RETIRED (2026-07-13, `wip-norpc`):** `bin/shred-probe` and its sibling
`bin/fork-probe` were DELETED together with `lib/rpc` when `bm` went zero-RPC
(RPC was the probes' only leader/stake source). This doc is preserved for the
2026-06-19 reception evidence (H1–H4) that sized the spool design; the
equivalent live diagnostic today is running `bm` itself on the host.

**Branch:** `spike-shred-recv`
**Status:** IMPLEMENTED + RUN 2026-06-19 (merged). `bin/shred-probe` builds,
clippy-clean, unit tests pass, and ran live on the remote `snapshot` host (results
captured 2026-06-19). A sibling `bin/fork-probe` (snapshot-free, replay-free
fork-choice diagnostic, supports `--ingress jito`) has since landed. Headline:
turbine reception works
(lag 0); RPC `getSlotLeaders` is a 100%-valid sigverify root; turbine-alone
completion is 0% without FEC and ~74% **with FEC recovery** (added to the
observer during the run — `recover()` per erasure batch). #1 ingest-redesign
item: add FEC recovery to `lib/shred`. See "Implementation notes" below.
**Related:** `docs/reference/turbine-repair.md` (shred/FEC/repair concepts) and
the prefilter-window discussion that motivated this spike.
**4.1 note (`wip-replay-4.1`):** agave 4.1 removed the public `shred::recover`; the
observer's `recover()` per erasure batch now resolves to the wrapper re-exposed by
the agave fork. Any `beta.7`-era `layout`/visibility caveats below refer to the
pre-4.1 API — see `docs/design/agave-4.1-migration.md`.

### Implementation notes / deviations from this plan

- **`layout::get_shred_type` is `pub(super)`** at beta.7 — not callable. The
  observer uses the public **`layout::get_shred_id`** instead (yields
  slot + index + `ShredType` in one call). `get_shred`, `get_slot`, `get_index`,
  `get_fec_set_index`, `get_flags`, and the bytes-83..85 parent offset are all as
  the plan assumed.
- **`ShredFetchStats` discard-reason fields are `pub(super)`** and the prefilter
  *resets* the struct every ~2 s (`maybe_submit`), so the per-reason breakdown is
  NOT externally readable. `StreamerReceiveStats` (receiver), by contrast, is
  never reset internally and is read cumulatively for packets/sec. Consequence:
  the observer reports the **end-to-end kept-rate** (the verified stream carries
  every packet, discarded or kept, since prefilter + sigverify only *mark*) and
  points at the existing `sigverify` 5 s log for the precise
  prefilter-vs-sigverify split (the H2 headline). The observer is NOT wired to
  `prefilter.stats`.
- Chain is wired manually in `main.rs` (`socket::bind_tvu` → `receiver::spawn` →
  `prefilter::spawn` → `sigverify::spawn` → `observer::spawn`); no `lib/shred`
  changes were needed (all `spawn` fns + return fields are already `pub`).
- `--enable-repair` (H5) runs repair against a **dedicated, pull-only** window
  (no turbine feed) bootstrapped by the frontier probe, plus a thread that counts
  repaired completions and slides the window root to follow the tip.
- `getLeaderSchedule`/`getEpochInfo` fallback (§4.1) is **not yet wired** — only
  `getSlot` + `getSlotLeaders`. Add if a peer rate-limits `getSlotLeaders`.

---

## 0. Why this exists (the one-paragraph version)

The `bm` binary anchors its prefilter window to the **snapshot slot** and only
sigverifies shreds against a leader schedule **derived from the snapshot**. That
makes live turbine useless during catch-up (the window sits millions of slots
below the cluster tip → ~100% of turbine is discarded), and it couples sigverify
to having a snapshot in hand. `shred-probe` is a standalone, snapshot-free harness
that answers the open questions *before* we redesign the real ingest path:

1. **Do we actually receive live turbine shreds** as an (unstaked) leaf node that
   merely binds TVU sockets and advertises via gossip? At what rate, and how close
   to the tip?
2. **Is an RPC-bootstrapped leader schedule a legitimate sigverify root?** i.e. can
   `getSlotLeaders` / `getLeaderSchedule` from gossip-discovered RPC peers give us
   the exact `slot → leader-identity` map that `verify_shreds` needs, with a high
   pass rate on live shreds? (The key point: the schedule does **not** have to come
   from the snapshot — RPC peers supply the same identities.)
3. **What do the shreds look like** once received and verified — data/coding mix,
   FEC sets, parent links, per-slot completeness, duplicates/conflicts — and **do
   slots complete from turbine alone** (no repair)?

The probe does **not** decode entries, replay, download a snapshot, or build a
landing store. It observes and measures. Its output is the evidence base for the
"spool-to-disk + sigverify-on-replay-ingestion" architecture.

---

## 1. Scope

### In scope
- A new workspace member `bin/shred-probe` (auto-included by the `bin/*` glob).
- Gossip join (reuse `bm_gossip::GossipTable`) + RPC-peer discovery.
- A hand-rolled JSON-RPC client (over `ureq` + `serde_json`) for `getSlot`,
  `getSlotLeaders`, and the `getLeaderSchedule` fallback.
- Build a `SlotPubkeys` map **bracketing the live tip** (not a snapshot slot).
- Reuse the existing `lib/shred` stages: `socket::bind_tvu` → `receiver::spawn` →
  `prefilter::spawn` → `sigverify::spawn`. Set the prefilter window to bracket the
  tip. Attach a **new observer** consumer on the verified packet stream.
- A **tip tracker** thread that re-polls `getSlot`, slides the prefilter window
  forward, refreshes the leader map, and reports reception lag.
- Rich, periodic metrics (see §6) — this is the deliverable.
- **Optional** secondary dimension: reuse `bm_shred::repair::spawn` to compare
  turbine-only reception against pull-based repair reception.

### Out of scope (do NOT build these here)
- No snapshot download / unpack / `AccountsStore`.
- No entry decode, no `take_slot`, no SVM replay.
- No sharded landing store (that's the *next* design; this proves its premises).
- No disk persistence required (observer is in-memory; optionally feed the existing
  disk-backed `ShredWindow` only to cross-check `SlotComplete` emission).
- **No `solana-client` / `solana-rpc-client` / `agave-*` RPC crates.** They pull
  tokio and a second Solana stack — both forbidden by `CLAUDE.md`. Hand-roll the
  three JSON-RPC calls over `ureq`.

---

## 2. Hypotheses to validate (and what each outcome means)

| # | Hypothesis | Primary metric | If TRUE | If FALSE |
|---|---|---|---|---|
| H1 | An unstaked leaf that binds TVU + advertises **receives live turbine shreds** | packets/sec at receiver, max-received-slot vs tip | turbine is a viable near-tip ingest source | turbine fanout excludes unstaked leaves → **repair must stay primary** regardless of the window (critical finding) |
| H2 | RPC `getSlotLeaders` yields a **valid sigverify root** | sigverify pass-rate among prefilter-kept packets | snapshot is NOT required to sigverify; early/tentative ingest is unblocked | wrong identities / staleness / shred_version mismatch — investigate which |
| H3 | **Slots complete from turbine alone** (contiguous `0..=last_index`) | # slots completed turbine-only, time-to-complete | spool-and-verify near tip is sound | turbine is lossy/partial → FEC recovery and/or repair gap-fill are mandatory before completion |
| H4 | Reception **keeps up with the tip** | lag = tip − max-verified-slot over time | a near-tip node can track live | we fall behind even at the tip → throughput problem independent of catch-up |
| H5 (opt) | Repair reception works for an unstaked node where turbine may not | repaired shreds/sec, slots filled | confirms repair as the dependable path | repair also starved → peer-pool/rate-limit redesign needed |

Record disagreements between RPC peers on `getSlotLeaders` results too — peer
disagreement is itself a finding.

---

## 3. Architecture & reuse map

```
                         ┌─────────────── shred-probe (NEW) ───────────────┐
 gossip (reuse)          │  rpc.rs: getSlot / getSlotLeaders / fallback     │
 GossipTable::connect ───┼─> discover RPC peers (peer.rpc())                │
                         │   └─> build SlotPubkeys bracketing tip           │
                         │                                                   │
 lib/shred (REUSE as-is):│                                                   │
   socket::bind_tvu  ────┼─> receiver::spawn ─> prefilter::spawn ─────────┐ │
   (advertise TVU)       │       (set_root/​set_max_slot = tip±margin)     │ │
                         │   ─> sigverify::spawn (SlotPubkeys from RPC)    │ │
                         │            │ verified PacketBatch stream        │ │
                         │            ▼                                    │ │
                         │     observer.rs (NEW): parse layout, tabulate ◄─┘ │
                         │                                                   │
                         │  tip_tracker.rs (NEW): poll getSlot, slide window,│
                         │     refresh leaders, report lag                   │
                         │  (optional) bm_shred::repair::spawn for H5        │
                         └───────────────────────────────────────────────────┘
```

**Reused verbatim (already `pub`):**
- `bm_gossip::GossipTable` — `connect`, `wait_for_peers`, `all_peers()` (→ `ContactInfo::rpc()`), Derefs to `Arc<ClusterInfo>`, `my_shred_version()`.
- `bm_shred::socket::bind_tvu(cluster_info, port_range, num_sockets, recv_buf)` → binds + `set_tvu_socket` advertise. (`lib/shred/src/socket.rs`)
- `bm_shred::receiver::spawn(&sockets, exit)` → `ShredReceiver { pub batches: Receiver<PacketBatch>, pub stats: Arc<StreamerReceiveStats>, pub threads }`. (`lib/shred/src/receiver.rs:32`) **`stats` gives raw packets/bytes-per-sec for free — use it for H1/H4.**
- `bm_shred::prefilter::spawn(inbox, ShredFilterState, exit)` → `ShredPrefilter { pub downstream, pub stats, pub thread }`; `ShredFilterState::new(shred_version)`, `set_root`, `set_max_slot`. (`lib/shred/src/prefilter.rs:77`)
- `bm_shred::sigverify::spawn(inbox, SharedSlotPubkeys, exit)` → `ShredSigverify { pub downstream, pub thread }`; `SharedSlotPubkeys::new(map)` / `.replace(map)`. (`lib/shred/src/sigverify.rs:76`)

> **Visibility confirmed (2026-06-19):** all three `spawn` fns are `pub` and all
> return-struct fields are `pub`. The probe can wire the whole chain with **no
> changes to `lib/shred`** — ignore the "make it pub" fallback below.
- `bm_shred::SlotPubkeys` (re-export of `solana_ledger::sigverify_shreds::SlotPubkeys` = `HashMap<Slot, Pubkey, BuildNoHashHasher<Slot>>`).
- `solana_ledger::shred::layout::*` for parsing verified payloads in the observer.
- (optional, H5) `bm_shred::repair::{spawn, RepairConfig}` + `bm_shred::ShredWindow`.

**New code (all inside `bin/shred-probe/src/`):**
- `main.rs` — wiring + shutdown.
- `cli.rs` — flags (mirror `bin/bm/src/cli.rs` for identity/entrypoints/gossip/TVU).
- `rpc.rs` — JSON-RPC client + `SlotPubkeys` builder.
- `observer.rs` — verified-packet tabulator.
- `tip_tracker.rs` — tip poll + window slide + leader refresh + lag report.

> **Wiring note:** mirror `bm_shred::spawn` in `lib/shred/src/lib.rs:42` but stop
> before `decode::spawn`; instead hand `sv.downstream` to `observer::spawn`. If
> `receiver::spawn` / `prefilter::spawn` / `sigverify::spawn` turn out not to be
> `pub`, either (a) make them `pub` in `lib/shred` (small, harmless), or (b) add a
> thin `bm_shred::spawn_observed(...)` constructor in `lib/shred` that returns the
> verified-packet `Receiver` instead of wiring decode. Prefer (a).

---

## 4. RPC bootstrap (`rpc.rs`) — the heart of H2

`verify_shreds` needs `SlotPubkeys: slot → leader **identity** pubkey`.
`getSlotLeaders(startSlot, limit)` returns exactly that, as base58 identity strings,
one per consecutive slot — no stake math, no snapshot. This is why it's a legitimate
sigverify root.

### 4.1 JSON-RPC over `ureq` (no tokio, no rpc-client crate)
Build one `ureq::Agent` (as `discover.rs` does). POST a JSON body string, parse the
response with `serde_json`. Minimal request/response shapes:

```jsonc
// current tip — use "processed" to sit as close to the live edge as possible
{"jsonrpc":"2.0","id":1,"method":"getSlot","params":[{"commitment":"processed"}]}
// -> {"jsonrpc":"2.0","result": 357111222, "id":1}

// absolute slot -> leader identity, one entry per slot. limit <= 5000.
{"jsonrpc":"2.0","id":1,"method":"getSlotLeaders","params":[357110000, 5000]}
// -> {"result": ["Va1...","Va1...", ...], "id":1}   // result[i] is leader of slot 357110000+i

// FALLBACK (only if getSlotLeaders is rate-limited):
{"jsonrpc":"2.0","id":1,"method":"getEpochInfo","params":[{"commitment":"processed"}]}
// -> {"result":{"absoluteSlot":N,"slotIndex":K,"slotsInEpoch":S,"epoch":E,...}}
//    epoch_start = absoluteSlot - slotIndex
{"jsonrpc":"2.0","id":1,"method":"getLeaderSchedule","params":[357110000,{"commitment":"processed"}]}
// -> {"result": {"<identityBase58>": [relIdx, relIdx, ...], ...}}
//    absolute_slot = epoch_start + relIdx   (needs getEpochInfo for epoch_start)
```

Parse identity strings with `solana_pubkey::Pubkey::from_str` (base58). `getSlot`
result is a bare `u64`.

### 4.2 Peer selection + quorum
- RPC candidates = `gossip_table.all_peers()` filtered to those with `.rpc()` (same
  source `discover.rs` uses).
- Allow `--rpc-peers <url,url>` to bypass gossip discovery (faster iteration on the
  remote host where a known-good RPC is available).
- Quorum: query up to `--rpc-quorum` reachable peers (default 2). For each slot,
  take the majority leader; **count and log disagreements** (H2 / discussion §5).
  For a probe, a single trusted peer is acceptable if quorum is hard to reach — but
  always log which mode was used and the agreement rate.
- Mark the schedule `TentativeRpc` in logs (we never confirm against a snapshot here;
  that's the real pipeline's job — discussion §5).

### 4.3 Build the `SlotPubkeys` map bracketing the tip
```text
tip      = getSlot(processed)
window   = [tip - behind, tip + ahead]            // defaults: behind=512, ahead=512
leaders  = getSlotLeaders(window.start, window.len())   // <=5000 per call; chunk if wider
SlotPubkeys: for i, id in leaders: map.insert(window.start + i, id)
```
Construct the nohash-hashed map the same way `bin/bm/src/leaders.rs` does
(`SlotPubkeys::with_hasher(BuildNoHashHasher::default())` or
`solana_nohash_hasher` default) — see `slot_pubkeys_for_range` there for the exact
type construction.

> **Crucial difference from `bm`:** the prefilter window is set to bracket **the
> live tip**, so live turbine actually passes the prefilter and reaches sigverify.
> `bm` sets it to `[bank_slot, bank_slot+1024]` (a stale snapshot slot) — that's the
> behaviour we're working around.

---

## 5. Tip tracker (`tip_tracker.rs`)

A single thread, ~1 s cadence:
1. `tip = getSlot(processed)`.
2. `filter.set_root(tip.saturating_sub(behind))`,
   `filter.set_max_slot(tip.saturating_add(ahead))`. (Prefilter clamps
   `max_slot >= root+1`; keep `behind`/`ahead` sane so the window never inverts.)
3. When the window has advanced past the slots covered by the current leader map (or
   on `--leader-refresh-interval`), fetch fresh `getSlotLeaders` for the new window
   and `slot_pubkeys.replace(new_map)`. Handle epoch rollover transparently —
   `getSlotLeaders` returns absolute-slot leaders across the boundary as long as the
   cluster knows the next epoch (it does, one epoch ahead).
4. Report **lag = tip − observer.max_verified_slot** and the current window bounds.

Keep RPC volume low (discussion §17): one `getSlot` per second is fine; refresh
leaders only when the window slides beyond coverage or every `--leader-refresh-interval`
(default 30 s). Don't re-fetch 5000 leaders every tick.

---

## 6. Observer & metrics (`observer.rs`) — the deliverable

The observer consumes the **verified** `PacketBatch` stream (post-sigverify). For
each packet, skip if `meta().discard()`, else parse with `solana_ledger::shred::layout`:
`get_shred`, `get_slot`, `get_index`, `get_flags`, `get_shred_type` (Data/Code),
`get_fec_set_index`, and parent offset (data shreds carry parent at bytes 83..85 —
see `window.rs::parse_parent_slot`). Confirm exact `layout` fn names against
beta.7; adjust if renamed.

Maintain in-memory:
```rust
struct SlotObs {
    parent_slot: Option<Slot>,
    last_index: Option<u32>,         // from LAST_SHRED_IN_SLOT flag
    data_indexes: BTreeSet<u32>,
    coding_indexes: BTreeSet<u32>,
    fec_sets: BTreeSet<u32>,
    first_seen: Instant,
    completed_at: Option<Instant>,   // when 0..=last_index contiguous (data)
    duplicates: u64,                 // same (slot,index,type) seen again
    conflicts: u64,                  // same key, different payload hash
}
// map: BTreeMap<Slot, SlotObs>, pruned below (tip - behind) to bound RAM
```

**Periodic report (default every 5 s)** — log these grouped:

*Reception (H1, H4)*
- packets/sec and bytes/sec at the receiver — read `receiver.stats` (`Arc<StreamerReceiveStats>`) directly; it already accumulates this. Per-socket counts if cheap (fan-out sanity).
- min / max / median received slot; **max-verified-slot**; **lag to tip**.

*Filtering (H2)*
- prefilter: total / kept / discarded (read `ShredFetchStats` via `prefilter.stats`; it already breaks down version/slot reasons — surface them).
- sigverify: verified / failed / no-leader / already-discarded, and **pass-rate among prefilter-kept** (the headline H2 number). The existing sigverify stage already logs this every 5 s ("shred sigverify window") — the probe should additionally aggregate it into the unified report.

*Shred shape (H3)*
- data vs coding shred counts and ratio.
- FEC sets seen per slot (spread); shreds per FEC set.
- parent-link continuity: are received slots' `parent_slot`s contiguous, or are there gaps/skipped slots (mainnet skips some — expected)?

*Completion (H3)*
- # slots that reached contiguous `0..=last_index` from **turbine alone**.
- distribution of time-to-complete (first_seen → completed_at).
- # slots that saw `last_index` but never completed (missing data shreds → would need FEC/repair).
- # slots that never saw `last_index` at all.

*Integrity (discussion §14)*
- duplicate count, conflict count (same key, different payload hash). Any conflict is noteworthy.

> The existing per-stage logs (`prefilter.rs`, `sigverify.rs`, `decode.rs`) already
> emit much of the filtering/throughput data. The observer's unique value is the
> **shred-shape + completion + lag-to-tip** view, plus a single consolidated report.
> Don't duplicate decode's window — keep the observer counting *all* shreds incl.
> coding (decode/window drop coding).

---

## 7. CLI (`cli.rs`) — mirror `bin/bm/src/cli.rs`

Reuse `bm`'s patterns and defaults wherever possible:
- **Gossip:** `--entrypoints` (default mainnet-beta), `--identity` (default
  `~/.config/solana/id.json`), `--gossip-host` (env `GOSSIP_HOST`, **required** — a
  real public `ip:port`; without it `bind_tvu` errors, see `socket.rs:34`),
  `--peer-discovery-target`, `--peer-discovery-timeout`.
- **TVU:** `--tvu-port-range` (default 8000-10000), `--tvu-num-sockets` (default 8),
  `--tvu-recv-buffer-bytes`.
- **RPC:** `--rpc-peers` (optional comma list to skip gossip RPC discovery),
  `--rpc-quorum` (default 2).
- **Leader window:** `--leader-window-behind` (default 512),
  `--leader-window-ahead` (default 512), `--leader-refresh-interval` (default 30s).
- **Repair (optional, H5):** `--enable-repair` (default off), `--repair-port`.
- **Runtime:** `--duration` (default: run until ctrl-c), `--report-interval`
  (default 5s).

Identity loading + entrypoint parsing: copy from `bin/bm/src/cli.rs` (don't
re-derive). Plain `fn main()` — **no tokio** (solana-net-utils sync helpers panic
inside a runtime; same constraint as `bm`).

---

## 8. `bin/shred-probe/Cargo.toml`

```toml
[package]
name = "shred-probe"
version.workspace = true
edition.workspace = true

# TVU shred-reception diagnostic. Snapshot-free: bootstraps the leader schedule
# from RPC peers (getSlotLeaders) and brackets the prefilter window around the
# live tip to confirm turbine reception + sigverify before the real ingest
# redesign. NOT a validator, NOT a replayer — observe-only.

[dependencies]
bm-gossip = { workspace = true }
bm-shred  = { workspace = true }

solana-keypair       = { workspace = true }
solana-pubkey        = { workspace = true }
solana-clock         = { workspace = true }
solana-ledger        = { workspace = true }   # layout::* + SlotPubkeys re-export
solana-net-utils     = { workspace = true }   # PortRange
solana-nohash-hasher = { workspace = true }   # SlotPubkeys hasher
solana-streamer      = { workspace = true }   # PacketBatch in the observer

clap               = { workspace = true }
ctrlc              = { workspace = true }
dotenvy            = { workspace = true }
tracing            = { workspace = true }
tracing-subscriber = { workspace = true }
ureq               = { workspace = true }     # blocking JSON-RPC, no tokio
serde              = { workspace = true }      # response structs
serde_json         = { workspace = true }      # see workspace add below
```

Add `serde_json` to the **workspace** `[workspace.dependencies]` in the root
`Cargo.toml`, pinned to the already-resolved version so it adds **no new node**:
```toml
# Already in the lockfile at 1.0.149 (pulled transitively by solana). Pin to it
# so the hand-rolled JSON-RPC client in shred-probe reuses the same node.
serde_json = "=1.0.149"
```
`solana-streamer` and `solana-net-utils` are already workspace deps. `ureq` is too
(`=2.12.1`, `default-features = false`). For the JSON-RPC calls, **do not rely on
ureq's `json` feature** (it's off) — build the request body as a `String` and parse
the response via `serde_json::from_str` on `resp.into_string()?`. (If you'd rather
use `send_json`/`into_json`, add `features = ["json"]` to the member's `ureq` line,
but the manual path avoids feature unification across the workspace.)

**Before adding anything:** run `cargo tree -d` and confirm no new duplicate
`solana-*` / tokio nodes appear (CLAUDE.md "verify before changing" rules).

---

## 9. Build order for the implementing agent

1. `git switch spike-shred-recv` (this branch). Confirm `lib/shred` builds.
2. Add `serde_json` to root `Cargo.toml` workspace deps (pinned `=1.0.149`).
3. Scaffold `bin/shred-probe/` with `Cargo.toml` (§8) + empty `main.rs`; `cargo build -p shred-probe` to confirm the member resolves with no dep dups (`cargo tree -d`).
4. `cli.rs` — port the relevant flags from `bin/bm/src/cli.rs`.
5. `rpc.rs` — `Agent` + `getSlot` + `getSlotLeaders` + `SlotPubkeys` builder + quorum. Unit-test the response parsing against captured JSON. (Fallback `getLeaderSchedule`/`getEpochInfo` can come later.)
6. Wire the chain in `main.rs` (mirror `lib/shred/src/lib.rs:42`, stop before decode; hand `sv.downstream` to the observer). All `spawn` fns + return fields are already `pub` — no `lib/shred` changes needed.
7. `observer.rs` — consume `sv.downstream`, tabulate (§6), periodic report.
8. `tip_tracker.rs` — poll + slide window + refresh leaders + lag (§5).
9. ctrl-c / `--duration` shutdown: flip exit flag, join threads (pattern from `bin/bm/src/main.rs:284-307`).
10. (optional) `--enable-repair` → `bm_shred::repair::spawn` + a `ShredWindow` to compare H5.
11. Run on the remote `snapshot` host (see CLAUDE.md §"Running on the remote host") with a real `GOSSIP_HOST`; capture a metrics session and write up the findings.

---

## 10. Run & success criteria

```sh
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p shred-probe --release
# optionally: --rpc-peers http://<known_rpc>:8899 --rpc-quorum 1
```

Interpretation:
- **H2 pass (target):** sigverify pass-rate among prefilter-kept packets is high
  (≳95%). → RPC-derived schedule is a valid sigverify root; snapshot not required.
  A low rate with a correct `shred_version` points at wrong identities (RPC
  disagreement / epoch-offset bug) or schedule staleness — log enough to tell which.
- **H1 pass:** non-trivial packets/sec at the receiver with max-received-slot
  tracking the tip. **H1 fail** (≈0 received despite advertising) is the most
  important possible finding: unstaked leaves are excluded from turbine fanout, so
  **repair must remain the primary ingest path** and the "spool live turbine" idea
  only helps a staked node. Run with `--enable-repair` (H5) to confirm pull-based
  reception still works.
- **H3 pass:** a meaningful fraction of slots complete `0..=last_index` from turbine
  alone. Partial completion quantifies how much FEC recovery / repair gap-fill the
  real store will need.
- **H4:** lag-to-tip stable or shrinking → can track live; growing → throughput gap.

---

## 11. Risks & gotchas (read before coding)

- **Unstaked turbine reception (H1).** Turbine fan-out is stake-weighted; a fresh
  unstaked node may receive little or no turbine. This is the headline unknown — the
  probe exists partly to measure it. Don't assume reception; measure it.
- **`shred_version` must match the cluster.** `GossipTable::connect` already fetches
  it (`get_cluster_shred_version`) and `bind_tvu`/prefilter use
  `my_shred_version()`. A mismatch shows up as ~100% prefilter discard — check this
  first if reception looks dead.
- **`GOSSIP_HOST` is effectively mandatory** (real public `ip:port`). Default
  `0.0.0.0:0` makes ContactInfo lack a gossip addr → `bind_tvu` errors
  (`socket.rs:34`). Same as `bm`; see CLAUDE.md §"Running on the remote host".
- **No tokio.** Plain threads only; `solana-net-utils` sync helpers panic inside a
  runtime. `ureq` is deliberately blocking-no-tokio.
- **No RPC-client crate.** `solana-client`/`solana-rpc-client` reintroduce tokio +
  a duplicate Solana stack — forbidden (CLAUDE.md). Hand-roll the 2-3 calls.
- **Dep duplication discipline.** `cargo tree -d` before/after adding `serde_json`;
  it must stay at the resolved `1.0.149`.
- **RPC rate limits** (discussion §17). One `getSlot`/s and infrequent
  `getSlotLeaders` refreshes. Prefer `--rpc-peers` with a known-good endpoint on the
  remote host to avoid hammering random peers.
- **Window must not invert.** Keep `behind`/`ahead` positive; prefilter clamps
  `max_slot >= root+1` (`prefilter.rs:120`) but don't rely on it.
- **`layout` fn names** may differ slightly at `=4.0.0-beta.7` — verify
  `get_shred_type` / `get_fec_set_index` against the crate; `window.rs` shows the
  ones already known-good (`get_flags`, `get_slot`, `get_index`, `get_shred`).
- **`receiver/prefilter/sigverify::spawn` visibility** — already confirmed `pub`
  (fns and return-struct fields), so no `lib/shred` changes are required.

---

## 12. Open questions to settle while implementing
- Quorum strictness: is 1 trusted RPC enough for a probe, or require 2-of-3? (Start
  permissive, log agreement rate.)
- Window margins (`behind`/`ahead`): tune empirically from observed jitter between
  `getSlot(processed)` and received slots.
- Whether to also feed the real `ShredWindow` in parallel to cross-check that
  `SlotComplete` fires for turbine-completed slots (apples-to-apples with `bm`).
- Findings fed into the shipped shred store (`lib/shred/src/window.rs`,
  `ShredWindow`) and the repair path.
```
