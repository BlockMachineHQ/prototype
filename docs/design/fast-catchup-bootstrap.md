# Plan: parallel bootstrap — spool turbine during snapshot download for fast catch-up

> **Document class:** partially superseded historical plan. Current bootstrap is
> defined by `bin/bm/src/bootstrap.rs` and
> `lib/snapshot/src/acquisition.rs::{Bootstrap, unpack, fetch_and_unpack}`;
> native Bank attachment lives in `lib/acc-seam/src/snapshot.rs`. Legacy BM
> snapshot reconstruction is removed. Missing genesis is now acquired from RPC
> candidates and verified before store admission; see the
> [current startup contract](../../README.md#local-build). The old zero-RPC
> claim below describes its dated revision only. Historical paths, commands,
> host assumptions, and experiment steps are not a runbook or authorization.
>
**Branch:** `spike-shred-recv`
**Status:** PARTIALLY LANDED / SUPERSEDED — preserved as history. Turbine
spool-during-download and repair gap-fill initially shipped; later historical
catch-up measurements (`docs/design/agave-parity-throughput.md`) superseded the
"never converges" baseline below, and download-time repair was then removed. A
**Jito ShredStream** loopback (`--ingress jito`) is an ingress alternative to
turbine spooling, and vote-driven fork choice has since landed (the "bm has no
vote-weighted fork choice" note in §9 is stale).
**Superseded (2026-07-02):** the **repair-during-download** component below (§5.6,
§6) was removed — a host run showed it draws ~85 % silence (the `[S, tip]`
interior is un-repairable during the download) and the hand-off discarded ~3.6M
live turbine shreds. bm now spools turbine continuously to the tip instead; the
forward-window-tracks-tip intent of §4.4 / §6 is *restored* there. See
`docs/design/continuous-spool-to-tip.md`.
**Superseded (2026-07-13, `wip-norpc`):** the **RPC leader bootstrap + tip
tracker** below (H2, §3 item 3, the full-RPC dependency in §7) were removed —
the spool now starts at the MID-STREAM manifest capture (the manifest sits
before the accounts section in the tar) and builds the sigverify schedule from
the manifest's frozen epoch stakes (the §3-item-3 "swap to the manifest
schedule" hand-off, moved to the start of the spool); the live tip comes from
the gossip vote-tip proxy. `bm` makes zero RPC calls; `lib/rpc` is deleted.
**Historical as-built pipeline (2026-07-13):** network fetch is a streaming fetch/extract pipeline. Its
mid-stream manifest hook starts the spool while fetch and extract continue, and
the same gossip service remains alive through that overlap and hand-off. The
serial phase description and the full-RPC/30 s schedule-refresh design below are
historical pre-landing material, not the current runtime. Live status remains in
[`STATUS.md`](../../STATUS.md).
**Related:** `docs/archive/reception-probe.md`, `docs/reference/turbine-repair.md`.

---

## 1. Original goal / hypothesis

Minimize (ideally eliminate) the multi-hour repair catch-up that a stale-snapshot
cold start incurs, by **receiving + spooling live turbine shreds to disk in
parallel with the snapshot download**, so that by the time the `bm-store` is
ready, the slots produced *during* the download are already on disk and
immediately replayable. Result: catch-up reduces from "repair ~74k slots at
~0.3 slots/s (never converges)" to "replay a few-thousand-slot spool + repair a
small seed gap."

This is the refinement that **overturns** the handoff's rejection of
download∥ingest overlap. That rejection was explicitly conditional: overlap "is
only worthwhile paired with a fresh snapshot (within ~1024 slots of tip)." This
plan satisfies that precondition (fetch the freshest incremental + spool the
download-window shreds) instead of fighting it.

## 2. Historical evidence available when this plan was written

From `bin/shred-probe` on the host, live mainnet (run 2026-06-19):

- **H1 — an unstaked leaf receives live turbine: YES, probe lag 0**, where this
  retired probe measured RPC `getSlot(processed) - max_verified_slot`; it was not
  `bm_replay_lag_slots` or raw-ingest-edge lag. It kept up with that processed tip
  (`recv_pps ≈ 4500–5000`, `recv_dropped=0`). Caveat: requires the host ufw
  to allow the TVU UDP range (it does on `152.53.86.48`); on a closed host
  reception is 0.
- **H2 — RPC `getSlotLeaders` was measured as a 100%-valid sigverify root: YES** (`sigverify_failed=0`,
  `kept_rate=1.000`). No snapshot needed to sigverify live shreds. **Important:**
  gossip-discovered validator RPCs serve only the minimal API and return
  `-32601 Method not found` for `getSlotLeaders`; the bootstrap needs a
  **full-RPC endpoint** (the probe defaults to `api.mainnet-beta.solana.com` over
  TLS; the user's Triton RPC — see memory `triton-mainnet-rpc` — also qualifies).
  This corrects the original framing of "peers leader-schedule RPC": it is NOT a
  gossip-peer RPC, it is a full-RPC endpoint.
- **H3 — completion from turbine alone: 0% without FEC, ~74% with FEC.** FEC
  recovery is now in `lib/shred/src/window.rs`, so this is handled.
- **H4 — reception keeps up with the RPC processed tip: YES, probe lag 0
  sustained** under the same historical definition as H1.

At the time, these results established turbine reception + RPC-schedule sigverify
+ FEC completion as viable inputs to the proposed integration. RPC schedule
bootstrap was later deleted in favor of the mid-stream manifest hook described
at the top of this document.

## 3. Historical slot arithmetic (the model)

Let `S` = snapshot slot the store represents when ready; `T0` = tip when we start
spooling (≈ gossip-connect time); `T1` = tip when the store is ready. Download +
unpack ≈ 20–30 min ≈ **~3,750 slots** of drift, so `T1 ≈ T0 + 3750`.

- Fetch the **freshest incremental** ⇒ `S ≈ T0 − (a few hundred)`.
- Spool every tip shred from `T0` onward ⇒ when the store is ready we hold
  `[T0, T1]` on disk (the retired probe kept up with its RPC processed-tip
  reference, per H4).
- Replay starts at `S`, consumes the spool. Repair is needed only for:
  1. the **seed gap** `[S, T0]` — a few hundred slots, and
  2. the **FEC-unrecoverable residual** within `[T0, T1]` — a fraction of the
     ~26% incomplete (much of that 26% is still-in-flight or skipped slots, not
     genuinely lost), gap-filled into the same window.

Versus the stale baseline (repair ~74k slots), repair load collapses by ~2–3
orders of magnitude.

## 4. Historical experiment question

When this experiment was proposed, its open question was: **can repair sustain
the gap-fill rate as a residual filler (probe H5 was
inconclusive)?** The probe's repair harness slid its window root too
aggressively against repair's narrow 32-slot frontier band, pruning in-flight
repairs before completion (`repaired_slots_completed=0`). H5 needs the harness
this experiment naturally provides: **turbine + FEC + repair feeding one shared
window, repair only filling the residual gaps.**

Quantify the target: residual ≈ a fraction of 26% of produced slots; at ~2.5
slots/s tip that's roughly **0.1–0.6 slots/s** of repair gap-fill. Measured
repair throughput is ~0.3–0.56 slots/s. So repair *might just* sustain the
residual — this is the crux number to measure. If it can't, completion stays
below 100% and a backlog accumulates (mitigations in §8).

Secondary: **does replay throughput exceed real-time?** After consuming the
spool, replay must out-run the advancing tip (>~2.5 slots/s) to converge. This is
the store-read/CPU budget from the perf discussion (see "more disks / NVMe").

## 5. Historical design — the parallel bootstrap

At the time of this proposal, `bin/bm/src/main.rs` ran strictly serial phases:
snapshot (1) → leader schedule (2) → replay driver (3) → gossip reconnect (4) →
TVU+replay+repair (5). TVU started *after* the store. The proposed change was to
**start TVU concurrently with the snapshot download**, anchored at the live tip.

The landed path no longer has that serial bootstrap: the streaming extractor's
manifest hook starts TVU spooling as soon as the manifest is captured, while the
network fetch and account extraction continue. Gossip stays alive and is reused;
the spool leader schedule comes from manifest-frozen stakes, and its live tip
comes from the gossip vote-tip proxy.

Historical proposed changes (with file anchors):

1. **Reorder bootstrap.** After gossip connect + peer discovery, fork into:
   - (a) snapshot download/unpack → `bm-store` (existing phase 1 path:
     `bm_snapshot::fetch`/`unpack`), and
   - (b) bind TVU + receiver/prefilter/sigverify/decode→`ShredWindow`
     (`bm_shred::spawn`, `lib/shred/src/lib.rs`) **plus repair**, running on
     threads while (a) proceeds.
2. **Fetch the freshest incremental.** `lib/snapshot/src/discover.rs` /
   `fetch.rs::run_pair` must prefer the most recent incremental snapshot a peer
   offers (smallest `T0 − S`). At the time, discovery picked the consensus
   full+incr; add
   "freshest incremental" selection / a freshness threshold.
3. **Historical proposal: leader schedule via full-RPC `getSlotLeaders` for the
   spool phase.** The
   manifest (frozen epoch stakes) isn't available during the download, so
   bootstrap `SlotPubkeys` from a **full-RPC endpoint** (`getSlotLeaders` over a
   slot band around the tip; refresh on a ~30s interval over a wider band — see
   probe bug #4). Populate via `SharedSlotPubkeys::replace`
   (`lib/shred/src/sigverify.rs`). Reuse the probe's `build_slot_pubkeys` logic
   (`bin/shred-probe`). Swap to the manifest-derived schedule once the store
   lands (or keep RPC — it's ground truth; the frozen-stakes path just recomputes
   the same slot→leader map).
4. **Anchor the prefilter window at the live tip, not the snapshot root.** Today
   `filter.set_root(bank_slot)` + `set_max_slot(bank_slot + 1024)`
   (`lib/shred/src/prefilter.rs`, `feed.rs`). During spool, track the tip
   (`getSlot` / max received slot) and bracket `[tip − margin, tip + margin]`,
   widened well past 1024 to span the whole download window (~3,750+ slots).
   **This single change is what stops bm discarding live turbine.**
5. **ShredWindow disk sizing + eviction.** ~25 min of data shreds ≈ **~7–8 GB**,
   at/over the then-current 8 GiB `--shred-disk-cap`. Two fixes
   (`lib/shred/src/window.rs`): raise the cap to cover the full download window +
   margin (synergy with the "attach more disks" plan), and change eviction so it
   **does not drop the replay frontier** — the then-current "evict oldest incomplete"
   would discard the slots nearest `S` that replay needs first.
6. **Repair into the same window during spool** (`lib/shred/src/repair.rs`) so it
   gap-fills the FEC-unrecoverable residual while turbine carries the bulk — the
   turbine+FEC+repair-one-window harness H5 needs.

## 6. Historical hand-off design (spool → replay)

The superseded design proposed that when the store became ready at `S`:
- Init the replay driver (`bm_replay::OverlayStore` + `ReplayDriver`), as it did
  then.
- Re-anchor the prefilter root to `S` (`filter.set_root(S)`); keep `max_slot`
  tracking the tip so new turbine keeps flowing.
- Attach `bm_replay::spawn_feed` to the already-warm window; it begins consuming
  the spooled `[S, T1]` slots in parent-contiguous order.
- Repair switches role from "spool gap-fill near tip" to "fill the `[S, T0]` seed
  gap + any residual holes ahead of the replay frontier."
- (Optional, with the bit-identical retrofit landed) the freshest-snapshot start
  means replay-forward bank-hash verification begins right near the tip — see §10.

## 7. Historical constraints and tensions

- **Gossip lifetime concern recorded by the original plan.** The pre-landing
  runtime shut gossip down during download, and the plan recorded an observed
  RSS-growth concern as a risk of keeping it alive. This is historical context,
  not a claim about a current CRDS leak or current shutdown behavior. The landed
  runtime keeps gossip alive through streaming fetch/extract, spool, and hand-off
  because TVU reception needs live `ContactInfo` advertisement.
- **Historical full-RPC dependency for the spool phase only.** Gossip peer RPCs won't serve
  `getSlotLeaders` (probe H2). Need `api.mainnet-beta.solana.com` or Triton. The
  store-ready path then drops the RPC dep (manifest schedule). This dependency
  was removed; current bootstrap makes zero RPC calls.
- **Historical host firewall note.** D1 identity and safety are summarized in
  `docs/machines/bm-eu-d1.md`. The repository firewall source was later
  generalized to `ops/hosts/nftables.conf`; do not reuse an old interactive
  firewall command.
- **Disk**: size for the spool (≥ full download window of data shreds) — ties
  directly to the "attach more disks" plan; ideally the shred window on a separate
  NVMe from the account store to avoid read/write contention during the hand-off.

## 8. Historical experiment protocol

**Build** (incremental, each step independently observable):
1. Tip-anchored prefilter + RPC `getSlotLeaders` schedule in `bm` (port the
   probe's bootstrap) — verify bm stops discarding live turbine (kept_rate→~1.0).
2. Start TVU concurrently with the download; spool to a sized/eviction-safe
   ShredWindow. Verify the window holds `[T0, T1]` at store-ready.
3. Hand-off: re-anchor root to `S`, attach replay feed, attach repair gap-fill.

**Measure** (the success metrics):
- **Repair volume**: total repaired slots to reach the tip. Success = ≪ the
  stale-snapshot baseline (collapses from ~74k toward the `[S,T0]` seed gap +
  residual). This is the headline.
- **Repair gap-fill rate sustained** (settles H5): does repair keep the residual
  hole count flat as the tip advances, or does a backlog grow?
- **Time-to-tip**: wall-clock from store-ready to `current_slot == live tip`.
- **Replay throughput vs real-time**: slots/s once spool-fed (must exceed ~2.5 to
  converge).
- **Spool completeness at hand-off**: % of `[T0, T1]` complete (turbine+FEC)
  before replay starts.
- **RSS** over the whole run (gossip-alive-during-download is the risk).

**Go/no-go after measurement:**
- If repair sustains the residual *and* replay > real-time ⇒ converges to tip;
  ship the bootstrap.
- If replay < real-time ⇒ store/CPU-bound; the lever is NVMe parallelism +
  replay perf (separate workstream), not this bootstrap.
- If repair can't sustain the residual ⇒ mitigations: a second full-RPC/known
  validator as a repair peer, batch repair, or fetch the residual from a bulk
  block source (RPC `getBlock`) instead of per-shred repair.

## 9. Fork-detection note

> **Stale (when written, bm had no fork choice).** Vote-driven, vote-weighted
> fork choice has since landed (always-on); bm now commits only the child selected
> by its 52% duplicate-confirmation latch. That is not independent proof of a
> canonical block: raw descendant-block harvest remains execution-unverified and
> is still the catch-up vote source (P0-2). The note below predates fork choice.

The original note treated this as modest and secondary: early reception exposes
**parent linkage** (`SlotMeta.parent_slot`, `window.rs`) sooner. Parent linkage
alone does not establish canonicality; the landed duplicate-confirmation latch
selects a chain subject to the P0-2/P0-10 qualifications above.

## 10. Synergy with the bit-identical retrofit

This composes with the bank-hash work rather than competing with it. A
**fresh snapshot + spooled tip shreds + replay-forward-with-bank-hash
reconciliation** lands bm replaying real account state near its tip reference,
with exact matches wherever the vote oracle has sufficient coverage. That is the
ideal operating point for the bit-identical goal, but it is not full account-state
verification: oracle coverage is bounded/non-contiguous (P0-1), and fork-choice
inputs retain P0-2. Fast catch-up enables live reconciliation; it does not by
itself establish "verified-at-tip" operation.

## 11. Historical open questions / risks

- Repair-as-gap-fill sustained rate (the crux, §4/§8).
- Replay throughput vs real-time on this host (store/NVMe-bound — perf workstream).
- Historical gossip RSS-growth concern from the pre-landing runtime (§7); this
  document makes no current leak claim.
- Freshest-incremental availability: how fresh an incremental will peers actually
  serve, and does `S` land close enough to `T0` for the seed gap to stay small?
- Duplicate/conflict handling at the live tip (probe over-counted "conflicts"
  because it hashed the per-hop retransmitter signature; real dedup must hash only
  the signed merkle-root portion).
