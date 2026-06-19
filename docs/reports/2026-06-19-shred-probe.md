# shred-probe — live mainnet findings (2026-06-19)

Results from running `bin/shred-probe` on the remote `snapshot` host
(`152.53.86.48`, see `docs/operations/runbook.md`) against live mainnet. The probe is
snapshot-free: it bootstraps the leader schedule from RPC `getSlotLeaders` and
brackets the prefilter window around the **live tip** (vs `bm`, which anchors to
the stale snapshot slot and therefore discards ~100% of live turbine).

Plan + design: `docs/design/reception-probe.md`. Branch: `spike-shred-recv`.

**Headline:** an unstaked leaf on this host receives live turbine and keeps up
with the tip (lag 0); an RPC `getSlotLeaders` schedule is a 100%-valid sigverify
root; and **FEC recovery is the load-bearing piece for completion** — without it
**0%** of slots complete from turbine, with it **~74%** complete (the rest is
what repair must gap-fill).

---

## Results by hypothesis

### H1 — does an unstaked leaf receive live turbine? **YES (on this host).**
- `recv_pps ≈ 4500–5000`, `recv_dropped=0`, `recv_channel_len ≈ 30` (no backpressure).
- `max_verified_slot` tracks the RPC `processed` tip exactly, often +1 ahead.
- Caveat: the host's **ufw already allows the TVU range** (confirmed: the prior
  `bm` run showed ~30k turbine packets/window arriving, all discarded only
  because its window was at the snapshot slot). On a host where ufw drops the
  TVU range, reception would be 0 — see RUNBOOK §4b. So H1 = "turbine reaches an
  unstaked leaf **once the port is open**"; we did not isolate stake-weighted
  fanout exclusion (reception was healthy, so it isn't excluded here).

### H2 — is an RPC `getSlotLeaders` schedule a valid sigverify root? **YES, 100%.**
- sigverify stage: `packets≈23k/window, sigverify_failed=0, no_leader=0,
  kept=23k, slot_pubkeys_size=1025`. End-to-end observer `kept_rate=1.000`.
- The `getSlotLeaders` identities verify every live shred (data + coding). **No
  snapshot is needed to sigverify.**
- **Important sub-finding:** gossip-discovered validator RPCs serve only the
  *minimal* RPC API — `getSlot` works but `getSlotLeaders` returns
  `-32601 Method not found` (and `:18899` peers want auth → 403). The leader
  bootstrap therefore needs a **full-RPC** endpoint; the probe defaults to
  `https://api.mainnet-beta.solana.com` (over TLS) when `--rpc-peers` is unset.
  Cross-peer disagreement (discussion §5) was not exercised — single full-RPC
  source, `disagreements=0`.

### H3 — do slots complete from turbine alone? **NO without FEC; ~74% WITH FEC.**
This is the decisive result. Same run, two completion counters:

| metric | value |
|---|---|
| `completed_recv_only_total` (raw data shreds, no recovery) | **0** (entire run) |
| `completed_with_fec_total` (after Reed-Solomon recovery) | **~1.8 slots/s** |
| `recovered_data_shreds` rate | ~1000–1200 shreds/s reconstructed |
| `batches_recovered` rate | ~60–80 erasure batches/s |
| time-to-complete (with FEC), median | **~450–540 ms** |
| `never_saw_last_index` | dropped 56→~2–16 once recovery reconstructs the last-in-slot shred |

- Turbine delivers ~**1:1 data:coding** (~28 FEC sets/slot), and loses enough
  data shreds that **no slot** is contiguous from received data alone — but the
  coding shreds recover the gaps. FEC recovery is **mandatory** for turbine-fed
  completion and recovers the large majority of slots.
- Completion is ~74% of produced slots, not 100%: the remainder is a mix of
  still-in-flight recent slots, skipped mainnet slots, and erasure batches that
  lost more than `num_coding` shreds (genuinely unrecoverable by FEC). **That
  unrecoverable remainder is exactly what repair gap-fill is for** → a faithful
  ingest path is *turbine + FEC + repair*, not any one alone.

### H4 — does reception keep up with the tip? **YES.** `lag=0` sustained across
the whole run; the window slides forward with the tip and stays current.

### H5 — pull-based repair for an unstaked node? **INCONCLUSIVE (harness limit).**
- Repair requests/responses flow and the pull-only window root advances with the
  tip, but `repaired_slots_completed=0`. The probe's repair harness slides the
  window root aggressively (`tip − behind`) against repair's narrow 32-slot
  frontier band, so in-flight repairs are pruned before a full slot completes.
  The prior `bm` run showed the same `completed=0` in steady state, so slow
  full-slot repair completion is a known trait, not a probe bug. Measuring repair
  as a *gap-fill* path (its real role per H3) needs a dedicated harness that
  feeds turbine + FEC into the same window and only repairs the residual gaps.

---

## Shred shape & integrity
- data:coding ≈ **0.99–1.00**, **~28 FEC sets/slot**, `parent_gaps=0` in-sample
  (received slots' parents were contiguous; mainnet skips would show here).
- Integrity: `duplicates ≈ 7–8k/window`, `conflicts ≈ 280–360/window`. **Caveat:**
  the probe hashes the *full* payload, which includes the per-hop **retransmitter
  signature** — the same logical shred arriving via two relays differs in those
  bytes and is counted as a "conflict." So the conflict number over-counts and is
  **not** evidence of equivocation; real duplicate/conflict detection must hash
  only the signed (merkle-root) portion.
- Resources: RSS ~0.8–0.97 GB, proc CPU ~350% (multi-core Reed-Solomon), no
  dropped packets.

---

## Architectural implications (the actionable part)
1. **Add FEC recovery to `lib/shred`.** `decode.rs`/`window.rs` today drop coding
   shreds and have no recovery, so turbine-fed slots can never complete (this run
   proves 0% without it). Group received shreds by `(slot, fec_set_index)`, learn
   `num_data` from a coding shred's header (bytes 83..85 — not the `data_complete`
   data shred, which is often the lost one), and call
   `solana_ledger::shred::recover` once a batch has `≥ num_data` shreds. This is
   the #1 ingest-redesign item.
2. **Leader schedule from RPC is viable and snapshot-free** — but requires a
   *full-RPC* endpoint (`getSlotLeaders`); gossip validator RPCs won't do.
3. **Completion path = turbine + FEC + repair.** FEC gets ~74%; repair must fill
   the FEC-unrecoverable residual. Repair-as-gap-fill still needs its own measurement.

---

## Bugs found & fixed during the run (in commit order)
1. `build_slot_pubkeys` only tried the first `quorum` endpoints → timed out. Now
   parallel-probes reachability up front and iterates past dead endpoints until
   `quorum` successes. (`cd93e8e`)
2. Gossip RPCs are minimal-API (no `getSlotLeaders`). Enabled `ureq` TLS (reuses
   the in-tree `rustls 0.23`; no new protected-crate dup) and default to a public
   full-RPC endpoint. (`71c3daf`)
3. FEC `num_data` was learned only from the `data_complete` data shred (frequently
   lost), so most slots had an un-recoverable batch → 0 completions. Read it from
   the coding header + set `last_index` from recovered shreds. (`66b43e9`)
4. Leader map re-fetched every ~1s (window left its exact coverage each tick).
   Fetch a 1536-slot-wider band → refresh on the 30s interval. (`0f7eea7`)

---

## How to run / re-run
```sh
# on the remote snapshot host; GOSSIP_HOST mandatory (RUNBOOK §4)
bash /home/sol/probe-launch.sh          # tmux session probe-run, logs /home/sol/shred-probe.log
# or directly:
GOSSIP_HOST=152.53.86.48:8001 RUST_LOG=info ./target/release/shred-probe --enable-repair
# stop:
tmux kill-session -t probe-run
```
Reports print every 5 s, grouped: reception / filtering / shred shape /
completion (recv-only vs FEC) / integrity / repair.

> Op note: this session **stopped the pre-existing stale-snapshot `bm` run** (it
> held gossip :8001 + the TVU range, which would split turbine via SO_REUSEPORT).
> It is instantly relaunchable per RUNBOOK §6.
