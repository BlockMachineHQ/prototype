# 2026-07-20 — `wip` cold soak: clean epoch-1004 tail replay + fail-closed halt at the 1004→1005 boundary

**Terminal report.** The `wip → main` promotion soak: a timer-free fresh cold
start on the `ssh snapshot` host that replayed the tail of epoch 1004 with zero
reconciled mismatches, tracked the live tip for ~28 hours, reached the
1004→1005 epoch boundary, and **halted cleanly by design** (the P0-6
fail-closed preflight) on one pending feature activation. This is NOT a crash
and NOT a crossing: the boundary block was never taken. The promotion
precondition (a live supported boundary crossing) is therefore not met by this
run; what it does establish is (a) sustained live fidelity across a ~240k-slot
span and (b) the unsupported-boundary guard working exactly as specified on
real mainnet input.

## Identity

| | |
|---|---|
| Branch / commit | `wip @ 509a5b1` (runtime code == `42b697a` "remove hard-coded runtime watchdog"; +2 docs commits) |
| Binary | `/home/sol/bins/bm-wip-509a5b1`, SHA-256 `5245d6007a0aa5fabe3dd51d977edb3a5675a7af21f3d61de2903175d80fb387`, built fresh on-host |
| Host | `ssh snapshot` (Nuremberg, 152.53.86.48, 32 GiB, Debian) |
| Ingress | Jito ShredStream proxy → `127.0.0.1:8001`; gossip `152.53.86.48:8002`; repair port 9001 |
| Env | 8 GiB read cache, `REPLAY_EXEC_THREADS=10`, `SHRED_RAM_SLOTS=8192`, `SHRED_RAM_BYTES=10 GiB`, checkpoint interval 512 |
| Store | `/home/sol/.blockmachine/wip-509a5b1` (fresh; the prior 522G spec-replay store + all legacy script harnesses were wiped first) |
| Log | `/home/sol/logs/bm/wip-509a5b1.log` (97.5 MB); exit record `wip-509a5b1.exit` |
| Watchdog / timer | **None.** No self-kill, no runtime deadline, no auto-restart; the only stop conditions were operator signal or an orderly/fatal replay halt. |

## Timeline (UTC)

| Time | Event |
|---|---|
| 07-19 15:07:02 | Cold start (phase 1, wiped store). Streaming download ~165–178 MB/s, extract ~1.6–1.7M accts/s overlapping. |
| 07-19 15:19:52 | Extract done → phase B base index (1,134,225,647 accounts kept, 504,260 append-vecs). |
| 07-19 15:21:45 | Store ready, `bank_slot=433919941` (full `snapshot_slot=433918233` + freshest incremental). |
| 07-19 15:22:51 | Bank-hash self-check PASSED (formula + lattice seed vs manifest), `HiQagDefYgNE6iPEEiY1HgArZGBQPWRZAb8Jh5wJF4xe`. |
| 07-19 15:22:55 | First slot replayed (`433919942`) — **15m53s cold start → replay**. |
| 07-19 ~15:34 | Caught up to the live tip (lag 0–1); tip-following at the cluster rate (~2.3–2.4 slots/s) thereafter. |
| 07-20 19:44:06 | Boundary preflight at `434160000` (epoch 1005) refuses on one pending feature; **clean halt** at `434159999`. |
| 07-20 19:44:19 | `store checkpoint persisted (clean exit) bank_slot=434159999`. |
| 07-20 19:44:26 | Process end, **`BM_RC=0`**. Total run 28h37m. |

## Fidelity (qualified per P0-1: among oracle-reconciled slots on this build)

Replayed span `433919942..=434159999` — 240,058 slot IDs, the tail ~55% of
epoch 1004 (which spans `433728000..=434159999`; the snapshot seed was
mid-epoch). Final feed-window sample at halt:

- `bankhash_computed=239,570`, `reconciled=239,523`, `matched=239,523`,
  **`mismatched=0`**, `cluster_only=0`, `pending=1`,
  `computed_unreconciled=46` (all recent-tip slots awaiting votes; well inside
  the 8192 retention bound), `oldest_unreconciled=434159999`.
- `prefetch_faults=0`, `window_bytes=0` throughout (resident ring never
  spilled); all channel-drop counters 0; `buffered_slots_dropped=0`.
- 5 WARN lines total in 28h: 3× the known static fee-rate-governor assumption
  note (manifest parse), plus the 2 boundary-halt WARNs below. Zero
  ERROR/panic/poison/SIGBUS lines.
- Catch-up: ~78k-slot deficit at first replay, drained in ~11 min at
  3.1–4.3 slots/s against a ~2.4 slots/s tip; lag 0–1 for the remaining ~28 h.

## The boundary event (verbatim)

```
2026-07-20T19:44:06 WARN bm_replay::driver: epoch boundary has pending feature
  activations whose account/program transitions are not yet ported
  new_epoch=1005 boundary_slot=434160000
  pending_features=[disCA4efguFL6Wqa4pGdG7jpjC7C5uiKzKnhEBqchBe]
2026-07-20T19:44:06 WARN bm_replay::feed: replay reached an EPOCH BOUNDARY whose
  preflight is unsupported. Halting CLEANLY at the last valid slot before taking
  the boundary block; not a divergence. current_slot=434159999
  boundary_slot=434160000 new_epoch=1005
2026-07-20T19:44:06 INFO bm: replay halt (clean) — shutting down to persist last valid slot
2026-07-20T19:44:19 INFO bm: store checkpoint persisted (clean exit) bank_slot=434159999
BM_RC=0
```

The pending feature is `discard_unexpected_data_complete_shreds`
(`agave feature-set/src/lib.rs:1394`). Every agave reference to it is in the
shred layer (`ledger/src/shred/filter.rs`, `ledger/src/blockstore.rs`) — it
gates shred discard behavior only and appears in **none** of the boundary
special-migration lists in `Bank::compute_and_apply_new_feature_activations`
(`runtime/src/bank.rs:5586`). Its only boundary state change is the generic
`activated_at = Some(boundary_slot)` feature-gate account write
(bank.rs:5592-5603) — which IS hashed into the boundary block, and which bm has
not ported (the `advance_epoch` preflight refuses before any account
mutation). That unported generic write — not the feature's behavior — is the
concrete blocker this run surfaced; see the addendum in
`docs/design/epoch-boundary-replay.md`.

## What this run proves / does not prove

**Proves:**
- Sustained live fidelity on `wip` (agave 4.1.2 stack): ~239.5k reconciled
  slots, `mismatched=0`, over 28.6 h of Jito-ingress tip-following — the first
  host soak evidence on the 4.1.2 dependency baseline.
- Fresh cold start → verified-store build → catch-up → `lag=0` in under 27
  minutes end-to-end (snapshot remains trusted, not verified — P0-5, so
  promotion gate 3 stays unchecked).
- The unsupported-boundary half of promotion gate 8: an explicit reason, a
  clean pre-block-take halt, exit 0, a persisted un-poisoned checkpoint at
  `434159999`, and a resumable store.

**Does not prove:**
- A live supported boundary crossing (P0-6 stays open; no boundary bank hash
  has yet matched live). The 1004→1005 crossing was declined, not attempted.
- Anything about boundary rewards/stake rotation on live input.

## Disposition

Store `/home/sol/.blockmachine/wip-509a5b1` is preserved at
`bank_slot=434159999` for a resume-and-re-cross attempt once the generic
feature-activation write + a vetted non-migration pending-feature allowlist
land (backlog; plan in `docs/design/epoch-boundary-replay.md`). The
`wip → main` promotion waits on that live crossing evidence.
