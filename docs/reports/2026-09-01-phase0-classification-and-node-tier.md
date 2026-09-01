# Phase 0 completion: conflict classification, A1 ingress finding, matched-window tooling

## Scope

Second Phase 0 execution session
(`docs/design/agave-observer-bank-parity.md`, "Phase 0"; authorized
2026-08-31, continuing `docs/reports/2026-08-31-phase0-capture-and-harness.md`).
This session closes the three recorded Phase 0 remainder items: variant/
proof-size-aware conflict classification over the A1 corpus, the
matched-window node-tier tooling and run, and the observer-profile leg-3/4
outcome. Nothing here changes bm runtime behavior; the repo work is test
and tooling surface only.

Commits this session: `4900277` (classification + trace CLI), `0eaec2c`
(canonical-slice intake), `6b96512` (direction-aware classification),
`eadea89` (destination-port classification), `2bcb177` (classified fixture
samples). Local gate green after each (367 tests total at the tip).

## Tooling

### Variant/proof-size conflict classification (`lib/parity/src/conflict.rs`)

`bm-parity-decode` was re-keyed from `(slot, shred index)` to Agave's own
`ShredId(slot, index, ShredType)` and now:

- **slices each datagram to the canonical shred payload before parsing**
  (1203/1228, pinned `wire.rs::get_shred_size` semantics): the captures
  carry canonical shreds plus trailing bytes (the 4-byte repair nonce;
  forwarder padding), and exact-size `Shred::new_from_serialized_shred`
  alone rejected 100% of shred-bearing datagrams that carry any trailing
  bytes. Trailing bytes never reach the digest, so padded and unpadded
  copies of one shred dedup correctly.
- **classifies every distinct conflicting payload**: `data_conflict`
  (two payloads for one data-shred `ShredId`, with chained `merkle_root`
  and `parent` on the event line), `code_same_fec` vs `code_recomposed`
  (coding shreds of the same identity split by `fec_set_index` — the
  repair fan-out / FEC recomposition artifact class), `uncapped` past the
  16M-entry dedup cap (never hit: `alt_digests_capped=0`).
- **deduplicates fan-out repeats** — one event per distinct
  `(ShredId, payload digest)` — and emits a per-slot rollup
  (`conflict_slots.ndjson`) joining conflict evidence with the cluster's
  `DuplicateShred` proof stats (count, distinct provers, chunk bytes,
  max chunks, `proof_backed`).
- **splits the overcounted failure counters**: valid non-push/pull gossip
  (pings/prunes/pull requests) and repair protocol packets (requests/acks)
  are no longer decode failures. With `--host-ip`, classification is
  direction-aware: the capture host's own outbound traffic is counted as
  `host_outbound` and excluded, and inbound traffic is classified by
  destination port (peers' gossip commonly sources from udp/8001).

Tests: synthetic-pcap end-to-end with real `Shredder`-built conflicting
block versions (`lib/parity/tests/conflict.rs`, 5 tests), trace-parsing
tests, and captured-sample smoke tests.

### Node-tier trace tooling (`lib/parity::trace`, `bm-parity-trace`)

`parse_bm_slot_replayed_log` extracts bm's `slot replayed` sequence
(ANSI-stripped, message-first tracing format) and `TransitionTrace::
single` feeds it to the existing `diff_sequences` comparator per
commitment level. `bm-parity-trace diff --bm-log F --poller F
[--bank-frozen F] [--since-ts/--until-ts]` emits per-side stats
(transitions, slot range, discontinuities) and one `SequenceDiff` per
reference level. Validated against the real A1 soak log: 19,524 slots,
443149231→443168754, 12:19→14:00Z on 2026-08-31, **zero discontinuities**
(~3.25 slots/s) — the strictly linear 52%-gate baseline the design
predicted, now reproducible from any soak log.

## A1 corpus: classified results

Direction-aware classified decode of all four A1 legs
(`decoded-classified/` beside the pcaps; full summaries packaged as
`lib/parity/fixtures/captured/a1-classified-summary.ndjson`):

| Counter (4 legs total) | Value |
|---|---:|
| packets | 70,570,891 |
| host outbound (A1's own gossip/repair) | 32,201,867 |
| inbound gossip decoded (push/pull) | 3,809,006 |
| inbound vote records | 2,383,343 |
| `DuplicateShred` proof records | 447,632 (36 slots/leg) |
| misdirected shreds on the gossip port | 20,686,038 |
| repair shreds parsed | 13,797,310 |
| turbine shreds (udp/8001 inbound) | **0** |
| shred parse failures | 0 |
| deduped conflict events | 12,654,681 |
| conflict identities (data / code) | 223,282 / 222,752 |
| conflict slots | 7,123 |

### Finding 1 — no genuine duplicate-slot payload versions in the window

Across sampled conflict identities, **zero data-shred `ShredId`s carry
more than one distinct chained merkle root**. Every mined digest conflict
is same-block transport re-serialization: 181,604 identities are
"many-version" (~28 distinct digests each — the F1/Jito feed re-serializes
each forward and the repair fan-out returns different bytes per peer) vs
116 clean two-version identities in the `seg` leg. The only genuine
duplicate-slot evidence in the window remains the cluster's own 447k
`DuplicateShred` proofs over 36 historical slots — decoupled from bm's
intake, as previously recorded. Phase 1's identity work must therefore
key block versions on the chained merkle root (or block identity), never
on payload bytes.

### Finding 2 — F1 delivers A1's feed to the gossip port; A1 replays entirely off repair

The capture shows F1 (159.195.49.63) sending raw shreds (canonical 1203/
1228-byte payloads, ephemeral source ports) to **A1 udp/8002 — bm's
gossip port** — where they fail gossip decode and are discarded
(`misdirected_shreds` = 20.69M across the window). Live confirmation:
`bm_decode_inserted_total=0` and `bm_decode_completed_total=0` on the
running A1 soak — **not one turbine/Jito shred has ever been ingested by
this run**; it advances at cluster cadence (lag ~8, zero mismatch)
entirely through the repair path. The 2026-08-31 session's "1,500-peer
turbine retransmissions" reading is corrected here: those udp/8001
packets were A1's own outbound gossip to peers (peers' gossip port is
conventionally 8001), and the "12.6M vote records" were ~10.2M of A1's
own outbound vote-bearing push/pull echoes; the true inbound vote corpus
is 2.38M records.

Operational consequences (operator decisions, not taken here): F1's
destination port for A1 (or A1's port layout) needs correcting for any
run that is meant to exercise the primary ingress; the Jito 2026-09-05
shutdown costs A1's current run nothing (its working ingress is repair,
which survives); and the P1/A1 memory-pressure sample's A1 side ran
repair-only ingest, which should be noted when reading its numbers.

## Observer profile (sahil)

Leg-3 (Yellowstone still loaded) was stopped by operator decision at
21:46Z during storage rebuild (247k/456k slots, log preserved as
`~/observer/leg3-partial-20260831T2146Z.log`), and **leg-4 relaunched at
21:49Z without the Yellowstone geyser plugin** (operator: "get rid of it
now") — the leg-2 hard-kill prime suspect removed. Leg-4 fetched a fresh
full snapshot (~120 GB), then ran the storage rebuild and accounts-index
generation. [LEG-4 OUTCOME — filled below.]

## Matched-window node-tier run

[MATCHED WINDOW — filled below.]

## Artifacts

- A1 classified corpus: `/home/bm/phase0-capture/20260831T1450Z/
  decoded-classified/` (per-leg votes, dup proofs, deduped classified
  conflicts, per-slot rollups, summary; `--host-ip 152.53.162.73`).
- sahil: `~/observer/leg4.log` (leg-4), `leg3-partial-*.log`,
  `slot_transitions.ndjson` (poller; leg-1 rows were truncated at the
  leg-2 launch — it covers 15:35:49Z onward only), `run-agave-leg4.sh`.
- Repo: `lib/parity` (`conflict.rs`, `trace.rs`, `bm-parity-decode`,
  `bm-parity-trace`, classified fixture samples) at `2bcb177` on
  `v0.1-spec-replay`; A1 decode ran from the `/home/bm/parity-run`
  worktree at the same revision.
