# Phase 0 fixture capture, carve results, and observer-profile progress

## Scope

This report preserves the 2026-08-31 Phase 0 execution session
(`docs/design/agave-observer-bank-parity.md`, authorized 2026-08-31): the
time-boxed passive capture window on P1 and A1, the offline carving results,
the algorithm-tier differential harness, and the observer-profile validation
state on the borrowed external host (`sahil`). Nothing here changes runtime
behavior; the repo work is test and tooling surface only.

## Passive captures (P1 and A1)

Operator-approved one-hour window, executed within it as four pcap legs per
host under `/home/bm/phase0-capture/20260831T1450Z/` (per-file manifests
record windows, filters, revisions, and the A1 live-bm context including bm
metrics snapshots `bm_metrics_t{0,1,2}.prom`).

- P1: `udp port 8001` (F1 Jito fanout) with **no bm running** — the prior
  `22e48a4` run had halted fatally (see below).
- A1: `udp port 8001 or udp port 9001 or udp port 8002` (shreds, repair,
  gossip) passively alongside its healthy `a8f18b4` soak (zero bank-hash
  mismatches throughout).
- Effective coverage ~12:49Z→13:04Z plus ~13:12Z→13:34Z true UTC per host;
  a gap exists because Debian tcpdump's privilege separation **chroots to
  `/var/tcpdump` after opening the first savefile**, so `-G` rotation to
  absolute paths fails with `Permission denied`. `-Z root` (no privdrop)
  fixes rotation; the fix was proven on the leg-3 rotations.

## Carve results

Tooling: `lib/carve` (`bm-carve`, dependency-minimal), streaming with
bounded memory after the first whole-file design was OOM-killed on
memory-pressured P1. Two parser bugs were found against the live captures
and fixed (SLL2 `sll2_protocol` is offset 0 big-endian, not offset 18;
IPv4/UDP header fields are network order regardless of pcap file
endianness). Summaries: `carve_summary.ndjson` in each host's capture dir.

P1 (single-peer deduplicated Jito stream, bm stopped):

| Leg | Shred packets | Payload MB | Duplicate payloads | Peers |
|---|---:|---:|---:|---:|
| seg (12:49→13:04Z) | 9,873,401 | 11,994.9 | 265 | 1 |
| leg2 (13:12→13:22Z) | 6,541,596 | 7,947.2 | 155 | 1 |
| leg3a (13:23→13:33Z) | 6,622,518 | 8,045.4 | 115 | 1 |
| leg3b (13:33→stop) | 1,028,026 | 1,248.9 | 7 | 1 |

A1 (multi-peer intake alongside the live soak):

| Leg | Stream | Packets | Payload MB | Duplicates | Peers |
|---|---|---:|---:|---:|---:|
| seg | Shred | 3,025,027 | 3,014.7 | 1,676,977 | 1,507 |
| seg | Repair | 13,096,961 | 8,046.3 | 3,583 | 3,027 |
| seg | Gossip | 12,601,003 | 14,396.3 | 2,648,459 | 2,118 |
| leg2 | Shred | 2,338,463 | 2,333.0 | 1,438,539 | 1,504 |
| leg2 | Repair | 8,400,011 | 5,194.4 | 2,448 | 3,025 |
| leg2 | Gossip | 8,083,293 | 9,280.9 | 1,418,517 | 2,107 |
| leg3a | Shred | 1,953,188 | 1,943.1 | 1,048,783 | 1,496 |
| leg3a | Repair | 8,814,973 | 5,308.7 | 2,592 | 3,033 |
| leg3a | Gossip | 8,464,086 | 9,653.3 | 1,836,948 | 2,107 |
| leg3b | Shred | 372,898 | 372.1 | 202,944 | 1,259 |
| leg3b | Repair | 1,839,754 | 1,133.0 | 514 | 2,992 |
| leg3b | Gossip | 1,581,234 | 1,805.8 | 336,055 | 1,492 |

Findings:

1. P1's stream is F1-only (one peer, ~24 ppm duplicates) — the upstream
   `shredstream-proxy` dedup means P1 captures cannot contain conflicting
   block versions, as predicted.
2. A1's `udp/8001` receives **turbine retransmissions from ~1,500 distinct
   peers with ~55% duplicate payloads** (the soak's gossip participation
   puts it in the retransmit tree). This is real duplicate-shred evidence
   at scale, though byte-identical duplicates are retransmissions, not
   conflicting versions.
3. A1's repair stream (3,000 peers, near-zero duplicates) is the corpus to
   mine for alternate slot versions.
4. A1's gossip stream (2,100 peers) carries the raw vote transactions whose
   full `(slot, hash, root)` state bm's current listener discards — the
   gossip-vote fixture source.

Duplicate accounting uses 64-bit payload digests (probabilistic; suitable
for counting evidence, not byte-identity proof).

## Deep decode of the A1 corpus

`bm-parity-decode` (commit `260a3e6`) decoded all four A1 legs into
`decoded/` beside the pcaps (~37 minutes of capture total):

| Leg | Vote records | Shred-conflict candidates | DuplicateShred proofs |
|---|---:|---:|---:|
| seg (12:49→13:04Z) | 5,271,765 | 3,193,123 | 100,830 |
| leg2 (13:12→13:22Z) | 3,016,798 | 2,079,177 | 67,480 |
| leg3a (13:23→13:33Z) | 3,638,335 | 2,036,136 | 67,880 |
| leg3b (13:33→13:34Z) | 673,950 | 457,483 | 12,731 |
| **total** | **12,600,848** | **7,765,919** | **248,921** |

Findings and caveats:

1. **Vote records** carry the full `(from node, vote account, slot, bank
   hash, proposed root, wallclock)` state bm's runtime listener discards —
   the gossip-vote fixture source for Phases 3-5. Records are unverified
   (signature checks are offline tooling's choice). CRDS pull responses
   legitimately deliver stale historical votes (e.g. slot 360.8M observed
   in the window sample), so fixture tooling must window-filter.
2. **Shred-conflict candidates** are raw `(slot, shred index)` keys where
   two distinct payload digests arrived — NOT yet classified conflicts: the
   key omits the shred variant (data/coding), and leg-1 analysis shows all
   events in the Repair stream concentrated in 2,840 slots with roughly one
   event per peer per key (repair fan-out returning different bytes per
   peer, e.g. differently-composed coding sets). Variant-aware keying and
   payload-level classification are the recorded follow-up before any of
   these count as duplicate-version evidence.
3. **DuplicateShred proofs** are the cluster's own dissemination (36
   distinct historical slots in leg 1, zero overlap with the conflict
   candidates) — direct evidence of real duplicate slots, decoupled from
   bm's intake.
4. Decode counters overcount failures by design (non-push/pull gossip
   pings/prunes count as `gossip_decode_failed`; repair requests count as
   `shred_parse_failed`) — to be split in a follow-up.

First samples are packaged in-repo as fixtures with provenance
(`lib/parity/fixtures/captured/`, commit `5c00a93`), with well-formedness
smoke tests.

## bm node-tier baseline (A1 soak log)

bm's `slot replayed` INFO lines over the capture window
(12:49:00→13:35:00Z, `bm_baseline_transitions.ndjson` beside the pcaps):
**8,697 slots, 443155334→443164030, zero discontinuities** — the current
single-fork 52%-gate semantics produce a strictly linear transition
sequence at ~3.25 slots/s. This is the structural baseline the
observer-bank phases will be measured against; slot-level comparison
against the sahil reference trace is impossible in this session (the
reference was down/booting during the bm window) and is deferred to the
matched-window node-tier runs.

## Algorithm tier

`lib/parity` (bm-parity): three verbatim vendored pinned-Agave `3e51643`
modules with six upstream unit tests passing unmodified, a documented
core-only cut of `HeaviestSubtreeForkChoice`, five differential fixtures
green against bm's `fork_choice`/`vote_tally` ports (per-step
subtree-weight equality; bm's 52% latch and slot-only identity asserted as
documented divergences), plus the node-tier trace normalization
(poller-ndjson → per-commitment slot sequences; `bank frozen` log →
`(slot, hash)` inventories) and transition-sequence diff. Compile-level
vendoring findings for open gate 6 live in `lib/parity/DEPENDENCIES.md`,
including the `VersionedEpochStakes` construction blocker and the
parity-local mirror resolution.

## Observer profile (`sahil`, borrowed external host)

Setup found: upstream Agave `4.2.1 (src:c4b48df9)` (not the bm fork
revision; the fork's only delta is the Bank-free `shred::recover` export, so
validator behavior is identical — recorded as a provenance note),
`--no-voting` since 06:14:57Z, Yellowstone geyser on :8101, private RPC
:8100, gossip entrypoints, `RUST_LOG=info,solana_metrics=off`.

Leg-1 evidence (pre-restart):

1. **Leader-schedule absence**: `getLeaderSchedule` filtered by the
   node identity `TRoVPcwgGaXT8PeuN2KT6t1YFH3nKQEssd7RGgKCgXx`
   returns `{}` for the current epoch — the zero-stake identity leads no
   slots, the empirical precondition for the design's vacuous propagation
   requirement (`progress_map.rs:392-417`).
2. **Slot progression**: RPC `getSlot` processed/confirmed advance in
   lockstep at cluster cadence; finalized trails by 32 slots. A 250 ms
   ndjson poller (`~/observer/slot_transitions.ndjson`, tmux window `poll`)
   records transitions through the restart boundary.
3. **Bank-hash transition source**: the validator's stdout went to a tmux
   pane whose history is flooded by Yellowstone contact-info replay, so
   leg-1 per-slot `bank frozen` lines are unrecoverable; leg-2 logs to a
   file instead.
4. **Tower discipline**: after a clean SIGTERM exit, **no `tower.bin` (or
   any tower artifact) was written** to the ledger by this `--no-voting`
   binary — the design's "persisted Tower even when not voting" concern
   does not materialize on clean shutdown for this configuration, making
   fresh-Tower-per-leg trivially satisfied on clean restarts. Leg-2's boot
   log will additionally show the tower create path.

Leg-2 (restart with `--log ~/observer/leg2.log`, everything else
unchanged): stopped cleanly at 15:36Z, relaunched 15:37Z; Agave chose a
fresh snapshot fetch + full storage rebuild (39k+ slots at report time,
progressing with zero collisions); the poller records the restart gap.
Transition traces and the tower boot path land when replay starts —
collecting unattended; to be folded into the profile-validation report when
complete.

## P1 fatal classification (observed during this session)

The morning P1 `22e48a4` run halted at `443139151` (11:23:54Z) with
"Transaction loads an address lookup table account that doesn't exist" —
the recurrent missing-ALT blocker (STATUS blocker 3), a **fresh-snapshot
reproduction**. The 236 MB quarantine artifact, full run log, and store
metadata are preserved on P1 at
`/home/bm/fatal-evidence/20260831-alt-slot443139151/`. Under the
operator's clean-soak decision, the terminal store was cleared and P1 was
relaunched as a clean soak (`22e48a4`, tmux `bm-soak`,
`bm-20260831T150422Z.log`), healthy at tip with zero errors at session end.

## Artifacts

- P1/A1 pcaps + manifests + carve summaries:
  `/home/bm/phase0-capture/20260831T1450Z/` on each host.
- P1 fatal evidence: `/home/bm/fatal-evidence/20260831-alt-slot443139151/`.
- sahil observer: `~/observer/` (leg2.log, slot_transitions.ndjson,
  run-agave-leg2.sh, tower findings in this report).
- Repo: `lib/parity`, `lib/carve` on `v0.1-spec-replay`
  (`f21c5df`…`b84f26c`).
