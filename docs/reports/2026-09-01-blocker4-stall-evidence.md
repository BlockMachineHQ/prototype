# Blocker 4 evidence: the 443212937 zero-subtree-stake stall (P1, fresh-snapshot run)

## Scope

Live-repro evidence session for STATUS blocker 4 ("Diagnose the
zero-subtree-stake confirmation stall"), triggered when the 2026-09-01
morning check found the P1 `22e48a4` fresh-snapshot soak wedged at
frontier `443212936` with child `443212937` unconfirmed at zero subtree
stake — a fresh instance of the `438454330` stall class. All evidence
below is from the run's log, its live metrics before death, a 29-minute
ambient gossip capture, RPC-finalized blocks, and byte-level decoding of
the dead run's spilled window segments.

## Timeline (all UTC, 2026-08-31)

| Time | Event |
|---|---|
| 15:04 | P1 relaunches clean (`--fresh-snapshot`, `22e48a4`); snapshot slot ≈ 443,183,5xx |
| 15:22 | Replay starts from the prefilled spool; lag ≈ 800; listener drain begins |
| 15:22→18:47 | Catch-up: gate confirms purely via in-block harvested votes (latched `heaviest_child_stake` ≈ 435.9e15 ≈ full stake) |
| **17:54:09** | **The cluster produces and confirms `443212937`** (RPC `blockTime`; parent 936, 1,321 txs, finalized) |
| 17:54:12 | A1 — live at tip — replays `443212937` with an exact oracle match (`transactions=1321`) |
| 18:46:30 | P1 (frontier ≈ 443212836, ~10k slots behind): window's `first_gap_above_frontier=443212938` |
| 18:46:50 | `heaviest_child_stake` collapses 435.7e15 → 0 (latched in-block stake exhausted) |
| 18:47:03 | P1 frontier reaches `443212936` — 53 minutes after the cluster confirmed 937 |
| 18:50:03 | First `replay paused` WARN: child 937 `on_disk=true`, subtree_stake 0 |
| →09:14 (+1) | 1,708 identical WARNs; wedge permanent; no recovery |

## Established facts

1. **P1's window held the cluster's exact majority versions.** Byte-level
   decode of the dead run's spilled segments (slots 443216000 / 443230000 /
   443260000; 3.9 MB extraction, decoded through `ShredWindow` itself)
   match RPC-finalized blocks exactly — parent slot, transaction count,
   and first transaction signature on all three. The duplicate-slot /
   wrong-version hypothesis for P1's intake is refuted; this stall is not
   the P0-10 first-wins failure mode.
2. **The gossip-vote supply was structurally empty at arrival.**
   `bm_votelistener_applied_total 0` / `out_of_window 63,948,842` of
   63,981,126 drained: during catch-up every live vote (slots ≈ tip) is
   legitimately out of the `(root, root+128]` window — by design. By the
   time P1's frontier reached 936, the votes confirming 937 had been cast
   53 minutes earlier and were gone from CRDS. A frontier arriving at a
   tip-adjacent slot more than a CRDS-vote-lifetime after that slot's
   confirmation can never harvest its gossip votes. (A1, resident at tip,
   applied 60.2M/75.4M votes — the healthy regime.)
3. **The in-block fallback was cut at exactly the wedge slot.** The votes
   confirming 937 live inside blocks 938+; P1's window's first gap above
   the frontier at arrival was 938 (`first_gap_above_frontier`), so the
   harvest path had nothing to parse at the moment the latched in-block
   stake ran out.
4. **The harvest heal did not fire.** The window later completed 42k+
   slots above root (including the 938..1064 harvest window:
   `harvest_window_buffered=124/128`), and `harvest_votes_inline` is
   explicitly designed to relink and re-harvest those slots — yet
   `subtree_stake(937)` stayed 0 for 14 hours. The exact gating failure
   (async-worker `in_flight`/retry state, `add_vote` latest-vote
   monotonicity against already-harvested later blocks during the fast
   frontier climb, or peek/parse gating) is unresolved and needs an
   instrumented reproduction; this is the remaining diagnostic, not a
   classification gap.
5. **The stall is absorbing.** Root frozen ⇒ every live vote permanently
   out-of-window; no mechanism re-fetches historical votes or re-selects
   the frontier's child; repair cannot help (it fetches shreds, and the
   shreds are present).

## Corollaries

- The stall class is **catch-up-transition-bound**: it strikes when a
  backfilled replay's frontier reaches a slot region confirmed by the
  cluster more than a gossip-vote-lifetime earlier, with the in-block
  vote chain locally incomplete. A1-style tip-resident runs don't see it.
  The prior `438454330` instance fits the same profile.
- The 09:14Z death of the run was NOT stall resource exhaustion: the OOM
  killer (user-slice `oom_kill`) selected bm within a minute of a
  memory-heavy build started on the host by this session (operator-visible
  error; recorded as an operational lesson: no builds on a host while its
  bm runs, worktree or not). The unbounded window growth under a stalled
  root (~10.8 GB/h disk, 178 GB at death) remains a real hazard for
  indefinite stalls (blocker 5) but did not cause this death.
- Fix direction: short term, instrument the harvest path (the wedge is
  reproducible on any fresh-snapshot catch-up that arrives late at a
  confirmed region — the Phase 1 canary on P1 may reproduce it with the
  new sibling observability live); structurally, this is the
  observer-bank design's territory (latest-frozen-bank votes, Tower
  state, and the P0-2 execution-verified vote backlog).

## Artifacts

- P1: `/home/bm/blocker4-capture/20260901T0850Z/` (29-min ambient gossip
  pcap + decoded votes: 598,799 records, 97.4% current-tip, zero naming
  443212937 — the votes are gone from gossip, confirming item 2), the
  full run log `bm-20260831T150422Z.log`, the preserved dead-run window
  (`ledger/shreds/window`, to be moved aside before the next run wipes
  it), `/tmp/scan_spill.py` + the extraction scripts.
- Local: `spill_payloads.bin` forensic extraction; the temporary
  `forensic_decode_wedge_slots` window test (removed before commit).
- RPC references: finalized blocks for 443212937-938 and the three
  spilled comparison slots (parent/sig data in this report).
