# Speculative-replay selection stack completed (Phase 3 shadow)

Revision evidence names `v0.1-spec-replay` commits `8845ff4`, `a0bc17a`,
`a955412` (2026-09-04, session 8 continuation, executing the operator's
"complete speculative replay" direction). The blocker-3 findings from the
same morning live in
[the view-hole report](2026-09-04-alt-view-hole-findings.md); nothing
here changes the 52% latch — it remains the only selector, and its
one-shot removal stays an explicit operator gate.

## Landed (gate green after every commit)

1. **`8845ff4` — the selection stack.**
   - *Sibling-fed shadow HSF*: frozen speculative `ObserverBank`s join the
     vendored HSF as duplicate-slot `(slot, hash)` versions of the
     frontier child, and their successfully replayed votes weight the
     subtrees — the Phase-3 differential stopped being degenerate-agree
     (the canonical-only feed matched the latch by construction).
   - *ShadowTower*: the session-local Tower votable filter over HSF best —
     agave's replay-stage `get_vote_and_reset_fork` shape using the
     vendored selection leaves (`is_recent`/`has_voted`/`is_locked_out`/
     `check_vote_stake_thresholds` with `VOTE_THRESHOLD_DEPTH/SIZE` and
     per-slot voted-at stakes from the HSF), veto-descend ancestry
     walking, lockout accrual through `TowerVoteState::
     process_next_vote_slot`. Hash-exact last-voted keying so a
     duplicate-slot sibling never masquerades as the voted branch.
     Deliberate counted deviation: switch-proof refusal is conservative
     without gossip frozen-vote assembly (the documented parity cut;
     `bm_replay_shadow_switch_refused_total`).
   - *Topology-aware `ObserverForks` eviction*: protected tips (shadow
     processed + cluster confirmed) spare their ancestries;
     unprotected banks evict oldest-born first, protected last.
   - *Metrics*: `bm_replay_shadow_{processed_slot,processed_selected_
     total,veto_*_total,switch_refused_total}`; `[bm-parity]` marked
     deviation un-gating `HSF::ancestors` from `cfg(test)`.
2. **`a0bc17a` — shadow-tower reroot lockstep** (live-regression fix,
   P1 slot 444171990): the HSF reroots at each commit while the tower
   root stayed at the feed-start seed; the candidate directly above the
   fresh root had an empty ancestry and the vendored `is_locked_out`
   asserted its invariant (the BankForks/Tower lockstep upstream).
   `set_root` now runs beside `on_root`, dropping at/below-root lockouts.
   The panic path proved the feed supervision: catch_unwind → fatal with
   evidence, no wedge.
3. **`a955412` — select at freeze time** (second live fix): post-root
   selection saw best == the fresh root, which is never votable — the
   first leg showed one recent-veto per slot and a tower that never
   voted. Selection moved to freeze time (bank inserted, pre-root);
   `set_root` stays at the commit.

## Host evidence

- **P1**: three launch attempts on the line head — one bootstrap
  snapshot-market race ("full rolled before its incremental was
  fetched"), one clean run reaching first-commit where the reroot panic
  fired (`a0bc17a` fixed from its artifact), and one relaunch killed for
  slow snapshot peers (7-10 MB/s vs A1's 30+). P1 is DOWN pending a
  faster window; its store was cleaned for the next fresh start.
- **A1 (`a955412`, checkpoint-resume after a clean stop)**: at tip (lag
  0-1), 6k+ matched, `bankhash_mismatched=0`, pending ~13 — and the
  completed stack's first live window: **`shadow_processed_selected=
  2,142` with zero vetoes and zero switch refusals, and
  `shadow_processed_slot` holding the expected ~31-slot lead over the
  latch-committed frontier**. The tower votes every frozen canonical
  bank; the processed tip leads the latch by the unconfirmed window —
  the Phase-3 `processed` semantic, running as evidence. This is the
  overnight soak line.

## Where "speculative replay" stands after this session

Complete and live: canonical scratch execution, speculative sibling
execution with the dead-bank taxonomy, sibling-fed shadow HSF, the Tower
votable filter, topology-aware retention, and the full observer/
speculative metric catalog — all shadow-only, zero consumption, latch
untouched. Recorded-deferred: status-cache insertion ancestry (no dedup
machine exists), branch-local epoch artifacts (speculation refuses
boundary slots), the switch-proof assembly (gossip frozen votes), and
the threshold-veto RESET path parity. The next major line before any
latch decision is the design's Phases 4-5 over observer banks (RAM
confirmed chain, pending-root evidence, root application, shutdown
drain) — publication (`processed` from a frozen bank handle) rides on
that contract, then the one-shot latch removal with divergence evidence
in hand.

Known accepted context on the soak line: legs remain terminal at ALT
slots (deferred blocker 3), and the oracle starves after sustained time
at tip (same investigation).
