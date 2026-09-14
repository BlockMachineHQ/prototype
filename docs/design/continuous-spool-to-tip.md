# Plan: continuous turbine spool to the tip (remove bootstrap repair)

> **Document class:** landed rationale and historical plan. Current bootstrap,
> window, feed, and repair behavior comes from `bin/bm/src/bootstrap.rs`,
> `lib/snapshot/src/acquisition.rs`, `lib/replay/src/live.rs`, `feed.rs`, and
> `lib/shred/src/`. `forward_prefilter_max` and the spool collector now live in
> `lib/replay/src/live.rs`. The raw-vote/52%-gate integration and vote oracle
> below are removed. Old paths, branch names, defaults and steps below are
> historical, not current truth or authorization.
>
**Branch:** `wip-storage` (retired — landed).
**Historical landing:** LANDED (validated by the 2026-07-05 soak — the feed keeps
the forward prefilter window open to the live tip each iteration, `feed.rs::forward_prefilter_max`).

> **As-built notes (2026-07-13,
> `../reports/2026-07-13-full-implementation-audit.md`):** the `--shred-disk-cap`
> flag referenced in §3 **no longer exists** (the resident-ring window replaced the
> disk-capped window). Known handoff gap (audit §3.4): at spool→feed handoff only
> the *prefilter* root advances; if `bank_slot < window.root()` the window warns but
> `record_payload` permanently ignores slots ≤ its root, leaving that gap
> unrepairable in the window.
> The as-built tip proxy owns an independent CRDS cursor and samples at 100 ms.
> A separate phase-5 verified vote listener owns its own cursor at the same 100 ms
> cadence, and the idle feed selection gate rechecks every 100 ms. The listener
> is not active during bootstrap, so the no-bootstrap-repair decision below
> remains valid. Fork choice still counts raw, execution-unverified descendant
> block votes as its catch-up source (P0-2); references to a "canonical" chain in
> the historical analysis mean bm's 52%-duplicate-confirmed selected chain, not
> independent proof of canonical block identity. Live status belongs in
> [`STATUS.md`](../../STATUS.md).
**Supersedes:** the "run deep-frontier bootstrap repair during the download" piece
of `docs/design/fast-catchup-bootstrap.md` (§5.6, §6). The turbine-spool-during-
download premise from that doc stands; only its repair-during-download component
is removed here. **Restores** that doc's own §4.4 / §6 intent — *"keep `max_slot`
tracking the tip so new turbine keeps flowing"* — which the replay feed had
quietly broken by re-clipping the forward window to `root + 1024` on every commit.

---

## 1. What the run showed (why this change)

A historical `wip-storage` host run (2026-07-02) instrumented repair
effectiveness end to end. During the ~20–40 min snapshot download the
**bootstrap repair thread was
effectively dead**, and gap closure came entirely from turbine + FEC. Confirmed
from the live process (`/metrics` on the running binary), not just the dashboard:

- **`bm_repair_requests_total = 12.93M` → `bm_repair_completed_total = 810` slots.**
  Cumulative hit rate 12.6 %, **expired 85.4 %**.
- The failure mode is **silence, not slowness or missing peers**:
  `bm_repair_no_peers_total = 0`, `bm_repair_nonce_mismatches_total = 0`, and
  `bm_repair_nonce_misses_total` (late arrivals, past the 4 s expiry) is only
  ~4 % cumulative / **0.16 %** in the steady-state interval. Of the 85 % that
  expired, ~81 points got **no response at all, ever**.
- **The flip was at hand-off, and it was local, not peer-side.** A two-sample delta
  of the live counters put the then-current post-hand-off regime at **hit 73.3 % /
  expired 27.3 %** — a dead match for the dashboard. `in_flight` collapsed from
  ~30 000 (bootstrap) to ~700 (steady-state). The identity is the same unstaked
  node throughout, and replay was then saturating the CPU, yet repair landed 73 %.
  So it is **not** CPU starvation from the extract pipeline.

### The cause is targeting, and the interior is un-repairable during the download

Bootstrap repair ran with **no fork choice** (`fork_choice = None`) and a very
deep blind frontier probe (4096). The bulk of those 12.9M requests are
`HighestWindowIndex` probes marching `S+1, S+2, …` into slots that are cluster-
skipped, non-existent, or simply not served to an unstaked requester → silence →
expire. Steady-state repair, driven by fork choice, targets bm's
*duplicate-confirmed selected frontier* → real slots → answered. Because the
tracker still accepts raw, execution-unverified descendant-block votes during
catch-up (P0-2), this selection is not independent proof of canonical identity.

This is structural, not tunable in the as-built phase split: `ForkChoice` and the
verified vote listener start in phase 5, after bootstrap, so download-time repair
would still be a blind probe. The bootstrap tip proxy is separate: it estimates
the live tip but does not feed confirmation votes into fork choice. There is no
config that turns a blind probe for an old, unserved slot into a landed shred.
**The download-time backfill ceiling is whatever turbine naturally delivers;
repair cannot add to it.**

### The bigger waste: discarding the very turbine we then re-fetch

At hand-off the prefilter re-anchors to `[S, S+1024]`, so live turbine (at the
tip, ~1249 slots above the replay frontier) falls above the window and is
discarded: **`bm_prefilter_slot_above_window_total = 3.6M` shreds**. The feed then
pays steady-state repair to re-fetch exactly that data. This is free, already-
arriving data thrown away — the single largest, and the fixable, inefficiency.

## 2. Decision

1. **Remove bootstrap repair entirely.** It cannot backfill the interior during
   the download (§1), and it costs 12.9M requests + NIC/CPU contention with the
   extract critical path for ~810 slots. This is not a `--flag` default flip; the
   code path comes out.
2. **Spool turbine continuously up to the tip**, before *and* after hand-off, and
   let replay drain the `[frontier, tip]` gap from below. `steady_state` repair
   (the one that works, 73 % hit) then fills only turbine's residual FEC-
   unrecoverable holes behind the live edge — its designed role.

Net during the download: spool + turbine + FEC only. No repair requests, no
`[S, tip]` leader-map widening, nothing thrown away at hand-off.

## 3. Design

### Part A — remove bootstrap repair

- `bin/bm/src/cli.rs`: delete `--no-bootstrap-repair`, `--bootstrap-repair-frontier`,
  `--bootstrap-repair-max-requests`.
- `bin/bm/src/main.rs`: delete the `BootstrapRepair` struct, its construction, the
  repair-spawn block in `start_spool`, the `Spool.repair` / `repair_stop` fields,
  and the hand-off "retire bootstrap repair" block. Revert the S-floor machinery
  that existed **only** to sigverify bootstrap-repair responses: the spool leader
  map reverts to `[root, max_slot]` (`map_lo = root`) and the tip tracker's
  `floor` reverts to `None`.
- `lib/shred/src/repair.rs`: remove `RepairConfig::bootstrap`. `steady_state` and
  the rest of the repair machinery are unchanged — steady-state repair still runs
  post-hand-off exactly as before.

### Part B — spool to the tip

The forward-window clip lives in `lib/replay/src/feed.rs`: on every committed slot
the feed does `filter.set_max_slot(slot + 1024)`, pinning acceptance to the replay
frontier. Change the ownership split:

- **Commit owns `root`** — `filter.set_root(slot)` stays (prunes the window +
  advances fork-choice root as replay progresses).
- **The feed's outer loop owns `max_slot`**, set to
  `forward_prefilter_max(tip, frontier) = max(tip + FORWARD_TIP_MARGIN,
  frontier + MIN_FORWARD_SLOTS)` each iteration, where `tip` is the gossip vote-
  tip proxy already wired into the feed. As built, that proxy has its own CRDS
  cursor and samples every 100 ms. This keeps live turbine landing across the
  whole `[frontier, tip]` gap and advances even while replay is waiting on a
  duplicate-confirmed child.

Supporting wiring:

- A shared `forward_prefilter_max(tip, frontier)` helper + two consts in
  `feed.rs`, exported from `bm_replay`.
- Surface the spool's RPC-observed tip (`tip_out`) on the `Spool` struct so
  hand-off seeds `max_slot` wide immediately and **seeds the gossip tip atomic**
  with it — no discard gap before the vote-tip proxy warms.
  *(2026-07-13, `wip-norpc`: the RPC tip tracker is gone — the gossip vote-tip
  proxy itself runs from spool start and phase 5 ADOPTS it at hand-off, so the
  same atomic carries through; the seeding step above is obsolete.)*

Phase 5 separately starts the verified gossip-vote listener with its own CRDS
cursor and 100 ms drain cadence. Those votes can update fork choice without a
new `SlotComplete`, so the feed's idle selection timeout also rechecks the gate
every 100 ms. The listener applies only its bounded, verified vote contract; the
raw descendant-block harvest remains the execution-unverified catch-up source
(P0-2) and continues to affect both selection and repair steering.

`max_slot` is kept **tip-relative, not unbounded**, for exactly one reason: it is
a *pre-sigverify* gate, so a tip-relative ceiling still drops far-future spam
before it costs sigverify cycles. `FORWARD_TIP_MARGIN` is generous (the vote-tip
lags the true shred tip by only a few slots); tightening it is a one-const change.

### Deliberately NOT done

- **No disk-cap coupling / auto-sizing.** *(Historical — `--shred-disk-cap` was
  retired with the disk-capped window; the resident ring has no disk cap.)* The
  spool does not approach the disk cap
  during bootstrap, so the forward window is left free; `--shred-disk-cap` is
  whatever the operator sets. The disk-cap guard is already frontier-safe (tolerates
  overage, never evicts above `root`), so if we ever *do* approach the cap that is
  when we bound the forward window — not preemptively. (Folds in, and closes, the
  deferred `prefilter-window-disk-coupling` note.)

## 4. Historical boundedness argument

The design argued that the window buffers `[frontier, tip]` instead of
`[frontier, frontier+1024]`. In its historical measurements that span was
**self-draining**: replay ran ~3.45 slots/s > cluster ~2.5 slots/s, so
`tip − frontier` shrinks until replay catches the tip, after which the window is
the normal live `[tip, tip+margin]`. Widening `max_slot` does not increase the
turbine *rate* (the cluster produces ~2.5 slots/s regardless) — it only stops us
*discarding* what is already arriving, so the sigverify/decode pipeline sees the
same load it always did.

## 5. Fidelity note

Purely a buffering / throughput change. `max_slot` only gates which turbine the
prefilter *accepts*; fork choice, the 52 % duplicate-confirmation gate, sysvars, fees, and
the lattice bank-hash path are untouched. No protocol value changes, so this
cannot affect a bank hash or the oracle. Per CLAUDE.md fidelity discipline, the
change is invisible to replayed state.

## 6. Historical success criteria

- Bootstrap phase issues **zero** repair requests (`bm_repair_requests_total`
  stays flat until hand-off).
- `bm_prefilter_slot_above_window_total` stays ~flat across hand-off (no live-
  turbine discard), vs the ~3.6M discard the 2026-07-02 run showed.
- Post-hand-off repair hit rate stays in the ~70 %+ band (unchanged — it already
  works).
- Time-to-tip no worse than the then-current path, with markedly lower NIC/CPU use
  during the download. `mismatched = 0` throughout (fidelity unchanged).
