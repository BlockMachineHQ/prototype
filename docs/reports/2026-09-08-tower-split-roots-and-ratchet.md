# Tower-Split Roots: Landing, Live Attribution, and the Registry-Leak Fix

## Scope and authorization

Operator "go" on the 2026-09-08 audit's fix item 1 (split the retirement/pruning
root from the served finalized root — an S7-contract architecture change), with
all machines in last night's lanes (P1 gate/canary, A1 soak, D1 cycle, sahil
read-only reference). Fix-forward on failures; per-leg roots; pinned fast peer
`EozXzcbmbvspyRnC7ZUfJ3s977Mhb7JxbojzzR1vfW5R @ 185.189.45.78:8899`.

## Landed revisions (all full local `make gate`, 699 tests, pushed)

| Rev | Change |
|---|---|
| `73cc49f` | Split-root application: `RootAuthorization` (Supermajority \| Tower), tower 31-lockout eviction evidence (`TowerRoot`), `apply_cluster_roots` applies at max(tower, supermajority), Rooted/account updates follow the applied root (agave ROOTED), served Finalized/cluster-finalized/Confirmed republish stay supermajority-gated; two new tests (eviction + coordinator split regression). |
| `11c0466` | `RetainedOwner` per-owner budget accounting + `bm_replay_retained_bytes_owner{owner}` gauges (diagnostic; admission arithmetic unchanged). |
| `065709d` | `bm_replay_unrooted_span_slots`, `bm_replay_frozen_bank_count`, per-application INFO log (from/target/supermajority/path/authorization/retained). |
| `b64e4bc` | Live-instance gauges: `bm_replay_observer_live_views`, `bm_replay_observer_live_scratches`, `bm_replay_observer_bank_count`. |
| `ab39725` | **Leak fix**: the frozen root record preserves `retired_tag` when the writer anchor replaces it, so the NEXT retirement marks the ObserverForks registry entry dead (a None tag skipped `mark_dead`, leaking one bank+view per application). |

All gates also passed on P1/A1/D1 (`73cc49f`: 699 tests each; `ab39725` built on P1).

## Live attribution chain (P1 legs; evidence under `/home/bm/fatal-evidence/`)

1. **Default-cap canaries died at the cap** (`73cc49f`; p1 at ~2 min replay:
   required 8.3 MB at the lip; a1: 524 bytes at 36 bytes from cap; D1 ENOSPC'd
   during a slow extraction before replay). P1 evidence artifact was lost to an
   ENOSPC'd evidence-copy — A1's identical artifact and both logs were preserved.
2. **Owner breakdown** (`11c0466`, 16-GiB leg p1d): scratch_write 7.3 GB
   dominant, other 4.45, selection 1.8, status 1.0, commitment 0.63,
   **anchor_preimage only 0.38 GB — the audit's item 2 (preimage ratchet) is
   exonerated as the tip-regime holder.**
3. **Trajectory** (`065709d`, p1e): the spool seeds essentially at tip; first
   application fires immediately (no catch-up gap); retained climbs a perfectly
   linear **+35 MB per application** (3.36 → 16.2 GB over 369 applications,
   path_len=1, +1 slot each). Span held at **32 banks** — the split's span
   collapse works.
4. **Live counters** (`b64e4bc`, p1g): `observer_bank_count` and `live_views`
   both grew +1 per application with `frozen_bank_count` flat at 32 — one
   registry bank + one view leaked per application.
5. **Registry-leak fix** (`ab39725`, p1h, default 8-GiB cap):
   `observer_bank_count` now holds flat at 32 and the default-cap leg survived
   **~18 minutes** (vs ~2 pre-fix) with per-slot applications to the end, before
   the residual ratchet reached the cap (requested 1.2 MB at the lip).

## Residual blocker (precise, next session)

`live_views` still grows **exactly +1 per root application** (~25-35 MB of
scratch-owner charges each): one `FrozenAccountView` per application outlives
its registry entry. Registry, retirement, and (now) the record-replacement path
are exonerated; the writer's per-application `pin_current_bank` anchor view is
the prime suspect but every identified holder releases. Next instrument: a
holder-side probe (Weak registry of live views logging slot at high water), or
an Arc::strong_count audit of the writer root path. Secondary residuals from
the same legs: "other"-owner 4.45 GB untagged sites (status migrations, spool
harness) worth tagging, and the known `pin_current_bank` RetentionExceeded
propagation gap (audit item 4).

## Machine state at wrap (all verified idle; sahil untouched/healthy)

- **P1** on `ab39725` (gate+build current), 908 GiB free, six evidence sets
  under `/home/bm/fatal-evidence/20260908-towersplit-*`; all diagnostic run
  roots' stores removed after evidence extraction.
- **A1** on `ab39725`?? — no: A1 last pulled `73cc49f` + gates; its canary
  store (dirty, evidence preserved in place) remains under
  `/home/bm/.blockmachine/tower-73cc49f-a1`; 674 GiB free.
- **D1** on `73cc4966`-class (pulled `73cc49f`, gated); its failed ENOSPC
  bootstrap log preserved locally and on-host; last night's terminal store body
  removed after evidence verification (fatal-evidence dirs intact); 934 GiB free.
- **sahil**: pinned Agave reference alive throughout.

## Next steps (in order)

1. Land the single-view holder probe/fix (the +1 view/application leak) —
   expected to close the default-cap tip hold.
2. Re-run the P1 default-cap canary (target: 30-60 min tip hold with bounded
   sawtooth), then A1 soak + D1 checkpoint cycle in the standing lanes.
3. Tag the "other" owner sites; fix `pin_current_bank` RetentionExceeded
   deferral; then the audit's remaining items (reservation repricing, resume
   ancestry).
