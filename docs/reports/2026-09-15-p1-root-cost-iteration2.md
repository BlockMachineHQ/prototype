# P1 root-cost iteration 2: sub-stage attribution of submit/adopt (2026-09-15)

Iteration 2 of the operator's fix/measure/stop/analyze/resume loop on P1
(branch `bm-replay-root-cost-experiment`). No behavior change: three sibling
wall scopes attribute inside the root_write stages that previously had only
totals.

## Change

`4433296` adds wall scopes `root_submit` (materialize, commit),
`root_commit` (gates, reserve, preimages, publish, seal — inside
`commit_observer_bank`) and `root_adopt` (validate, stakes, processor,
branch, status, sysvars — inside `adopt_observer_root`). Each partitions its
own window; `root_write` totals remain the authoritative census. Partition
and outcome assertions extended in the root-application tests. Full local and
P1 Linux `make gate` passed (450 replay tests, 2 ignored).

## P1 loop

Leg on `53684e8` (iteration 1) was at tip (gap 8); clean stop verified,
pulled `4433296`, gated, resumed the checkpoint. The leg landed in a heavier
slot window and replayed slightly below tip pace, so the measured window
(14:01:39–14:15:07Z, 2378 slots advanced, gap 1364→1547) is a lagging
window. Absolute per-slot values are therefore elevated versus at-tip
windows, but sub-stage *shares* are the deliverable: the root path shape is
identical (path_len 1, one application per advanced slot). Zero mismatches
in the window; unreconciled 197→201 (bounded age-outs); leg healthy on
`4433296`.

## Attribution (ms per advanced slot, share of scope total)

| scope | stage | ms | share |
|---|---|---|---|
| root_submit 12.93 | commit | 12.26 | 94.9% |
| | materialize | 0.66 | 5.1% |
| root_commit 12.25 | **preimages** | **6.76** | **55.2%** |
| | publish | 4.61 | 37.6% |
| | reserve | 0.73 | 6.0% |
| | seal | 0.14 | 1.2% |
| root_adopt 8.60 | **status** | **5.27** | **61.3%** |
| | stakes | 2.13 | 24.7% |
| | processor | 1.03 | 12.0% |
| | branch | 0.09 | 1.0% |
| | sysvars | 0.07 | 0.8% |

## Conclusions for iteration 3

1. **Anchor preimage capture is the dominant submit cost** (6.76 ms, 55% of
   root_commit): the O(writes x live anchors) loop in `stage_commit_inner`
   (overlay.rs), with per-pair mutex lock, per-key `resolve_with_hot` base
   read (mmap fault path) and per-anchor `PinnedEntry` insert plus retained
   charges. Materialize/sort is confirmed cheap (0.66 ms) — the earlier
   clone-elimination proposal was correctly rejected.
2. **Publish loop is the second submit cost** (4.61 ms): per-write
   read_cache.remove + pending action insert + hot insert with a second
   account materialization.
3. **Adopt is dominated by status work, not processor/builtins** (5.27 vs
   1.03 ms): `advance_status_root` (+ `set_applied_root`,
   `publish_retained_root_epoch_artifacts`) — the earlier P3 processor-reuse
   and branch-state Arc-sharing proposals targeted 1.1 ms combined and are
   deprioritized.
4. Stakes adoption (2.13 ms) still contains the built-then-discarded
   speculative undo round trip (bounded, ~0.1–0.3 ms static estimate) plus
   `preserve_history`.
5. This window's rebase 17.5 / submit 12.9 / adopt 8.6 ms reflect the
   lagging, heavier window; compare only within-window shares against
   at-tip absolute values from iteration 1.

Next: research the preimage-capture structure (why each live anchor needs a
per-key entry; shareability of preimages across anchors; anchor counts at
tip), the publish-loop costs, and `advance_status_root` internals — then
rank fixes by expected savings.
