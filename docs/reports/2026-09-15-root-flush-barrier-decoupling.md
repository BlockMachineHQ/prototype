# Root flush-barrier decoupling — live P1 validation (2026-09-15)

Revision `772ea5e` on `bm-storage-independent-replay`, host `bm-eu-p1`,
tmux session `bm772`, log `~/.blockmachine/logs/bm-20260915T034854Z.log`,
default paths resuming clean checkpoint `447139901` (prior leg exited
cleanly at 03:32:43Z; no stop request or error found in its log — cause
unattributed, the replacement leg is stable).

## Change

`adopt_observer_root` required the durable watermark
(`base().bank_slot() == root`) before adoption, forcing a synchronous FIFO
drain of the single flush worker inside every root application
(`root_write/flush_barrier`). The gate now requires only that the root
path is sealed into the queue; durability stays enforced at the
checkpoint/fatal-evidence barriers that read `bank_slot` directly. A
conditional barrier at backlog >= 8 bounds queued `PendingWrite` charges
and keeps flush-failure detection within one application; a post-adopt
`check_flush_error` fails closed on a raced failure.

## Measurement (metrics :9100, 04:05:23–04:18:09 UTC, 766 s)

| Metric | Baseline (a1-transition 2026-09-13, same scope) | This leg |
|---|---|---|
| flush_barrier per application | 37.0 ms (degraded runs 53.9–79.7) | **~0.9 µs** (Δ2.1 ms / Δ2,287 applications) |
| root wall share of feed | ~21% | **12.3%** (Δ94.3 s / Δ765.8 s) |
| root/apply per application | 52.1 ms | 18.0 ms |
| root/rebase per application | 9.0–9.6 ms | 18.2 ms |
| root_write/submit | 6.6–7.0 ms | 9.5 ms |
| root_write/adopt | 5.1–5.9 ms | 6.0 ms |
| root/retire | 8.25 ms | 0.13 ms |

Applications in window: 2,287 (tower-authorized; supermajority total 0),
`root_applied_tower_total` 2,940 → 5,227. `bankhash_mismatched` 0.

Throughput is not claimed as an improvement attribution: the window
measured ~2.6–3.0 processed slots/s against tip 3.17–3.22/s with lag
11,531 growing (ratio 0.32) — the leg resumed mid-catch-up after the
build gap. Remaining per-application cost is now dominated by rebase
(18.2 ms) + submit (9.5 ms) + adopt (6.0 ms), the next ranked items.

## Validation

Full local `make gate` passed (449 replay lib tests; 2 manual ignored)
including new stalled-worker and backpressure regressions. Clean stop /
checkpoint `447139901` verified on the prior leg before pull; this leg
remains live at handoff.

## Caveats

- Wall-stage per-application figures divide cumulative counters by all
  tower applications of the process lifetime (sample B absolutes);
  window deltas give the same ranking.
- The 03:32:43Z clean exit of the first `772ea5e` leg is unexplained;
  its checkpoint was verified clean and reused. No stop request appears
  in its log; no evidence of a crash (status 0).
- `retire`'s drop is not attributed to this change (unchanged code path).
