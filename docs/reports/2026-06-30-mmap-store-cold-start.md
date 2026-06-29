# 2026-06-30 — mmap-store cold-start host run (first live validation)

First live host run of the `wip-mmap-accounts-store` branch (the mmap snapshot
base + append-delta store that replaced the rocksdb-of-accounts store). Cold
start from a fresh `~/.blockmachine`, default turbine/gossip + UDP repair ingress
(**not** Jito), `GOSSIP_HOST=152.53.86.48:8001`. Host: Nuremberg box, 12 cores,
32 GiB RAM, single `vda` (1 TB). `vm.max_map_count=1048576`.

Outcome: **the store cutover is correct** — bank-hash self-check PASSED, replay
reached phase 6 with `bankhash_mismatched=0`. But cold-start time-to-first-replay
did **not** improve over the old rocksdb design, and the culprit is a net-new
6.5-minute eager-mmap-at-open. Repair is near-useless during bootstrap (by design,
the spool does the work); it only becomes effective at hand-off.

## Cold-start timeline (host clock, 2026-06-29 CEST)

| Phase | Span | Duration | Notes |
|---|---|---|---|
| gossip + snapshot discover | 18:37:18 → 18:37:41 | ~25 s | 80 RPC peers, 28+ snapshot matches |
| download + tar-extract + **phase A land/scatter** (fully overlapped) | 18:45:10 → 18:57:55 | ~12.7 min | extract 470 GB @ 623 MB/s `elapsed_s=755`; phase A 1.145 B accts @ ~1.5 M/s `elapsed_s=765` — start/end within 9 s of each other, so land/scatter is ~free |
| **phase B** merge/sort + base index | 18:57:56 → 18:59:45 | 1.8 min | 1.131 B accounts kept (dedup max-slot), `elapsed_s=109` |
| **`base index built` → `snapshot store ready`** | 18:59:45 → **19:06:18** | **6 min 33 s** | ⟵ THE CULPRIT — no log line in this window |
| leader schedule + driver + hand-off | 19:06:18 → 19:06:20 | ~2 s | bank-hash self-check PASSED `FqEYmzDN9xYt…`, slot 429719307 |

Total cold start to phase 6 ≈ **29 min** (vs ~20 min old design as recalled by
the operator).

### The culprit: eager mmap of every base append-vec at open

During the silent 6m33s gap, `/proc/<pid>/maps` went **404 → 518,678**. That is
`Base::load` (`lib/store/src/base.rs`) serially `File::open` + `mmap` + push over
all **517,955** landed append-vec files (~1,300 files/s). The old rocksdb store
opened in seconds (a handful of SST handles); this is net-new overhead that ~cancels
whatever dropping the SST-build + bulk-load ingest saved.

Worse, `Base::load` runs on **every** `AccountsStore::open`, including **resume** —
so the design's headline "~9 s restart from a lattice checkpoint" is also taxed
this 6.5 min (resume reopens the base). The eager open undercuts the actual
intended win, not just cold start.

The bootstrap is otherwise **download + tar-extract bound** (~12.7 min, unchanged
between old and new — both must fetch + unpack the snapshot). Phase A land/scatter
is free (overlapped) and phase B is cheap. So the only fixable cold-start lever in
the store swap is the eager open.

**Fix (landed, `perf(store): parallelize base append-vec mmap at open`):**
parallelize the open loop (rayon `par_iter`, order-preserving collect) + an
open-timing log. **Validated on the same host's reuse/reopen path: the 517,955-file
mmap went 393 s → 2.4 s** (`base append-vecs mmap'd elapsed_ms=2429`), and the full
reuse-reopen (mmap base + restore delta + resume checkpoint) to replay-ready is now
~5 s — beating the design's "~9 s restart" target. (This reopen had a warm inode
cache; a cold-cache reopen will be slower but is now parallel, not serial.)

Proper follow-up (not yet done): lazy on-demand mmap (map each AV on first `get()`
touch), which removes the eager open from cold-start and resume entirely and only
maps AVs replay actually reads. The design doc already flagged lazy mmap as the
deferred follow-up.

## Resource note (the "high iowait" question)

During phase A/B the box showed `%iowait` mean ~25.7 (max ~31.8). Attribution
(iostat): this was the 1.145 B-row scatter + sort writing ~290 GB, **not** repair.
The device was never saturated — `vda %util` peaked at **31.6%**, `aqu-sz ~1.2`;
reads hit 491 MB/s with headroom. iowait was latency-wait on the massive random
scatter, transient, and gone (`%iowait → ~2`) once extract finished. Disk after
extract: `661G used / 305G avail` (no leftover rocksdb — the `~/.blockmachine`
wipe worked).

## Repair: near-zero hit rate during bootstrap, jumps at hand-off

Observed: bootstrap repair sent ~75 k requests/interval with `responses ≈ 0–4`,
`inserted ≈ 0–2`, `completed = 0`. After hand-off: `responses ≈ 10 k`,
`inserted ≈ 2.2 k`/interval. The window filled during bootstrap from the **spool /
live turbine**, not repair.

### Why (grounded in `lib/shred/src/window.rs:466-490`)

A repair target is only a *useful* request if the window already holds the slot's
**last shred** (known `last_index`):

- **Known `last_index`** → precise `WindowIndex(slot, shred_idx)` requests for the
  exact missing indices — directly serviceable, each fills one real hole.
- **Unknown slot / no last shred** → a single `HighestWindowIndex(slot, 0)`
  *discovery probe* (`window.rs:485-490`). A peer answers with at most one shred,
  so even a hit barely moves `inserted`.

On a cold snapshot the `[snapshot, tip]` interior is **empty** (live turbine is out
of the prefilter range; see the comment at `window.rs:415-426`), so bootstrap
repair is **100% discovery probes** marching the deep gap. Metrics confirm:
`target_highest_requests = target_slots` (≈380 k), `target_missing_shreds = 0`,
`inserted ≈ 0`. The deep `[S, tip]` frontier comes from `RepairConfig::bootstrap`
(`repair.rs:162-174`, a huge `frontier_probe_slots`).

At hand-off two things flip — both, not replay execution itself, make requests
answerable:

1. **Spool seed populates the frontier band.** `spool seed harvested
   seeded_slots=2844` drops a dense recent band with known `last_index` exactly
   where replay needs it → `target_missing_shreds ≈ 300 k`, `target_highest_requests
   → 0`.
2. **The probe re-anchors shallow** at `confirmed_tip+1` (steady-state
   `DEFAULT_FRONTIER_PROBE_SLOTS`) instead of spraying the whole `[S, tip]` gap.

Result: `responses 0 → ~10 k`, `inserted 0 → ~2.2 k`/interval. So it is
causal-by-coincidence: the hand-off that starts replay also seeds the window and
narrows the frontier, and that is what turns unanswerable highest-index probes into
serviceable window-index requests.

### Repair takeaway (deferred — revisit later)

- Bootstrap deep-frontier repair contributes ~nothing on a cold start; the spool
  fills the window. Its ~75 k req/interval of pure `HighestWindowIndex` probes is
  mostly wasted bandwidth — candidate optimization if we want bootstrap to lean on
  repair rather than only the live spool.
- Even a successful `HighestWindowIndex` yields ≤1 shred; consider whether bootstrap
  should issue range/window requests once a slot's last shred is known, or rely on
  the spool exclusively for the interior gap.

## Replay state at end of observation

Replay was **gate-stalled at the snapshot slot** (`slots_replayed=0`,
`frontier_stall_secs=296↑`, child `429719308` on_disk but UNCONFIRMED,
`subtree_stake 0 / threshold 52%`). This is the benign "needs 52% of descendant
votes" wait; the now-effective steady-state repair (pulling in descendant
vote-blocks) is exactly what unsticks it. `bankhash_matched=0`,
`bankhash_mismatched=0`, `bankhash_pending=1` at the stall.

## Action items

1. **[done]** Parallelize `Base::load` mmap loop + open-timing log — validated
   393 s → 2.4 s on the reuse/reopen path; reuse-reopen to replay-ready ~5 s.
2. Lazy on-demand AV mmap (removes eager open from cold-start AND resume; also
   handles the cold-cache reopen case the parallel fix only partly covers).
3. Re-time a true cold start with the parallel fix (this run's 6.5 min should drop
   to ~22–23 min total, bounded now by download + tar-extract).
4. **[deferred]** Repair: stop wasting bootstrap bandwidth on dead-gap
   `HighestWindowIndex` probes; lean on the spool for the interior.
