# Durable absence cache canary — 2026-09-11

## Motivation and continuing runtime

Both proven runs gained on tip for extended windows. A1 reached two slots behind
the tip estimate at10:07UTC, then drifted back; P1 had not reached head. The
11:18–11:48 watch measured about2.25 advancement/s on both: candidate execution
303/321ms per advanced slot, SVM-weighted critical path257/283ms, no feed idle,
no memory-pressure spike and no native reload/history suppression. At12:06UTC,
cache evictions remained zero, positive-cache bytes3.16/3.50GB (below4GiB), with
46M/62M cumulative cache misses. This does not establish absent-key repetition,
but increasing cache capacity would not explain those unevicted misses.

The immutable base-index hint seam was locally screened for correctness only.
It needed an idle Linux cold-residency benchmark; that unmeasured test-only code
was removed instead of interrupting a catching-up run solely for that screen.

## Candidate and coherence

Exact `BM_CACHE_ABSENCE=1`, sampled when constructing W2; default remains off.
Cache lookup distinguishes miss, cached absence and account plus its real
modification slot. No slot is invented for absence. Negative metadata is charged
to the existing read-cache soft budget and participates in sampled eviction.
This is separate from the8GiB retained-state ceiling and is not a hard RSS bound.
Current entry charge112 bytes; allocator/HashMap spare capacity is not fully priced.

Only successful current durable absence is eligible for refill, under the hot
read guard through resolution/refill. Staging takes the write guard and invalidates
the key. Captured historical preimages, scratch/frozen tombstones and old absence
return earlier and never seed unversioned W2. Errors are not cached. Creation,
deletion/recreation and old pins retain their original values.

Entry accounting now publishes its delta before releasing the shard lock, so
concurrent replacement/removal cannot subtract an unpublished insertion charge.
Displaced payload destruction remains outside the lock. This correction also
affects the default positive path; no zero-overhead claim is made for that path.

## Measurements

All new counters are fixed-cardinality and zero when disabled:

- `bm_overlay_base_cache_negative_hit_total`: subset of cache hits, includes probes.
- `bm_overlay_base_cache_negative_refill_total`: stores, not distinct keys.
- `bm_overlay_base_cache_durable_not_found_total`: successful durableNone observations,
  including non-refilling staging preflight; excludes errors/private/historical values.
- `bm_overlay_base_cache_absence_enabled`: configuration gauge.

Use multi-emission same-process deltas H/R for hits per refill and H/(H+N) for
cache-served observed absence, with those scope caveats. Pair with execution wall,
advancement, lag, bytes and eviction activity. Atomic drains are not a coherent
cross-counter snapshot. Real unique-miss workload can regress.

Local real overlay/delta/mmap-base benchmark,500k reads per arm, empty initial
cache, four alternating-order rounds. At262144 base accounts, median ns/read:
repeated absent98→63;50% repeated missing257→248;10% repeated missing275→267;
present282→276; cold unique absent114→339. Repeated-absence durable reads
500000→4096; unique absence saved no reads and consumed56MB/500k entries.
An instrumented rerun similarly showed unique overhead (~97→365ns/read).
These are local policy comparisons in a modified harness, not live speedups.

## Validation and rollout

Full local gate482 replay passed,7 ignored; actual enabled-mode overlay test
run30 passed,1 ignored. Tests cover blocked absence refill versus creation,
pins/delete/recreation, private precedence, errors/failed staging, concurrent
replacement/accounting and eviction. Independent source review GO for a bounded
P1 trial, not performance acceptance. P1 selected; A1 remains reference.
Live reuse and end-to-end benefit pending.
