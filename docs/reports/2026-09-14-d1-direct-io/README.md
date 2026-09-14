# D1 hybrid runtime validation — 2026-09-14

Candidate806c1be on `bm-base-direct-io`, parent6473117. Operator approved
publication, clean stop, checkout/gate and same-store clean resume, preserving
128MiB index +128MiB payload +3.75GiB account cache (4GiB combined settings).
Implementation and local validation are in [the implementation report](../2026-09-14-base-direct-io.md).

## Baseline

Clean6473117/PID1092630, `/home/bm/prototype`, default runtime paths.
Remote evidence `/home/bm/.blockmachine/logs/profile-20260914T140550Z-bm-eu-d1`.
Five minutes14:05:50–14:10:50UTC:944 slots,3.144552/s, gap609→600,
root flush barrier20.75376ms/advanced slot,1,862 major faults,
3.558 logical CPUs. New mismatches0, new oracle age-outs1.

CPU capture `cpu-141126`: requested20s at49Hz, no lost samples in perf report.
Top exclusive leaf was verification SHA256 digest_blocks13.60%, hashv4.61%.
This symbol-only summary is not complete storage-wait attribution.

Fault capture `faults-141157`:41 events over9.183s sample span:
17 snapshot-index,5 snapshot-account,19 delta. Delta faults include16 on
execution workers,2 flush and1 feed. Snapshot faults include16 index/5 payload
on feed and1 index on flush. Counts are not bytes or latency. Raw perf files
remain on D1; compact baseline evidence is copied under `before/`.

## Clean transition

`make stop` from the unchanged matching checkout signalled PID1092630 once,
reported exit0 and verified the clean checkpoint. Checkpoint SHA256:
`b6169d509d878c248e91a5f0cecb9485eea0130b0933fc819787576735eb95b6`.
After no-process/clean-tree checks, fetched/switched to806c1be and ran full
`make gate` in tmux `bm-direct-gate`. Gate passed (exit0); log
`/home/bm/.blockmachine/logs/gate-806c1be.log`.

Candidate binary SHA256:
`be9a69e601835e3bf8d6dc0d90f6e6880dae7763d975063cd788b5d31c4955a7`.
Launched in tmux `bm-direct-806c1be` with:

```sh
env PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin \
  BM_INDEX_PREFETCH_BYTES=134217728 BM_BASE_PREFETCH_BYTES=134217728 \
  BM_REPLAY_WAIT_ATTRIBUTION=1 make run READ_CACHE_BYTES=4026531840
```

PID1652950; log `/home/bm/.blockmachine/logs/bm-20260914T141913Z.log`.
Initial index scan progressed through30.96GB explicit reads with no base/store
mappings at that pre-delta-load observation.

## Startup

-14:20:30.756: full index validated,1,169,905,121 base accounts, no base mappings.
-14:21:06.163: populated store restored at446996474; reopen112,698ms.
-14:21:07.002: replay checkpoint initialization begins.
-14:29:59.209: manifest stake cache restored:1,437,853 captured accounts,
  zero capture-location fallbacks,1,415,240 stake accounts. This phase took
  about532s. Counters/logs showed many single-request required index batches;
  the current ring mutex serializes those synchronous lookups.
-14:31:19.598: current stake cache restored after inspecting20,006,562 live delta
  accounts and2,289,254 tombstones.
-14:31:19.601: driver ready. Launch-to-driver-ready was about12m06s.

This startup cost is material. There is no same-checkpoint old-backend startup
control, so the entire elapsed difference from older reports is not attributed
to transport. Required lookup batching during stake reconstruction is an exposed
optimization target; the no-mapping property alone does not make startup fast.

## Replay and memory comparison

Remote after directory:
`/home/bm/.blockmachine/logs/profile-20260914T143206Z-bm-eu-d1`.

| Metric | Before6473117 | After806c1be first window | After806c1be later window |
|---|---:|---:|---:|
| UTC interval |14:05:50–14:10:50 |14:32:07–14:37:07 |14:38:55–14:43:55 |
| Seconds |300.202 |300.175 |300.195 |
| Advanced slots |944 |951 |812 |
| Slots/s |3.144552 |3.168148 |2.704907 |
| Gap (max gossip/ingress minus selected) |609→600 |3530→3533 |3571→3708 |
| Major faults |1862 |1229 |341 |
| Execution ms/advanced slot |199.98 |211.87 |251.56 |
| Root flush barrier ms/advanced slot |20.75 |16.97 |19.51 |
| Logical CPUs |3.558 |4.000 |4.042 |
| New mismatches |0 |0 |0 |
| New oracle age-outs |1 |0 |1 |

The after intervals are not a same-input paired benchmark. Restart changed cache
warmth and replay lag, and the slot ranges/workloads differ. The first after
window is warm-up; the later interval is a finite observation, not proof of
steady state. **Catch-up and coverage fail the later interval.** Fewer faults
and a smaller flush barrier did not yield sustained throughput improvement.

After20s CPU capture `cpu-143756` passed with no lost samples; verification
SHA256 digest_blocks11.94%, hashv3.59% were the leading exclusive symbols.
Neither CPU summary is a complete critical-path or explicit-I/O wait profile.

After10s fault capture `faults-143818` had8 events over7.286s sample span:
all delta-data,4 flush/4 execution. The before capture had41 (22 base/19 delta).
This is fault-count evidence, not a latency comparison. A separate maps inspection
at14:44 found357 delta mappings and **zero base-index or AppendVec mappings**.

`memory-143735`:22,261,904KiB RSS (21.23GiB).
`memory-144449`:23,818,528KiB RSS (22.72GiB); anonymous13,087,396KiB,
file PSS10,729,180KiB. RSS rose about1.48GiB between these observations. The
run's tmux cgroup recorded zero OOM kills and no swap. An ancestor cgroup's
existing OOM-kill1 is not assigned to this process. Memory stability/32-GB
acceptance is not established.

Eleven compact JSON files in `before/` and `after/` were copied and individually
SHA256-matched against the remote originals. Initial scp timed out after two
files; the remainder were copied successfully and all hashes verified. Raw perf
data remains remote. The source report's baseline2.87GB delta is historical;
this longer-lived store has substantially more current delta data.

## Final handoff (14:47:27UTC)

- D1 running806c1be/PID1652950, clean worktree `/home/bm/prototype`.
- tmux `bm-direct-806c1be:1.1`; original default ledger/snapshot paths and stated
  settings. Allowlisted process environment independently confirms both128MiB
  budgets and wait-attribution1.
- Running/checkout executable match device/inode65027:677993,43,921,576 bytes.
- Selected446999249, gossip tip447003011 (sample gap3762).
- Oracle:289938 computed =289530 matched +393 age-outs +15 pending;
  mismatch0, flush error0. Most age-outs are inherited, not cleared.
- Delta11,680,464,546 live bytes /15,351,825,101 mapped capacity.
- No perf recorder remains. The advancing run is left for the operator; this is
  a diagnostic handoff, not a performance or overall MVP acceptance pass.

Next evidence-backed work: batch required startup index lookups, attribute
remaining execution-time explicit waits, and measure delta residency/writeback
under sustained RAM growth. Keep persistent-delta reclamation and checkpoint
semantics intact.
