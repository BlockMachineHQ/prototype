# A1 valid-tip follow-up — 2026-09-13

## Result for integration

**A1 caught up during the bounded 30-minute observation, ending 21 slots behind
the native gossip-tip proxy. The restored-checkpoint +8192 boundary was passed
with continued legitimate gossip parking and root advancement. Oracle coverage
remains incomplete: unreconciled age-outs increased by 10; mismatches stayed zero.**

Observation: **03:40:00.787–04:10:00.787 UTC**, 361 raw samples, five-second
cadence. At 15 minutes the processed gap was still 122; the second half reached
near tip. There are **15 minutes continuously within 128 slots**, but only
**12m05s continuously within 64 slots**, and **2m20s continuously within 32 slots**
at the end. These are explicitly threshold-qualified sampled durations, not a
15-minute strict-tip pass or 48-hour acceptance. Sampling cannot exclude
between-scrape excursions. The run remains live for the operator's overnight leg.

## Identity and collection

- Host A1; PID **2755473**, start ticks **33564664**, unchanged across all samples.
- Clean remote revision **a5769c786ac289a782082e81ac42f92b3ebc80c8** before/after.
- Executable `/home/bm/prototype/target/release/bm`; running and checkout SHA-256
  both `473c6c85888f36108a77b1cad4d63d6d5963a658bd6ae5a9d9cfce6085184bf9`.
- Tmux `bm-a1-a5769c7-reuse`; existing independent monitor
  `bm-a1-mon-a5769c7-p2755473` also remains present.
- Run log `/home/bm/.blockmachine/logs/bm-20260913T024600Z.log` confirms checkpoint
  **446591307** resumed at **02:48:05.574888 UTC**, without re-extraction.
  Clean-resume selection and wait-attribution-unset state are operator-provided;
  this observation did not read the process environment or reopen the store.
- This capture starts later than the operator's initial 3.945/s, gap1265→1031
  five-minute handoff. That earlier interval is not stitched into this series.
- A bounded collector read loopback `http://127.0.0.1:9100/metrics` and process
  CPU user/system ticks via read-only SSH. No storage/page-fault analysis or
  attached profiling was performed.
- Cadence **4.997542–5.002418s**; maximum scrape/CPU collection time **0.226457s**;
  zero scrape errors, zero observed counter decreases, all samples phase9.
  The shell wrapper reported a timeout, but the bounded collector completed all
  361 rows through 30 minutes and exited; its stderr capture was empty.
- The full raw capture (SHA-256
  `2ba7f37f18d4659024471a72ebd492133e44dfb0dc018ed956fa8f99d5ba9fa7`), the
  collector and analyzer helper scripts were removed as intermediate files
  before commit; the hash records the deleted original.
  [`summary.json`](summary.json) retains the full bucket calculations;
  [`logs/identity-source.json`](logs/identity-source.json) retains identity and
  exact-revision admission-source excerpts.

## Five-minute comparisons

Gap is `bm_tip_slot - bm_replay_shadow_processed_slot`; rates are endpoint slot
advancement divided by actual monotonic elapsed time, not smoothed rate gauges.

| UTC bucket | Processed/s | Tip/s | Processed gap | Parked records, end | Age-outs delta | CPU cores |
|---|---:|---:|---:|---:|---:|---:|
| 03:40–03:45 | 3.647 | 3.147 | 589→439 | 145776 | +3 | 3.553 |
| 03:45–03:50 | 3.140 | 3.150 | 439→442 | 148120 | +2 | 3.241 |
| 03:50–03:55 | 4.260 | 3.193 | 442→122 | 45165 | 0 | 3.755 |
| 03:55–04:00 | 3.520 | 3.170 | 122→17 | 11904 | +1 | 3.152 |
| 04:00–04:05 | 3.160 | 3.173 | 17→21 | 12612 | +1 | 2.952 |
| 04:05–04:10 | 3.187 | 3.187 | 21→21 | 12675 | +3 | 3.050 |

Overall processed advance **6274**, native tip advance **5706**: **3.486/s** vs
**3.170/s**, net gain **568 slots**. The second bucket briefly loses headroom;
the third recovers it. Workloads differ, so this is no causal speedup comparison.

## Root, frontier and the stale-horizon check

Required boundary: **446591307 + 8192 = 446599499**. Already at the first sample,
published finalized evidence was **446601701**, safely beyond that boundary;
it reaches **446607975**. Finalized publication is backed by an applied bank in
this source. Applied-root lead is 1 at each bucket boundary, giving the following
metric-derived applied roots. Independently emitted gauges are non-atomic, so
their exact one-slot sum is approximate; finalized alone is a sufficient lower
bound for the requested >8192 validation.

| UTC | Processed | Finalized | Applied root (derived) | Emitted execution frontier | Oracle floor |
|---|---:|---:|---:|---:|---:|
| 03:40 | 446601733 | 446601701 | 446601702 | 446601692 | 446593501 |
| 03:45 | 446602827 | 446602795 | 446602796 | 446602764 | 446594573 |
| 03:50 | 446603769 | 446603737 | 446603738 | 446603712 | 446595521 |
| 03:55 | 446605047 | 446605015 | 446605016 | 446604984 | 446596793 |
| 04:00 | 446606103 | 446606071 | 446606072 | 446606070 | 446597879 |
| 04:05 | 446607051 | 446607019 | 446607020 | 446607019 | 446598828 |
| 04:10 | 446608007 | 446607975 | 446607976 | 446607962 | 446599771 |

Final derived applied root is **checkpoint+16669**, or **8477 past the old
boundary**. Root applications increased **6267**. The periodically emitted
execution-frontier gauge can trail the faster processed/finalized publications;
do not infer an impossible bank order by treating these as an atomic snapshot.
Final emitted frontier gap is **66**, versus processed gap21. Maximum observed
frontier-stall gauge was **5.871s**.

### Legitimate unfrozen vote admission/parking

At this revision `feed.rs::ingest_shadow_votes` filters on **slot > applied root**
and known positive epoch stake, then calls `FrozenBanks::admit_gossip`. The old
fixed checkpoint+8192 future cutoff is absent. The guard deduplicates exact
`(slot,hash,voter)` records; root retirement removes records below the new root.

Parked records **191904→12675**, observed range **5188–195212**. Parking remains
nonzero and replenishes as roots advance well beyond the old cutoff; the final
retained population cannot be explained by records trapped below that cutoff.
This supports real catch-up drainage with continuing eligible admissions.
The exposed gauge counts admission-guard records, not an exact count of the
native unfrozen parking vector or cumulative successful admissions; those latter
counts are not exposed and are not inferred from net gauge changes.

Optional parking capacity drops stayed **0**. Reason-labelled `entry_cap` and
`soft_budget` reject series never appeared; source emits them on refusal and
the aggregate refusal counter remained zero. Listener drained **+1796324**;
unauthorized **+7015**, unsupported epoch **+18**. Parse, signature, too-far-ahead
and shadow-channel drop counters all remained zero. These listener rejections
are distinct from the optional parking-budget refusals.

## Oracle accounting

- Start: **38705 computed = 38649 matched + 42 age-outs + 14 pending**.
- End: **44970 computed = 44905 matched + 52 age-outs + 13 pending**.
- Deltas: computed **+6265**, matched **+6256**, age-outs **+10**, pending **−1**.
- Mismatch, cluster disagreement and cluster-only counters remained **0**.
- Weighted oracle additions **+1077230**; duplicate threshold crossings **+6260**.
  These are intake events, not independent matched-bank counts.
- Oldest pending slot **446593649→446599802**; oracle floor advances as shown
  above. Age-outs therefore remain a material coverage limitation despite tip
  recovery and zero mismatches. Counter totals include restored history.

## Native execution/verification time and counts

CPU cores are process user+system CPU seconds / wall seconds, **3.284 overall**.
Stage times below are milliseconds per advanced processed slot. PoH/signature
verification overlaps execution; native SVM handler timings sum overlapping
worker elapsed intervals. They are neither additive CPU attribution nor an
additive wall partition. No per-thread CPU attribution was collected.

| UTC bucket | Execute wall | PoH verify | Signature verify | Verify join tail | Native VM inner | Native JIT |
|---|---:|---:|---:|---:|---:|---:|
| 03:40–03:45 | 166.025 | 59.396 | 16.265 | 0.423 | 217.301 | 6.257 |
| 03:45–03:50 | 207.144 | 60.525 | 16.139 | 1.063 | 226.151 | 6.816 |
| 03:50–03:55 | 131.290 | 59.538 | 15.162 | 2.109 | 186.871 | 6.361 |
| 03:55–04:00 | 153.860 | 60.360 | 14.465 | 2.297 | 172.920 | 5.528 |
| 04:00–04:05 | 124.497 | 60.670 | 15.443 | 2.233 | 173.717 | 7.294 |
| 04:05–04:10 | 167.286 | 60.245 | 15.937 | 1.813 | 181.398 | 6.283 |

Successful slot/verification lifecycle attempts **+6272/+6272**; replayed
transactions **+7415407**; returned native SVM calls **+7420776**. Cache samples
ok **+6272**, hits **+65479657**, misses **+13280**, reloads **+12124**, insertions
**+1118**. Counts have distinct emission scopes and need not equal slot-address
advancement or each other. The slower second bucket coincides with higher
execution wall; no storage explanation is asserted.

## Tip provenance and handoff

Primary reference here is **BM's native in-process gossip-vote tip estimator**,
not Yellowstone or independent RPC commitment. It uses a 100ms poll, 30s voter
TTL, at least two voters and ~2% epoch stake support, with a monotone rate-capped
publication. Every scrape had support: **2–40 voters**, stake fraction
**0.020001–0.058802**. These support gauges describe the candidate, which may
differ from the monotone published tip. End native tip **446608028**, ingress
high-water tip **446608025**. The latter is corroborating input telemetry, not
independent verified commitment.

Yellowstone `output2` is primary-owned; its active state/output was not
independently inspected by this observer. Integration should annotate its
separate provenance if the primary uses it.

Monitoring ended at the 30-minute boundary. Post-capture identity check still
found the same live PID and clean revision. The operator's soak and existing
monitor remain running. This session made no deployment/runtime changes, and
its local artifacts are confined to this report directory. STATUS/CHANGELOG
integration is left to the integrator as requested.
