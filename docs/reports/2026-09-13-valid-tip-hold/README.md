# A1 valid-tip follow-up — 2026-09-13

Compact integration preservation of the original observer report and summary.
The original directory remains intact at
`/Users/aniket/Projects/BlockMachine/prototype-storage-independent-replay/docs/reports/2026-09-13-valid-tip-hold/`.
All liveness statements here are historical, bounded by 04:10 UTC.

## Result and identity

**A1 caught up, ending 21 slots behind its native gossip-tip proxy; oracle
coverage remained incomplete with +10 age-outs and zero mismatches.**
Observation: 03:40:00.787–04:10:00.787 UTC, 361 samples at five-second cadence.
The final sampled suffix was 15 minutes within128 slots, 12m05s within64, and
2m20s within32. This is neither a strict-tip nor a48-hour acceptance result;
between-scrape excursions are unknown.

- A1 PID2755473, Linux start ticks33564664, unchanged throughout; clean revision
  `a5769c786ac289a782082e81ac42f92b3ebc80c8` before and after.
- Running and checkout executable `/home/bm/prototype/target/release/bm` SHA-256:
  `473c6c85888f36108a77b1cad4d63d6d5963a658bd6ae5a9d9cfce6085184bf9`.
- Runtime tmux `bm-a1-a5769c7-reuse`, monitor `bm-a1-mon-a5769c7-p2755473`.
  Log `/home/bm/.blockmachine/logs/bm-20260913T024600Z.log` confirms checkpoint
  446591307 resumed02:48:05.574888 UTC. Clean-resume selection and unset wait
  attribution were operator supplied; this observer did not read the environment.
- Cadence4.997542–5.002418s, collection maximum0.226457s, zero scrape errors or
  counter decreases, all phase9. Wrapper timeout did not truncate the capture:
  all361 rows completed and the collector exited, with empty capture stderr.

## Five-minute comparisons

Gap is `bm_tip_slot - bm_replay_shadow_processed_slot`; rates are endpoint
advancement divided by actual monotonic elapsed time.

| UTC bucket | Processed/s | Tip/s | Gap | Parked end | Age-outs delta | CPU cores |
|---|---:|---:|---:|---:|---:|---:|
|03:40–03:45|3.647|3.147|589→439|145776|+3|3.553|
|03:45–03:50|3.140|3.150|439→442|148120|+2|3.241|
|03:50–03:55|4.260|3.193|442→122|45165|0|3.755|
|03:55–04:00|3.520|3.170|122→17|11904|+1|3.152|
|04:00–04:05|3.160|3.173|17→21|12612|+1|2.952|
|04:05–04:10|3.187|3.187|21→21|12675|+3|3.050|

Overall processed+6274 (3.486/s), tip+5706 (3.170/s), net gain568 slots.
CPU3.284 cores overall. Execute wall156.993ms/advanced processed slot; overlapping
PoH/signature/native worker timings are not additive CPU attribution.

## Boundary and oracle evidence

Checkpoint+8192=446599499. Published finalized446601701→446607975 was already
beyond it. Derived applied root ended446607976 (checkpoint+16669); independent
gauges are non-atomic. Root applications+6267. Execution frontier ended446607962,
gap66; its cadence differs from selected processed, whose gap was21.

At this revision, `feed.rs::ingest_shadow_votes` filters slot>applied root and
known positive epoch stake before `FrozenBanks::admit_gossip`; the fixed bootstrap
future cutoff is absent. Exact(slot,hash,voter) admission records deduplicate,
and records below the new root retire. Parked191904→12675, range5188–195212,
supports continued eligible admission past the old boundary; it is not the
native unfrozen-vector count. Optional capacity drops stayed0.

- Start38705 computed=38649 matched+42 age-outs+14 pending.
- End44970 computed=44905 matched+52 age-outs+13 pending.
- Deltas6265=6256+10−1; mismatch/disagreement/cluster-only stayed0.
- Floor446593501→446599771; oldest pending446593649→446599802.
- Weighted additions+1077230 and threshold crossings+6260 are intake events,
  not matched-bank counts. Restored history remains in these totals.

The reference is BM's native gossip-vote estimator, not independent commitment:
support2–40 voters, stake fraction0.020001–0.058802; final tip446608028 and ingress
446608025. Yellowstone was not independently inspected by this observer. The
runtime and existing monitor were live at the historical final identity check.

## Preserved source

`SOURCE-SHA256SUMS` records original source files relative to the intact directory
above, including locally ignored `logs/raw.jsonl`. The original `summary.json`
contains full stage/count/boundary calculations; reproduce there with
`python3 analyze.py`. This compact copy does not replace or delete that evidence.
The later corrected deployment is reported in
[corrected cohort](../2026-09-13-corrected-cohort/README.md).
