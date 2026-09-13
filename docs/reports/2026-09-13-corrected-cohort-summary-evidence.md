# Corrected A1 cohort — compact source evidence, 2026-09-13

This edition preserves the final measurements from the integration observer's
`2026-09-13-corrected-cohort/README.md` and `tables.md`, read locally after the
deployment supplement to summary0bc8b36. The originals were untracked in integration
at inspection, so this edition supplies a repository-hosted reference without
claiming their publication or copying raw telemetry. No host work occurred here.

**Interpretation correction:** the original report calls its limits requested
acceptance gates. In this summary they are **bounded session diagnostic criteria**:
sampled selected-processed gap below128 for at least15min, and oracle-floor progress
2,000 slot-number positions into the new cohort without new-cohort age-outs.
They are not an operator-defined quantitative product gate, protocol commitment,
48-hour acceptance or proof of complete coverage.

## Identity and endpoint

| Field | Independently observed by source agent |
|---|---|
| Clean revision | `32329a29c4ab5b6fc9c675f6402c6256fc03b764` |
| PID / Linux start ticks / executable inode | 2822765 / 34442445 / 945784 |
| Running/checkout binary SHA-256 | `e174dcf03ffb31b8b52569f8ba3bbcadff3be7a21a3348bbd7ee26dd87983dd6` |
| Runtime tmux / log basename | `bm-a1-32329a2-reuse` / `bm-20260913T051218Z.log` |
| Existing collector tmux / PID | `bm-a1-mon-32329a2-p2822765` / 2822799 |
| Collector base under `/home/bm/.blockmachine/logs/` | `night-reuse-32329a2-20260913T0506Z` |
| Wait attribution | unset |
| Observation | 369 scrapes,05:29:00.552–05:59:40.446 UTC;1839.893449s |
| Cadence | 4.893450–5.003326s; no missing intervals |
| Sampled near-tip run | 05:43:35.448–05:59:40.446;964.997258s;194/194 gaps<128 |
| Gap min/p50/p95/p99/max | 0 /18 /80 /114 /125; end23 |
| Frozen banks / mismatch / flush / prefetch | 32 at all369 samples; errors0 throughout |
| Final identity handoff06:00:24.502 | selected446629067, tip446629074, gap7; floor446620839 |
| Handoff accounting | 66028 =65935 matched +79 old age-outs +14 pending |

The listener on9100 was PID-authenticated; executable hash/start identity survived
handoff. These are runtime-identity checks, not independent reproducible-build
proof. BM and its original8h/15s/2GiB telemetry collector remained live; the new
bounded sampler exited normally. Source log inspection found no actual
ERROR/panic/fatal/exit lines; warnings were present.

## Progress and exact accounting

| UTC | Processed/s | Tip/s | Gap | Computed Δ | Matched Δ | Old age-outs Δ | Pending | Ending floor |
|---|---:|---:|---|---:|---:|---:|---|---:|
| 05:29–05:34 | 4.434908 | 3.174461 | 1259→881 | 1348 | 1345 | 1 | 9→11 | 446614906 |
| 05:34–05:39 | 4.456667 | 3.163333 | 881→493 | 1332 | 1331 | 0 | 11→12 | 446616238 |
| 05:39–05:44 | 4.553330 | 3.176664 | 493→80 | 1368 | 1365 | 6 | 12→9 | 446617606 |
| 05:44–05:49 | 3.393336 | 3.196669 | 80→21 | 1037 | 1034 | 1 | 9→11 | 446618643 |
| 05:49–05:54 | 3.233333 | 3.216667 | 21→16 | 973 | 972 | 0 | 11→12 | 446619616 |
| 05:54–05:59 | 3.183334 | 3.186667 | 16→17 | 949 | 948 | 0 | 12→13 | 446620565 |
| 05:59–05:59:40 (partial) | 2.999999 | 3.149999 | 17→23 | 126 | 126 | 0 | 13→13 | 446620691 |

First interval299.893450s, subsequent full intervals~300s, final40.000015s;
adjacent buckets share a boundary scrape. Every row and all369 observations have
zero accounting residual. Complete sampler advance7096/1839.893449s=3.856745/s
versus tip3.184967/s; gap1259→23. This includes catch-up.

| Cohort calculation | Result |
|---|---|
| Restored checkpoint / first new rooted bank | 446618690 /446618691 |
| Restored computed/matched/age-outs/pending | 55688 /55609 /67 /12 |
| First bank expiry threshold | computed/root446626883; floor446618692, since expiry is slot<floor |
| First sampled floor above cohort start | 05:49:20.449;446618717 |
| Diagnostic endpoint05:59:40.446 | floor446620691; expired range[446618691,446620691), exactly2000 slot positions |
| Persistent endpoint | **65880 =65788 matched +79 old age-outs +13 pending** |
| Deployment-to-endpoint new population | **10192 =10179 matched +0 new age-outs +13 pending** |
| Remaining oldest pending | 446621442,751 above diagnostic endpoint floor |

All12 restored pending hashes expired before the new-cohort crossing. Sampler
age-outs71→79 were all predeployment;79 remained unchanged across/after crossing.
The last nonzero event ended05:45:30 at floor446617988, well below cohort start;
no crossing event has ambiguous attribution. The2000 positions are not a claim
that every slot number contains a computed bank. Newer pending hashes have not
all reconciled or expired, and zero historical mismatches is not complete coverage.

## Native provenance, costs and collection limits

| Evidence | Meaning / limitation |
|---|---|
| Successful native SVM capture | Only `Executed` with `was_successful()` supplies oracle captures; selected source-path intake uses `floor <= vote_slot <= root`, after computed hashes and authorization. |
| Source comparison | Local oracle/root-writer/driver/feed/shadow hashes match deployed clean checkout in `handoff-final.json`. |
| Native vote candidates | 4733199 successful,50575 executed-failed/other; distinct from oracle10192 new computed population. |
| Root-write cost, full buckets | Oracle0.360–0.377ms/applied root; proof1.565–1.625ms. Nested elapsed scopes are not additive CPU or storage attribution. |
| Feed idle, full buckets | 0%,0%,0%,12.06%,37.43%,24.22% as backlog drained. |
| Frontier distinction | Vote-tip minus published executed-frontier max189 in near-tip samples; it does not satisfy all-samples<128. Selected-processed is the diagnostic marker. |
| Initial sampler error | WARN transaction `error=` falsely matched an insensitive ERROR regex; only sampler stopped. Corrected v2 rescanned prefix; no runtime stop. Offline analyzer syntax error was also corrected. |
| Sampling limits | Five-second/non-atomic publications do not bound unsampled excursions or identify per-slot expiry timestamps. |

## Retained originals and independent scripts

Original local owner:
`/Users/aniket/Projects/BlockMachine/prototype-night-integration/docs/reports/2026-09-13-corrected-cohort/`.
`sample.py`, `analyze.py`, `tables.py`, `handoff.py`, `analysis.json`,
`handoff-final.json`, deployment provenance and `SHA256SUMS` remain there.
The843144-byte `samples.jsonl` and v2 source hashes were compared with remote
bytes by the source agent; this summary has not repeated remote verification.

```text
162d8ba837bc1b43dc4f88e1f93c73634a5fef78a0fb9338f33c3c4f33c57950  samples.jsonl (source-verified)
5c8d8df413f62937d5865ed15ad628703aedbff33e7310e06b9e00a6e9ab79fb  sample.py (source-verified)
b0b0c4c609150ce320c0617008d68835da99299e7d4aeceef35f5460eeb96322  original README.md (hashed by summary author)
3b5139334ee3ef26785c18963ed80961779d9d0d6dbd6f32c2181569db4c6a4c  original tables.md (hashed by summary author)
```

See the [final night summary](2026-09-13-replay-night-summary.md) for the independent
Yellowstone comparison and the broader acceptance limits.
