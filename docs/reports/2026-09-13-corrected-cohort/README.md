# A1 corrected-cohort session bounded diagnostic — 2026-09-13

## Verdict

**The session bounded diagnostic checks passed at 05:59:40 UTC.** The existing A1
process caught up and sustained a near-tip **selected processed** frontier, and
the oracle floor reached **446620691**, exactly 2,000 slots into the new cohort,
with **zero observed postcohort age-outs**.

- **369 scrapes**, nominally every 5 seconds, 05:29:00.552–05:59:40.446 UTC
  (1,839.893449 seconds). Actual spacing 4.893450–5.003326 seconds; no missing
  intervals. The sampler ended on both gates, before the one-hour deadline.
- Near-tip run: **05:43:35.448–05:59:40.446 UTC, 964.997258 seconds (16m05s)**,
  **194/194 samples below 128**. Gap min/p50/p95/p99/max:
  **0 / 18 / 80 / 114 / 125**; mean **26.396907**. Gap ended at **23**.
- Oracle age-outs: **71→79** in this sampling window, all eight predeployment;
  **79→79** across and after the new-cohort floor crossing. There were **zero
  definitely postcohort age-outs and zero ambiguous crossing age-outs**.
- All 369 samples had **32 retained frozen banks**. Mismatch, flush-error, and
  shred-prefetch-fault series remained **0**; no positive fatal series or actual
  ERROR/panic/fatal/exit log line was observed.

This is a session bounded diagnostic using a 2,000-slot expiry / sampled
15-minute near-tip window; these numerical criteria were not specified by the
user and do not establish product acceptance. At the endpoint, **13 newer computed hashes remained
pending**, oldest **446621442**; their eventual reconciliation is not established
by this window. The bm-local exact-hash >52% oracle is not Solana `confirmed`.

## Identity and exact handoff

Independently reinspected at launch, sampler completion, and **06:00:24.502 UTC**:

| Field | Observed value |
|---|---|
| Host / checkout | `bm-eu-a1` / `/home/bm/prototype` |
| Revision | `32329a29c4ab5b6fc9c675f6402c6256fc03b764` |
| Worktree | clean at all identity checks |
| PID / Linux start ticks | `2822765` / `34442445` |
| Executable / inode | `/home/bm/prototype/target/release/bm` / `945784` |
| Binary SHA-256 | `e174dcf03ffb31b8b52569f8ba3bbcadff3be7a21a3348bbd7ee26dd87983dd6` |
| Wait attribution | unset; no `BM_WAIT*` environment entries |
| Runtime tmux | `bm-a1-32329a2-reuse` |
| Runtime log | `/home/bm/.blockmachine/logs/bm-20260913T051218Z.log` |
| Ledger / snapshots | `/home/bm/.blockmachine/ledger` / `/home/bm/.blockmachine/snapshots` |
| Existing collector tmux / PID | `bm-a1-mon-32329a2-p2822765` / `2822799` |
| Collector base | `/home/bm/.blockmachine/logs/night-reuse-32329a2-20260913T0506Z` |
| Existing raw telemetry | `<collector base>/telemetry/samples.jsonl` |
| New raw sampler | `<collector base>/corrected-cohort-v2.jsonl` |

The listener on port 9100 was PID-authenticated with `ss`, owned by PID2822765.
Binary hash matched both `/proc/2822765/exe` and the checkout executable at the
initial inspection; the same hash and process start identity survived handoff.
The supplied deployment identity binds that binary to the named clean revision;
checkout identity alone is not independent reproducible-build proof.

Runtime argv:

```text
./target/release/bm --ingress jito
  --ledger-dir /home/bm/.blockmachine/ledger
  --snapshot-archives-dir /home/bm/.blockmachine/snapshots
  --gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
  --metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101
  --shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

At final identity handoff: phase9; processed **446629067**, tip **446629074**,
gap **7**; floor **446620839**; computed **66028 = 65935 matched + 79 age-outs +
14 pending**; oldest pending446621442, frozen32, mismatch/flush/prefetch0.
The original runtime and 8-hour / 15-second / 2GiB collector remained live.
The new bounded sampler exited normally and its tmux session was gone. The
existing collector has perf disabled; its manifest is a launch manifest, not a
live sample-count report. Its raw output had grown to15,239,607 bytes at handoff.

## Throughput and gap meaning

Across the complete new sampler: processed **+7096 / 1839.893449s = 3.856745/s**;
observed vote-tip **+5860 = 3.184967/s**. Gap **1259→23**, a gain of1,236 slots.
The supplied earlier first-five-minute observation (**4.013/s, gap2005→1755,
+2 inherited age-outs**) is preserved separately in `first-five-minutes.json`;
it is not spliced into this sampler's distributions.

During the consecutive near-tip window: processed **3.302600/s**, observed tip
**3.196900/s**, gap **125→23**. The final complete five-minute bucket tracks tip
at **3.183334/s vs3.186667/s**, gap16→17. The final40-second partial bucket is
3.000/s vs3.150/s, gap17→23. Near-tip acceptance depends on the sustained gap,
not maintaining catch-up throughput after the backlog is consumed.

The primary gap is the unsaturated difference
`bm_tip_slot - bm_replay_shadow_processed_slot`. For the same near-tip samples:

| Alternative sampled marker difference | min | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Ingest live-tip − selected processed | -7 | 10 | 69 | 102 | 113 |
| Vote-tip − published executed-frontier gauge | 36 | 65 | 137 | 174 | 189 |

These gauges have different publication cadences and semantic scopes. Negative
ingest differences are preserved, not clamped. The executed-frontier gauge is
not substituted for selected processed, and its distribution does **not** pass
an all-samples <128 assertion. No claim is made about unsampled intra-5s spikes.
Full integer gap histograms and nearest-rank quantiles are in `analysis.json`.

## Correct cohort and expiration arithmetic

Preserved deployment evidence (`cohort.json`) identifies clean checkpoint
**446618690** and the first new rooted selected-lineage bank **446618691**.
Restored accounting: computed55688, matched55609, age-outs67, pending12.

The deployed `oracle.rs:566–586`, inspected directly on A1, computes
`new_floor = max(old_floor, computed_slot - (8192 - 1))` and expires **slot < floor**.
Thus cohort446618691 first becomes eligible to expire at computed/root
**446626883**, where the floor becomes446618692. The supplied artifact's
additional `strictly_past_threshold=446626884` is an unnecessary extra slot;
the deployed code and observed floor control this verdict.

- First sampled floor >446618691: **05:49:20.449 UTC, floor446618717**.
  This is first observed publication, not an assertion of the exact expiry instant.
- Gate endpoint: **05:59:40.446 UTC, floor446620691**, corresponding to the
  published computed/root progress446628882. The expired new-cohort range is
  **[446618691, 446620691)**: exactly2,000 slot-number positions.
- The age-out counter remained79 throughout the crossing and later floor range.
  Nonzero event intervals all ended below the cohort floor, including the last
  one at05:45:30, ending floor446617988. No crossing event needs guessed attribution.
- Deployment-to-endpoint age-outs **67→79 (+12)** are all inherited. The twelve
  restored pending hashes expired before the new-cohort crossing. Combining
  that preserved baseline with the final accounting gives **10192 new computed
  hashes = 10179 new matches + 0 new age-outs + 13 pending**.
- Full persistent endpoint accounting:
  **65880 = 65788 matched + 79 age-outs + 13 pending**, mismatches0.
  The accounting residual was exactly0 in **all369 scrapes** and every bucket.

Pending remaining above the target floor is explicitly retained uncertainty,
not hidden by the successful expiration-window check. In particular, the oldest
pending446621442 lies751 slots above the target floor and has not aged out yet.

## Five-minute stages, provenance, and log health

[All bucket tables](tables.md) contain progress, matches, pending, age-outs and
floor for each window, exact sampled gap distributions, and scoped stage costs.
`analysis.json` additionally preserves every selected counter delta and every
captured wall-stage label per bucket.

The stage data are consistent with catching up and then following ingress:
feed idle is0% in the first three catch-up buckets, then12.06%,37.43%,24.22%
in the three following full buckets. Root-write oracle work remains
0.360–0.377ms per applied root across full buckets; proof work1.565–1.625ms.
These elapsed measurements do not identify pure CPU or waits. Verification
overlaps execution; the tables keep `verify/poh`, `slot/verify_join_tail`,
`root/rebase`, and `root_write/oracle` in their actual scopes with explicit
denominators. No storage or page-fault diagnosis is inferred from these counters.

The native/selected-lineage provenance is supported by deployed source and live
behavior, rather than accepting all vote-shaped transactions:

- `driver.rs:5515–5520` captures oracle votes only from native SVM
  `ProcessedTransaction::Executed` whose `was_successful()` is true.
- `observer_root.rs:434–482` records computed root-path hashes first, then accepts
  frozen captures only from the selected source path, with
  `oracle.floor() <= vote_slot <= root_slot`. The exact-identity authorization
  and source-path checks precede this intake. Successful vote-shaped candidates
  alone are not oracle comparisons, and arbitrary gossip is not used as this
  rooted-lineage intake source.
- Live-window native vote candidate deltas: **4,733,199 successful** and
  **50,575 executed-failed/other**. Oracle intake separately recorded7,084
  duplicate-threshold crossings,1,213,023 weighted additions,8,472,612
  already-reconciled and2,157 duplicate voter/hash outcomes. These are distinct
  populations and publication points; they are not equated to computed Δ.
- All369 frozen-count observations were32, not an assumed hard cap. Finalized
  and selected processed markers remained distinct. At06:00:22 the log records
  frozen bank446629067/hash`EMG27t2JUr7Mg7SQPsFVXy5j7LUb1jfWAskvCqLMPB6U`,
  followed by root target446629036 authorized by Tower voting **that exact
  slot/hash**, with supermajority446629035 and path_len1. Native HSF candidate
  logging is also retained. This is legitimate local Tower rooting ahead of
  cluster finality, not a claim that the applied root equals Solana finality.
- Source SHA-256 values and deployed snippets are in `handoff-final.json`.
  Local inspected `oracle.rs`, `observer_root.rs`, `driver.rs`, `feed.rs`, and
  `shadow.rs` all hash-match the deployed clean checkout.

The sampler incrementally scanned the runtime log from byte0 through20,654,867,
including the pre-sampler startup prefix. It counted10,223 frozen and10,192
selected-root lines,10,438 WARN lines, and **no actual ERROR/panic/fatal/exit
lines**. WARN logs include estimated block-cost evidence-mode rejection and
failed ALT transactions; the log is not warning-free. A final overlapping512KiB
tail inspection through the06:00 handoff also had no errors. Prefix log counts
are run-to-endpoint, not deltas over the30m40s metrics window.

## Collection, corrections, and preserved artifacts

Integration publication note: numerical evidence and analysis are preserved.
The draft's attribution of numerical acceptance criteria to the user was corrected
above. The original draft README SHA-256 was
`b0b0c4c609150ce320c0617008d68835da99299e7d4aeceef35f5460eeb96322`;
`SHA256SUMS` records the publication copy. Raw `samples.jsonl` and the initial
attempt remain locally ignored in this directory; the v2 remote source is the
`corrected-cohort-v2.jsonl` path in the identity table. Analysis, sampler source,
handoff evidence and raw hashes are published together. Collection statements
below describe the original observer session, before tracker integration.

Only A1 was contacted. The existing bm process was observed without stop,
restart, build, pull, perf attachment, map scan, storage profiling, or page-fault
profiling. New local artifacts are confined to this report directory; STATUS
and CHANGELOG were not edited, per operator instruction.

The standalone sampler ran under tmux with `timeout 3620`, an internal fixed
06:27:34 UTC deadline,5s interval, and6MiB output cap. It performed local metrics
scrapes, PID start/inode checks, and incremental bounded log reads. It could end
early on gates, fatal/error evidence, identity loss, or collection failure.
The actual output is **843,144 bytes**. Both gates ended it normally at05:59:40.

An initial05:27:33 single-sample attempt falsely treated a WARN's lowercase
transaction `error=` field as an ERROR because its regex was case-insensitive.
That stopped **only the sampler**. `initial-sampler.jsonl` preserves the false
classification. The predicate was corrected to actual uppercase ERROR/FATAL
levels and panic/exit text; log partial-line handling was also corrected.
The v2 sampler rescanned the prefix and completed without that false positive.
An offline analyzer syntax error was corrected after the first poll; remote
collection continued and no samples were lost.

Key artifacts:

- `samples.jsonl`: raw ordered metric schema/value arrays, UTC/monotonic times,
  log offsets/counts/examples, initial identity and normal completion identity.
- `analysis.json`, `tables.md`: reproducible full distributions/deltas and compact
  bucket tables (`analyze.py`, `tables.py`).
- `handoff-final.json`: final identity, metrics, collector paths/manifest,
  overlapping log examples and deployed-source hashes (`handoff.py`).
- `identity.json`, `cohort.json`, `first-five-minutes.json`, `environment.json`,
  `handoff.txt`: bounded copies of supplied deployment provenance. No state.bin
  or large historical log was transferred.
- `sample.py`: exact v2 remote sampler; `initial-sample.py` and
  `initial-sampler.jsonl`: preserved first attempt.
- `SHA256SUMS`: local artifact hashes. Raw sampler and v2 source hashes were
  independently compared with remote `sha256sum`:

```text
162d8ba837bc1b43dc4f88e1f93c73634a5fef78a0fb9338f33c3c4f33c57950  samples.jsonl
5c8d8df413f62937d5865ed15ad628703aedbff33e7310e06b9e00a6e9ab79fb  sample.py
```
