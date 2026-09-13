# Supervised Yellowstone: measured ten-minute mainnet comparison

2026-09-13, read-only local monitoring on `night/yellowstone-reference` at
`d1e3b34`. **600.232 seconds of provider tip advancement were measured with both
BM series present: P1 gap increased162 slots; A1 ended21 slots behind, max67.**
This establishes sampled progress against the TLS mainnet provider, not root,
age-out coverage, bankhash fidelity or eight-hour acceptance.

## Capture identity and finite observation

Primary-launched supervisor directory:
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-supervised`.
Manifest: run start04:50:15.160552UTC, leg1 childPID9189. Selected limits:
8h total,1h/leg,16 attempts,256MiB persisted output,5s interval/timeout.
Manifest inspection after monitoring still showed only run/leg/child starts;
no leg end, restart or supervisor end was recorded.

Operator-supplied source identity; no remote identity revalidation:

| Index | BM identity | Loopback port | Supplied tunnel PID |
|---|---|---:|---:|
| 0 | P1 PID1830635, revision521cdab | 19091 | 59484 |
| 1 | A1 PID2755473, revisiona5769c | 19092 | 59486 |

First leg rows already contained successful BM observations for both indices.
Active monitoring ran04:52:14.263026–05:02:14.998030UTC (600.739s); `leg-001.jsonl`
grew66,883→398,908 bytes (+332,025). Every five seconds the reader inspected a
finite initial-size prefix, with a256MiB ceiling and64KiB/record ceiling. Raw
files were read only. No credentials/environment, process commands, host state or
tunnel configuration was inspected; no curl or provider call was needed.

Final analyzed prefix:398,908 bytes,866 complete JSONL records, no partial tail;
SHA-256 `96ad0682119231418d57a898cff46ceef339869f90cfb86ac051a4dbb49339fe`.
Later appended data is outside this report. Measured window is rounds23–143:
121 complete rounds,726 observations, all successful (484 provider,242 BM).
Independent bounded reread verified digest, unique complete contiguous rounds,
same-round provider joins and all gap/advancement identities.

## Advancement and signed provider-minus-BM gaps

Rates use each series' own local monotonic receive timestamps. Same-round
endpoints are used across series; slot-number advancement is not a bank execution
count. Provider processed receipt window:04:52:12.518445–05:02:12.746223UTC.

| Series | Start → end slot | Delta / elapsed seconds | Slots/s | Gap start → end / min / max |
|---|---|---|---:|---|
| Provider processed | 446616065 → 446617979 | 1914 / 600.232024 | 3.188767 | — |
| Provider finalized | 446616034 → 446617948 | 1914 / 600.231880 | 3.188768 | — |
| P1 | 446603583 → 446605335 | 1752 / 600.232327 | 2.918870 | 12482 → 12644 / 12482 / 12647 |
| A1 | 446616049 → 446617958 | 1909 / 600.235162 | 3.180420 | 16 → 21 / 1 / 67 |

BM final receipts were05:02:13.305675UTC (P1) and05:02:13.323557UTC (A1).
P1 fell behind another162 slots; A1 net gap grew5 slots while remaining near
the sampled provider tip. Different revisions/runs prevent causal attribution.

| Subwindow, rounds | Provider processed / finalized slots/s | P1 slots/s; gap start→end/max | A1 slots/s; gap start→end/max |
|---|---|---|---|
| First ~300.117s,23–83 | 3.182097 / 3.182099 | 2.718972;12482→12621/12628 | 3.012184;16→67/67 |
| Second ~300.115s,83–143 | 3.195437 / 3.195436 | 3.118764;12621→12644/12647 | 3.348652;67→21/67 |

### Gap buckets (121 observations per BM source)

Buckets count successful sampled gaps, **not fractions of continuous wall time**.
No interpolation across samples; unsampled extrema may exceed sampled maxima.

| Signed gap, slots | P1 count (%) | A1 count (%) |
|---|---:|---:|
| Negative | 0 | 0 |
| 0–31 | 0 | 107 (88.430%) |
| 32–63 | 0 | 13 (10.744%) |
| 64–127 | 0 | 1 (0.826%) |
| 128–511 | 0 | 0 |
| 512–1023 | 0 | 0 |
| 1024–4095 | 0 | 0 |
| 4096+ | 121 (100%) | 0 |

Mean sampled gaps:P1 12607.909 slots;A1 18.603 slots. Maximum P1 gap occurred
at round122; maximum A1 gap at round83.

## Missing data, skew, freshness and coverage limits

- No failed/missing observation in rounds23–143, no missing round indices, no
  application restart in the manifest. Finite sampling does not prove uninterrupted
  internal transport health or complete observation between samples.
- BM receive-minus-provider receive skew:P1 **485.436–708.187ms**,
  A1 **501.672–780.016ms**. Maximum request durations: provider processed127.759ms,
  finalized127.707ms, P1 760.718ms,A1 832.342ms. Gaps are temporally skewed and
  exporter publication delay is unknown; they are not exact arrival latency.
- Maximum consecutive receive intervals: provider5.076s,P1 5.150s,A1 5.207s.
  No slot regressions. Provider and P1 had no repeated slots; A1 had9 equal-slot
  transitions, longest equal-slot receive span5.006s. These are sampled plateaus,
  not proof of stale exporter state. Independent latest-blockhash contexts matched
  GetSlot except one finalized context that was one slot ahead.
- **Root advancement, rooted-store durability, computed/matched/pending oracle
  totals, mismatch counts and unreconciled age-outs were not collected. Their
  coverage is unknown.** Provider finalized slots do not establish BM finality;
  BM's processed shadow gauge does not establish root/oracle coverage.
- **No bankhash proof, exact-slot blockhash proof, or replay-fidelity validation.**
  Healthy A1 sampled tip distance does not close those independent acceptance gates.
