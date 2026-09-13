# Yellowstone TLS reference: early termination and observed advancement

Read-only local observation, 2026-09-13; probe source revision `c1f034c`, branch
`night/yellowstone-reference`. **The planned eight-hour capture terminated after
798.640 seconds with `provider_poll_failed` at 01:19:52.647995 UTC.** These are
the latest recorded mainnet observations, not current live rates or eight-hour
acceptance evidence.

## Identity, bounds and liveness

Operator-supplied mapping (not independently checked against hosts):

| source_index | Host / loopback port | Supplied PID | Revision | wait |
|---|---|---:|---|---|
| 0 | P1 / 19091 | 1734615 | 7e0679d | 1 |
| 1 | A1 / 19092 | 2689309 | 7e0679d | unset |

Input, preserved unchanged:
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-reference.jsonl`.
Snapshot: 443,670 bytes; SHA-256
`43e28cf2cd9b74fe2e87eb782817abaaa7180401d6511773adf43ae1a9f859b2`.
Streaming binary read bounded at the initial file size, capped at 64 MiB and
64 KiB/record; only newline-terminated JSON records analyzed. There were 963
complete records, no partial tail, one run start, one successful TLS connect,
160 contiguous six-observation rounds and one terminal record. Limits recorded
at 01:06:33.983766 UTC: eight hours, 5,000 ms interval, 3,000 ms timeout,
5,760 maximum rounds, two BM sources.

File-stat growth check, 01:26:27.364479–01:27:27.367463 UTC: **60.002877 seconds,
443,670 → 443,670 bytes, zero growth, same inode**. Probe output liveness was
not verified; the terminal record establishes that this capture ended. No process
environment, command line or token was inspected. No provider calls, host changes
or restart were performed.

## Five-minute comparison

Rates are slot-number advancement per elapsed local monotonic receive time,
not counts of executed banks or transaction throughput. Endpoints use the same
round indices across sources. Windows span at least 300 seconds; UTC labels below
are provider processed receive times.

| Window (UTC), rounds | Provider processed / finalized slots/s | P1 slots/s | P1 gap start → end / max | A1 slots/s | A1 gap start → end / max |
|---|---:|---:|---:|---:|---:|
| 01:06:34.292–01:11:34.436, 0–60 | 3.1887 / 3.1887 | 2.6686 | 4,023 → 4,179 / 4,179 | 2.9817 | 1,485 → 1,547 / 1,589 |
| 01:14:44.544–01:19:44.673, 98–158 | 3.1786 / 3.1786 | 2.4223 | 4,166 → 4,393 / 4,393 | 4.8041 | 1,556 → 1,068 / 1,568 |

First window: provider +957 slots/300.119110 s; P1 +801/300.160324 s;
A1 +895/300.160336 s. Last window: provider +954/300.129654 s;
P1 +727/300.129929 s; A1 +1,442/300.161808 s.
Thus P1 lost another 227 slots against the provider in the last window; A1
closed 488 slots. Different runs/settings and a short observation do not isolate
the effect of `wait`.

Across all 159 successful rounds (about 790.4 seconds):

| Series | First → last slot | Advancement/s | Gap start → end / min / max |
|---|---|---:|---|
| Provider processed | 446573117 → 446575636 | 3.1872 | — |
| Provider finalized | 446573086 → 446575605 | 3.1872 | — |
| P1 | 446569094 → 446571243 | 2.7189 | 4,023 → 4,393 / 3,995 / 4,393 |
| A1 | 446571632 → 446574568 | 3.7146 | 1,485 → 1,068 / 1,068 / 1,589 |

Last BM receipts were 01:19:45.286961/01:19:45.287752 UTC; their same-round
provider receipt was 01:19:44.673186 UTC. No later successful value is available.

## Timing, noise, failures and interpretation

- BM receives followed same-round provider receives by 505.780–721.244 ms (P1)
  and 528.499–719.973 ms (A1). Maximum successful request durations were
  143.674 ms provider processed, 779.192 ms P1 and 792.400 ms A1. These signed
  provider-minus-BM gaps are skewed observations, not exact arrival latency.
- Conditional on each value describing state within its request interval, the
  last-window rate envelopes are provider 3.1781–3.1792/s, P1 2.4169–2.4277/s,
  A1 4.7939–4.8148/s. For positive delta D, envelope is
  `D/(end_last-start_first)` through `D/(start_last-end_first)`, using monotonic
  seconds. This accounts for request timing only; exporter publication delay or
  provider caching is not bounded by it. No clock synchronization claim is needed
  for these single-client monotonic measurements.
- All four successful slot series advanced at every sample, with no repeats or
  regressions. Maximum receive spacing: 5.094 s provider, 5.096 s P1, 5.098 s A1.
  No sampled plateau was observed, but successful scrapes cannot prove exporter
  freshness. Gaps were noisy: P1 increased/decreased/held 97/48/13 times; A1
  60/88/10. Processed latest-blockhash context differed from same-round GetSlot by
  -1 once; all other processed contexts and every finalized context agreed.
- Rounds 0–158 had 636 successful provider observations and 318 successful BM
  observations. Round 159 had four `rpc_error` provider rows and two `http_error`
  BM rows, each about 3.002 seconds. Missing slots/gaps remain missing. Correlated
  failure does not identify provider, tunnel, host or local-network root cause.
- One connect record; no application reconnect/retry is implemented. The source
  emits a failed round, then terminates at the first provider failure. Internal
  transport reconnection is not instrumented by these records.
- Source review confirms BM comparison uses `bm_replay_shadow_processed_slot`
  and same-round processed GetSlot. This is BM shadow progress; provider finalized
  progress does not establish BM finality or Solana confirmed commitment.
  **No bankhash proof, exact-slot blockhash proof, or replay fidelity validation
  is provided by this capture.**

Validation: an independent bounded pass checked all 160 complete six-row rounds,
unique observation keys and contiguous sample indices; both windows' gap changes
equal provider advancement minus BM advancement. Every successful stored gap
was checked against its slot operands; schema, integer slot bounds and nonnegative
request intervals were checked. No standalone analyzer implementation was added.
