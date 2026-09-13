# Yellowstone: A1 post-restart catch-up and final fifteen-minute near-tip evidence

2026-09-13, local read-only observation from `night/yellowstone-reference` at
`d1e3b34`. **Final15-minute A1 sampled gap:1–62 slots, median14, p95=46,
p99=61, ending19. P1 ended14225 slots behind.** All1092 final-window observations
succeeded. This is sampled mainnet-tip evidence, not root/oracle/bankhash coverage.

## Scope and identity boundaries

Initial30-minute monitoring used sparse five-minute checks,05:26:18–05:56:47UTC.
Its366-round evidence window was05:26:23.290689–05:56:44.891049UTC. That window
included catch-up, so a bounded additional six-minute wait (05:59:00–06:05:00UTC,
after analysis) supplied the requested final post-catch-up15-minute window.
No runtime, tunnel, provider connection, environment or credential was touched.

Identity is **operator-supplied**, not encoded/verified in the slot records:

| Source | Mapping interval / boundary | Supplied BM identity |
|---|---|---|
| 0, loopback19091 | Entire observation, unchanged | P1 PID1830635, revision521cdab |
| 1, loopback19092 | Previous run; last successful receipt05:06:38.498846UTC | A1 PID2755473, revisiona5769c |
| 1 | Operator places switch around05:12–05:16UTC; exclude this uncertain interval | No inferred identity inside switch interval |
| 1 | After05:16UTC; first successful receipt05:16:28.480101UTC | A1 PID2822765, revision32329a |

A1 had68 `http_error` rows at05:06:42.952416–05:12:18.068951UTC, then49
`missing_metric` rows at05:12:23.224744–05:16:23.493001UTC. Thus117 consecutive
failed scrapes are bracketed by successful receipts589.981255 UTC seconds apart
(589.992469 monotonic seconds). This brackets observation loss, not exact runtime
downtime; failures began before the supplied switch interval. The returned slot
was30 lower (446618721→446618691). **No rate/counter delta spans this boundary.**
No P1 scrape failed in the analyzed prefixes. The later successful scrapes verify
both loopback observation paths functioned, without independently validating host
identity or managing the tunnels.

## Requested thirty-minute window: catch-up remains visible

366 complete rounds,2196 observations, zero failures. Client leg1 rounds433–719
and leg2 rounds0–78 are separate rate segments. Sum each segment's advancement
and its own monotonic elapsed time; exclude the client-boundary interval.

| Series | Within-leg delta / seconds | Weighted slots/s | Gap start→end / min / max |
|---|---|---:|---|
| Provider processed | 5802 / 1820.712428 | 3.186665 | — |
| Provider finalized | 5802 / 1820.712410 | 3.186665 | — |
| P1 | 5352 / 1821.062282 | 2.938944 | 13384→13833 /13384 /13839 |
| A1 | 7286 / 1821.027311 | 4.001038 | 1533→48 /2 /1533 |

A1 closed1485 sampled gap slots; P1 gap grew449. These gap endpoint comparisons
are not counter deltas across client legs. A1's whole-window rate includes catch-up
and must not be substituted for the final near-tip pace.

## Final fifteen minutes: sampled A1 gap within63 slots

Provider UTC window **05:49:58.841979–06:05:00.083975**, wall span901.241996s.
182 complete rounds/1092 successful observations, no missing round within either
leg: leg1 rounds716–719 (4), leg2 rounds0–177 (178). Both BM sources retain the
post-switch identities above. Near-tip here describes the reported sampled gap
bucket0–63, not a product acceptance threshold or continuous-arrival guarantee.

| Series | Within-leg delta / seconds | Weighted slots/s | Latest slot |
|---|---|---:|---:|
| Provider processed | 2878 / 900.353254 | 3.196523 | 446629960 |
| Provider finalized | 2878 / 900.353078 | 3.196524 | 446629929 |
| P1 | 2455 / 900.665131 | 2.725763 | 446615735 |
| A1 | 2867 / 900.682160 | 3.183143 | 446629941 |

Final BM receives: P106:05:00.674795UTC; A106:05:00.684480UTC.
Provider segment rates: leg1 processed3.132145/s over15.005691s, leg2
3.197614/s over885.347563s. P1 segments3.871772/2.706380/s;
A1 segments2.800368/3.189625/s. No calculation subtracts child monotonic clocks
across legs; no interpolation fills their boundary.

Percentiles below are nearest-rank over successful samples. Churn is absolute
change in signed provider-minus-BM gap between consecutive samples **within each
leg** (180 transitions), not packet loss or slot execution count.

| Final-window measurement | Min | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| P1 gap (slots) | 13768 | 13833 | 14192 | 14222 | 14225 |
| A1 gap (slots) | 1 | 14 | 46 | 61 | 62 |
| P1 absolute gap churn (slots/sample) | 0 | 3 | 9 | 10 | 10 |
| A1 absolute gap churn (slots/sample) | 0 | 8 | 16 | 17 | 17 |
| P1 receive-minus-provider skew (ms) | 253.475 | 590.303 | 618.472 | 642.392 | 655.412 |
| A1 receive-minus-provider skew (ms) | 263.935 | 606.503 | 636.628 | 651.446 | 656.304 |
| Provider processed interval rate (slots/s) | 2.795795 | 3.198761 | 3.399335 | 3.407643 | 3.604030 |
| Provider finalized interval rate (slots/s) | 2.795797 | 3.198694 | 3.399318 | 3.598566 | 3.603949 |

A1 gap9→19, mean16.203;165/182 samples (90.659%) in0–31 and17 (9.341%)
in32–63; all other buckets, including negative, zero. P1 gap13803→14225,
mean13921.527; all182 samples in4096+. Mean absolute churn:P1 3.906,
A1 8.228 slots/sample. Gap up/down/flat transitions:P1 117/50/13,
A1 87/91/2. These are sample distributions, not continuous wall-time fractions.

No slot regressions. A1 had18 repeated slot transitions; P1/provider had none.
Maximum receive interval:P1 5.339125s,A1 5.349087s,provider processed5.017202s.
Maximum request durations:P1 708.872ms,A1 711.616ms,provider processed78.780ms.
Exporter publication delay is unknown; repeated gauges do not prove stale export.
One processed latest-blockhash context was one slot below GetSlot; all other
processed and all finalized contexts agreed. These contexts are not bank hashes.

## Client rotation, live evidence and expected remaining duration

Supervisor leg1 childPID9189 exited0 with `complete` at05:50:14.429848UTC;
stderr0 bytes, no partial tail. Leg2 childPID13793 started05:50:14.433143UTC.
Manifest reports zero planned backoff and0.000141s inter-leg process gap.
Last→first provider receives bracket0.869522 UTC seconds; BM receives bracket
0.560671s(P1)/0.554169s(A1). This is a measured unobserved boundary, not an
HTTP outage or evidence of uninterrupted observation. No failed row at rotation.

At final snapshot the manifest still had7 events, ending with leg2 child start;
no leg2/run end. Leg2 output grew218916→493078 bytes from05:56:47 to06:05:00;
latest provider and both BM rows succeeded. Output growth establishes live
capture evidence through that snapshot; no process environment was inspected.

Configured run: start04:50:15.160552UTC,8h total,1h/leg,16 attempts,256MiB cap.
Nominal overall deadline **12:50:15UTC**, about6h45m remaining at the endpoint;
leg2's nominal maximum ends around06:50:14UTC. Rotation may finish earlier on its
sample cap; errors, attempt exhaustion or byte cap may end the overall run early.
Deadlines are enforced on monotonic time, not a promise of complete observations.

## Preserved evidence and independent coverage

Raw directory (read only):
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-supervised`.
Streaming reads were bounded at selected file sizes,256MiB maximum,64KiB/record;
only complete newline-terminated JSON records were used. No raw data enters git.

| Artifact / prefix | Bytes | Complete records | SHA-256 |
|---|---:|---:|---|
| events.jsonl | 1561 | 7 | b8696ae85e5007a67d6fbe38e6c9677f5aa7f5f22dc5cb7e30244a265264811f |
| leg-001.jsonl, complete closed leg | 2003943 | 4323 | 906cde875dc11653156e4b2c2bf135919fc1da5cabb8bba1e8af1ada06a474f7 |
| leg-002.jsonl, original30min prefix | 218916 | 476 | 2c892c19bd234060fd557f04ff59d99b0ed88147e543c448aef1bf20f05cb803 |
| leg-002.jsonl, final prefix | 493078 | 1070 | 0fb4b001c2445f5fe66dd3dceaec42f1adbdea8b17dc45a7918f0ddb0aa76a93 |

All selected prefixes had no partial tail. Validation checked prefix hashes,
unique complete six-observation rounds and same-round gap operand identities.
Earlier ten-minute evidence is [separate](2026-09-13-yellowstone-supervised-ten-minute.md).

**Root advancement/durability, oracle computed/matched/pending counts, mismatches,
and unreconciled age-outs remain unknown here.** The primary is monitoring those
independently; coverage must be joined to matching process/revision/time evidence
before an acceptance claim. No primary oracle report was supplied for this join.
[Current acceptance state](../../STATUS.md) remains its owner. Provider finalized
progress does not prove BM finality. **No bankhash or replay-fidelity proof.**
