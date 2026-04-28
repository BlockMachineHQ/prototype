# Benchmarks

The numbers we need to make business decisions defensible. This doc is the authoritative source for "what does BlockMachine actually deliver." Until G1–G5 in `business-plan.md` are green, every external claim is unsubstantiated.

> **Cardinal rule:** vendor-published latency numbers are marketing. The only defensible number is one we measured ourselves with a documented methodology, against named competitors, from a named region, on a named date. Anything else does not appear in customer materials.

---

## Methodology baseline

### Tool: yellowstone-thorofare

Triton's open-source side-by-side comparator. Runs two Geyser endpoints from the same client, compares matched slots, reports per-slot waiting/download/replay/account-update deltas with monotonic clocks.

- Repo: `https://github.com/rpcpool/yellowstone-thorofare`
- Default config: `config.toml` — *tune `initial_connection_window_size` per run*; HTTP/2 flow control caps throughput regardless of network speed if undersized.
- Output: JSON per slot, ingested into the Thorofare UI for scatter plots.
- Run length: minimum 1000 slots (~6–7 minutes wall) for stable p50/p95; 5000+ for p99.

### Why apples-to-apples is hard

Solana endpoints can differ on:
1. **Geographic baseline.** A 40ms-distant endpoint shows 40ms more lag regardless of code quality. Always benchmark from the customer's actual deployment region, or at minimum a fixed region documented per-run.
2. **Cascading slot dependencies.** A child bank can't start until its parent freezes. One slow slot ripples. Consistency (low p99 spread) matters more than fast p50.
3. **Parallel execution.** Replay starts on the first complete entry, not after all shreds arrive. First-shred-arrival winners don't necessarily win on account-update emission.
4. **Filter complexity.** A subscription with one program filter is a different workload from a subscription with 50 program + 200 account filters. Document the filter set per-run.
5. **Endpoint warmth.** A cold gRPC connection vs. a warmed-up one shows 20–80ms difference on the first slot. Discard first 30s of every run.

### Per-run metadata (always record)

```yaml
run_id: <date>-<location>-<comparand>
date: 2026-MM-DD
client_location: <city + provider, e.g. "Frankfurt / Hetzner AX102">
endpoint_a: { provider: "...", region: "...", tier: "...", auth: "redacted" }
endpoint_b: { provider: "...", region: "...", tier: "...", auth: "redacted" }
slot_count: 1000
filter_set: { account_include: [...], account_exclude: [...], programs: [...] }
thorofare_version: <git sha>
http2_initial_window: <bytes>
notes: <anything weird>
```

---

## Tier 1 — gating benchmarks (block customer conversations)

These exist to answer one question per row: *can we credibly claim what we plan to claim?*

| ID | What we measure | Why it matters | Pass criterion | Status |
|---|---|---|---|---|
| **B1** | First-shred-received delta: BlockMachine TVU vs. Jito ShredStream, same client, same slot, 1000 slots | The entire dual-source pitch (D1, D2). If delta is small, the architectural complexity isn't worth it. | p50 delta ≥20ms in ShredStream's favor for the dual-source claim to be defensible. p50 delta <20ms → reposition. | ⬜ open (blocked on M3.5 client) |
| **B2** | End-to-end latency: shred-arrival → gRPC account-update emission, BlockMachine vs. Triton dedicated and Helius LaserStream, Frankfurt and Ashburn | G2 in business-plan.md. Validates the "parity at lower TCO" pitch. | p95 within +30ms of the leader for both regions. p95 worse than +50ms → reposition or fix. | ⬜ open (blocked on M9) |
| **B3** | Replay-completion delta: BlockMachine vs. an agave validator on the same machine, same shred feed, 100 slots | Sanity check. If we're materially slower at replay than agave itself, that's a bug in our executor, not a feature. | p95 within +20ms of agave's `bank.freeze()` timing. | ⬜ open (blocked on M7) |
| **B4** | Account-update accuracy: 50 accounts × 1000 slots, BlockMachine gRPC vs. RPC `getAccountInfo --commitment processed` | G1 in business-plan.md. Without this, every other number is meaningless. | 100% byte-equal match on lamports, owner, data, rent_epoch. Any mismatch = blocking bug. | ⬜ open (blocked on M9) |

Until **B4** passes, do not run B1/B2/B3 against external endpoints. Comparing a broken pipeline to a working one is worse than no number at all.

---

## Tier 2 — cost story benchmarks (validate pricing anchor)

These back up the pricing claims in `business-plan.md` D5.

| ID | What we measure | Why it matters | Target | Status |
|---|---|---|---|---|
| **B5** | $/Gbps of streamed account data: hardware cost + bandwidth cost / sustained throughput at full mainnet load (no filter) | The sales-deck cost slide. | At least 3× cheaper than published Triton dedicated and Helius dedicated tiers per equivalent throughput. | ⬜ open |
| **B6** | RAM/CPU footprint: steady-state and during catchup, full mainnet, narrow filter set (5 programs) | Customers will ask. We don't know yet. | Steady-state RAM <120GB, CPU <16 cores. Catchup completes within 2× steady-state ceiling. | ⬜ open (blocked on M9) |
| **B7** | Cold-start: snapshot-fetch → first-slot-replayed → first-gRPC-update wall time | Operational SLA story. 4-hour boots are a deal-breaker. | <30 min on a 10gbps host with warm snapshot peers. | ⬜ open |
| **B8** | RAM footprint with reduced secondary indexes (Q7 from business-plan.md) | If we can offer a "narrow watch" tier at <10GB RAM, that opens lower-cost deployments. | RAM <10GB for a 50-program watch list, no degradation in update accuracy for those programs. | ⬜ open (research-mode) |

---

## Tier 3 — reliability benchmarks (validate retention story)

These exist because customers churn over reliability, not latency. Do these before going to production.

| ID | What we measure | Why it matters | Target | Status |
|---|---|---|---|---|
| **B9** | 24-hour soak: missed slots, gap-recovery, memory growth, broadcast-bus backpressure under intentionally slow consumers | Production confidence. | <0.5% missed slots with M12 enabled. Memory growth <500MB/24h (no leaks). Slow consumer drop fires correctly without affecting other subscribers. | ⬜ open |
| **B10** | Failure-mode matrix: TVU peer loss, ShredStream disconnect, replay falling behind, gRPC consumer hung | Documents behavior so customers know what to expect. | Each failure mode has a documented behavior + recovery time. No silent corruption. | ⬜ open |
| **B11** | Restart recovery: kill -9 mid-replay, restart, time-to-caught-up | Operational realism. | Caught up to current slot within 2× snapshot-fetch time. No stale state served. | ⬜ open |
| **B12** | Sustained subscriber load: 50 simultaneous subscribers, varied filter complexity, 1 hour | Validates the broadcast bus capacity assumption. | No subscriber drops below 95% delivery. CPU steady-state increase <30% vs. single subscriber. | ⬜ open |

---

## Results log

Append-only. Every run gets an entry. Format:

```
### B<id> — <YYYY-MM-DD> — <client location>
Endpoints: A=<...>, B=<...>
Config: slots=<n>, filters=<...>, thorofare_sha=<...>
Result: <numbers>
Verdict: pass / fail / partial
Action: <what changed in plan / risks / decisions as a result>
```

(No runs yet. First entry will be B4 — replay correctness — once M7+M8+M9 land.)

---

## Anti-patterns to avoid

- **Self-comparing across runs from different regions** — if we benchmarked Triton from Frankfurt last week and Helius from Ashburn this week, do not declare a winner. Same client, same time window, or no comparison.
- **Cherry-picking p50** — p50 is marketing-friendly but lies about consistency. Always report p50 and p95; report p99 if we have ≥5000 slots.
- **Vendor-self-published numbers in our materials** — never cite Helius's "sub-50ms" or Shreder's "82.89% win rate" as evidence. Cite our own measurements or none.
- **Benchmarking against a tier we're not pricing against** — don't compare to Helius's free tier when our customer would pay dedicated. Compare to dedicated.
- **Ignoring filter set differences** — a 1-program filter run vs. a 50-program filter run produce different numbers. Don't average or compare them.
- **Single-run conclusions** — repeat any pass/fail-bordering result on a different day before treating it as load-bearing for a decision.

---

## Open methodology questions

| # | Question | Trigger for closure |
|---|---|---|
| M1 | Does Thorofare's `--with-accounts` mode correctly correlate account updates across endpoints when one endpoint emits a `processed` and the other emits a `confirmed` event for the same write? | Read Thorofare source or run a controlled test |
| M2 | What's the right way to test "in-process customization" performance vs. over-the-wire — is there a benchmark format that's apples-to-apples? | First customer with a real custom decoder, instrumented |
| M3 | How do we compare against ShredStream-direct (raw shreds, no replay)? They serve a different consumer; should we measure at all? | When a customer asks "why not ShredStream-direct?" |
