# BlockMachine — Business Plan

Living strategy doc. The codebase tells you *what* we're building; this tells you *why* and *for whom*. Updated whenever a decision is made, a risk is realized, a benchmark lands, or an external assumption is invalidated.

> **Self-improvement protocol** at the bottom. Read it. The doc is worthless if it goes stale.

---

## TL;DR

BlockMachine is a self-hosted, Yellowstone-compatible Solana shred → gRPC pipeline that **does not run a validator**. The competitive thesis is *not* "faster than Triton." It is:

> **The replay+gRPC layer on top of Jito ShredStream. Customer brings their own shred source (TVU and/or Jito); we turn shreds into Yellowstone-shaped account/tx/slot updates, in-process, on their hardware.**

We skip the multi-region shred-fanout CapEx that Helius/Triton/Shyft amortize over years of sales by leveraging Jito's existing fanout. Customers pay Jito directly for ingress; they pay us a software license for the replay layer. We don't compete with Jito (they don't ship a Yellowstone-shaped output) and we don't compete head-on with Helius/Triton on multi-region SaaS (we're self-hosted).

This is a **defensible niche, not a category killer**. The biggest existential risk is Jito vertical-integrating into the replay layer themselves; the MVP-stage mitigation is keeping TVU as a first-class source so we're not solely Jito-dependent, and watching Jito's product announcements monthly. Stickier moats (in-process customization, etc.) are deferred — out of MVP scope.

---

## Positioning

### What we are
A Rust binary that:
1. Ingests Solana shreds from one or more sources (TVU, Jito ShredStream, repair).
2. Replays them through `solana-svm` directly against an in-memory `AccountStore` (D9 — no Bank, no AccountsDb) to derive account/tx/slot/block state.
3. Emits Yellowstone-compatible gRPC streams (`Subscribe`, `SubscribeDeshred`, etc.).

### What we are not
- A validator. No voting, no Turbine retransmit, no RocksDB blockstore, no snapshot production.
- A SaaS. We are self-hosted and stay that way until ≥5 deployments give us ops feedback.
- A Jito reseller. Customer brings their own ShredStream credentials.
- A latency leader globally. We can't beat Triton-Frankfurt for an HFT desk in Frankfurt; we don't try to.

### The wedge (one sentence)
"Stop paying Helius/Triton dedicated tiers $4–8k/mo to do the work your own box could do — pipe shreds in, get Yellowstone gRPC out, on hardware you control."

### Why this wedge exists
1. **Cost asymmetry.** Running a full agave validator just to extract Geyser data is roughly 60–70% wasted hardware/bandwidth (vote, retransmit, blockstore). Customers know this; the alternative they're forced into is paid SaaS.
2. **Jito ShredStream removed the multi-validator-fanout moat.** Before ShredStream, you had to run validators or sign partner agreements (Shyft's model) to get fast shred ingress. Now anyone with a Jito account can subscribe. The remaining work — replay + Yellowstone-shaping — is a software problem, not an infrastructure problem.

### What we explicitly DO NOT pitch
- "Lower latency than Triton/Helius globally." False for most regions and self-defeating: it invites a benchmark fight we lose against well-funded ops teams.
- "Fully managed RPC." Not our distribution model. Hosted offering revisits only after the self-hosted product has 5–10 paying deployments.
- "Cheaper Helius shared tier." Different customer entirely; that customer doesn't run their own infra.

---

## Ideal Customer Profile (ICP)

### Primary ICP — MEV/HFT teams already paying Jito
- **Signals:** runs `shredstream-proxy`, has Jito Block Engine bundle access, latency-sensitive enough to co-locate.
- **Why they buy:** they already pay Jito for shreds and have Yellowstone-consuming code. Today they either (a) run a full agave validator to feed Geyser locally — wasteful, or (b) subscribe to Triton/Helius in parallel — duplicate cost. We collapse the two.
- **Pricing anchor:** delta between (validator hardware + ops) and (BlockMachine box + license). Typical agave Geyser validator runs ~$1.5–2k/mo hardware + $1.5–3k/mo human ops attention; managed Triton dedicated is ~$4–8k/mo. Our license has roughly $2–3k/mo of headroom before customer math breaks.
- **Sales motion:** self-serve binary + Discord/Slack support, one design-partner contract for the first three logos.

### Secondary ICP — protocol/indexer teams scaling out of Yellowstone shared tiers
- **Signals:** consuming Yellowstone gRPC at high QPS, hitting rate limits or filter complexity walls, has a senior infra engineer.
- **Why they buy:** dedicated infra cost scales linearly with their throughput rather than vendor-tier step functions; no rate-limit walls; filter complexity isn't capped by what the vendor exposes.
- **Why we deprioritize:** longer sales cycle (procurement, security review), price-sensitive but not latency-sensitive enough to pay premium.

### Tertiary ICP — research/data teams who need replay correctness, not real-time
- **Why we deprioritize:** they will use `solana-ledger-tool` or run a full validator. We don't beat free.

### Anti-ICP (do not pursue)
- Anyone wanting "a Solana RPC." We don't ship `getBalance` reliably and aren't going to.
- Wallets, dApps, NFT viewers. Helius wins; their DAS API and webhooks are years ahead.
- Compliance-heavy enterprises. Chainstack wins; we have no audit/SOC story.

---

## Distribution & pricing

### Distribution model
- **v0 (now → first 3 customers):** **closed binary, stealth, design-partner-only** (D10, 2026-05-02). Signed binary distributed under NDA to named targets (Wintermute first; expand from MM/HFT desk warm intros). Founder-led onboarding and support. No public repo, no public benchmark numbers, until B4 (account-update accuracy) is green and ≥1 partner is running v0 in production. Accelerator (Alliance DAO) / community (IslandDAO) outreach starts only after that bar.
- **v1 (3–10 customers):** open-core repo flips on. Paid binary for "production" features (multi-source ingest dedup, ops tooling). Free tier is single-source TVU. Open-core timing is gated on partner traction, not calendar.
- **v2 (10+ customers):** consider a managed offering ONLY if customers ask for it AND the self-hosted product has stable retention. Do not preemptively build SaaS.

### Pricing model
- **Per-deployment license**, not per-update or per-QPS. Customers hate metered pricing for infra they're paying to host themselves.
- **Anchor:** $1.5–2.5k/mo per production deployment. Cheaper than running a redundant validator just for Geyser; cheaper than Triton dedicated; expensive enough to fund 1 founder + 1 infra engineer at ~5 customers.
- **No discounts for volume.** Each deployment is a region/redundancy decision the customer makes; bundling encourages them to deploy fewer than they should.

### What's free / open-source
- Core pipeline (gossip, snapshot fetch/load, shred receiver, decoder, replay, basic gRPC).
- TVU-only ingest.
- Single-tenant deployment.

### What's paid
- Multi-source ingest (TVU + Jito ShredStream + repair) with first-arrival dedup.
- Multi-region orchestration tooling.
- Production ops integrations (Prometheus exporters, alerting, supported metrics).
- Support contract (founder access, prioritized issues).

---

## Decision log

ADR-style. Each entry: **Decision** / **Date** / **Status** / **Reasoning** / **Reversal cost**. Append, never rewrite. Mark a decision *Reversed* with a pointer to the new entry rather than deleting.

### D1 — Position as Jito ShredStream replay layer, not Triton-replacement
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** Single-ingress TVU cannot beat multi-validator shred multiplexing (Shyft's architecture). Building partner-validator relationships is a years-long ops problem. Jito ShredStream already aggregates from leader validators; ingesting from it inherits the multi-source fanout for free. Pitching as "replay layer for shreds you already pay for" gives us a defensible story; pitching as "faster Yellowstone" puts us in a marketing budget fight we lose.
- **Reversal cost:** Low for v0 (positioning, no code committed to it yet). Medium after M3.5 ships Jito ShredStream client — reversing means deleting code but not the architecture (TVU stays).

### D2 — Source-agnostic shred receiver trait
- **Date:** 2026-04-28
- **Status:** Active (architectural commitment, not yet implemented)
- **Reasoning:** Both TVU and Jito ShredStream emit standard Solana shreds. The receive layer should be a trait — `ShredSource` — with implementations for `TvuSocketReceiver` (current M3) and `JitoShredStreamClient` (new M3.5). Customers can run one or both with first-arrival dedup at the FEC layer. Keeps optionality if Jito kills/changes their product.
- **Reversal cost:** Low. Trait abstraction is cheap to remove if it adds friction; the trait shape is small (push `PacketBatch` into the existing `EvictingSender`).

### D3 — Self-hosted only until ≥5 paying deployments
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** Hosted SaaS competes with Helius's marketing budget on their turf. Self-hosted is structurally differentiated and avoids us building multi-region ingress before we have product-market fit. Need real ops feedback from customers before scaling a managed offering.
- **Reversal cost:** Low — entirely a go-to-market choice, no code implications.

### D4 — Customer brings own Jito ShredStream credentials
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** We do not become a Jito reseller. Their auth/ToS lives between them and the customer. We never carry ShredStream cost on COGS; we never get caught in Jito pricing changes. Operationally simpler.
- **Reversal cost:** Low. Bundling Jito access could be added later as a managed-offering line item if the relationship matures.

### D5 — Pricing anchored to validator-hardware delta, not per-update
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** Per-update or per-QPS metering is what customers hate about SaaS RPC tiers. Per-deployment licensing aligns with self-hosted distribution and removes friction at scale. Anchor of $1.5–2.5k/mo sits below Triton dedicated and above the customer's hardware baseline.
- **Reversal cost:** Medium. Changing pricing post-launch erodes trust; better to set it right now and not move.

### D6 — Open core: TVU-only single-tenant free, multi-source/SDK/orchestration paid
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** Closed source on a Solana infra tool gets no adoption — recruiting funnel and security review both depend on inspectable code. Open core (free single-source) creates the funnel; paid features align with what enterprise customers actually pay for (multi-source, ops tooling, support).
- **Reversal cost:** High. Once code is published under a permissive license, you can't unpublish.

### D7 — Defer multi-region until ≥3 customers ask
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** Multi-region is a complexity multiplier with marginal benefit for self-hosted (customers pick their own region). Deferred until a real customer is paying us less because we lack regions.
- **Reversal cost:** Low.

### D10 — Skip Colosseum; stealth → benchmark-validated MVP → partner-led GTM → accelerator/raise
- **Date:** 2026-05-02
- **Status:** Active
- **Reasoning:** Hackathon distribution (Colosseum) optimizes for breadth-of-eyeballs and a 2026-05-09 deadline pressure that forced scope cuts incompatible with the ICP1 sales motion. Our customer (HFT/MM desks already paying Jito) does not buy from a hackathon leaderboard — they buy from a benchmark sheet and a design-partnership conversation. Defensible benchmarks (B1–B4 in `docs/benchmarks.md`) are the only thing that converts that customer; everything else is noise. Building those benchmarks privately, then going partner-direct, lets us:
  1. Skip a marketing race we lose against Helius/Triton on a leaderboard.
  2. Avoid publishing weak first-pass numbers under deadline pressure that we'd then have to walk back.
  3. Keep optionality on positioning until benchmarks tell us which framing survives contact with reality.
  Named targets:
  - **Wintermute (https://www.wintermute.com/)** — market-maker, latency-sensitive, ICP1 archetype. Partner-channel pitch is "self-host the Yellowstone replay layer at the cost of one box." First design-partner candidate.
  - **Alliance DAO (https://alliance.xyz/)** — accelerator with strong infra-investor coverage and a Solana cohort. Apply post-G1 (correctness gate green) so the application leads with a working benchmark, not a deck.
  - **IslandDAO (https://islanddao.org/)** — Solana-focused community/investor surface. Useful for warm intros into MM/HFT desks and Solana-native infra investors. Engage when there's something concrete (B4 pass + first design partner) to share.
- **Implications for D3 (self-hosted-only):** unchanged. Stealth reinforces D3 — no SaaS distraction.
- **Implications for D6 (open core):** softened, **not reversed**. v0 is a closed binary distributed to named design partners under NDA until ≥1 partner is in production with B4 green. v1 (open core, free TVU-only tier as the recruiting funnel) ramps after that, not before. Publishing the repo before benchmarks land trades irreversibly the option to walk back early framing.
- **Implications for `docs/stages.md`:** the 2026-05-07 / 2026-05-09 / 2026-05-10 hackathon dates are removed. MS5/MS6 still gate on Linux-box verification but no longer carry deadline pressure. MS7 (correctness sanity) remains the next-up gate; MS8 was framed as "demo + submission" — it becomes "demo + design-partner outreach materials" instead.
- **Implications for `docs/benchmarks.md`:** B1–B4 stay Tier 1 / gating. B4 is the partner-conversation gate (was the submission gate); priority order unchanged.
- **Reversal cost:** Low for the stealth-vs-Colosseum part (we just don't submit; nothing committed). Medium for the closed-binary-first part once a design partner signs an NDA — going back to "open from day 0" after that requires partner-by-partner consent. Reverse only if (a) two named targets independently say "we'd buy if it were open-source today" or (b) a competitor publishes the same wedge open-source and recruiting-funnel optionality vanishes.

### D9 — SVM-direct replay kernel; skip Bank + AccountsDb
- **Date:** 2026-04-28
- **Status:** Active
- **Reasoning:** Bank + AccountsDb is correct for shipping a working replay quickly, but it's the wrong long-term architecture for the HFT-credible latency claim (BR1 mitigation). AccountsDb's notifier callbacks fire synchronously on the commit path; the program cache and rent collector are tightly coupled to AccountsDb concrete types; and "we forked agave less" is not a defensible story — firedancer wins that frame. Driving `solana-svm` directly with a custom in-memory account store gives a smaller kernel we own end-to-end, makes the decoder SDK a natural extension rather than a bolt-on, and bounds agave-bump churn to the `solana-svm` + `solana-program-runtime` surface rather than the entire `solana-runtime::Bank` API. Hackathon submission window closes 2026-05-10; we target submit by 2026-05-09 with code freeze 2026-05-07 (≈10 working days from pivot, revised down from the original 14-day plan on 2026-04-28). SVM-direct MVP is plausible at that compressed timeline with hard scope cuts (single-fork only, no rent collector, sysvar stubs, no canonical bank-hash check, vote txs skipped). `litesvm 0.11` was evaluated as a ~5-day shortcut but reintroduces the 3.1.14 dual stack that Spike #4 resolved on 2026-04-28; rejected on dep-tree grounds.
- **Reversal cost:** Medium-High once the custom snapshot loader and SVM driver land. Until then, the Bank-based code in `src/snapshot/load.rs` and `src/geyser/notifiers.rs` is fully working and reversal is "delete the new modules, keep what's there." Q9 (latency floor of in-process decoder vs. gRPC) is the eventual proof point that the architecture pays for itself.
- **Implications for `docs/stages.md`:** M1b (Bank load) is replaced by a custom snapshot loader populating an in-memory store. M7 (Bank replay loop), M8 (`bank.hash` check), M9 (Subscribe via Bank notifiers) are superseded. New MS1–MS7 milestones track the SVM-direct work.
- **Implications for `docs/benchmarks.md`:** B4 (account-update accuracy) remains the gating correctness check; comparison is account-by-account vs. RPC `getAccountInfo`, not against a canonical `bank_hash`.

### Q9 — In-process decoder latency floor
Added 2026-04-28 alongside D9. **Question:** what's the latency floor of an in-process decoder callback vs. our own gRPC stream, on the same machine, for the same workload? **Status (2026-04-28):** Deferred. The decoder SDK is out of MVP scope; Q9 only becomes answerable once the SDK exists, which is post-G3 at earliest. Revisit when the SDK is on-deck, not before. **Trigger for closure (when un-deferred):** decoder SDK exists + first synthetic benchmark (single program, 1000 transactions).

---

## Risks (active register, not exhaustive)

Sorted by *expected* impact = likelihood × severity. Update mitigations as evidence lands.

| # | Risk | Likelihood | Severity | Mitigation | Last reviewed |
|---|---|---|---|---|---|
| BR1 | Jito vertical-integrates into the replay+Yellowstone layer themselves | Medium | Existential | MVP-stage: keep TVU as first-class source so we're not solely Jito-dependent; watch Jito's product announcements monthly. Stickier moats (in-process customization, custom transforms) are deferred — out of MVP scope, revisit post-G3. | 2026-04-28 |
| BR2 | Helius/Triton/Shyft adopt Jito ShredStream as their own ingress, eliminating any latency-from-source advantage we'd have | Medium-High | Material | Don't sell "fastest"; sell "self-hosted at the cost of your own box." Latency parity is sufficient for our customer. | 2026-04-28 |
| BR3 | Jito ToS forbids third-party software embedding `shredstream-proxy`-equivalent code with customer auth | Medium | Material | Verify ToS BEFORE writing the M3.5 client. If forbidden, customer runs their own ShredStream proxy and we ingest from its local UDP/gRPC output (compatible architecture, slight latency cost). | 2026-04-28 |
| BR4 | Replay correctness lags agave's Bank changes (we're not on the validator release train) | Medium | Material | Pin one agave version per release cycle; treat each agave bump as a planned multi-day audit. Spike before bumping. The wincode pin discipline in CLAUDE.md is part of this. | 2026-04-28 |
| BR5 | First customer asks for a managed offering and walks when we say no | Medium | Limited | Honest about positioning early. Lose them rather than spin up SaaS prematurely. | 2026-04-28 |
| BR6 | Single founder/maintainer becomes single point of failure | High | Limited (early), Existential (later) | Open core gets contributors. First hire is infra/Rust, not sales. | 2026-04-28 |
| BR7 | Solana itself loses developer mindshare to a competing L1 | Low (but tail risk) | Existential | Architecture (geyser plugin model) is Solana-specific; pivot is full rebuild. Accept the bet. | 2026-04-28 |
| BR8 | We ship with the dual Solana stack still in tree (CLAUDE.md flagged this) — diligence kills deals | Was High, **Resolved 2026-04-28 via Spike #4** | — | Stack consolidated on `=4.0.0-beta.7`. Maintain wincode pin discipline going forward. | 2026-04-28 |

---

## Open questions (track until answered)

Each question has a **trigger** for closure (what answer / evidence shuts it).

| # | Question | Trigger | Owner | Status |
|---|---|---|---|---|
| Q1 | Are Helius / Triton / Shyft already ingesting from Jito ShredStream? | Public statement, technical blog, or a Thorofare run that shows shred-arrival time at parity with a direct ShredStream subscriber | — | Open. If yes → our latency-from-source story collapses to parity, repositioning needed. If no → real gap, double down. |
| Q2 | What does Jito ShredStream's ToS say about third-party software embedding the proxy with customer auth? | Read ToS / contact Jito BD | — | Open. Blocking M3.5 design. |
| Q3 | Is ShredStream wire format bit-identical to TVU shreds, or is there Jito-specific framing? | Read `shredstream-proxy` source or capture a packet | — | Open. Almost certainly identical, but confirm before refactoring M3 receiver. |
| Q4 | Where are Jito ShredStream's endpoints geographically? | Their docs | — | Open. Determines what regions our customers can latency-target. |
| Q5 | Has anyone shipped Yellowstone-over-ShredStream already? | Search GitHub, RPC-provider blogs, Jito's partner list | — | Open. If a competitor exists, study what they did wrong (or pivot). |
| Q6 | What is the actual latency delta between Jito ShredStream first-shred and TVU first-shred from a typical customer location? | Spike #2 extension: bind both, measure for 1000 slots | — | Open. If delta <20ms p50, the dual-source story isn't compelling for that customer. |
| Q7 | What's the smallest viable replay footprint? Can we drop secondary indexes for ICP1 (HFT) and only carry the program IDs they care about? | M11 design + customer interview | — | Open. Could reduce RAM from ~80GB to <10GB for narrow watch sets. |
| Q8 | Does the in-process decoder SDK pitch survive contact with a real customer? | First design-partner conversation | — | Deferred 2026-04-28 — decoder SDK out of MVP scope. Re-open when the SDK is on-deck (post-G3). |

---

## Validation gates

Before each major decision can be considered *load-bearing for the business*, the following gates must be green. Currently all open.

| Gate | What it proves | Currently |
|---|---|---|
| **G1 — Replay correctness** | M9 gate: 1000-slot match against RPC `getAccountInfo` for 50 accounts | ⬜ blocked on M7–M9 |
| **G2 — Latency parity with Triton/Helius dedicated from same region** | Thorofare run, ours vs. theirs, end-to-end account update latency p95 within 30ms | ⬜ blocked on G1 + benchmarks |
| **G3 — First design partner signed** | Real customer (target: Wintermute or equivalent MM/HFT desk per D10) running v0 binary in production for ≥30 days under NDA | ⬜ blocked on G1 |
| **G4 — Cost story validated** | Customer reports their TCO is materially lower than the alternative they replaced | ⬜ blocked on G3 |
| **G5 — Jito independence** | Pipeline runs cleanly on TVU-only AND on ShredStream-only with same correctness gate | ⬜ blocked on M3.5 + G1 |

If G2 fails materially (we're not just slower, we're broken), the product is not viable as positioned. If G2 fails by 10–30ms, repositioning to "good enough at lower TCO" still works.

---

## What we're betting against (assumptions worth tracking)

If any of these flip, the strategy changes.

1. **Solana stays on its current shred/turbine architecture.** Alpenglow / firedancer changes shred semantics in ways that invalidate our pipeline → multi-month rewrite. Tracking via the agave pipeline reference docs.
2. **Jito ShredStream remains a paid product accessible to third parties.** If it goes away or becomes Jito-validator-exclusive, ICP1 disappears.
3. **Geyser plugin interface stays roughly stable.** We're already pinned to beta.7's 2-trait surface (per memory `m1_api_surface_beta7.md`). Major surface changes mean rebuilding the notifier shim.
4. **Customers want self-hosted infra.** If the market consolidates around managed RPC because of devops fatigue, we lose distribution.
5. **There's enough margin between validator-hardware-cost and managed-Yellowstone-cost to fit a license.** If Triton drops dedicated pricing 50%, our anchor erodes.

---

## Self-improvement protocol

This doc is worthless if it ossifies. Read this section every time you open the file.

### When to update

- **Decision made or reversed** → append to Decision log. Never rewrite an old decision; supersede it with a new entry that points back.
- **Risk realized or mitigated** → update Risks table's `Last reviewed` and `Mitigation` columns.
- **Question answered** → move from Open questions to either Decision log (if it changed strategy) or a closed-questions appendix.
- **Benchmark lands** → cross-reference from Validation gates row. If gate flips green, update G-status; if flips red, write a Risk entry for it.
- **External fact changes** (competitor launches X, Jito announces Y, agave releases Z) → update relevant Risks/Questions/Bets and date-stamp the change.

### Cadence
- **Weekly:** scan Open questions for ones that became answerable; scan Risks for ones that need re-review.
- **Per-milestone:** when a `M*` lands, check whether any Validation gates flipped and any Risks changed likelihood.
- **Per-customer-conversation:** capture surprising statements as Open questions or Risks — customer reality > our model.

### Anti-patterns (do NOT do)
- Do not edit prior decisions in place. Append.
- Do not delete obsolete questions; mark them closed with the answer.
- Do not let the Risk register grow unbounded — risks that haven't materialized in 6 months should be retired or merged.
- Do not write aspirational marketing prose here. This is internal. Replace any "industry-leading" / "best-in-class" with a measurable claim or delete the line.
- Do not move strategy decisions into memory or chat logs — they belong here so the next contributor (or future-you) reads them in one place.

### Cross-references

- Engineering plan (M0–M12 milestones, gates, file:line citations): `~/.claude/plans/he-intention-of-this-sparkling-puzzle.md`
- Stage status (living): `docs/stages.md`
- Architecture (data flow, threads, channels): `docs/architecture.md`
- Benchmarks (Tier 1/2/3 plan + results): `docs/benchmarks.md`
- Repo conventions and the wincode pin discipline: `CLAUDE.md`
- Agave reference docs (outside repo): `~/Projects/SolanaValidators/agave/{gossip_to_accounts_pipeline,shred_ingestion_pipeline}.md`
