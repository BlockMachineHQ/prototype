# Useful-Idle Compiled Retention

## Identity and Scope

Operator-approved local continuation on 2026-09-09. No host, store reuse,
running-executable or original-worktree operations occurred.

- bm base: `7d40d2931e701cc72f0914b01f52ba8f3089e783`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested candidate and has the base above as its parent.
- Agave remains `39bf2ac4a75417d6b72f68a732765ce090c1787c`; its public
  ProgramCacheEntry::retention_score is already sufficient for this slice.
- No dependency, pin, memory-cap or persistence-format changes.

This is Phase 4 Slice A: useful idle propagation and score-ranked admission.
It does not implement payload discovery beyond the immediate parent, revocable
residency, a content interner, or a shared mutable same-slot cache index.

## Policy and Safety

Eligible loaded code may propagate for up to eight slots since its last access,
plus the existing fresh-deployment case. Eight is bm's bounded optional residency
policy, not an Agave protocol constant. Propagation never refreshes access. Native
access/cost/frequency statistics determine retention_score; each score is read
once, sorted descending with ascending pubkey ties. The final vector is sorted
by pubkey for existing binary search.

The selected entry remains the exact latest native version, not an older loaded
entry from the flattened export. Closed, Unloaded and FailedVerification latest
versions block retention. Exact environment identity, future deployment rejection,
root/ancestry checks and frozen-parent bank/hash ownership remain unchanged.
Sibling/future statistics may influence residency, never visibility authority.
Native SVM per-batch eviction remains unchanged. No unsafe reload bypass exists.

Exact-parent pointer-identical entries reuse their wrapper and lifetime charge.
New payloads reserve under existing owner quotas and global publication headroom;
refusal remains optional cold execution. At the usual 8 GiB global limit, cache
payload/metadata subquotas remain 896/128 MiB, within that limit. Deselecting code
does not refund an older bank's live charge. New admission only benefits from
actual ownership release, not guessed reclaimable sizes.

The existing flattened tuple vector is reused for captured scores, with full
backing capacity explicitly charged as temporary metadata. Frozen output metadata
is charged after eligibility filtering. Temporary ownership releases after the
iterator is consumed, including through early-return cleanup. The native exporter
still allocates its vector before reservation: this is accounting, not a strict
pre-allocation/RSS bound. Output capacity remains charged even when payload refusals
leave fewer entries.

## Deterministic Workload

One ordinary test runs two 48-bank chains with a 32-bank ownership ring: alternating
program A / idle banks, and A/B/C rotation. One warmup and five measured samples
per pattern. Every retained execution is paired with a cold clone of its exact
parent whose optional compiled seed alone is cleared. Signing, entry generation,
comparisons and ring eviction are outside each timer. with_retained_parent through
replay, cache instrumentation, freeze/retention and restoration is timed. The
reported nanoseconds sum 48 separate bank intervals, not whole-test wall time or
compile-only time. Arm order alternates.

Fixed fixture inputs:

- Aligned noop_aligned.so, 2024 bytes, SHA-256
  `1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802`.
- Payer `F25s3DdjXdCxYBhh2z8FBusVEMT4b9bGNFVKJi3wFoF4`.
- Sink `2DYKaRPBeNM5WdW8rNsYEktjPrnd89Mm4Lzp3qonSzoj`.
- Programs `2HTciirCEfeJeikeHgCTXdfVe1zpoD3ackfU7DrPCL8S`,
  `2MNus2KCpxwXnp19iyXNpWSFtBD2UGjQBAL8AbtywfT9`,
  `2RJD1KnDRGEkvuFfAGrJ7PD28LRE9LRDjZznDywagzmr`.
- Anchor bank hash `44jTERt8vp4Mfx1zjHDZaGnbGkWTVtyDFhrR7PzmJfqm`.
- Two replay threads; aarch64 local execution, so no native x86 JIT measurement.

All samples agree on hashes, capitalization, payer/sink/program state, transfer
outcomes and canonical checkpoint restoration. Loads are newly observed loaded
executable entries, not a claimed JIT-compilation count. Reused payload and charge
identities are checked through their shared wrapper.

| Pattern | Invocations | Before misses/loads | Candidate misses/loads | Cold misses/loads | Shared payload/charge |
|---|---:|---:|---:|---:|---:|
| Alternating | 24 | 24 | 1 | 24 | 23 |
| A/B/C rotation | 48 | 48 | 3 | 48 | 45 |

Final hashes remain identical before/after and to cold controls:
alternating `27ka37HbSyWkkECfT3xAwBm9cShPCYZLwd6H87rZwqJJ`, rotating
`FzTgUUDGPHPzQJgZ7YGUycSCErwkUqBAmT65bJM9NvzS`.

Measured retained-arm sample totals (ns), excluding warmup:

| Pattern | Before samples 1-5 | Candidate samples 1-5 |
|---|---|---|
| Alternating | 18577706, 16313040, 16114253, 16504998, 15945122 | 16780083, 16314371, 16605709, 16542835, 16390335 |
| Rotation | 18118667, 18154499, 18561668, 18489254, 17901498 | 18671247, 18561208, 18618626, 18765003, 18901290 |

Medians are **16.313 -> 16.543 ms** and **18.154 -> 18.671 ms**: slightly higher,
not a measured speedup. The tiny interpreter/no-op workload demonstrates eliminated
loads, not useful mainnet working-set quality or x86 JIT savings. An earlier
baseline session had substantially noisier timings (roughly 184/245 ms medians),
also with every invocation loading; do not combine those timing windows into a
speedup claim.

## Benchmark Provenance Limit

The before command ran before policy/test edits, with only the baseline test and
include line added to the base. Cargo reused its existing release executable.
The original 369-line test source was read in-session but not separately archived
or hashed, and no executable hash was captured. Thus the logs establish matching
recorded inputs/results, not independently immutable before-source provenance.

Afterward the measured workload/timer construction remained unchanged according
to the editing session: candidate assertions were added after samples, an untimed
metadata-refusal probe after all samples, and two separate policy tests. The
whole test function is therefore not byte-identical before/after. Source review
confirmed current timer boundaries and matching logged identities, but could not
independently prove complete before-source identity. Timing claims remain limited
accordingly; current candidate versus cold-control equality is executable coverage.

Raw logs retained locally:

```text
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/cache-retention-slice-a-before.log
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/cache-retention-slice-a-after.log
```

## Validation

Commands ran in `/Users/aniket/Projects/BlockMachine/prototype-v0.1-agave-runtime-imports`:

```sh
cargo test -p bm-replay --release --locked program_cache_retention_repeat_workload_baseline -- --nocapture --test-threads=1
cargo test -p bm-replay --release --locked driver::tests::program_cache_retention_latest_version_barrier_overrides_future_stats -- --exact --nocapture --test-threads=1
cargo test -p bm-replay --release --locked --lib driver::tests::retained_compiled_cache_reuses_exact_parent_and_isolates_conflicting_upgrades -- --exact --test-threads=1
cargo test -p bm-replay --release --locked --lib observer_root::tests::compiled_cache_subquota_preserves_first_root_runway_and_hot_seed -- --exact --test-threads=1
make gate
git diff --check
```

The old immediate-idle-drop assertion is replaced with age-8 retention, age-9
expiry, late-use cold load and matching hash. All sibling upgrade/close/delay,
wrong-environment, forged-parent, pressure/panic and last-owner release assertions
remain. New policy tests use controlled native statistics to verify score ordering
against pubkey order, deterministic ties, pinned-byte non-refund, later new-hot
admission after real release, both metadata refusal points, and current latest
Closed/Unloaded/FailedVerification barriers even with future access stats and an
older loaded version still present.

The unchanged 40-bank real padded-ELF quota test reaches actual durable root 10
at its existing 160 MiB scaled global cap, with optional payload refusal and
required root runway intact. The ownership-ring benchmark alone is not a root
progress test.

Full gate passed twice, finally after explicit failed-verification barrier
coverage: **795 top-level tests**, including **415 replay**, formatting,
all-target check, warnings-denied Clippy and release build. No test failures,
ignored tests, snapshot flakes or retry. Two child subprocess result lines are
excluded. Native pin unchanged. Source review found no introduced correctness or
lifetime-accounting defects and did not rerun the gate. The existing
proc-macro-error2 future-compatibility warning remains nonfatal.

Baseline fixture development corrected a ring element type, pattern block-ID
collision and Clippy issue; the initial 120-second release build timeout was
retried. Full-gate log:
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/gate-cache-retention-7d40d293-20260909-final-failedverification.log`.

## Remaining Work

Older-bank pins can still occupy quota with code unavailable to a new child after
its immediate parent omits/unloads it. This change prevents short-gap loss going
forward; it does not rediscover such payloads. Longer one-shot retention may delay
release and worsen saturated new-hot admission. All suitable victims may remain
pinned; logical eviction must never be treated as a byte refund.

Wider reuse needs independent exact-content/loader/environment authorization and
close/upgrade barriers, preferably a narrow native loader boundary, not a global
slot-keyed mutable cache. Revocable residency, transient compilation memory,
working-set adaptation and actual x86/live throughput still require proof. The
at-tip and 48-hour gates, transaction-level scheduling and remaining correctness/
operational work remain open. A1 was neither inspected nor modified.
