# RAM-only gossip evidence retirement

Parent: `a5769c786ac289a782082e81ac42f92b3ebc80c8`.
Branch: `night/evidence-retirement`.

Final source/pin and raw-log hashes: [`SHA256SUMS`](SHA256SUMS), checked from
the repository root with `shasum -a 256 -c docs/reports/2026-09-13-evidence-retirement/SHA256SUMS`.

## Outcome and scope

Replace only `FrozenBanks::retire`'s gossip deduplication/charge-map full scan
with guarded `BTreeMap::extract_if(..(root, Hash::default(), Pubkey::default()),
|_, _| true).for_each(drop)`. This retains **every slot >= root**, including all
hash/voter siblings at the root. Reservations move out and drop normally; an
external cloned lease remains charged until its last owner drops.

The local full scan is avoidable and costs milliseconds at the larger fixtures.
This does **not** establish a replay bottleneck, dominant commitment lock, live
catch-up gain, or historical cause. The operator-supplied P1 profile placed vote
paths at about 2.2% CPU and did not identify dominant lock ownership. Empty-map
costs are negligible; the candidate's partial-expiry medians are sub-millisecond.
There was no host access or storage experiment. All benchmark data structures
are RAM-only; Cargo logs and raw timing output are the local evidence artifacts.

Parent verification: `git rev-parse a5769c` and `git show --no-patch --format=fuller`
identified the requested merge, with parents `001daee` and `ddfc803`. Created the
new worktree `prototype-night-evidence-retirement` directly from this commit.
Other worktrees contained operator work and were not edited.

## Native reuse and implementation decision

Cargo.toml/Cargo.lock pin Agave `930d26acab1139e5bc0a8535298e15946fc772ca`.
Verified that exact Cargo checkout HEAD and read
`runtime/src/consensus/unfrozen_gossip_verified_vote_hashes.rs`: native
`set_root` already assigns `votes_per_slot.split_off(&new_root)`, retaining the
inclusive slot boundary. Its value is `HashMap<Hash, Vec<Pubkey>>`; BM's value is
an exact `(Slot, Hash, Pubkey)` deduplication lease. Native still owns its cache,
BM still owns its admission budget. There is no genuine shared generic helper
to extract from the existing single-line native implementation. No pins or
native source changed.

The first candidate adapted native `split_off` directly, guarded by the first
key to avoid allocation when no entry expires. Local source inspection then
found an important complexity caveat in this toolchain's
`alloc/src/collections/btree/split.rs::calc_split_length`: it counts one result
tree selected by height (the right tree on equal heights), potentially visiting
retained entries. Therefore this report does **not** claim `split_off` gives the
requested strict expired-prefix-only work bound.

The final candidate instead uses standard-library bounded range extraction
(stable since Rust 1.91). `map.rs::ExtractIfInner::next` checks the upper bound
before the predicate, removes with `remove_kv_tracking`, and preserves the next
leaf-edge cursor. Thus it neither scans nor recounts the retained suffix. The
initial search is logarithmic and sequential prefix traversal/removal is
amortized O(D), yielding O(log N + D) bookkeeping, with D expired entries.
Charge destruction still costs O(D). This complexity discussion concerns the
reviewed implementation, not a new standard-library API performance guarantee.
Repeated `pop_first` avoids allocation but repeats first-edge navigation for
each removed item. Range extraction keeps the cursor instead. This is a deliberate
deviation from the initially selected split primitive, preserving native boundary
semantics while keeping BM ownership and using existing standard-library code.

Ordering proof: pinned `solana-hash` 4.4.0 derives `Default`, `Ord` and
`PartialOrd` over `[u8; 32]`; `solana-pubkey` 4.2.0 reexports `Address` from
locked `solana-address` 2.6.1, which derives those traits over `[u8; 32]` too.
Tuple order is slot, hash bytes, voter bytes. Zero is the minimum of both byte
arrays, so the excluded upper bound `(root, zero, zero)` removes precisely
`slot < root`, even at root zero and `u64::MAX`.

## Reproduction and measurement contract

Local Apple M3 Max, 36 GiB physical RAM, `aarch64-apple-darwin`;
workspace `rustc 1.98.1 (48a229cea 2026-09-01)`, LLVM 22.1.8,
Cargo 1.98.1. The workspace uses the installed stable toolchain. An earlier
`rustc -Vv` from inside the Agave checkout reported its separate 1.96.1
toolchain; that was **not** the benchmark compiler.

```sh
cargo test -p bm-replay --release --locked gossip_retirement_exact_siblings_and_charge_leases
cargo test -p bm-replay --release --locked gossip_retirement_benchmark -- --ignored --nocapture --test-threads=1 > range-raw.log 2>&1
python3 docs/reports/2026-09-13-evidence-retirement/summarize.py range-raw.log
make gate
```

The ignored test is in `lib/replay/src/gossip_retirement_tests.rs`. It uses the
exact production map key and `RetainedCharge`, with independent 512-byte Gossip
reservations via the same `reserve_below_as` operation and 3/4 soft ceiling as
admission. A test-local 1-GiB budget prevents environment-dependent admission
refusals. Maximum charge is 201,326,592 bytes; this is accounting, **not RSS**.
Only one map exists at a time. Deterministic insertion order and keys cover 256
slots starting at 1024. Voter bytes encode the entry index; all keys are unique.
Fixture construction, independent exact key/count/owner-byte validation, output,
and final remaining-map destruction are outside each timing interval. Removed
entries' final Arc drops and budget atomics are **inside** retirement timings.
Maps are rebuilt, not cloned, so clone leases cannot suppress final-owner cost.

For each of 0, 50,000, 200,000 and 393,216 entries, each method processes 16 moving
roots on one map, repeated six times. Method order alternates forward/reverse
on successive rounds. No statistical outliers are removed, no warmup round is
discarded, and every raw per-root duration is retained. Only Cargo's final blank
line was trimmed from each timing log for Git whitespace checks. Three scenarios:

- **none:** roots 100..115, all below the fixture's first slot;
- **some:** roots 1025..1040, expiring 196 / 782 / 1536 entries per root for the
  three nonempty sizes (3136 / 12512 / 24576 entries over the sequence);
- **all:** roots 1280..1295; the first removes everything, later roots are empty.

A seventh untimed pass counts allocator calls/bytes on the benchmark thread.
The test-only global allocator delegates to System; counting is disabled in all
timing passes. Its TLS-disabled check remains on allocation/deallocation paths,
so these are instrumented test-binary timings, not an unmodified production
allocator profile. Predicted zero allocation is asserted for range and pop in
every case, and guarded split with no expiry. Split allocation is asserted <=16
calls / 16 KiB per root at these fixture sizes. All methods release every charge
after final destruction. No allocator purging, CPU pinning or machine isolation
was applied; background load/cache layout affect absolute timings.

## Absolute timings

Final four-method run: [`range-raw.log`](range-raw.log). Medians in **microseconds
per root**. None/some have 96 samples per cell (six rounds x 16 roots); all has
six first-root samples. Parent full scan is measured alongside alternatives in
the same binary. Later empty roots from the all scenario are excluded below.

| Entries | Expiry | retain | guarded split | pop_first | final range |
|---:|:---|---:|---:|---:|---:|
| 0 | none | 0.000 | 0.000 | 0.000 | 0.000 |
| 0 | some | 0.000 | 0.000 | 0.000 | 0.000 |
| 0 | all | 0.042 | 0.042 | 0.000 | 0.000 |
| 50,000 | none | 98.375 | 0.041 | 0.042 | 0.042 |
| 50,000 | some | 105.500 | 4.979 | 9.166 | 8.084 |
| 50,000 | all | 2259.250 | 1436.646 | 2382.667 | 2380.937 |
| 200,000 | none | 1875.333 | 0.209 | 0.250 | 0.250 |
| 200,000 | some | 2005.854 | 51.209 | 69.709 | 67.438 |
| 200,000 | all | 10581.812 | 6582.354 | 10924.438 | 10271.334 |
| 393,216 | none | 5204.396 | 0.333 | 0.375 | 0.333 |
| 393,216 | some | 5358.916 | 111.605 | 161.209 | 153.958 |
| 393,216 | all | 21438.126 | 14278.791 | 23626.438 | 21041.791 |

Zero durations reflect clock resolution (~42 ns), not zero execution cost.
Empty results are negligible. At 50k, the avoided full scan is only ~0.1 ms/root;
at 200k/393216 it is ~2/~5 ms/root in this run. All-expire range cost is roughly
unchanged from retain (and slightly worse at 50k); the benefit is avoiding work
on retained entries, not accelerating required destruction. Range costs an
extra ~42 microseconds versus split in the largest partial-expiry median, chosen
for zero allocation and no retained-side recount. This is not a replay speed claim.

For the largest fixture, observed retain/range ranges were 3.378–6.840 ms /
0–0.005 ms (none), 3.189–6.880 ms / 0.094–0.331 ms (some), and
19.746–21.654 ms / 20.450–22.455 ms (all). The summarizer prints all min/max values.

Allocator pass: retain/pop/range allocate **zero** in every measured retirement.
Partial expiry splits allocate 6 nodes / 5856 bytes per root at 50k and 200k,
7 nodes / 6848 bytes at 393216. At 393216, the 16 partial-expiry roots cause
28,654 frees / 4,691,744 bytes for range, retain and pop; split adds 112 allocations
and frees / 109,568 bytes. Full expiry frees 458,430 allocations / 75,035,424 bytes
for range, retain and pop; split adds 7 / 6848 bytes. These counters describe
allocator-requested sizes, not allocator size classes or RSS.

Exploratory evidence is also preserved: [`raw.log`](raw.log) is the original
three-method comparison before production replacement; [`candidate-raw.log`](candidate-raw.log)
is the guarded-split candidate with strengthened exact-key validation. The final
range run adds the fourth method. Across these runs, 393216-entry retain/no-expiry
medians varied 4.849 / 7.125 / 5.204 ms. Do not treat cross-run changes as a causal
performance result; the within-run alternation and raw distributions are the evidence.

## Correctness and validation

The production `FrozenBanks::retire` regression tests root 0, repeated root 10,
root 11 and `u64::MAX`, with multiple exact-hash siblings, voters, zero/minimum and
maximum byte keys, distinct reservation sizes, and cloned retired/retained leases.
After every root it checks the exact key set against the old slot predicate,
every charge size, total bytes and Gossip-owner bytes. It proves final-owner
release after the registry disappears. This passed before and after replacement.
The benchmark additionally checks every remaining key/charge and totals after
each of all moving roots for each method, plus allocation constraints.

Final **full local `make gate` passed**, including formatting, all-target check,
clippy with warnings denied, locked workspace release tests and release build:
[`gate-range.log`](gate-range.log). Replay: **455 passed, 3 ignored**, including
the new ignored benchmark (run explicitly and successfully separately). The
existing dependency future-incompatibility warning for proc-macro-error2 remains.

Validation history and failures are preserved:

- The first cold focused build hit the 120-second tool timeout; its rerun passed.
- [`gate.log`](gate.log): cold all-target check hit the 120-second tool timeout.
- [`gate-rerun.log`](gate-rerun.log): clippy rejected a complex benchmark method
  array type; factored out a test-local function-pointer alias.
- [`gate-final.log`](gate-final.log): complete passing guarded-split candidate gate.
- [`gate-range.log`](gate-range.log): complete passing final range-candidate gate.

The remaining live performance/lock/catch-up uncertainty is unchanged. The runtime
diff is confined to this BM-owned map's retirement operation; native caches and
required evidence retention rules keep their existing owners and semantics.
