# Applied-root vote frontier correction — 2026-09-13

## Scope and finding

Local branch `night/replay-frontier-fix`, based on verified
`7e0679de99391b611533f61cf8c24039ea894aaf`, in
`/Users/aniket/Projects/BlockMachine/prototype-night-frontier`.
No host work. Agave remains `930d26acab1139e5bc0a8535298e15946fc772ca`.

The requested A1 report was absent from `prototype-night-integration`; the
read-only input was instead
`prototype-storage-independent-replay/docs/reports/2026-09-13-a1-transition/README.md`
(relative to the BlockMachine parent). Its admission-boundary section describes
the snapshot+8192 horizon and continued listener intake. That observational
report was not copied or modified. Historical performance causality is not
established by this correction.

**A real frontier-update bug is independently reproduced.** In the live feed,
`note_frozen_and_sync` calls `note_frozen`, while successful
`apply_cluster_roots_with_pool` calls `note_applied_root`. Neither advanced
`committed_frontier` at the base revision. `ReplayHarness::replay` called
`note_committed`, but the live retained-bank path did not. Thus the tracker's
unfrozen future admission ceiling stayed at the bootstrap slot plus 8192 even
while roots advanced. Listener `apply_votes` forwards only counted, uncapped,
exactly-once votes; rejection here suppresses that downstream forwarding.

## Pinned source and contract decision

Reviewed Cargo manifest/lock identity and the matching Cargo checkout
`~/.cargo/git/checkouts/agave-1f7b66ec7d5892f3/930d26a`; Git HEAD equals the full
pin. Relevant `core/src/cluster_info_vote_listener.rs` behavior:

- Lines 162–172, 631–644: retirement follows the current root bank.
- Lines 740–770: reject votes at/below root, resolve exact epoch stakes, tally,
  then forward new positive-stake gossip votes.
- Lines 65, 828–834: gossip future bound is current root+50,000.

BM intentionally has an additional bounded committed-frontier horizon and
admits evidence at exactly its applied floor. Those local restrictions remain.
Neither Agave nor BM's documented `note_committed` contract requires a
bootstrap-fixed lifetime ceiling. A successfully applied bank is necessarily
committed progress; a speculative freeze alone is not.

## Exact correction

`CommitmentTracker::note_applied_root(root)` now first assigns:

```rust
self.committed_frontier = self.committed_frontier.max(root);
```

The existing applied-floor update and retirement then run unchanged. The live
caller remains after authorized durable root application, publications,
retirement and successful descendant rebasing, under the same tracker mutex.
No update is moved ahead of a fallible root operation. Lower notifications
cannot rewind either frontier; compatibility callers already committed ahead
retain that higher frontier. No skipped bank is inferred frozen.

The existing finalized accessor also now clamps to actual committed root
progress, rather than a stale bootstrap frontier. Production finalized bank
publication still follows its separately authenticated supermajority path.
No dependency, checkpoint format, threshold, byte quota, entry cap, forwarding
cap or gossip-channel bound changes. The inaccurate listener comment claiming
no replay-distance gate is corrected by pointing to the tracker admission owner.

## Deterministic proof

`observer_root::tests::applied_roots_keep_unfrozen_vote_admission_moving_past_bootstrap_horizon`
shares the established rolling-root fixture, including real Merkle shreds,
`run_speculative_step`, SVM vote transactions, tower selection and the production
root coordinator. It starts at slot 1, exercises the existing contiguous
rolling-root/reader-release checks through slot 190, then executes 34 children
with 256-slot spacing and actual vote-account roots. This advances the applied
root past 8193 without fabricating a tracker watermark. The epoch is enlarged
to 32768 to keep the test about the frontier, not epoch installation.

An unfrozen next-slot vote must reach the tally, cross with the fixture's real
100% stake, and remain pending rather than inventing a frozen bank. This is
greater than 8192 slots of root advancement, not 8192 contiguous root writes.
The signed gossip network/parser path is not replayed; its production tracker
admission seam is used directly after real feed/root execution.

Before the production change, the new test failed deterministically at:

```text
unfrozen vote beyond bootstrap ceiling must reach tally
0 passed; 1 failed; 454 filtered out; finished in 1.97s
```

After the one-line update, the same regression passes. Additional
`applied_frontier_preserves_vote_bounds_and_root_evidence_lifetime` covers
freeze-only non-advancement, inclusive upper bound, upper+1 and below-floor
rejection, duplicate deduplication, boundary evidence retention/release,
monotonicity and an already-higher compatibility commit frontier.

## Validation

No local Cargo/rustc/gate process was present before target reuse. Commands ran
from this worktree with
`CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-night-native/target`:

1. `cargo test -p bm-replay --release --locked applied_roots_keep_unfrozen_vote_admission_moving_past_bootstrap_horizon -- --nocapture`
   — negative control failed as above before the production update.
2. `cargo test -p bm-replay --release --locked applied_ -- --nocapture`
   — 3 passed, including both new regressions; 1.85s test time.
3. `make gate` — first call reached tests but the tool's 200s total timeout
   terminated it. No compiler/test process remained on inspection.
4. `make gate` with 600s tool timeout — **passed**: formatting, locked workspace
   all-target check, Clippy with warnings denied, release workspace tests and
   release workspace build. Replay **454 passed, 2 ignored** (50.87s); bm
   **58 passed, 1 ignored**. Source provenance and listener forwarding/future-bound
   tests also passed. Existing dependency future-compatibility notice remains.

Full successful local tool transcript:
`/Users/aniket/.local/share/opencode/tool-output/tool_09859c60d001EGHbGQhpftwwo3`.

## Remaining risks and acceptance

Restoring sustained admission can retain and process more legitimate future
votes than the broken post-ceiling path. Existing caps still bind; live cost,
RSS, optional-intake pressure and catch-up headroom require fresh measurement.
The 8192-slot local horizon can still exclude live-tip evidence during larger
lag. This patch does not recover previously discarded votes or establish oracle
coverage, whole-protocol parity, historical slowdown attribution or sustained
performance acceptance. No new rejection metric was needed for the deterministic
proof; exact historical lower/upper rejection counts remain unavailable.
