# Tier 3: ancestry, legacy surfaces and diagnostic behavior

## Scope and baseline

Operator requested: commit/push the validated audit work and complete Tier 3.
Tier 1+2 was committed and pushed as `2b3aef8df92295f084e6ef5191c72e2faebf4bf3`.
This follow-up is relative to that revision and closes the deferred decisions in
[the original audit](2026-09-11-lib-honesty-audit.md). That report remains historical
evidence; its deferred list is superseded by the dispositions below.

Three implementation agents owned disjoint replay, tools/bridge and shred files;
an independent reviewer checked the behavioral diff. Pinned comparison source:
`f03c7c3521c2fea0ca44507739ad7b1bf0afd374`, verified against Cargo.toml/Cargo.lock
and the Cargo git checkout. Dependency pins, checkpoint schemas, resource caps,
stake thresholds and native consensus bodies are unchanged. No host rollout or
soak was performed; source parity is not a throughput claim.

## Completed dispositions

### 1. Conflicting slot-parent hints fail closed

`ForkAncestry` previously overwrote a slot's parent with the last completion,
making program-cache ancestry answers depend on sibling arrival order.
`parents` now stores one `Option<Slot>` per slot: a conflicting observation sets
`None`, which remains ambiguous until root pruning. Neither first nor last
arrival is selected as authoritative. Queries involving or traversing ambiguous
edges return `Unknown`; the private-cache strict guard faults rather than
allowing guessed deployment visibility.

Exact retained execution still constructs its private graph from the selected
frozen parent's ancestry and anchor, not the shared completion inventory. This
is bm's conservative adaptation of the pinned slot-only `ForkGraph` interface;
native `BankForks::relationship` and program-cache visibility use were inspected.
It does not make the shared graph a block-version database. The representation
remains one entry per slot but `Option<Slot>` increases each value's size.

Regression evidence: conflicting parent arrival order, sticky ambiguity,
reverse/equal queries, strict private failure and root pruning; retained
two-generation replay and real native program rediscovery with a poisoned shared
graph still follow the exact private parent.

### 2. Production legacy delta ownership eliminated

`slot_write_delta` storage, construction, population, reset and
`take_slot_write_delta` are `cfg(test)` only. Production no longer retains the
legacy canonical stash. Unit tests retain an explicit adapter for canonical
fold assertions; cross-crate production publication remains through frozen
`accounts.root_delta()` and `commit_observer_bank`.

The production coordinator regression verifies an account event while the
test-only canonical stash is empty. No RAM reduction is quantified: payload
sharing and execution mode made the original “doubles RAM” claim too strong.

### 3. Unused surfaces removed; required harness seams retained explicitly

- Removed `publish_cluster_finalized` and its export. The live applied-root
  publisher remains the serving authority.
- Removed discarded `legacy_stake_weights` arguments and computation from
  main/feed. Historical Oracle v1 restoration/fingerprint checks remain in the
  actual codec and harness readers; no wire compatibility is silently relaxed.
- Removed unused returned `ReplayInit.clock`; the total-stake return value used
  only by boundary tests is test-gated.
- Test-gated scratch constructors/inventory helpers that have only in-crate
  test callers. The standalone switch-threshold fixture in parity is private
  and test-gated; mechanically checked production comparisons remain intact.
- **Retained `ReplayDriver::promote_scratch` deliberately:** the binary's boundary
  parity harness calls it through a dependency compiled without replay's
  `cfg(test)`. It remains authority-fenced and documented as a compatibility/
  cross-crate harness seam, not live root routing.
- **Retained `ShredWindow::insert_repair_payload` deliberately:** replay tests
  consume it across a crate boundary. Documentation now requires an already
  authenticated bare data shred and states it does not authenticate nonce,
  peer/signature or preserve request generation. Production still consumes the
  generation-bearing repair envelope. A regression verifies admission,
  completion/deduplication and retirement refusal.
- Removed legacy mutable bridge `AccountReader`, `install_accounts`,
  `Bridge::account` and its OnceLock after a full workspace consumer check.
  Immutable `BankAccountReader`, published pins, streams and RPC remain.
  Error propagation is tested through published pins at all three commitments.

These are closed API decisions, not claims that every public test seam should
be removed or that external consumers outside this repository were checked.

### 4. `bm-carve --packets` now works

The CLI now calls `carve_file_opts` with the requested `keep_packets` value.
Default summaries keep packets empty; `--packets` retains every parsed datagram,
including duplicates, with payloads/timestamps/endpoints. Summary statistics are
unchanged between modes. The option has no silent truncation/new cap; its
payload and JSON memory growth is explicit. Default streaming still retains
distinct peer/digest sets, so it is not advertised as constant total memory.

Binary regressions cover both modes, equivalent summaries, missing inputs,
invalid/truncated headers/link types and existing oversized-record refusal.

### 5. Rooted mismatch taxonomy is typed and population-correct

Both selected-lineage `EvidenceError::Mismatch` and persistent Oracle
`Reconcile::Mismatch` produce
`RootWriteError::BankHashMismatch { slot, computed, cluster }`, mapped to
`bm_fatal{reason="bank_hash_mismatch"}`. Other root-write failures remain
`observer_root_write`; no string matching is used.

**Ordering is preserved.** Selected-lineage proof remains before writes.
Persistent Oracle reconciliation remains after account submission, flush and
adoption/epoch publication, as at `2b3aef8`. An initial implementation moved it
before submission; independent review identified the unnecessary change in
storage/adoption failure precedence, and it was reverted along with its
pre-adoption epoch-context helper. `oracle.rs` has no final diff.

`bm_bankhash_mismatched_total` remains a persistent Oracle accounting counter.
A persistent mismatch publishes its absolute count before returning the fatal
error. Pre-write evidence-proof mismatches do not enter that counter because
they belong to a different computed-bank population; the fatal gauge catches
both. The dashboard states the distinction.

The existing real-bank capture-corruption regression now checks typed fields,
fatal reason, no persistent-counter pollution and unchanged pre-write durable
state. A separate inconsistent-pending-Oracle fixture checks typed post-adoption
failure: drained accounts are not claimed rolled back, a reusable checkpoint is
refused, writer reuse is terminal, and dirty reopen requires a fresh snapshot.

### 6. Runtime settings and acquisition semantics resolved

- **Turbine coalescing aligned 1 ms → 5 ms** with pinned
  `core/src/shred_fetch_stage.rs::ShredFetchStage::packet_modifier`. The prior
  1 ms was introduced with a false parity claim; no measured requirement for it
  was found. This changes delivery batching/latency; performance is unmeasured.
- **Read-cache eviction polling retained at 100 ms.** It is a documented
  non-protocol bm adaptation, with separate sharding/sampling/termination behavior
  from the native 10 ms condvar wait. Source similarity alone does not justify a
  new eviction/load tradeoff. The Tier1+2 occupancy gauge supplies context; worker
  liveness and actual overhead remain separate operational questions.
- **Removed unreachable FEC size-learning state.** Admission requires fixed
  32-data/32-coding erasure configuration; `num_data` was always `Some(32)`.
  Removed that field and dead header-learning helpers/branches, retaining native
  wire admission and historical recovery filters. New primary/sibling fixtures
  refuse non32 coding counts, check distinct-input thresholds and recover exact
  entries after 1 data +31 coding shreds.
- **Removed fabricated download100 on local/reuse.** One-hot
  `bm_snapshot_acquisition{mode="network|local_archive|reuse"}` describes the
  selected path. Local/reuse have no download progress. Network selection is
  not success; existing progress reflects only actual downloads. Tests verify
  absent progress for skipped paths and no common-ready overwrite of partial
  network progress.
- Dashboard **v22** adds an acquisition-path stat beside actual download
  progress and updates mismatch semantics. It does not convert mode to percent.
- Tip HELP now describes the actual per-sample advance cap, first-sample bypass,
  retained publication when unsupported, and support statistics for the
  unclamped candidate. No estimator behavior changed.

## Verification and limitations

Targeted release/locked checks passed:

- Six ForkAncestry tests.
- Persistent mismatch and existing injected evidence mismatch tests (one each).
- Four carve integration/CLI tests.
- New fixed-FEC primary/sibling regression.

**Full local `make gate` passed**: formatting, locked all-target workspace check,
Clippy with warnings denied, release workspace tests and release build. Replay:
461 passed,2 ignored manual tests. Shred:100 passed. Snapshot:55 plus16
status-cache integration tests. Bridge, carve, parity/provenance, binary/boundary,
RPC and stream suites also passed.

During validation, an omitted `Slot` import caused one compile failure. Legacy
argument cleanup then exposed unused returned init fields; Clippy rejected these
until they were removed/test-gated. All were corrected before the successful
gate. An obsolete targeted filter matched zero tests; it was replaced with the
actual renamed mismatch tests, which passed. Existing dependency future-Rust
warnings and expected injected panic output did not fail the gate.

After gate, unrelated formatting churn in the included program-cache retention
test file was reverted, preserving the two substantive ancestry assertions.
The final formatting/diff check validates this narrowed patch; no behavior
changed in that cleanup. Dashboard JSON/ID/layout checks passed. Live Grafana
rendering, receiver batching performance, instrumentation overhead, and sustained
mainnet/independent parity acceptance remain unmeasured. Closing the audit's
Tier3 decisions does not close those product acceptance gates.
