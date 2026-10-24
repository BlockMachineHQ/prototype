# v0.1 research release preparation

This document records publication preparation, not a new runtime acceptance run.
The `bm-open` documentation branch starts from `v0.1` at `a1f96be`.

## Release summary

**BM: A focused replayer** explores fast snapshot bootstrap, constrained-memory
account storage, concurrent shred spooling, and bank-facing fanout. The release
publishes the implementation together with its pre-Alpenglow mainnet experiments,
including unsuccessful approaches and unresolved questions.

Start with the [README](../README.md) and [findings index](reports/README.md).
Recent verified bootstrap, multi-fork catch-up, tip tracking and writeback
experiments lead the narrative. Earlier confirmation-gated results remain dated
historical evidence. Resource limits describe selected allocation populations,
not guaranteed whole-process requirements.

## Publication items

- MIT applies to BM-owned work; review [third-party provenance](../THIRD_PARTY_NOTICES.md)
  and resolve any remaining attribution items before publication.
- The configured origin is `https://github.com/BlockMachineHQ/prototype`.
  Confirm this is the intended public release URL before tagging.
- Confirm the copyright attribution and desired launch credits.
- Select the Git-history publication scope and review the included operator
  configuration, historical report artifacts and external-evidence references.
- Demonstrate the [documented build](development/local.md) in a clean Linux
  environment. Existing host gates are historical evidence, not a fresh-clone
  reproduction of this documentation branch.

The pinned Agave commit
`81df517003e157faf79b712424ba2c58550f4fd6` was accessible without authentication
through GitHub's commit API on October 24, 2026. This establishes public commit
visibility, not a completed clean dependency fetch/build.

## Documentation validation

October 24 preparation checks:

- All 153 Markdown reports are reachable from the report index.
- Local Markdown targets and referenced heading anchors were checked across the
  changed/new documentation.
- `cargo fmt --all --check` passed.
- `cargo metadata --no-deps --locked --offline --format-version 1` parsed all
  12 workspace packages and their MIT or mixed MIT/Apache-2.0 declarations.
- A clean Linux build was not run: the installed Docker client could not connect
  to its local daemon. This is an environment blocker, not a build result.

These checks do not execute replay or establish new performance evidence.

## Announcement draft

Rewrite in the author's own voice and insert the final release URL before posting.

### Opening

> How small can a Solana replayer get?
>
> That question became BM: a focused replayer.
>
> We're open-sourcing the code and findings from our pre-Alpenglow mainnet experiments: fast bootstrap, low-memory storage, shred spooling, and custom fanout.
>
> [release link]

### Technical follow-up

1. **Bootstrap.** Parallel downloads, streaming extraction, and early manifest
   capture overlap startup work. Recent runs reached verified bootstrap in about
   20 minutes. The reports distinguish that milestone from reaching the live tip.
   [Evidence](reports/2026-09-13-fresh-replay/README.md).
2. **bm-store.** Sharded indices and a single-version rooted backing store keep
   storage focused on replay; retained forks sit above it. RAM-first experiments
   exposed both repeated-write savings and cold-pressure costs.
   [Findings](reports/2026-09-22-ram-first-store-experiment.md).
   The separate `v0.1-gpa` branch explores indexed account enumeration.
3. **bm-spool.** Collect incoming shreds while the snapshot is still loading,
   retain the frontier, and hand the buffered stream into replay. The reports
   include the handoff bugs and repair lessons.
   [Findings](reports/2026-09-07-spool-floor-fix.md).
4. **bm-fanout.** Bank-facing interfaces separate replayed state from serving.
   Build different read interfaces over that boundary; the included RPC and
   streaming implementations show the approach and its current limits.
   [Interfaces](serving.md).
5. **The research is part of the release.** Successful runs, negative results,
   profiles, and agent-assisted investigation records are available alongside
   the code. [All findings](reports/README.md).

The motivating use cases are separate read layers for validator operators,
local state for shred subscribers, and custom fanout for infrastructure builders.
The release does not establish production acceptance for those deployments.
