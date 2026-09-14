# Consensus dependency boundary

`Cargo.toml` and `Cargo.lock` own dependency identity. `SOURCE_MANIFEST.txt`
records the selected Agave source paths and blob identities, including historical
origin records. `tests/source_provenance.rs` checks those against the actual
locked Cargo checkout; it also verifies runtime/core sharing and HSF delegation.

## Native replay cutover

Production `bm-replay` depends on pinned `solana-core` for its production Tower,
fork selection, progress, vote-listener confirmation and duplicate-verifier
helpers. The former BM shadow selector, adapted Tower selection, SVM-direct
engine and separate executed-vote oracle are removed. Native local Tower roots
and native commitment roots have distinct roles; the old higher-of root policy
is retired. Storage, exact lifetime coordination, ingress and fanout remain BM
responsibilities.

This intentionally accepts **solana-core's build dependency graph**, including
its validator/network-related transitive crates. Importing those helpers does
not instantiate a validator, vote sender, gossip service, repair service or any
new network listener. Runtime service creation remains executable-owned. The
unified scheduler is a separate explicitly configured execution dependency.
Local compilation is not Linux/live or small-machine resource acceptance.

## Parity harness

The historical `vendored` module path now contains only reexports from
`solana_runtime::consensus`: HSF, tree diff, Tower vote state, vote stake tracker,
latest frozen-bank votes and unfrozen gossip votes. There are no local consensus
algorithm bodies. `stake_table` is a fixture projection used by synthetic HSF
tests, not the production replay stake authority.

The old adapted-Tower switch-proof tests and body-comparison test are removed
with that implementation. Native runtime public-contract/HSF fixtures, vote
tally differential tests, source provenance and transition evidence remain.
Upstream unit tests are not implicitly run by BM's gate.

The capture decoder continues to use `solana-gossip/conformance` for private
Protocol/CRDS decoding. Its existing `protosol`/`prost` dependency cost and
workspace-wide feature unification are independent of the production consensus
cutover. Transition comparison and capture decoding are diagnostic harnesses,
not alternate runtime consensus paths.
