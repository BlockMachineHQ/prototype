# GPA runtime-imports rebase and D1 gate — 2026-09-10

## Revision and scope

- Original GPA head: `36555566a1956750bc88271891c31e55e852dd4f`.
- Backup ref: `backup/v0.1-gpa-before-runtime-imports-20260910`.
- Final rebase base: `5a227848e7bbcbc1d213ee297b73c410603a80be`
  (`v0.1-agave-runtime-imports`). The target advanced from `58ce2e2` during the
  task; its append-vec-major verification fix was included before D1 validation.
- Tested combined revision: `0926d4751ab06554fc8843137f72944d37484363`.
- The operator requested the rebase and subsequently approved D1 read-only
  preflight, source transfer to an isolated `/home/bm` checkout, and `make gate`.
  Existing runtime stores were excluded. No origin branch was pushed.

The old fanout tip `a882d17` and target ancestor `28e1532` had identical product
trees; their only tree difference was the GPA design document. The three GPA
design commits were retained while the duplicated fanout commits were excluded.
The previous spec-replay merge's ancestors already existed on the target. Its
follow-up `59c4984` would duplicate commitment construction and revert the newer
bank-based stream fixture, so it was skipped. All GPA-specific feature commits
were retained, with conflict resolutions and a final integration fix.

## Integration and local validation

Conflict resolution preserved current snapshot identity/status-cache/account-image
verification, bank-pinned account RPCs, mandatory stakes-cache initialization,
dynamic fee state, and the target's replay machinery. GPA retains schema v11,
configured owner indexes, merge-time construction, durable owner traversal,
fresh empty-delta scan skipping, and its bounded blocking RPC lane. GPA freshness
now compares the durable frontier with the processed diagnostic watermark; it
still refuses `withContext` and does not claim an immutable commitment bank.

The first local checks found old one-argument store/snapshot calls in newer test
fixtures, two removed legacy delta-walk calls in observer-root fixtures, the
renamed bridge watermark, and a missing indexed-owner setup in the dynamic-fee
resume fixture. These were adapted. An initial snapshot test build exceeded the
tool's 120-second timeout; subsequent full gates used a longer timeout. A Clippy
collapsible-if finding and formatting differences were corrected.

Full `make gate` passed after integration and again after including `5a22784`:
formatting, locked all-target check, strict Clippy, 835 top-level release tests
(435 replay), doc tests, and locked workspace release build. The replay panic
containment test also invokes two child-process tests; those are not counted
again in the 835 total. Cargo reports the existing dependency future-compatibility
notice for `proc-macro-error2`; it did not fail the gate.

History/tree review confirmed target ancestry, unchanged target `Cargo.toml` and
`Cargo.lock`, and byte-identical GPA owner-index/delta/appendvec/error code,
snapshot merge, RPC server, design document, and all six GPA reports relative to
the original GPA head. Documentation conflicts retained current target state and
historical GPA evidence; duplicate entries introduced during replay were removed.

## D1 execution

Preflight identified `bm-eu-d1`, user `bm` (uid 1000), a clean existing checkout
at `/home/bm/prototype` on `v0.1-observer-cutover @ 4869d4c`, and no running
`bm`, Cargo, rustc, or make process. Existing tmux sessions were inspected. The
host had approximately 31 GiB RAM and 392 GiB free disk space.

Source was transferred as `/home/bm/gpa-runtime-imports-20260910.bundle`, then
loaded into an isolated shared-object clone:

```sh
git clone --shared --no-checkout /home/bm/prototype /home/bm/prototype-gpa-gate-20260910
git -C /home/bm/prototype-gpa-gate-20260910 fetch /home/bm/gpa-runtime-imports-20260910.bundle refs/heads/v0.1-gpa
git -C /home/bm/prototype-gpa-gate-20260910 checkout --detach 0926d4751ab06554fc8843137f72944d37484363
```

Tmux session `gpa-gate-0926d47` ran `make gate` from the isolated checkout through
a Bash `pipefail` pipeline with `tee /home/bm/gpa-gate-0926d47.log`.
`remain-on-exit` preserved the completed pane and exit status.

| Check | Outcome |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed; fresh build 4m10s |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | 835 top-level tests passed; zero failures |
| `cargo build --workspace --release --locked` | Passed |
| Tmux pipeline | Dead pane, exit 0; completed 2026-09-10 10:23:59 host time |

Evidence SHA-256:

- `/home/bm/gpa-gate-0926d47.log`:
  `76677f7b761e34a08556a4e4a57a30bbaf6e0a2a2f0149bf40d155a27cb4d4eb`
- `/home/bm/prototype-gpa-gate-20260910/target/release/bm`:
  `a859163f19be3abd6d3bf9ba516ef31276e4f1a8336f3dde47496c0a673d789b`

Final inspection found the isolated checkout clean at the tested revision, the
original checkout still clean at `4869d4c`, and no running `bm` process. The
isolated source/build artifacts, bundle, log, and completed tmux pane remain.
No live snapshot ingestion, replay, historical-store reuse, or runtime acceptance
was attempted. Documentation recording this event follows the tested revision.
