# Branch archive — October 10, 2026

Operator-approved cleanup after promotion baseline
`0bb9dabec5b1bc7598a6be0a01e421136839e908`. Ref inventory was refreshed from
origin; no open pull requests were present. Published and verified 34 annotated
archive tags before removing 34 local and 30 remote branches. Both pushes
(archive publication and remote deletion) were atomic. No deletion exceptions.

## Retained branches

| Branch | Result |
|---|---|
| `main` | Local/remote `1c1bb4ae814bc6e2c7f0d12678dae9aa76864921`; remains GitHub default |
| `v0.1` | Promotion baseline above, followed by this cleanup documentation |
| `bm-agave-boundary` | Remote fast-forwarded from `959623a955aa2489e990f09fc6f5d69c9830496a` to local `630b4f85e9a8e023604370346fe31d2feea00bc9` |
| `v0.1-gpa` | Local `494336c487d786f652a48b1f76e17f8e80b79907`, remote `fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e`; both preserved, no reconciliation |

## Published archive manifest

Every tag below has prefix `archive/2026-10-10/`. Except GPA, corresponding
branch names were deleted. For unsuffixed entries, the tag suffix is the original
branch name; `local and remote` means both original tips were identical.
`/local` and `/remote` distinguish divergent tips of the same original branch.
Each remote annotated tag's peeled commit was checked against this inventory.

| Tag suffix | Original source | Commit SHA |
|---|---|---|
| `0.1-replay-perf-catchup` | local and remote | `84a8757c3a3dafdab3e89d3fb621266db016b6bf` |
| `backup/v0.1-gpa-before-runtime-imports-20260910` | local | `36555566a1956750bc88271891c31e55e852dd4f` |
| `bm-base-direct-io` | local and remote | `6363ee98cb826d84d0f0f6a600e06fd5077ea2a1` |
| `bm-native-driver-cutover` | local and remote | `cd1795bccffea93a3c6b189b21f7bcd994d668e1` |
| `bm-replay-root-cost-experiment` | local and remote | `4f1f62e9cdd61b9bf44efb753bbef50627db35a3` |
| `bm-replay-storage-integration` | local and remote | `64731171fa615777ec7bace273a0477c2c78f19f` |
| `bm-storage-independent-replay` | local and remote | `fa69331d5d027ffc72be2cd14545685d3bcd9bf1` |
| `bm-storage-uring` | local | `b1f5c9dd243cde393d475e2d32f3bb2df33d77de` |
| `experiment/confirmation-first-slots` | local and remote | `a30e1e189ab6848d4261ea8d4362ce6ed4ab0c10` |
| `experiment/incremental-replay` | local and remote | `d7a2a00f250cb4035f54d089235532720274c4f1` |
| `experiment/replay-session-extraction` | local and remote | `b1e16d982341f9ec1e5c2cd48f7f8a35fed20fbc` |
| `night/evidence-retirement` | local and remote | `cad7eccb729492b5b0cdeafb7e8a61acaa98754b` |
| `night/oracle-late-evidence` | local and remote | `2688966acca69a4c793e6466580478f45891fa6e` |
| `night/replay-frontier-fix` | local and remote | `ddfc80335fc2ddd7f5c3f4033112e2ee0856297d` |
| `night/replay-integration` | local and remote | `fa1620fbb51485a5145cdd15cb9ead914b10c947` |
| `night/replay-native-imports` | local and remote | `2bad2caf4597a8c17ea3d217e79d164f7c6aaf68` |
| `night/replay-profiling-tools` | local and remote | `fe78ba333f0b06091f70c425ee18c59754df6f73` |
| `night/replay-summary` | local and remote | `78d25038786d649f9b07e13c388b5202c79b07e1` |
| `night/replay-verification-import` | local and remote | `9150ab530d083439683383f82e8f32825b1b0f25` |
| `night/replay-wait-attribution` | local and remote | `28808c40e42e35398127aef6d905e037d424421a` |
| `night/yellowstone-reference` | local and remote | `6c0e86e1819f74e0de675207041610044d29325d` |
| `v0.1-agave-runtime-imports` | local and remote | `eab78824eb6108caad4582ee0c34fc78bb68b1a7` |
| `v0.1-capacity-bench` | local and remote | `6939abd242b6be757bed1a5c4d3a83c1616c7180` |
| `v0.1-fanout/local` | local | `28e153241fbf3b27d2c34ada9c4afe1ef63e24ec` |
| `v0.1-fanout/remote` | remote | `a8f18b45e960e28468fc312a03cccc2848d2c7a0` |
| `v0.1-fanout-bench` | local and remote | `512862e9d1c9d21848c0415d24c2a9b34625e3a9` |
| `v0.1-gpa/local` | local | `494336c487d786f652a48b1f76e17f8e80b79907` |
| `v0.1-gpa/remote` | remote | `fb8a25e1c70ebc2af6d4dfb63aa9a5e8be87e07e` |
| `v0.1-gpa-fresh-seed` | local and remote | `96edd6d53eb98be3d533dc0aa41c8808fbe44e61` |
| `v0.1-metrics` | local and remote | `1628e03814fac0509698fb4342ed38ee520d50df` |
| `v0.1-observer-cutover` | local and remote | `eb3e388aa6592214539bed7e53d62606bc53e094` |
| `v0.1-replay-perf` | local and remote | `f48f4157ce0a08d84ab213cf422ffb80adc4021c` |
| `v0.1-space-replay` | local | `d964567d7b839df5a86f9a7a761dc0d61cbddd44` |
| `v0.1-spec-replay` | local and remote | `5d035520b61564c48cda94a545fd94948eefeab2` |

## Redundant branches removed without new tags

Every listed tip was verified as an ancestor of the promotion baseline.

| Branch | Local tip | Remote tip |
|---|---|---|
| `bm-store-audit` | `0bb9dabec5b1bc7598a6be0a01e421136839e908` | same |
| `experiment/repair-live-intake` | `4ba1d60207b50ed8b0c809f0d2bf54864b52c752` | `3abef09b2ccf7f5458fc6b70889456cdf33ff28d` |
| `v0.1-bm-store` | `1c1bb4ae814bc6e2c7f0d12678dae9aa76864921` | absent |

## Worktree preservation

Both sibling worktrees were detached at their original, archived commits:

- `/Users/aniket/Projects/BlockMachine/prototype-confirmation-first`: `a30e1e1`, clean.
- `/Users/aniket/Projects/BlockMachine/prototype-incremental-replay`: `d7a2a00`.
  Modified `STATUS.md` and `CHANGELOG.md`, plus untracked
  `docs/reports/2026-10-01-a1-multiday-profile-review.md`, remain in place.

Before/after porcelain status, staged/unstaged binary diffs and untracked-file
blob hashes matched. Directories were not removed.

## Existing archive tags

Preserved these tag object identities locally and on origin:

| Tag | Object SHA |
|---|---|
| `archive/pre-v0.1-fanout-legacy` | `7982646faf16bae972c1bb6a44aff76523391d13` |
| `archive/wip-frontier-terminal` | `30fbf843c6890cdc47cc140105a60f9bc2760d8a` |
| `archive/wip-mod` | `7354f139b704c2ba05026f207793a64bc38d5554` |
| `archive/wip-wire` | `4dee79933a6d251c5596364c5be21a189106e3ca` |

## Recovery

For example, restore an archived branch with:

```sh
git switch -c restore/bm-native-driver-cutover archive/2026-10-10/bm-native-driver-cutover
```

This operation changed Git refs and documentation only. It adds no runtime
validation or replay acceptance claim.
