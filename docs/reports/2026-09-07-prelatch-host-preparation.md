# Pre-Latch Host Preparation

## Outcome

P1 and D1 preparation completed on 2026-09-07, with observations from
04:02:49Z through 04:11:09Z. Both hosts are idle for bm/build workloads and
have more than 600 GiB plus substantial disk headroom available. No candidate
deployment, branch switch, pull, gate, build, commit, push, or runtime restart
was performed. This is resource preparation, not a gate or replay acceptance.

| Final Observation | P1, 04:09:24Z | D1, 04:11:09Z |
|---|---:|---:|
| Disk available, bytes | 964,106,371,072 | 1,010,921,181,184 |
| Disk available, approximate GiB | 897.9 | 941.5 |
| Headroom above 600 GiB, approximate GiB | 297.9 | 341.5 |
| `/tmp` used, bytes | 95,145,984 | 1,909,080,064 |
| `/tmp` available, bytes | 16,731,693,056 | 14,917,763,072 |
| MemAvailable, bytes | 32,530,632,704 | 30,676,865,024 |
| Swap | 0 | 0 |
| Live bm/cargo/make/rustc | None | None |
| Checkout | Clean `v0.1-spec-replay` | Clean `v0.1-capacity-bench` |

P1's obsolete clean canary data and D1's newly clean-stopped bench ledger were
removed only after preservation and identity checks. Neither store was reopened.
Preserved checkpoint metadata is **evidence only**, not a complete reusable store.
The subsequent candidate must use fresh, separately selected paths and bootstrap.

## Authority and Limits

The operator explicitly assigned P1/D1 preparation and this report, including
necessary cleanup after exact path/process checks and evidence preservation.
The 2026-09-07 unattended-session scope at the top of `STATUS.md` records the
broader authorization; this lane did not exercise deployment authority.
Primary owns `STATUS.md`, `CHANGELOG.md`, and commits. The large existing local
uncommitted product worktree and the sibling capacity-bench worktree were not edited.

Read before execution: `STATUS.md`, `CLAUDE.md`, `docs/development/hosts.md`, all
three P1/A1/D1 machine summaries, both relevant Makefiles, the P1 retained-bank
canary report, and the sibling worktree's `docs/development/capacity-bench.md`
and `docs/reports/2026-09-06-fanout-mux-capacity.md`. Store publication and runtime
shutdown code were inspected; D1's actual unchanged Makefile stop recipe was
also read remotely before use.

Only `bm@bm-eu-p1` and `bm@bm-eu-d1` were accessed. No A1, Sahil, F1, `snapshot`
alias, root login, credentials, environment dumps, package/service/firewall/SSH
configuration, swap, or page-cache changes were involved. No arbitrary `/tmp`
wipe, tmux/pipeline signal, forced stop, or stop retry occurred.

All SSH/SCP calls used:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

SSH observations were bounded, with tool limits of at most 60 seconds. Remote
file inventory used shell tools because specialized local filesystem tools do
not access these hosts. No hour-long SSH connection was used. The supported
long-stop path ran in retained tmux, independently of the SSH connection.

## P1 Identity

- Checkout: `/home/bm/prototype`, clean before and after preparation.
- HEAD: `cb2a9e55b1177eec256610f8d0996e0e51c84df0`.
- Executable: `/home/bm/prototype/target/release/bm`, device/inode
  `65027/941545`, owner `bm:bm`, 42,185,176 bytes, mtime
  `2026-09-06T19:04:46.184557237Z`.
- Executable SHA-256:
  `7e5a84ac05f6d05dc7804c5716ce506bfdfc4f20ca3454dac2c0ba21f947070e`.
- No live bm/build/test process at preflight or final verification. All eight
  existing P1 task panes remained dead and retained, including the failed gate
  exit 2, workspace replay diagnostic exit 101, and successful run/stop exits 0.

P1 evidence root, abbreviated `P` below:

```text
/home/bm/.blockmachine/prelatch-preparation-20260907/evidence
```

### TMPFS Cleanup

Initial `/tmp` usage was 16,202,039,296 of 16,826,839,040 bytes, 97% full.
MemAvailable was 16,327,794,688 bytes at the first observation. The inventory
identified 108 `bm:bm`-owned test directories, with 759 total entries and
16,106,893,312 allocated bytes. Their naming was verified against the exact
checkout's test helpers in `driver.rs`, `feed.rs`, `observer.rs`, and `overlay.rs`.

Only direct `/tmp` directories matching this anchored inventory selector were
eligible; deletion did not use a wildcard:

```text
/tmp/bm-(observer|replay-(feed|overlay|driver-stakes))-test-[0-9]+-[0-9]+-[0-9]+
```

The exact 108 absolute paths are preserved in `P/fixture-roots.txt`. The
recursive `P/fixtures-before.tsv` records each filename, device, inode, owner,
group, size, allocated blocks, UTC mtime, and type. Symlinks and non-bm ownership
were rejected. A second inventory compared byte-for-byte equal immediately
before deletion, after no-process and exact-clean-HEAD checks. Each root was
also required to resolve to itself and still be owned by bm.

Before removal, all eleven canary-root `.log` files were copied to `P`, and
`/tmp/gate.log`, `/tmp/p1-gate2.log`, `/tmp/p1-gate3.log`, and `/tmp/p1_gate.log`
were copied to `P/tmp-gate-logs/`. Originals remained in place and passed their
SHA-256 checks before and after cleanup. The historical local-validation and
P1-canary reports were also preserved in `P`.

At 04:05:41.757Z-04:05:43.403Z, the verified explicit root array was removed
with `rm -rv --one-file-system -- "${roots[@]}"`. Every removed entry is recorded
in `P/fixture-cleanup.log`. Fixture payloads were not retained; their full
metadata, failing gate evidence, source naming, and deletion log were retained.

`/tmp` then used 95,145,984 bytes. All 33 remaining top-level entries matched
the expected retained inventory exactly. No console logs, capture files,
scripts, system directories, or tmux socket directory were deleted.

### Clean Canary Disposition

The previous canary was clean-closed at `444875654`, not selected for reuse.
The old stop log and retained pane verified exit 0, and the run log again showed
checkpoint publication at `2026-09-06T19:53:05.896579Z` with final accounting
`5,476 = 5,468 matched + 8 pending`, zero mismatch/age-out. `state.bin` and the
four-byte resume marker existed; dirty and temporary-state markers were absent.

Disk available before cleanup was about 397.4 GB, below the requested fresh
600-GiB envelope. These were the only runtime data roots deleted:

| Exact Path | Device/Inode | Allocated Bytes |
|---|---|---:|
| `/home/bm/.blockmachine/canary-retained-cb2a9e5/ledger` | `65027/2084866` | 567,431,352,320 |
| `/home/bm/.blockmachine/canary-retained-cb2a9e5/snapshots` | `65027/2084867` | 4,096 |

Before deletion, `P/closed-canary-metadata/` received byte-checked copies of
`state.bin`, `manifest.bin`, `stake-capture.bin`, `stake-capture.capable`, and the
entire `meta/` directory. Original hashes are in
`P/canary-preserved-original-sha256.txt`. The state file was 40,379,607 bytes,
inode 2084933. Full data-path inventory contains 442,777 entries in
`P/canary-data-before.tsv`; ownership/symlink and fatal/quarantine/panic/core-name
scans returned no rejected or evidence paths inside the deletion roots.

The explicit two-root `rm -rv --one-file-system --` ran at
04:07:44.240Z-04:07:58.461Z. The canary's logs, root-level diagnostic reports,
and existing disk-backed `tmp` fixtures remained intact. The interrupted default
`/home/bm/.blockmachine/ledger` was not touched; its 5,541-entry bounded metadata
inventory compared equal afterward. The nine-entry historical fatal-evidence
metadata inventory also compared equal. No old state was opened or repaired.

P1's ready, empty, bm-owned gate TMPDIR is:

```text
/home/bm/.blockmachine/prelatch-preparation-20260907/tmp
```

Its filesystem identity matches `/home/bm`, not the separate `/tmp` tmpfs.
The future authorized gate should explicitly select this TMPDIR and the existing
Cargo PATH `/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin`; no gate ran here.

## D1 Identity and Stop

- Checkout: `/home/bm/prototype`, clean `v0.1-capacity-bench` before and after.
- HEAD: `0230553b002d5925ef09609af96ab7e04a8f99e9`.
- Exact live bm PID: `3177125`, parent `3177123`, started
  `2026-09-06T21:01:17Z`; cwd `/home/bm/prototype`.
- `/proc/3177125/exe` and on-disk `target/release/bm` both had device/inode
  `65027/689797`, owner `bm:bm`, size 42,039,056, mtime
  `2026-09-06T18:27:20.392345607Z`.
- Both executable SHA-256 values:
  `03de60702e41351624a7fc2a3a8673fe7026b51c0370cf394ae259c0f361852d`.
- Existing run pane: `bm-bench-run` `%3`, shell PID `3174408`.
- Current log: `/home/bm/.blockmachine-bench/logs/bm-20260906T210118Z.log`,
  inode 13030408; final size 3,023,160,448, mtime `04:04:52.771450897Z`.

Actual process argv, captured from `/proc`, was:

```text
target/release/bm --fresh-snapshot --ingress jito
--ledger-dir /home/bm/.blockmachine-bench/ledger
--snapshot-archives-dir /home/bm/.blockmachine-bench/snapshots
--gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
--metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101
--shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

D1 evidence root, abbreviated `D` below:

```text
/home/bm/.blockmachine-bench/prelatch-preparation-20260907T040249Z
```

The initial resource sample showed RSS 25,241,156 KiB, anonymous RSS
18,903,960 KiB, 127 threads, process nofile soft/hard limits 65,536, no swap,
and 442,595,311,616 disk bytes available. Bounded metrics were fetched only
from loopback `http://127.0.0.1:9100/metrics`, with 5-second connect and 10-second
total limits. A 64-KiB runtime-log tail and the exact source revision archive
were preserved before stopping.

| Sample | Computed | Matched | Mismatch | Computed Age-Outs | Pending | Frontier | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|
| Pre-stop metrics, approximately 04:04:35Z | 76,101 | 76,000 | 0 | 87 | 14 | 444968218 | 1,640 |
| Final feed log, 04:04:36.690896Z | 76,133 | 76,032 | 0 | 87 | 14 | 444968250 | 1,635 |

Both samples satisfy exact computed accounting. The pre-stop sample emitted
zero prefetch faults and overlay flush error/backlog, 62,550,913 directly decoded
shreds, and zero account/slot subscribers. Oldest pending was `444960257`.
The earlier capacity report's at-tip state did not describe this later sample;
the lag's cause was not diagnosed. No sustained healthy/acceptance claim follows.

After exact executable/HEAD/worktree rechecks, a new retained session
`bm-d1-prelatch-stop-20260907`, pane `%5`, PID `4020452`, cwd
`/home/bm/prototype`, ran the existing supported command:

```bash
make stop LEDGER_DIR=/home/bm/.blockmachine-bench/ledger LOGS_DIR=/home/bm/.blockmachine-bench/logs
```

The shell set `remain-on-exit on`, redirected directly to `D/stop.log`, and
issued the Makefile's one direct SIGINT at approximately 04:04:35.963Z, with
the unchanged 900-second timeout. bm published its clean checkpoint at
04:04:41.483718Z, slot `444968250`, then exited 0. The stop pane retained exit 0
and verified the nonempty state/resume files and absent dirty/tmp markers.
No timeout or additional signal occurred; the original run pane returned to bash.

## D1 Data Disposition

The closed bench ledger occupied 569,717,837,824 allocated bytes and disk
available after stop was only about 442.3 GB. It was obsolete for the later
fresh candidate and not selected for reuse.

Only `/home/bm/.blockmachine-bench/ledger`, device/inode `65027/13030409`, was
deleted, at 04:09:49.152Z-04:10:15.863Z. The sibling `snapshots` path was already
absent at preflight and was never created or deleted. The run root and all logs
remain. Full inventory and an equal pre-deletion recheck recorded 462,941
entries; symlink/foreign-owner and fatal/quarantine/panic/core-name scans inside
the deletion root were empty.

Before deletion, `D/closed-bench-metadata/` received byte-checked copies of
the 293,344,105-byte `state.bin`, manifest, stake-capture files, and recursive
`meta/`, including the 2,635,717-byte epoch artifact. The four-byte resume marker
was preserved. The first hash command returned nonzero on the `meta/epoch-artifacts`
directory, **before deletion**. Preservation halted there; the corrected command
hashed regular files recursively, repeated copy comparisons, verified unchanged
inventory/process/checkout/stop state, and only then proceeded. Both the partial
hash output and `D/preserved-original-sha256-complete.txt` remain as evidence.

All five original bench logs were preserved in place and passed final SHA-256
verification: `bm-20260906T063224Z.log`, `bm-20260906T182731Z.log`,
`bm-20260906T191657Z.log`, `bm-20260906T194232Z.log`, and
`bm-20260906T210118Z.log`. This retains the earlier fatal/interrupted-leg logs.
`D/run-after-stop.tail` preserves the bounded final accounting/publication output.

The exact `0230553` tracked source is archived in `D/source-0230553.tar`.
`/tmp/interslot-local/{report.md,results.json}` was copied to
`D/interslot-local/` and left untouched at its original location. The latest
capacity report and runbook were copied from the specified sibling worktree to
`D/2026-09-06-fanout-mux-capacity.md` and `D/capacity-bench.md`; copying these
documents did not alter the host source checkout or deploy product files.

The `yello-diff` shells in session `0` pane `%0` and `bm-bench-run` pane `%4`
retained their original PIDs `2139687` and `3464212`. No user pane was killed or
signaled. D1's `/tmp` usage remained exactly unchanged. A final bounded listing
of `/home/bm/.blockmachine` showed only its `logs` child, not the historical
August ledger roots described by older prose. No historical path was mutated,
and no global search/disposition of historical stores was attempted.

D1 also has an empty disk-backed bm-owned `D/tmp` available, but no later run
root, gate, branch switch, or candidate has been selected by this preparation.

## Evidence Checksums

Manifests use `path|device|inode|owner|group|size|blocks|UTC mtime|type`.
The exact removed filenames and every removal are preserved on their respective
host outside deleted paths. Large inventories are not duplicated into git.

| Evidence | SHA-256 |
|---|---|
| `P/fixture-roots.txt` | `d851d8e207e324c209c84b7d2e31fe2ef793a2581d3aa04deb0b04fd0e82ddea` |
| `P/fixtures-before.tsv` | `9e1bff07f32d0943e06895de9a272bfccd2123daa194ebff00e768339e5629be` |
| `P/fixture-cleanup.log` | `fb570bae96b67c096bf840aa6bfca3687e2837b0105241b5e7bfbd7c09059fcb` |
| `P/gate.log` | `41a8024fe8de9508beac44e6f0205e5e6b9e2bc2ecd12d31a5bc4c5cc443e50f` |
| `P/workspace-replay-tests.log` | `d73d4ae54407985c032fbe0af7efcb2c459335881b9076e72f780f114c227bb0` |
| `P/canary-data-before.tsv` | `6b2ae754dfc344c278f45982381ac419e95a75ca8ea54ecca4984fc36b559c7b` |
| `P/canary-cleanup.log` | `26d7a4d401c32af4ccfec3cb6d43885e25637c0bf76b6069a526678b442ea179` |
| `P/closed-canary-metadata/state.bin` | `98ee826696da3c5791074fc6545ae18e535c3083b00a444f2a41ab04a1ea260c` |
| `P/final-verification.txt` | `7510f4f1f883d2d2809496d4cfb1eefe962f451613b629ea527deb7ef36ea975` |
| `D/metrics-before-stop.prom` | `67812e5115cbcca5ededb8e9b866624be5dc9a3c31836665d720854b4705dbdf` |
| `D/source-0230553.tar` | `1566e782296d9655eecbea27d3f62bd4d1319e453399d79d6a482b04c23d538b` |
| `D/stop.log` | `ca288189e21bf9a454b2d643d4a8a0d99bd715cf8a79b27cfb1b583d70212828` |
| `D/bench-data-before.tsv` | `7c008ee076e120717b0b96b342269bf45d037b436d2c3cf7eae6dd71b95301d2` |
| `D/bench-cleanup.log` | `a79c455ee6883777b9c86a74eac21ecd01d3a48fe8b8420698cd73925f011803` |
| `D/closed-bench-metadata/state.bin` | `a3d96125272898b110964ee117c73a9d1dd41b764e882e2b795250fde7f8fbdb` |
| `D/final-verification.txt` | `46e27c259bf436360b419f30371af76ca40ed0d67ddeda52a25d708e23078d7d` |

## Handoff

Preparation is complete; primary's candidate instruction is the next boundary.
Both source checkouts and existing executable identities are unchanged. No
automatic restart, watchdog, additional stop, or cleanup is queued. Both hosts'
memory PSI averages were zero at final observation and their cumulative OOM
counts remained 2; these idle samples do not prove the later workload's memory
envelope. Resource readiness does not waive any local/Linux gate, identity,
fresh-bootstrap, runtime, independent-reference, or latch-removal requirement.
