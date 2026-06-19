# Run scripts (`docs/operations/scripts/`) — fresh-context cheatsheet

Everything under `docs/operations/scripts/` for driving + observing a `bm` run on the
remote **`snapshot`** host (`152.53.86.48`, user `sol`). Read `runbook.md` first
for host access; this file is the "which script, when, and how to log it" map.

## Conventions (read once)

- **Host shell is `fish`** — POSIX syntax (`VAR=...`, non-matching `*.glob`) errors
  over `ssh snapshot '...'`. Use `env VAR=val` / `bash -lc`; see `runbook.md` §host.
- **tmux session is always `bm-run`.** Every launcher kills + recreates it, so
  only one `bm` runs at a time (they'd fight over the rocksdb `LOCK` + TVU sockets).
- **Logs live in `/home/sol/<name>.log`, NOT under the repo**, and are always
  `2>&1 | tee -a`'d so the run survives an SSH drop (the tmux pipeline keeps going).
- **`GOSSIP_HOST=152.53.86.48:8001` is mandatory** — without it `bm` dies at phase 5.
- **SSH idle-resets on long-held commands** (slow greps over huge logs). Run the
  extraction scripts detached on the host and poll their small `OUT` file.
- Canonical copies live here in `docs/operations/scripts/`; the host usually has working copies under
  `/home/sol/`. After `git reset --hard origin/<branch>` the repo copies win — re-`scp`
  if you edited one.

## Logging: the right method + flags to cut bloat

**Default for any replay run:**

```sh
GOSSIP_HOST=152.53.86.48:8001 RUST_LOG="info,solana_vote_program=error" \
  ./target/release/bm 2>&1 | tee -a /home/sol/<name>.log
```

Two distinct bloat sources — know which is which:

1. **Vote-program spam (logging knob).** `solana_vote_program::vote_state` emits a
   multi-KB `"dropped vote … failed to match hash"` line per vote tx — expected
   no-consensus replay noise, ~90% of volume. Plain `RUST_LOG=info` →
   **~291 GB in ~2.5 h**. Two mitigations, both in place:
   - **In-binary** (`bin/bm/src/main.rs`, commit `7d4538f`): unless `RUST_LOG`
     explicitly names `solana_vote_program`, it's forced to `=error`. So bare
     `RUST_LOG=info` is now safe on a current binary.
   - **Explicit** (belt-and-suspenders, version-independent): set
     `RUST_LOG="info,solana_vote_program=error"`. **Use this** — it's correct even
     against an older binary. `run-replay-test.sh` already does.
   - Optional further trim: add `solana_metrics=warn` to drop `datapoint:` lines
     (the status/grep scripts already `grep -av solana_metrics`).

2. **`assign_program() failed` spam (was a code bug, NOT a logging knob).** A tight
   program-cache infinite loop that ballooned ~50 GB in minutes and left `bm`
   unkillable by SIGTERM. Root-caused + fixed by the linear-chain ForkGraph
   (`f1baf59`). It should not recur; `watch-validate.sh` auto-kills `bm` if it does
   (`assign_program > 20000` lines or log `> 5 GB`).

**Hygiene:** one log per run, truncate at start (`: > "$LOG"`), delete stale logs
between runs (`clean-soak.sh` does this). Disk on the host is ~1 TB; a clean
vote-suppressed replay log stays in the low-GB range.

---

## Launch scripts (start a `bm` run)

> **Before driving any run, run `sync-check.sh` locally** (first row below). The
> host builds from `origin`, so unpushed local edits would run a stale binary.

| Script | What it does | Log | When to use |
|---|---|---|---|
| **`sync-check.sh [branch]`** *(run LOCALLY)* | Asserts `local == origin == host` HEAD. Fatal if `local != origin` (push first); warns if `host != origin` (the run scripts reset it). | stdout | **Always, before a fresh/validate/benchmark run.** |
| **`fresh-run.sh [branch]`** | **True from-scratch.** kill → reset host to origin → build → **`rm -rf ~/.blockmachine`** (snapshots+ledger+shreds+store) → cold-start. Forces a full re-download. `RUST_LOG=info,solana_vote_program=error`. | `/home/sol/bm-fresh.log` | When you want **zero reused state**. ~109 GB re-download, ~20-30 min to replay. |
| **`run-replay-test.sh <name>`** | Deterministic re-test. **Requires `db.pristine`.** kill → `git fetch`+`reset --hard origin/spike-shred-recv` → `cargo build -p bm` → `cp db.pristine → db` → launch. `RUST_LOG=info,solana_vote_program=error`. | `/home/sol/<name>.log` | **The default validation run.** Fast (no re-unpack), re-hits 427307308/716 from the same start every time. |
| **`clean-soak.sh`** | Clean slate **keeping the archive**. Frees disk (rm `db`, `db.pristine`, big logs) → sync+build → **re-unpack from the local archive** → launch from 427307197. `RUST_LOG=info`. | `/home/sol/bm-soak.log` | When there's no valid `db.pristine`, or you want to rebuild the store without re-downloading. ~20-min unpack. |
| **`capture-pristine.sh`** | Unpack fresh → freeze at phase 5 (before replay mutates the store) → `cp db → db.pristine`. Marker: `PRISTINE_DONE`. | `/home/sol/bm-pristine.log` | Create/refresh the reusable deterministic reset point. Run once; then use `run-replay-test.sh`. |
| **`freeze-pristine.sh [log]`** | Same capture, but **attaches to an already-running** `bm` (waits for phase 5, C-c, copies). | appends to its log | When `bm` is already unpacking and you want a pristine without restarting it. |
| **`bench-launch.sh`** | Perf benchmark: starts `bm-sampler.py` (resource CSV) + `bm` fresh ingest. `RUST_LOG=info`. | `/home/sol/bm-bench-run.log` + `bm-bench-metrics.csv` | Throughput/RSS/iowait profiling, not correctness. |

## Monitor / verdict scripts (poll a run)

| Script | What it does | Output | When to use |
|---|---|---|---|
| **`watch-validate.sh [log] [out]`** | Terminal verdict: **SUCCESS** (replayed past 427307716) / **WEDGE** (assign_program spam → **auto-kills bm**) / **SKIP** / **BM_DOWN**. ~3 h budget, 30 s poll. | `/home/sol/validate.txt` | **Unattended validation** of the deploy+fork-graph fix. Pair with `run-replay-test.sh`. |
| **`watch-308.sh [log] [out]`** | Watches only until slot **427307308** (the deploy slot) is decided, then dumps context. | `/home/sol/soak-308.txt` | Quick "did the deploy slot survive?" check without waiting for 716. |
| **`bm-watchdog.sh`** | Polls the remote every ~3 min; **exits (re-invoking the agent)** if `bm` dies (exit 2) or `slot replayed` count stalls ~9 min (exit 3). | stdout | Long unattended runs where you want the agent woken on death/stall. |
| **`bm-status.sh [log] [csv] [shreds] [store]`** | Read-only one-shot dump: process/phase/leader-schedule/pipeline-stage windows/errors/shred-disk. | stdout | Ad-hoc "where is it right now?" snapshot. |
| **`bm-sampler.py [int] [log] [csv] [disk]`** | Per-interval CSV: RSS, CPU%, iowait, disk MB/s, load, mem — tagged by pipeline phase. | CSV | Resource profiling (driven by `bench-launch.sh`). |

## Log-extraction scripts (grep a huge log once, off the SSH path)

All write a small `OUT` you `cat` afterward, and ANSI-strip (tracing injects color
codes *between* `key`, `=`, and `value`, so a raw `grep "slot=NNN"` finds nothing —
strip first).

| Script | What it extracts | Output | When to use |
|---|---|---|---|
| **`check-replay.sh [log] [out]`** | Phase/freeze markers, deploy-panic count, 427307308 lines, skip lines, latest feed window + last slot. | `/home/sol/check.txt` | General "what happened in this run?" summary. |
| **`grep-confirm.sh [log] [out] [limit=30G]`** | Counts: `slot_replayed`, `panicked`, `replay_failed/panicked`; plus 308/716 lines and first/last replayed slot. | `/home/sol/confirm.txt` | Positive confirmation with hard counts. |
| **`grep-matches.sh [log] [out]`** | Single full-log pass for the rare events (`lib.rs:304`, panics, 308/716, `deployWithMaxDataLen`). | `/home/sol/matches.txt` | Full scan when the log is a sane size. |
| **`grep-head.sh [log] [out] [limit=95G]`** | Same patterns but only the first ~95 GB (both target slots land in the first ~90 GB). | `/home/sol/matches2.txt` | Same, but avoid scanning a multi-hundred-GB log. |

---

## Typical recipes

**Cold start (clean host — no `.blockmachine` data yet):** the only entry point
when there's no store/pristine/archive. `bm` Phase 1 falls through to gossip →
discover → download (~current snapshot, ~109 GB) → unpack → replay live-tip slots
via repair. This does **not** re-hit 427307308/716 (those need the archived
427307197 snapshot) — it exercises the fork-graph fix against whatever post-snapshot
programs the live tip carries.
```sh
ssh snapshot 'tmux new-session -d -s bm-run -c /home/sol/prototype \
  "env GOSSIP_HOST=152.53.86.48:8001 RUST_LOG=info,solana_vote_program=error \
   ./target/release/bm 2>&1 | tee -a /home/sol/bm-cold.log"'
ssh snapshot 'bash /home/sol/bm-status.sh /home/sol/bm-cold.log'   # poll phase/progress
```
Once it's up and you want deterministic re-tests, `capture-pristine.sh` to freeze a
reset point, then switch to `run-replay-test.sh`.

**Deterministic validation run + auto-verdict (the common case):**
```sh
ssh snapshot 'tmux new-session -d -s drive "bash /home/sol/run-replay-test.sh bm-validate"'
# once it's launched + building, attach the watcher:
ssh snapshot 'tmux new-session -d -s watch \
  "bash /home/sol/watch-validate.sh /home/sol/bm-validate.log /home/sol/validate.txt"'
# poll the small verdict file:
ssh snapshot 'cat /home/sol/validate.txt'
```

**No pristine yet → build one, then validate:**
```sh
ssh snapshot 'tmux new-session -d -s pr "bash /home/sol/capture-pristine.sh"'   # ~20 min, wait for PRISTINE_DONE
ssh snapshot 'bash /home/sol/run-replay-test.sh bm-validate'
```

**Inspect a finished/huge log without tripping SSH:**
```sh
ssh snapshot 'tmux new-session -d -s g "bash /home/sol/check-replay.sh /home/sol/bm-validate.log"'
ssh snapshot 'cat /home/sol/check.txt'
```

## Key host paths

| Path | What |
|---|---|
| `/home/sol/prototype` | the repo (branch `spike-shred-recv`) |
| `/home/sol/.blockmachine/snapshots/` | local archives (full ~115 GB + incremental ~1.15 GB) — source for re-unpack |
| `/home/sol/.blockmachine/ledger/extracted/db` | live rocksdb store (mutated by replay) |
| `/home/sol/.blockmachine/ledger/extracted/db.pristine` | frozen store @ 427307197 — the deterministic reset point |
| `/home/sol/.blockmachine/ledger/shreds` | on-disk shred window segments |
| `/home/sol/<name>.log` | per-run tee'd logs |
