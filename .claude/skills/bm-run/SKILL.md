---
name: bm-run
description: >-
  Run, validate, or benchmark the bm replay pipeline on the remote `snapshot`
  host. Use when the user wants to start a fresh run, do a deterministic replay
  validation, benchmark throughput, or check the status of a running bm. Modes:
  fresh / validate / benchmark / status (default: status). ALWAYS runs the
  local↔origin↔host sync-check first; the `fresh` mode wipes the entire
  ~/.blockmachine before cold-starting.
---

# bm-run — drive the bm pipeline on the remote host

The `bm` substrate runs on the remote **`snapshot`** host (SSH alias `snapshot`,
user `sol`, repo `/home/sol/prototype`). This skill wraps the scripts in
`docs/operations/scripts/`. Read `docs/operations/runbook.md` for host details and
`docs/operations/scripts.md` for the full script reference.

Parse the mode from the user's request (`args`): **fresh**, **validate**,
**benchmark**, or **status**. Default to **status** if unspecified.

## Invariant 0 — sync-check ALWAYS (every mode except read-only status)

Before driving any run, confirm local ↔ origin ↔ host agree:

```sh
bash docs/operations/scripts/sync-check.sh        # or pass a branch name
```

- `local != origin` → **STOP.** Tell the user to push (or offer to commit+push).
  The host builds from origin, so unpushed edits would run a stale binary.
- `host != origin` → fine; the run scripts `git reset --hard origin/<branch>` on
  the host. Mention it, continue.
- Host unreachable → STOP and surface the SSH error.

The scripts on the host live at `/home/sol/<name>.sh`. If you edited one locally,
`scp docs/operations/scripts/<name>.sh snapshot:/home/sol/` before invoking it.

## Modes

### fresh — true from-scratch run (wipes ALL state)

Wipes the **entire** `~/.blockmachine` (snapshots + ledger + shreds + store) and
cold-starts, forcing a full re-download (~109 GB, ~20-30 min before replay). Use
only when the user wants zero reused state.

```sh
ssh snapshot 'tmux new-session -d -s bm-run "bash /home/sol/fresh-run.sh"'
ssh snapshot 'bash /home/sol/bm-status.sh /home/sol/bm-fresh.log'   # poll progress
```

Confirm with the user before wiping if archives are present — re-download is slow.
(For a faster reset that keeps the local archive, use `clean-soak.sh` instead; for
a deterministic re-test from a frozen store, use `validate`.)

### validate — deterministic replay re-test + auto-verdict

Requires a `db.pristine` on the host (else run `capture-pristine.sh` first, ~20 min).
Re-hits the same historical slots (deploy @427307308, ALT @427307716) from a fixed
start, and watches for a SUCCESS/WEDGE/SKIP verdict.

```sh
ssh snapshot 'tmux new-session -d -s drive "bash /home/sol/run-replay-test.sh bm-validate"'
ssh snapshot 'tmux new-session -d -s watch \
  "bash /home/sol/watch-validate.sh /home/sol/bm-validate.log /home/sol/validate.txt"'
ssh snapshot 'cat /home/sol/validate.txt'   # poll the small verdict file
```

This is the run that captures the iter-7 verdict still marked "NOT CAPTURED" in
`docs/reports/2026-06-19-handoff.md`.

### benchmark — throughput / RSS / iowait profiling

```sh
ssh snapshot 'tmux new-session -d -s bench "bash /home/sol/bench-launch.sh"'
# samples -> /home/sol/bm-bench-metrics.csv ; run -> /home/sol/bm-bench-run.log
```

### status — read-only snapshot of a running bm (no sync-check needed)

```sh
ssh snapshot 'bash /home/sol/bm-status.sh /home/sol/<log>.log'
```

## After a run

- Relay the verdict/metrics to the user; don't dump whole logs (they can be
  hundreds of GB — use the `grep-*` / `check-replay.sh` extractors).
- If `validate` produced a verdict, offer to record it into
  `docs/reports/2026-06-19-handoff.md` (it currently has open "NOT CAPTURED" notes).
- Logs stay on the host under `/home/sol/<name>.log` and are gitignored if copied
  back (`docs/reports/*.log`).
