# A1 completed-range profile export — September 25, 2026

Operator requested profiling the current A1 run and copying the HTML to local
`/tmp`. Inspected the clean checkout, running command, tmux and executable before
capture; no checkout update, rebuild or restart occurred.

- BM: `85d314f6bc07c845ad5ce9d687d944d174a8e752`.
- Agave: `81df517003e157faf79b712424ba2c58550f4fd6`.
- PID: `1087812`, run pane `incremental-replay-run:1.1`, default Jito flags.
- Matching running/checkout binary SHA-256:
  `43628b89b84c55010e074bea68e277a0f29500549f51e29909d8d48eeae9693f`.
- Command: `make profile-report PROFILE_SECONDS=5`, from `/home/bm/prototype`
  in a separate login-shell tmux session `incremental-replay-profile`.
- Session: `/home/bm/.blockmachine/logs/profile-20260925T035812Z-bm-eu-a1`.
- Command log: `/home/bm/.blockmachine/logs/incremental-replay-profile-20260925T035759Z.log`.

Baseline sampled 03:58:13.138Z–03:58:18.346Z. Joint capture names are
`cpu-035818`, `scheduler-035818`, and `switch-fp-035818`; all returned zero with
no bound-stop. Requested sampling duration was five seconds; collector envelopes
were longer. The memory snapshot is `memory-035837`. Exact-session export and
render completed successfully. No rejected capture was selected for the report.

## HTML artifact

- Remote: session directory above, `report/index.html`.
- Local, copied with `scp`: **`/tmp/bm-a1-incremental-replay-20260925T035812Z.html`**.
- Size: **80,436,776 bytes**, self-contained HTML.
- Matching local/remote SHA-256:
  **`095afbfe03fa1fb2a96bb3393d1356565f036b8c67ec279aa2487d7ea3ff5007`**.

At 04:00:15Z, checkout remained clean and the same bm PID was running: phase 9,
zero bank-hash mismatch/flush error, reported lag 1,324. Left running. This records
successful capture/delivery; it adds no controlled performance comparison claim.
See the [deployment report](2026-09-25-a1-completed-range-replay.md) for prior
runtime measurements and timing-contract differences.
