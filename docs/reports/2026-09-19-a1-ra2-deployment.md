# A1 RA-2 indexed-sanitation deployment

## Authorization and identity

Operator explicitly requested commit/push/deploy: clean checkpoint stop, Linux
gate and same-clean-store resume with existing flags on A1. No profiling,
administration, store repair or replacement was performed.

- Previous executable/checkout: BM `8b13cdbcc2f06c1f3637a9d250f567ddc364bc67`.
- RA-2 implementation: BM `5a9c533b6e04113e72be81e2d5e9575b627d7d1b`.
- Deployment: BM `155bf788f0810e4d2c503e4e634780c80f55d5d1`, adding a test-only
  late-flush failure assertion correction to the implementation.
- Agave: `c39d0733c7dcb8bb4802f1dedef515177d6c54d7`.
- Branch: `bm-replay-root-cost-experiment`, checkout `/home/bm/prototype`.
- Deployed executable SHA-256:
  `08afcf9e1b5d457497d6f7429385342c272dfc96a177327b3077092a2814fda9`.

The [implementation report](2026-09-19-ra2-indexed-sanitation.md) owns source
findings, local validation and remaining RA-2 work. This deployment is the first
indexed-evidence/native-constructor slice, not completed-entry-range parallelism.

## Stop and Linux gate

At 19:10:41Z the old checkout was clean; PID 2406099's exact executable matched
the checkout binary (`9f8a3a10b6eb4a8abac37e095840bc7a11d7c507252aa7da6465efdc3aae1cbe`).
Phase 9, mismatches 0, flush errors 0, executed frontier 448493978, lag 4059.

Ran unchanged-checkout `make stop`, which sent one SIGTERM and returned success.
At **19:12:15Z**, the process persisted a clean checkpoint at **448494235** and
exited 0. Verified state.bin and resume marker present, no dirty or temporary
state file, and no remaining bm process before pulling/building.

Terminal old-run oracle accounting:

| Counter | Value |
|---|---:|
| Computed | 1,265,216 |
| Matched / reconciled | 1,262,329 |
| Mismatched | 0 |
| Computed unreconciled | 2,860 |
| Computed pending | 27 |
| Confirmed cluster pending / cluster only | 0 / 0 |

First Linux `make gate` at `5a9c533` failed the existing
`selected_root_storage_and_epoch_publication_failures_are_terminal` test:
`db/delta/dirty` was not yet present. Its focused Linux rerun passed. Source
inspection found the asynchronous branch drained a deliberately failed flush
without invoking the writer's poison path; the injected failure happens before
commit_slot marks dirty. The test now calls the real writer entry check after
observing the worker failure, then asserts terminal persistence state. No runtime
behavior was changed. Focused local release regression passed.

After pushing/pulling `155bf78`, the complete Linux `make gate` passed, including
451 replay tests (3 manual tests ignored), release build and profiling selftests.
Gate log: `/home/bm/.blockmachine/logs/ra2-gate-155bf78.log`, ending
`RA2_GATE_EXIT=0`. First failing log is retained as `ra2-gate-5a9c533.log`.

Shell orchestration corrections: the first tmux creation specified an occupied
window index and did not run; its retry ran the gate but shell expansion lost the
exit-code variable. The failure was established from the actual test/make log,
not that empty marker. The corrected gate invocation preserved its explicit exit
code. Tmux auto-renumbers window indexes; window IDs/names identify the new run.

## Resume

`make run` started at **19:22:27Z**, after rechecking exact revision, clean worktree,
checkpoint/resume marker and absence of dirty/temp state. Existing default flags:

```text
--ingress jito
--ledger-dir /home/bm/.blockmachine/ledger
--snapshot-archives-dir /home/bm/.blockmachine/snapshots
--gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
--metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101
--shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

- PID: **2468582**.
- Tmux: window ID **@13**, name **ra2-run**, initially `0:11`.
- Log: `/home/bm/.blockmachine/logs/bm-20260919T192227Z.log`.
- Runtime DB: `/home/bm/.blockmachine/ledger/extracted/db`.
- `/proc/2468582/exe` path and digest matched the deployed binary.

## Post-resume observations and handoff

At **19:37:05Z**, the store reopened at checkpoint 448494235 without download or
re-extraction: `reopen_ms=877576` (14m38s). Driver restoration followed; at
19:40:10Z phase 9 was active and 146 additional exact matches were visible.

At **19:41:33Z**:

| Field | Value |
|---|---:|
| Phase | 9 |
| Computed | 1,265,730 |
| Matched / reconciled | 1,262,842 |
| Additional matches versus stopped checkpoint leg | 513 |
| Mismatched / cluster disagreements | 0 / 0 |
| Computed unreconciled | 2,861 |
| Computed pending | 27 |
| Confirmed cluster pending / cluster only | 0 / 0 |
| Executed frontier metric | 448494753 |
| Lag metric | 10,211 |
| Observed tip | 448504982 |
| Flush errors / shred prefetch faults | 0 / 0 |
| Repair responses since restart | 1,260,573 |
| Process RSS | 51,427,468 KiB (about 49.0 GiB) |

Accounting reconciles: computed = matched + mismatched + unreconciled + pending.
Unreconciled increased by one relative to the old leg; zero mismatch is not
complete oracle coverage. The following feed sample at 19:41:38Z recorded another
44 matches, lag 10,207 and replay EMA 4.27 slots/s versus tip EMA 3.66 slots/s.
This short recovery window is not sustained performance acceptance or proof of an
RA-2 speedup. Deployment/reopen downtime increased lag from roughly 4.1k to 10.3k.

Final bounded checks found no ERROR/panic log lines; phase 9 and root application
were progressing. Estimated-cost evidence warnings remain present, as before.
Direct-ingress tip remained zero; repair was delivering input. Flush backlog was
zero in the final supplemental sample. The high post-restore RSS is recorded,
not a sustained memory acceptance result.

The process is left running at `155bf78`, tmux `0:11` / `@13` / `ra2-run`, PID
2468582. The worktree remained clean and the executable digest was reverified.
Documentation-only follow-up commits are not deployed into this running checkout.
Linux gate and a bounded same-store resume/progress check are complete; RA-1–RA-4
parity, sustained soak, full coverage and performance gates remain open.
