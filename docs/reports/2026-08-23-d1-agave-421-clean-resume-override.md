# D1 Agave 4.2.1 clean resume and early-promotion override

- **Date:** 2026-08-22 through 2026-08-23 UTC
- **Host:** `bm-eu-d1`, 12 vCPU, 31 GiB RAM, no swap
- **Run:** `/home/bm/bm/agave-4.2.1`, tmux `bm-agave-4_2_1`
- **Fresh-run code:** `d3b35d481baca373ace8b02bef88e5ebf27955f6` clean
- **Fresh-run binary SHA-256:**
  `6efe67d29be18c9692f4ff9f1f3098fad0641208a0ac6d86d779b94d5cfadb9d`
- **Resume code:** `69fca4541c6cab840c5454cbf4c008dfcf3ad444` clean
- **Resume binary SHA-256:**
  `cc22289e1a41daedfce519cb9a32a6ce9d17b0f32e5b63bb7688717b92e88320`
- **Fresh-run log:**
  `/home/bm/bm/agave-4.2.1/logs/bm-agave-4_2_1-20260822T103210Z.log`
- **Resume log:**
  `/home/bm/bm/agave-4.2.1/logs/bm-agave-4_2_1-20260823T074802Z.log`
- **Disposition:** both controlled stops exited zero and published reusable
  checkpoints; the final checkpoint remains closed

## Classification

PASS for clean shutdown, checkpoint publication, same-store resume, 128-match
post-resume validation, and the corrected operator stop path. The operator
selected an explicit early-promotion override. This is not a pass of the full D1
acceptance matrix: the run did not reach 48 hours, two non-blocking prefetch
faults occurred during the fresh run's initial spill-to-RAM handoff, and the
other urgent correctness blockers remain open.

## Fresh Run

The fresh run started at 2026-08-22 10:32:10 UTC. Snapshot self-check passed at
slot `440916129`; replay began at `440916130` and reached current mainnet. The
last metrics scrape before the signal recorded:

- 194,327 computed hashes, 194,299 exact matches, zero mismatches, zero cluster
  disagreements, and zero cluster-only results;
- 26 computed-unreconciled age-outs and two pending hashes;
- two prefetch faults, both confined to the initial promotion handoff and served
  by the synchronous disk fallback; the counter did not subsequently increase;
- approximately 2.85 replayed slots/s at the terminal scrape.

The two prefetch faults were observed at 2026-08-22 11:56:47 UTC. The first
window showed only three RAM-resident slots while the asynchronous promotion
queue was filling; five seconds later 682 slots were resident and the fault
counter remained at two. This is accepted by the override as a non-blocking
startup handoff event, not as satisfaction of the zero-prefetch-fault target.

The 26 age-outs are bm-local observational-oracle coverage gaps. No locally
observed verified-vote majority arrived before the 8,192-slot retention limit;
they are not Solana consensus failures or evidence that the computed hashes were
wrong.

## First Clean Stop

At 2026-08-23 07:42:48 UTC, after exact PID, executable, revision, command-line,
and binary-hash validation, the operator-approved procedure sent one direct
`SIGINT` to bm PID `566734`. It did not signal the `bm | tee` tmux pipeline and
did not send a second signal.

Bm exited in under 20 seconds. The log recorded checkpoint publication at slot
`441110728` at 07:43:02 and process exit status zero at 07:43:10. Post-close
inspection found:

- `state.bin`: 447,761,150 bytes;
- `meta/resume_checkpoint`: present, four bytes;
- `delta/dirty`: absent;
- `state.bin.tmp`: absent.

The checkpoint restored with 194,405 computed hashes: 194,377 matched, 26
computed-unreconciled age-outs, and two pending. The difference from the earlier
scrape is work sealed while the controlled shutdown drained the replay and flush
queues.

## Stop-Path Fix And Local Gate

Commit `69fca45` replaced `make d1-stop`'s tmux `C-c` injection with exact-binary
PID selection, direct `SIGINT`, a 900-second wait that never escalates, exit-zero
log validation, and checks for `state.bin`, the resume marker, no dirty marker,
and no temporary state file.

Before D1 reuse, `make gate` passed formatting, locked all-target checks, Clippy
with denied warnings, all 300 workspace tests, and the release build.

## Clean Resume

The candidate was synced and built on D1. The launch flags deliberately omitted
`--fresh-snapshot` and all snapshot-peer inputs. Bm reopened the existing store,
reported 1,160,033,819 accounts, skipped snapshot discovery, download, and
unpack, and resumed exactly from slot `441110728`. Store reopen took 245,489 ms.

Replay execution became ready at 07:53:41 UTC. The first five replayed slots
advanced the restored matched counter from 194,377 to 194,382 with zero mismatch.
The bounded validation exceeded the requested 128 new matches before the stop.
Its terminal feed window recorded:

- checkpoint slot `441110966`, 238 slots beyond the resume slot;
- `194643 computed = 194615 matched + 26 computed-unreconciled + 2 pending`;
- 238 new exact matches relative to the restored checkpoint;
- zero mismatches, zero cluster disagreements, and zero cluster-only results;
- zero prefetch faults in the resumed process;
- no fatal, mandatory-channel, store, or flush failure.

## Second Clean Stop

The corrected `make d1-stop` target sent `SIGINT` directly to PID `2714190` at
07:55:13 UTC. It observed exit status zero at 07:55:27 and independently verified
the checkpoint. The runtime log recorded checkpoint publication at slot
`441110966` at 07:55:20.

Final closed-state inspection found:

- `state.bin`: 448,007,136 bytes;
- `meta/resume_checkpoint`: present, four bytes;
- `delta/dirty`: absent;
- `state.bin.tmp`: absent;
- store size: 531 GiB;
- free disk: 422 GiB;
- no bm process and approximately 30 GiB available memory.

No cleanup, fresh snapshot, forced signal, package, service, firewall change, or
third process start occurred. Reusing the final checkpoint requires a separate
future authorization.

## Override And Residual Risk

The operator authorized promotion before the normal acceptance matrix completed.
The following remain explicit qualifications rather than silently passed gates:

- the exact-match window ran for about 19 hours 46 minutes, not 48 hours;
- the fresh leg recorded two accepted initial-handoff prefetch faults;
- missing/inactive ALT, zero-subtree-stake, 32-GiB stall-envelope, and
  block/FEC-identity investigations remain open;
- snapshot identity remains trusted rather than cryptographically verified;
- cost admission, shred-cap parity, and the later-ingress deadline remain open.

Promotion under this override does not make `main` a fully gated baseline. The
open items remain owned by `STATUS.md`.
