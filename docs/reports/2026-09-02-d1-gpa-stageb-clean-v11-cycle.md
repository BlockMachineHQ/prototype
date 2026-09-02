# D1 GPA Stage-B clean schema-v11 cycle — passed

**Date:** 2026-09-02
**Revision:** `59c4984` on `v0.1-gpa` (merge of `v0.1-spec-replay @ baabdd5` — SIMD-0392 partitioned-reward port `21f4570`, cluster commitments, blocker-4 fix, oracle-checkpoint v3 — into the Stage-A/B GPA line), pushed to origin
**Host:** `bm-eu-d1`
**Run path:** `/home/bm/bm/gpa-v11-stage-b`
**Logs:** `bm-20260902T210738Z.log` (leg 1), `bm-20260902T215614Z.log` (leg 2)
**Approval:** the 2026-09-02 operator approval for the fresh Stage-B validation run and clean schema-v11 cycle; the binary revision changed from the named `7f0638d` to `59c4984` because the operator landed the SIMD-0392 port on `v0.1-spec-replay` after the first Stage-B attempt halted on it ([halt report](2026-09-02-d1-gpa-stageb-simd0392-halt.md)).

## Integration

`v0.1-gpa` merged `v0.1-spec-replay` at `e9a52f0` with `59c4984` fixing the
port-lost pieces (commitment-tracker construction, stream smoke expectations).
The serving surface had landed patch-duplicated on both lines; unions were
verified per file (GPA Stage B query surface + spec-replay cluster
commitments). Full local gate green: fmt, all-target check, clippy
`-D warnings`, **435 tests**, release build, dependency pins unchanged from
the merged `Cargo.lock`.

## Leg 1 — fresh snapshot, live GPA validation, clean stop

Launched `21:07:38Z` (the approved command minus `--gpa-seed-cross-check`,
loopback RPC/stream). The terminal 529 GiB store from the halted attempt was
deleted first (no checkpoint, clean-store rule).

- Full snapshot streamed at 74 MB/s; store ready `21:23:00Z` at
  `bank_slot 443798060` (`1,165,147,043` accounts) — a **post-SIMD-0392
  activation** snapshot, proving the port end-to-end at bootstrap: phase 3
  driver init and stake-cache restore completed with zero panics where the
  previous run halted at `driver.rs:813`.
- Merge-time owner indexes: Stake and Vote both `Kept` (21 ms convergence,
  0 pruned).
- RPC listener opened (first time on the schema-v11 line) once replay
  attached; cluster commitments confirmed live slots in the log.

**G2 curl suite — 11/11 passed** against live replay-attached state:

| Check | Result |
|---|---|
| Vote-owner GPA | 6,854 accounts (equals the owner-index count) |
| `dataSize` filter | exact histogram match (3,623 of size 3,762) |
| `memcmp` (base58) | exact single match; non-base58 refused |
| `dataSlice` + `space` | 16-byte projection with full `space` 3,762 |
| Unindexed owner | `-32010` with `--gpa-index` remediation hint |
| `withContext` | `-32602` |
| 5 filters | `-32602` "at most 4 filters" |
| 129-byte decoded memcmp | `-32602` "decoded bytes exceed 128"; 128 accepted |
| `minContextSlot` above frontier | `-32016` with `contextSlot` data |
| Stake full scan | `-32012` at the 64 MiB result budget |
| Concurrent scan | `-32012` single-flight refusal; `getHealth` `ok` during scans |

Replay caught up (~9 slots/s) and held tip (~3.1 slots/s cluster cadence):
at the `21:47Z` readout `6,006 computed / 5,998 matched / 0 mismatched / 0
unreconciled`. RSS peaked around 24.4 GiB during catch-up and eased to
~23.6 GiB at tip (31 GiB host, no swap). Zero prefetch faults, zero fatals,
zero store/flush failures.

Clean stop `21:55:33Z` through the exact-binary `SIGINT` wrapper: exit 0,
checkpoint published at `bank_slot 443804202` (`state.bin` +
`meta/resume_checkpoint`, no `delta/dirty`, no `state.bin.tmp`) — the first
schema-v11 clean-shutdown checkpoint.

## Leg 2 — same-store reopen, new matches, clean stop

Relaunched `21:56:14Z` without `--fresh-snapshot`. No re-extraction:
`resuming replay from persisted checkpoint (no re-extract) resume_slot
=443804202`; owner indexes validated `Kept` in 239 ms (not rebuilt);
manifest stake cache restored in ~57 s (`1,432,474` captured accounts, zero
fallbacks); zero panics.

Replay re-catched and held tip: `7,454 computed / 7,443 matched / 0
mismatched / 0 unreconciled` at the `22:04Z` readout — 58× the 128-new-match
bar. RPC reopened; RSS ~24.0 GiB.

Clean stop `22:08:13Z`: exit 0, checkpoint published at `bank_slot
443805612`.

## Cycle verdict

The clean schema-v11 acceptance cycle (design §0.14, pending since the
2026-09-02 landing override) **passed**: fresh extraction → exact replay at
tip with zero reconciled mismatch → clean stop → same-store reopen →
thousands of new exact matches → clean stop. Stage B's GPA surface is
live-validated end to end.

## Disposition

- The store at `gpa-v11-stage-b/store` is clean and closed at `443805612`;
  reuse is clean-only and requires a fresh operator decision (P0-4).
- Both leg logs, the run scripts, and the G2 suite script (`/tmp/g2.py`,
  `/tmp/g2fix.py`) are preserved; the suite scripts should be committed to
  the repository before D1 cleanup.
- No bm process remains; tmux session ended with the run.
- The cycle completed three days before the 2026-09-05 Jito ShredStream
  shutdown. A longer soak on this binary was outside the approved scope and
  remains an operator option.
- Decision-16 follow-up (retire `delta_accounts()` and
  `--gpa-seed-cross-check`) is now unblocked by this cycle.
