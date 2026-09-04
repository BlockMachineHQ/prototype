# D1 Phoenix GPA index and RPC validation

**Date:** 2026-09-04
**Host:** `bm-eu-d1`
**Branch:** `v0.1-gpa`
**Program under test:** Phoenix `EtrnLzgbS7nMMy5fbD42kXiUzGg8XQzJ972Xtk1cjWih`

## Sequence

Operator goal: resume D1 with the Phoenix program as a GPA-indexed owner and
test its `getProgramAccounts` response. Four legs followed.

### Leg 1 — plain resume (07:21:15–07:29:29, log `bm-20260904T072115Z.log`)

Reopened clean checkpoint `444185665` without `--fresh-snapshot`: reopen 27.6 s,
owner indexes `Kept` (228 ms), manifest stake cache restored in 64 s, delta
stakes seeding ~3 min, driver ready 07:26:13. Operator-directed stop published
clean checkpoint `444186646` (981 slots replayed). First same-store reopen of
the promoted line: zero anomalies.

### Leg 2 — cold owner build thrash (07:29:56–08:0x, log `bm-20260904T072956Z.log`)

Relaunch with `--gpa-index Etrn…`. The missing Phoenix owner file triggered the
cold base scan (`build_owner_entries`), which probes shard entries in pubkey
order with random `(av_index, offset)` reads across 447,981 append-vec files.
Measured: ~12,500 major faults/s, ~1.45 GiB/s physical reads, cumulative >4.4 TiB
against the 529 GiB store with no completion, on a 31 GB host. This is the
recorded GPA-COLD-BUILD pathology; `58152bf` only fixed the merge-time path.
`make stop`'s single SIGINT was deferred (not honored during the build); the
operator authorized SIGKILL (exit 137). The leg had made no store mutations:
checkpoint `444186646` remained the clean published state.

### Fix — `02a3329` (gate green, 435 tests)

`build_owner_entries` now probes per-shard entries sorted by
`(av_index, offset)`. Output unchanged (final pubkey sort preserved).

### Leg 3 — fixed cold build validation (08:53:50–11:56, log `bm-20260904T085350Z.log`)

Same resume with the fixed binary. The cold build completed in ~2 h 18 m
(converged 11:15:56): Phoenix `Built` with 65,583 entries; replay then resumed
and reached 24,177 cumulative matched / 0 mismatched before the
operator-directed SIGKILL at 11:56 (mid-catch-up; exit 137, dirty marker set —
store terminal, slated for replacement by the approved re-extract). The fix
bounds and completes the scan but remains far from the merge-time path; a
single sequential append-vec walk redesign is still open.

### Leg 4 — fresh re-extract with `--gpa-index` (12:46:24, log `bm-20260904T124624Z.log`)

Two unattended re-extract attempts (11:56, 12:40) died on the fetch watchdog
(serve peers throttled to 126–103 KB/s below the 200 KB/s floor); one orphaned
process that ignored SIGINT during download was SIGKILLed. The final launch
pinned the morning's proven peer via
`--snapshot-peer Cm3pNK…@64.130.47.151:8899` (fallback sweep retained):

- Full snapshot streamed at ~155 MB/s; stake capture 1,442,481 records (12:59:33)
- **Merge-time owner build covered all three owners** — convergence 13:01:42:
  Stake `Kept` 1,433,619 / Vote `Kept` 6,854 / **Phoenix `Kept` 65,645 in 1 ms**
  (no cold scan at all)
- Manifest restore 1,434,372 captured, zero fallbacks; driver ready 13:02:55 at
  `bank_slot=444250993` (epoch 1028); replay catching up with zero mismatch
  through validation

## GPA RPC results (against live replay-attached state, port 8100)

| Check | Result |
|---|---|
| `dataSlice(0,0)` full enumeration | 65,651 accounts; owner uniformly the Phoenix id (unique owners = 1) |
| Full-data request (no slice) | `-32012` 64 MiB accumulated-result budget (fail-closed, correct) |
| `getAccountInfo` sample | `space` 5,360 equals byte-exact data length 5,360; owner Phoenix; `rentEpoch` u64 max |
| `dataSize` 5,360 | 33,952 accounts |
| `memcmp` offset 0 `24MArU` | 48,882 accounts |
| Empty `memcmp` bytes | matches all (65,650 at that frontier) |
| Invalid base58 `memcmp` | `-32602` with byte-accurate message |
| 5 filters | `-32602` "at most 4 filters" |
| `minContextSlot` above frontier | `-32016` with `contextSlot` data |
| `getHealth` during scans | `ok` |

## Result

Pass. Phoenix GPA is served from the indexed store engine with correct
admission control, filters, budget enforcement, and owner-uniform results; the
merge-time owner-index build extends to `--gpa-index` owners and eliminates the
cold path entirely for fresh extractions. The cold-build probe-ordering fix
(`02a3329`) bounds and completes cold builds but a sequential-walk redesign
remains open for adding owners to existing stores. The node was left running
(log `bm-20260904T124624Z.log`) in catch-up toward tip with zero mismatch.
