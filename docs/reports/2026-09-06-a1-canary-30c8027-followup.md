# A1 Canary 30c8027 Read-Only Follow-Up

## Scope and Revision

This report preserves the bounded read-only inspection performed on 2026-09-06.
It is revision-specific evidence, not current authorization to operate a host,
stop a run, rotate a checkout, or reuse a store. Current operating decisions and
safety rules remain owned by `STATUS.md` and `docs/development/hosts.md`.

The operator authorized starting the speculative-replay landing session. This
inspection used standing read-only access and preserved A1's **Keep Running**
decision, with P1's interrupted store left untouched. Before host access, the
inspection read `STATUS.md`, `docs/development/hosts.md`, both active machine
summaries, `Makefile`, relevant store-open/fatal/checkpoint code in
`lib/store/src/store.rs`, and lifecycle/resume safety in `bin/bm/src/main.rs`.
The preceding evidence is in
[the initial handoff](2026-09-06-a1-canary-30c8027-handoff.md).

The live executable was **30c8027**, not the concurrent local implementation.
Local worktree changes appeared during the inspection and were left untouched;
runtime interpretation of the ambiguous-lineage counter was checked against
the actual A1 HEAD using `git show`.

All host work was read-only: git/tmux/process inspection, small `/proc` reads,
bounded loopback metrics requests, filesystem metadata, and bounded log excerpts.
There were no edits, pulls, builds, gates, stops, restarts, signals, store opens
through bm, artifact copies, secret reads, administrative changes, or requests
to non-default endpoints. No evidence files were created on either host or
material artifacts copied locally. This report was added locally afterward as
part of the approved landing session.

## Identity and Running State

The final identity recheck ran from `2026-09-06T05:59:51.985630321Z` through
`2026-09-06T05:59:52.202413102Z`.

| Item | Observed Value |
|---|---|
| Host / checkout | `bm-eu-a1`, `/home/bm/prototype` |
| Branch | `v0.1-spec-replay` |
| HEAD | `30c8027b0cae4d4968acf78146c165159256711a` |
| Worktree | Clean; status showed only the branch/tracking header |
| bm PID / parent PID | `3106072` / `3106070` |
| Process start | `2026-09-06T02:55:34Z` from `TZ=UTC ps` |
| Recorded launch/log stamp | `2026-09-06T02:55:35Z` in the initial handoff |
| Final process age / state | `11056` seconds / `Sl+` |
| `/proc` process start-time token | `10747283` in both resource samples |
| tmux run | `bm-canary-30c8027:1.1`, live make pane PID `3106068` |
| Other existing run pane | `bm-canary-30c8027:2.1`, live `htop`, PID `3551245` |
| Gate pane | `bm-gate-30c8027:1.1`, dead, exit status `0` |
| Exact executable | `/home/bm/prototype/target/release/bm` |
| Both executable device / inode / size | `65027` / `934040` / `41606200` bytes |
| Both executable mtimes | `2026-09-06 04:53:42.754387129 +0200` |

Both `/proc/3106072/exe` and the checkout binary had SHA-256:

```text
1c54710fa1b5c93185649ae988102d7ef12fdbe2a5b0869a08b2e60ea1fc97ac
```

The executable identity matched the initial handoff and remained unchanged at
the final recheck. The observed argv was:

```text
target/release/bm --fresh-snapshot --ingress jito --ledger-dir /home/bm/.blockmachine/canary-30c8027/ledger --snapshot-archives-dir /home/bm/.blockmachine/canary-30c8027/snapshots --gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001 --metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101 --shred-ram-slots 2048 --shred-ram-bytes 2147483648 --read-cache-bytes 4294967296
```

The log remained:

```text
/home/bm/.blockmachine/canary-30c8027/logs/bm-20260906T025535Z.log
```

Metadata-only inspection of the active canary's
`ledger/extracted/db` found `delta/dirty` present, a six-byte regular file with
mtime `2026-09-06 05:11:03.025216147 +0200`. `state.bin`, `state.bin.tmp`, and
`meta/resume_checkpoint` were absent. This is an active writable lifetime,
not a reusable checkpoint and not an observed terminal run. The inspector did
not change any store. The running bm continued its normal writes; unchanged
store contents are not claimed. The old A1 default ledger was not reinspected.

## Timestamped Metrics

Both scrapes used only `http://127.0.0.1:9100/metrics`. Each request had a
three-second connection timeout, ten-second total timeout, and two-MiB maximum
response size. Output was filtered to the requested metric families in memory.

| Sample | UTC Start | UTC End |
|---|---|---|
| S1 | `2026-09-06T05:56:26.884397888Z` | `2026-09-06T05:56:27.078381087Z` |
| S2 | `2026-09-06T05:58:25.942007018Z` | `2026-09-06T05:58:26.039977379Z` |

Start-to-start separation was **119.057609130 seconds**. The second SSH payload
included `sleep 65`; intervening inspection time also contributed to the gap.

| Metric | S1 | S2 |
|---|---:|---:|
| `bm_bankhash_computed_total` | 31855 | 32238 |
| `bm_bankhash_matched_total` | 31822 | 32205 |
| `bm_bankhash_reconciled_total` | 31822 | 32205 |
| `bm_bankhash_mismatched_total` | 0 | 0 |
| `bm_bankhash_computed_unreconciled_total` | 27 | 27 |
| `bm_bankhash_computed_pending` | 6 | 6 |
| `bm_bankhash_confirmed_cluster_pending` | 0 | 0 |
| `bm_bankhash_pending` | 6 | 6 |
| `bm_bankhash_cluster_only_total` | 0 | 0 |
| `bm_bankhash_cluster_disagreements_total` | 0 | 0 |
| `bm_bankhash_oldest_unreconciled_slot` | 444712162 | 444712162 |
| `bm_bankhash_oracle_floor_slot` | 444710285 | 444710672 |
| `bm_replay_executed_frontier` | 444718476 | 444718863 |
| `bm_replay_oracle_reconciled_frontier` | 444718475 | 444718862 |
| `bm_replay_slots_total` | 31854 | 32237 |
| `bm_tip_slot` | 444718484 | 444718866 |
| `bm_replay_lag_slots` | 0 | 0 |
| `bm_replay_frontier_stall_seconds` | 0.001164457 | 0.251490395 |
| `bm_replay_parent_stall` | 0 | 0 |
| `bm_replay_gate_waiting` | 1 | 1 |
| `bm_replay_heartbeat_total` | 183409 | 185692 |
| `bm_bank_slot` | 444686609 | 444686609 |

Exact accounting held:

```text
S1: 31855 computed = 31822 matched + 27 age-outs + 6 computed pending
S2: 32238 computed = 32205 matched + 27 age-outs + 6 computed pending
```

Computed and matched each increased by **383**, with no additional age-outs or
pending growth. There was **no current oracle-starvation signature** in this
window. The 27 age-outs predated S1 and already establish non-contiguous
coverage; their cause was not attributed by this inspection. The unchanged
oldest pending slot is an old hole inside the moving retention window, not a
frozen matching frontier.

Metric families are not an atomic snapshot and update at different cadences.
The independently scraped tip-minus-executed gaps were eight and three slots,
despite the lag gauge reading zero. The later log sample below reported lag one.
The unchanged `bm_bank_slot` was the snapshot seed reading, not evidence of a
replay freeze.

## Vote Funnel

Only canonical candidate outcomes were selected for this comparison.

| `bm_replay_vote_candidates_total` Labels | S1 | S2 | Delta |
|---|---:|---:|---:|
| `mode="canonical",verdict="successful",error="none"` | 21239376 | 21491676 | 252300 |
| `mode="canonical",verdict="executed_failed",error="other"` | 190387 | 192619 | 2232 |

No canonical `AccountNotFound`, `BlockhashNotFound`, `SlotHashMismatch`,
`unprocessed`, or `fees_only` series appeared in either selected scrape. These
were absent series, not separately emitted zero counters. The `other` failures
remain unattributed.

| `bm_bankhash_oracle_intake_total` Outcome | S1 | S2 | Delta |
|---|---:|---:|---:|
| `already_reconciled` | 15573928 | 15759822 | 185894 |
| `weighted_addition` | 5629202 | 5695211 | 66009 |
| `duplicate_threshold_crossing` | 31829 | 32207 | 378 |
| `zero_stake` | 4409 | 4428 | 19 |
| `below_floor` | 3 | 3 | 0 |

The intake deltas sum to **252300**, equal to the successful canonical-candidate
delta. `unknown_epoch` and `duplicate_voter_hash` intake series were absent.
These oracle crossings are bm-local duplicate-threshold evidence, not Solana
`confirmed` commitment. `bm_replay_vote_scan_ns_total` advanced from
`24130190842` to `24406730672`; it measures successful-vote parsing, not a
checkpoint-restoration scan.

| Gossip Listener Metric | S1 | S2 |
|---|---:|---:|
| `bm_votelistener_drained_total` | 9823396 | 9940560 |
| `bm_votelistener_applied_total` | 3121616 | 3141248 |
| `bm_votelistener_out_of_window_total` | 6688824 | 6786305 |
| `bm_votelistener_unauthorized_total` | 4038 | 4087 |
| `bm_votelistener_unsupported_epoch_total` | 8918 | 8920 |
| `bm_votelistener_parse_failed_total` | 0 | 0 |
| `bm_votelistener_sigverify_failed_total` | 0 | 0 |
| `bm_votelistener_heartbeat_total` | 92520 | 93630 |

Out-of-window drops increased substantially, but did not coincide with a
replay or oracle stall in these observations.

## Ingress, Roots, and Retention

| Metric | S1 | S2 |
|---|---:|---:|
| `bm_prefilter_packets_total` | 30774039 | 31242746 |
| `bm_prefilter_forward_dropped_total` | 0 | 0 |
| `bm_decode_inserted_total` | 16267195 | 16509748 |
| `bm_decode_completed_total` | 12356 | 12577 |
| `bm_decode_parse_errors_total` | 0 | 0 |
| `bm_decode_completion_dropped_total` | 0 | 0 |
| `bm_repair_completed_total` | 19507 | 19664 |
| `bm_replay_buffered_dropped_total` | 0 | 0 |
| `bm_shred_prefetch_faults_total` | 0 | 0 |
| `bm_overlay_flush_backlog` | 0 | 0 |
| `bm_overlay_flush_error` | 0 | 0 |
| `bm_overlay_slots_committed_total` | 31838 | 32219 |
| `bm_overlay_flush_commit_ns_total` | 911964517930 | 923071551142 |
| `bm_overlay_hot_accounts` | 30280 | 23006 |
| `bm_replay_cluster_confirmed_tip` | 444718482 | 444718864 |
| `bm_replay_cluster_confirmed_total` | 32340 | 32719 |
| `bm_replay_cluster_confirmed_pending` | 0 | 0 |
| `bm_replay_cluster_confirmed_lag_slots` | 0 | 0 |
| `bm_replay_cluster_finalized_tip` | 444718447 | 444718829 |
| `bm_replay_cluster_finalized_lag_slots` | 35 | 36 |
| `bm_replay_overlay_unsealed_slots` | 36 | 37 |
| `bm_replay_confirmed_chain_len` | 35 | 509 |
| `bm_replay_confirmed_chain_tip` | 444718482 | 444718864 |
| `bm_replay_confirmed_pending_root` | 0 | 0 |
| `bm_replay_confirmed_cross_epoch_total` | 0 | 0 |
| `bm_replay_confirmed_violation_total` | 19838 | 20094 |
| `bm_replay_shadow_hsf_best_slot` | 444718483 | 444718865 |
| `bm_replay_shadow_processed_slot` | 444718483 | 444718865 |
| `bm_replay_observer_pending_banks` | 0 | 0 |
| `bm_replay_observer_scratch_bytes` | 0 | 0 |
| `bm_replay_observer_max_branch_depth` | 0 | 0 |
| `bm_replay_observer_dead_ledger` | 0 | 0 |
| `bm_replay_observer_evicted_total` | 0 | 0 |
| `bm_replay_observer_superseded_total` | 0 | 0 |
| `bm_fatal` | Absent | Absent |

Direct decode increased by **242553**, establishing continuing direct flow.
The sender was not independently identified; this does not attribute delivery
or the earlier forwarding gap to F1 beyond the operator-selected ingress setup.

There was no separately captured exact applied-root gauge. Finalized-tip
advancement, continuing flush commits, and approximately stable unsealed slots
support ongoing root application without supplying an exact applied-root value.
The confirmed-chain length increase warrants further observation, but two
samples do not establish a retention leak. **Observer retained banks and
scratch bytes were zero: this window did not exercise retained speculative
branch-memory pressure or prove that envelope.**

### Ambiguous-Lineage Counter Caveat

The increasing `bm_replay_confirmed_violation_total` must not be read as a count
of fatal root violations. The live `30c8027` source, checked on A1, has:

- `lib/replay/src/feed.rs:2671-2677`: a nonfatal ambiguous-lineage warning and
  increment of `CONFIRMED_VIOLATION` when the chain's ambiguity count increases.
- `lib/replay/src/feed.rs:2069-2088`: the separate root-violation error path,
  which also increments that counter and returns a fatal replay error.
- `lib/replay/src/metrics.rs:513-515`: a stale fatal-only HELP description.

The bounded runtime log showed the nonfatal warning, "confirmed-chain
ambiguous lineage recorded", with root application left to adjudicate. No
root-fatal evidence appeared in the inspected ranges. Code behavior takes
precedence over the misleading HELP prose; no source or metadata was changed.

## Log Evidence and Continuity

The log inode stayed `16427035`. Its size grew from `1023206700` bytes at S1's
resource sample to `1035375331` at S2's. Their log mtimes were respectively
`2026-09-06 07:56:26.947833597 +0200` and
`2026-09-06 07:58:26.055024394 +0200`.

One eight-MiB tail was read at
`2026-09-06T05:59:07.332919318Z-05:59:07.413704306Z`. Its 29692 complete lines
spanned `05:57:32.292029Z` through `05:59:07.216103Z`. The first partial line
was discarded. It contained 203 ambiguous-lineage warnings and zero selected
error/panic/fatal/halt/exit/checkpoint/`assign_program`/named vote-error alerts.

A subsequent read started at byte offset `1038606918`, the preceding stat's
file size, and read at most two MiB. It was not another whole-log scan. Its
first retained line was a cluster-finalized event at
`2026-09-06T05:59:07.628948Z`, slot `444718961`. It contained 56 scratch-freeze
and 56 slot-replayed records and zero selected alerts. The bounded read ended
in a partial line at `05:59:24.279554Z`; that partial line is not evidence of a
complete event. Because the file could grow between stat and tail, a small
overlap at the excerpt boundary cannot be excluded.

Last complete observed successful scratch freeze:

```text
2026-09-06T05:59:24.269273Z DEBUG bm_replay::observer
scratch frozen: raw writes verified
scratch_id=32424 slot=444719050 speculative=false writes=2543
```

It was followed by:

```text
2026-09-06T05:59:24.274287Z INFO bm_replay::feed
slot replayed slot=444719050 entries=967 transactions=1178
```

A periodic log event at `2026-09-06T05:59:15.533481Z` supplied further bounded
continuity and accounting evidence:

| Field | Value |
|---|---:|
| `current_slot` / `tip_slot` | 444719021 / 444719022 |
| `replay_lag_slots` | 1 |
| `replay_slots_per_sec` / `tip_slots_per_sec` | 3.164897631789498 / 3.1761306937789504 |
| `bankhash_computed` | 32396 |
| `bankhash_matched` / `bankhash_reconciled` | 32363 / 32363 |
| `bankhash_computed_unreconciled` | 27 |
| `bankhash_computed_pending` / `bankhash_confirmed_cluster_pending` | 6 / 0 |
| `bankhash_mismatched` | 0 |
| `oldest_unreconciled` / `oracle_floor` | 444712162 / 444710830 |
| `oracle_reconciled_frontier` | 444719020 |

This again satisfies `32396 = 32363 + 27 + 6`. No halt was observed in the
inspected ranges. Same PID/start-time token, matching executable identity,
growing same-inode log, and advancing counters support continuity, not a proof
that every intervening moment was healthy. Earlier uninspected log history was
not searched exhaustively.

## Resources

Resource observations immediately followed the scrapes; the SSH payloads ended
at `2026-09-06T05:56:27.129941256Z` and
`2026-09-06T05:58:26.088856344Z` respectively. `/proc` kB values below are
reported as KiB. Small ps/status differences reflect separate live reads.

| Observation | S1 | S2 |
|---|---:|---:|
| Process age, seconds | 10851 | 10970 |
| `/proc/status` RSS, KiB | 48091208 | 48229760 |
| Anonymous RSS, KiB | 11351832 | 11350924 |
| File-backed RSS, KiB | 36739376 | 36878836 |
| RSS high-water mark, KiB | 51013992 | 51013992 |
| Process threads | 100 | 100 |
| Process swap, KiB | 0 | 0 |
| Host MemTotal, KiB | 65844800 | 65844800 |
| Host MemAvailable, KiB | 48911024 | 48876000 |
| Host MemFree, KiB | 880548 | 909200 |
| Host Cached, KiB | 49963524 | 49919896 |
| Host Dirty, KiB | 223720 | 165992 |
| Host Writeback, KiB | 0 | 0 |
| Host swap total/free, KiB | 0 / 0 | 0 / 0 |
| Filesystem available bytes (`df`) | 826292420608 | 826279985152 |
| Filesystem utilization | 61% | 61% |
| `bm_store_disk_available_bytes` | 826292654080 | 826280054784 |
| Process major faults | 3819259 | 3851292 |
| Host `pgmajfault` | 24654614 | 24686787 |
| Host `pgscan_direct` | 38779185 | 38779185 |
| Host `pgsteal_direct` | 33174520 | 33174520 |
| Host `pgscan_kswapd` | 1989360896 | 1990128590 |
| Host `pgsteal_kswapd` | 1859213575 | 1859795698 |
| Host `allocstall_movable` | 530846 | 530851 |
| Host `allocstall_normal` | 2859 | 2859 |
| Host `compact_stall` | 4623 | 4630 |
| Host `oom_kill` | 2 | 2 |
| Memory PSI `some` total, microseconds | 561250169 | 561393560 |
| Memory PSI `full` total, microseconds | 531751437 | 531881898 |
| I/O PSI `some` avg10 / avg60 / avg300 | 0.26 / 0.16 / 0.10 | 0.00 / 0.07 / 0.09 |
| I/O PSI `full` avg10 / avg60 / avg300 | 0.24 / 0.13 / 0.08 | 0.00 / 0.04 / 0.06 |

RSS was approximately 46 GiB, predominantly file-backed, with about 769.5 GiB
filesystem availability. There was background reclaim and approximately 269
process major faults per second. Direct-reclaim scan/steal counters did not
increase, while `allocstall_movable` increased by five. Memory PSI avg10,
avg60, and avg300 all read `0.00`, but cumulative totals recorded about 143 ms
`some` and 130 ms `full` pressure during the interval. No new OOM kill was
recorded; the existing count of two is host history, not attributed here to
this process. These observations are not a memory-envelope acceptance result.

## P1 Check

At `2026-09-06T05:56:47.505118532Z-05:56:47.528226008Z`, P1 was clean on
`v0.1-spec-replay` at `a0bc17afa328760f60dff913e25dc128f7a1a009`.
`tmux list-sessions` reported no server, and `ps -C bm,cargo,make` returned
only its header. Its recorded interrupted extraction was neither inspected nor
touched and was not reclassified as reusable.

## Command Record

The following are the actual commands or contiguous command payloads used,
with stdout summarized above rather than embedding the large runtime lines.
The two metrics/resource payloads were identical except that S2 began with
`sleep 65`. These commands record past evidence collection; their inclusion
does not grant future access. Fixed PID, revision, paths, and offsets identify
this run and must not be assumed current in a later session.

### Identity

The initial preflight also ran `hostname`, listed sessions, read the bm argv,
and statted the log. Its first/last `date -u +INS` commands mistakenly printed
literal `INS`; those are not valid timestamps and are not used for dating
evidence. All samples and the final identity check used the corrected format.
The final identity payload was:

```bash
ssh -o BatchMode=yes -o ConnectTimeout=10 bm-eu-a1 '
date -u +%Y-%m-%dT%H:%M:%S.%NZ
GIT_OPTIONAL_LOCKS=0 git -C /home/bm/prototype status --porcelain=v1 --branch --untracked-files=normal
GIT_OPTIONAL_LOCKS=0 git -C /home/bm/prototype rev-parse HEAD
tmux list-panes -a -F "#{session_name}:#{window_index}.#{pane_index} pid=#{pane_pid} dead=#{pane_dead} exit=#{pane_dead_status} command=#{pane_current_command} path=#{pane_current_path}"
TZ=UTC ps -C bm,cargo,make -o pid,ppid,lstart,etimes,stat,rss,comm
readlink /proc/3106072/exe
stat -Lc "%n device=%d inode=%i size=%s mtime=%y" /proc/3106072/exe /home/bm/prototype/target/release/bm
sha256sum /proc/3106072/exe /home/bm/prototype/target/release/bm
GIT_OPTIONAL_LOCKS=0 git -C /home/bm/prototype show HEAD:lib/replay/src/feed.rs | rg -n -A 10 -B 5 "confirmed_chain.stats\(\).ambiguous > before|root violation|gauge!\(OVERLAY_UNSEALED_SLOTS\)"
GIT_OPTIONAL_LOCKS=0 git -C /home/bm/prototype show HEAD:lib/replay/src/metrics.rs | rg -n -A 4 "CONFIRMED_VIOLATION,"
'
```

That SSH session continued with the incremental log read below, then the final
UTC timestamp. The initial preflight's additional commands were:

```bash
hostname
tmux list-sessions -F "#{session_name} created=#{session_created} windows=#{session_windows} attached=#{session_attached}"
ps -C bm,cargo,make -o pid,ppid,lstart,etimes,stat,rss,vsz,comm
tr "\000" " " < /proc/3106072/cmdline
printf "\n"
```

### Metrics and Resources

```bash
ssh -o BatchMode=yes -o ConnectTimeout=10 bm-eu-a1 '
date -u +%Y-%m-%dT%H:%M:%S.%NZ
curl --noproxy "*" --connect-timeout 3 --max-time 10 --max-filesize 2097152 -fsS http://127.0.0.1:9100/metrics | rg "^bm_(bankhash_|bank_slot |tip_slot |fatal|replay_(executed_frontier|oracle_reconciled_frontier|lag_slots|slots_total|heartbeat_total|parent_stall|gate_waiting|frontier_stall_seconds|buffered_dropped_total|cluster_|confirmed_|overlay_unsealed_slots|observer_|shadow_(hsf_best_slot|processed_slot)|vote_scan_ns_total)|forkchoice_|overlay_(flush_|slots_committed_total|hot_accounts)|shred_prefetch_faults_total|prefilter_|decode_|repair_(shreds_inserted_total|completed_total)|votelistener_|store_disk_available_bytes)|^bm_replay_vote_candidates_total.*mode=\"canonical\""
date -u +%Y-%m-%dT%H:%M:%S.%NZ
TZ=UTC ps -p 3106072 -o pid,ppid,lstart,etimes,stat,rss,vsz,pcpu,comm
rg "^(Name|State|VmPeak|VmSize|VmHWM|VmRSS|RssAnon|RssFile|RssShmem|VmSwap|Threads):" /proc/3106072/status
rg "^[0-9]" /proc/3106072/stat /proc/uptime
rg "^(MemTotal|MemFree|MemAvailable|Buffers|Cached|SwapCached|Active|Inactive|AnonPages|Mapped|Slab|SReclaimable|SUnreclaim|SwapTotal|SwapFree|Dirty|Writeback):" /proc/meminfo
rg "^(pgfault|pgmajfault|pgscan_|pgsteal_|allocstall|pswpin|pswpout|oom_kill|compact_stall|workingset_refault)" /proc/vmstat
rg "^(some|full)" /proc/pressure/memory /proc/pressure/io
df -B1 /home/bm/.blockmachine/canary-30c8027/ledger
stat -c "%n inode=%i size=%s mtime=%y" /home/bm/.blockmachine/canary-30c8027/logs/bm-20260906T025535Z.log
date -u +%Y-%m-%dT%H:%M:%S.%NZ
'
```

The filter is preserved as executed: `repair_shreds_inserted_total` was a
mistaken alternative and did not match the actual `bm_repair_inserted_total`.
No repair-inserted delta is claimed. Repair completions and direct ingress
were selected successfully.

### Bounded Log and Store Metadata

This was the eight-MiB-tail and metadata SSH payload. The AWK program retained
only first/last evidence, counts, and at most eight selected alerts in stdout.

```bash
ssh -o BatchMode=yes -o ConnectTimeout=10 bm-eu-a1 '
date -u +%Y-%m-%dT%H:%M:%S.%NZ
stat -c "%n inode=%i size=%s mtime=%y" /home/bm/.blockmachine/canary-30c8027/logs/bm-20260906T025535Z.log
tail -c 8388608 /home/bm/.blockmachine/canary-30c8027/logs/bm-20260906T025535Z.log | LC_ALL=C awk '\''NR == 1 { next } { gsub(/\033\[[0-9;]*m/, ""); if (first == "") first=$0; last=$0; lines++ } /slot replayed|bank frozen|bank freeze|slot frozen|slot freeze|freeze bank|replay progress|replay stats|replay feed:|replay frontier|oldest_unreconciled=/ { runtime_count++; if (runtime_first == "") runtime_first=$0; runtime_last=$0 } /freeze|frozen|slot replayed/ { freeze_count++; if (freeze_first == "") freeze_first=$0; freeze_last=$0 } /confirmed-chain ambiguous lineage/ { ambiguous_count++; ambiguous_last=$0 } /ERROR|panicked|fatal|halted|halt |checkpoint|exited status=|assign_program|SlotHashMismatch|AccountNotFound|scratch.*(mismatch|stranded|missing|late)/ { alert_count++; if (alert_count <= 8) print "ALERT: " $0; alert_last=$0 } END { print "bounded_tail_bytes=8388608 complete_lines=" lines; print "FIRST: " first; print "LAST: " last; print "runtime_count=" runtime_count+0; print "RUNTIME_FIRST: " runtime_first; print "RUNTIME_LAST: " runtime_last; print "freeze_or_replayed_count=" freeze_count+0; print "FREEZE_FIRST: " freeze_first; print "FREEZE_LAST: " freeze_last; print "ambiguous_lineage_count=" ambiguous_count+0; print "AMBIGUOUS_LAST: " ambiguous_last; print "alert_count=" alert_count+0; print "ALERT_LAST: " alert_last }'\''
for p in /home/bm/.blockmachine/canary-30c8027/ledger/extracted/db/delta/dirty /home/bm/.blockmachine/canary-30c8027/ledger/extracted/db/state.bin /home/bm/.blockmachine/canary-30c8027/ledger/extracted/db/state.bin.tmp /home/bm/.blockmachine/canary-30c8027/ledger/extracted/db/meta/resume_checkpoint; do
if [ -e "$p" ]; then stat -c "%n type=%F size=%s mtime=%y" "$p"; else printf "absent %s\n" "$p"; fi
done
date -u +%Y-%m-%dT%H:%M:%S.%NZ
'
```

The final identity session continued with this incremental log-read payload
before its closing timestamp. It retained at most four selected alerts:

```bash
dd if=/home/bm/.blockmachine/canary-30c8027/logs/bm-20260906T025535Z.log iflag=skip_bytes,count_bytes skip=1038606918 count=2097152 status=none | LC_ALL=C awk 'NR == 1 { next } { gsub(/\033\[[0-9;]*m/, ""); if (first == "") first=$0; last=$0; lines++ } /scratch frozen: raw writes verified/ { freeze_count++; freeze_last=$0 } /slot replayed/ { replay_count++; replay_last=$0 } /oldest_unreconciled=/ { progress_last=$0 } /ERROR|panicked|fatal|halted|halt |checkpoint|exited status=|assign_program|SlotHashMismatch|AccountNotFound/ { alerts++; if (alerts<=4) print "ALERT: " $0 } END { print "bounded_new_bytes_max=2097152 start_offset=1038606918 lines=" lines; print "FIRST: " first; print "LAST: " last; print "scratch_freeze_count=" freeze_count+0; print "LAST_FREEZE: " freeze_last; print "slot_replayed_count=" replay_count+0; print "LAST_REPLAY: " replay_last; print "LAST_PROGRESS: " progress_last; print "alert_count=" alerts+0 }'
date -u +%Y-%m-%dT%H:%M:%S.%NZ
```

### P1

```bash
ssh -o BatchMode=yes -o ConnectTimeout=10 bm-eu-p1 '
date -u +%Y-%m-%dT%H:%M:%S.%NZ
hostname
GIT_OPTIONAL_LOCKS=0 git -C /home/bm/prototype status --porcelain=v1 --branch --untracked-files=normal
GIT_OPTIONAL_LOCKS=0 git -C /home/bm/prototype rev-parse HEAD
tmux list-sessions -F "#{session_name}"
ps -C bm,cargo,make -o pid,ppid,lstart,etimes,stat,rss,comm
date -u +%Y-%m-%dT%H:%M:%S.%NZ
'
```

## Classification and Limits

At handoff, A1 remained active and near tip with advancing exact oracle matches,
continuing direct ingress, no newly observed age-outs, no mismatch, no captured
fatal/halt, zero prefetch faults, and zero flush errors. Confidence is high for
that bounded classification. The existing **Keep Running** decision remained
in effect; no stop or rotation was performed or authorized by the inspection.

This evidence does not prove continuous healthy runtime, the original
30-minute at-tip observation target, canary acceptance, STRAND attribution or
resolution, RESUME-STARVE resolution, speculative divergence acceptance,
retained-branch memory bounds, a fresh/resume acceptance pair, or the 48-hour
soak. In particular, the 27 existing age-outs remain a coverage limitation,
and zero observer retention supplies no branch-memory stress evidence.

The next action allowed by the inspection scope was to leave the run, checkout,
and stores unchanged and continue bounded read-only observation under Keep
Running. A later task must obtain the applicable operator decision and recheck
live state before any lifecycle or checkout change. This report preserves that
handoff; it does not itself authorize those changes or store reuse.

## Final Handoff Observation (07:46Z)

Read-only recheck at `2026-09-06T07:45:53.008037415Z-07:45:53.201078155Z`:
A1 remained clean at `30c8027b0cae4d4968acf78146c165159256711a`, not the local candidate.
PID `3106072` (start `02:55:34Z`) and live tmux `bm-canary-30c8027:1.1` were unchanged.
Both `/proc/3106072/exe` and checkout binary retained device/inode/size `65027/934040/41606200`
and SHA-256 `1c54710fa1b5c93185649ae988102d7ef12fdbe2a5b0869a08b2e60ea1fc97ac`.
One metrics scrape ran at `2026-09-06T07:46:16.788962988Z-07:46:16.925182600Z`.

| Observation | Final Sample |
|---|---:|
| Computed / matched / mismatch | 52660 / 52604 / 0 |
| Computed age-outs / computed pending / cluster pending | 44 / 12 / 0 |
| Oracle floor / oldest unreconciled | 444731094 / 444733099 |
| Executed / oracle reconciled frontier / tip | 444739285 / 444739283 / 444739288 |
| Reported lag / cluster confirmed / cluster finalized | 0 / 444739287 / 444739252 |
| Finalized lag / unsealed slots | 35 / 36 |
| Flush error / backlog / prefetch faults | 0 / 0 / 0 |
| Canonical successful-none / executed-failed-other | 35107212 / 312307 |
| Direct decode inserted / prefilter packets | 29628756 / 56474945 |
| Observer retained banks / scratch bytes | 0 / 0 |
| `bm_fatal` | Absent |

Exact equation: **52660 = 52604 matched + 44 age-outs + 12 computed pending**.
Versus S2, computed rose **20422**, matched **20399**, age-outs **17**, pending **6**:
`20422 = 20399 + 17 + 6`. The added age-outs are real coverage loss, not acceptance.
Matching remains near the executed frontier; no current starvation signature or fatal
incident was captured, but this single later scrape cannot exclude intervening episodes.
Other canonical verdict/error series were absent, including `AccountNotFound` and
`SlotHashMismatch`; `other` failures remain unattributed. Direct decode rose `13119008`.
At resource end `2026-09-06T07:46:16.950855788Z`, PID age was `17441` seconds (`Sl+`),
RSS `47876656` KiB (anon `12616888`, file `35259768`, swap `0`); disk available
`825510719488` bytes, 61% used. No logs or store contents were read in this follow-up.
**Keep Running** remained in effect: no signals, stop, rotation, reuse, or automatic actions.
Earlier samples remain historical; no continuous/original at-tip-duration acceptance is
proven, and zero observer retention still supplies no retained-branch memory exercise.

Identity used the read-only git/tmux/ps/readlink/stat/sha256sum commands recorded above.
The final scrape/resource payload below used `ssh -o BatchMode=yes -o ConnectTimeout=10 bm-eu-a1`:
```bash
date -u +%Y-%m-%dT%H:%M:%S.%NZ
curl --noproxy "*" --connect-timeout 3 --max-time 10 --max-filesize 2097152 -fsS http://127.0.0.1:9100/metrics | rg "^bm_(bankhash_|fatal|tip_slot |replay_(executed_frontier|oracle_reconciled_frontier|lag_slots|cluster_(confirmed_tip|finalized_tip|finalized_lag_slots)|overlay_unsealed_slots|observer_(pending_banks|scratch_bytes))|overlay_flush_(error|backlog)|shred_prefetch_faults_total|decode_inserted_total|prefilter_packets_total)|^bm_replay_vote_candidates_total.*mode=\"canonical\""
date -u +%Y-%m-%dT%H:%M:%S.%NZ
TZ=UTC ps -p 3106072 -o pid,ppid,lstart,etimes,stat,rss,comm
rg "^(VmRSS|RssAnon|RssFile|VmSwap):" /proc/3106072/status
df -B1 /home/bm/.blockmachine/canary-30c8027/ledger
date -u +%Y-%m-%dT%H:%M:%S.%NZ
```
