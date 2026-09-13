# Required-root preparation follow-up

**Correction:** the first deployed adjustment below changed
`prefetch_read_indices`, not the `commit_slot` call site. With account-payload
preparation enabled, it did not change the active root path. Its2.083/s sample
and119.78ms root barrier are not evidence for uncapped root preparation. The
wiring error was found by rereading the actual callers after that observation.

The first payload candidate removed execution-worker account-data faults, but
1980/2203 faults in a later five-second capture came from the root flush worker's
snapshot-index lookups. Source review found root membership preparation shared
the optional64MiB lookahead cap. Root commits now stream the complete required
membership set through the same bounded queue/buffers. Optional transaction
lookahead retains its separate limits.

The regression distinguishes exhausted optional preparation from required
preparation. Full D1 gate passed (replay449/2 ignored, store54); a mutable-const
reference warning found during the focused check was corrected with a local
remaining-budget variable. The prior run clean-stopped and checkpoint verification
passed before deployment.

Runtime d2a4fd4 + diff SHA256
`3a71ae6ef23e5d6b6df625d639f70e11e9311b600cd6867c3a00f18000840d48`.
Executable SHA256
`edd7f882f4623c2df959decbeea9a206902a3069b754125ba9cd6b9fa998028b`.
PID765474, tmux `bm-base-io-2`; same32MiB index +128MiB payload preparation
budgets and4,127,195,136-byte account cache. This run subsequently clean-stopped
and verified checkpoint publication.

## Corrected commit path

`commit_slot` now calls `prefetch_required_indices`; optional read preparation
again uses its bounded allowance. The integration regression builds1536 distinct
48KiB membership windows (72MiB total) and asserts that the actual root commit
reads every one through the batch reader, including the tail beyond64MiB.
Full D1 gate passed (replay449/2 ignored, store55).

Corrected runtime source diff SHA256:
`4b070556705ae2b0924050baebd44b0916a3947a04633a606450646c635120cc`.
Executable SHA256:
`ca928f57b69e422a529512010fb6360891c27cc2f0e00c991277ec76f4462998`.
Launched in tmux `bm-base-io-3`, same budgets and selected clean store. Live
validation of this corrected path is pending.

## Latest measured state and handoff

The corrected32MiB-index configuration advanced327 slots/120.187s (2.721/s),
with89.25ms root barrier/slot. A five-second capture showed only1 root-flush index
fault, so required checks reached the batch reader, but explicit root reads still
cost time. The run clean-stopped and its checkpoint was verified.

The same executable then ran with **128MiB index +128MiB payload preparation**
and **4,026,531,840 bytes account cache**, still4GiB combined configured budgets.
The05:27:12–05:32:12 five-minute sample advanced910 slots (3.032/s), gap15303→15340,
20.85 major faults/advanced slot,30.74ms root barrier/slot. No new mismatches;
two unreconciled age-outs occurred. This does not pass sustained catch-up/coverage.

The subsequent10.020s scheduler capture measured execution-worker paging waits
of **0.009062s**, versus4.222539s in the earlier fresh baseline; flush-worker
matched paging waits were0. Feed/coordinator matched io_uring wait was0.416336s
and paging wait0.149614s; flush io_uring wait0.016956s. These are classified thread
times with shared role names and incomplete attribution, not an exhaustive
critical-path proof. The main paging stall is substantially reduced. Remaining
CPU/filter/dispatch work, exposed preparation/root time and sustained performance
still require measurement; the full no-mmap engine is not complete.

Current identity checked at05:51:33UTC: PID782212, tmux `bm-base-io-4`, unchanged
source diff4b070556...; running/checkout executable device/inode65027:677639.
Log `/home/bm/.blockmachine/logs/bm-20260913T052350Z.log`. Default ledger/snapshots
and network settings; the budgets above are the selected overrides. No perf
recorder remains. `/tmp` remains4096 bytes; root disk available442,284,204,032
bytes after rebuilding the fresh store and running the subsequent experiments.
The latest long sampling command was interrupted; no result from it is claimed.

All changes remain uncommitted on local branch `bm-storage-uring`. The candidate
remains opt-in, with default mmap fallback paths and mutable-delta implementation
retained. D1 is left advancing for continued investigation, not handed off as a
passed storage or overall MVP acceptance result.
