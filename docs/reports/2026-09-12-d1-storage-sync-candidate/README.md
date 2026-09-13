# D1 segment-sync candidate — 2026-09-12

[Flamegraphs](index.html) · [Summary](summary.json) ·
[Baseline and authorization](../2026-09-12-d1-storage-baseline/README.md)

## Identity

PID565871, tmux `bm-storage-sync-1`, log
`/home/bm/.blockmachine/logs/bm-20260912T213044Z.log`, normal Makefile paths/flags.
Base d2a4fd4 plus exact tracked diff SHA256
`2d0cc40c9a3f5453138c00e6f1790e179705455ec8d0b77ad1004ebc0ef1fd6f`.
The capture manifest preserves that diff. Raw profiles:
`/home/bm/.blockmachine/logs/profile-20260912T213638Z-bm-eu-d1`.

## Result and limits

The 10s scheduler capture contains **zero matched flush-thread fsync time**, versus
196.630ms in the unchanged-process baseline. Flush paging remains:1.071297s of
matched thread time versus0.669872s before. The profiled scheduler envelope has
101.12ms root flush-barrier/advanced slot. Paging is still on the writer path;
the candidate does not establish storage-independent replay performance.

First unprofiled30.059s sample advanced87 slots (2.894/s). This is a restarted,
warming process and a different slot population from the baseline2.530/s. It is
not a causal speedup result. The complete later unprofiled sample is retained in
summary.json under `baseline-214424`:63 slots/30.061s, **2.096/s**, root
flush-barrier87.69ms/advanced slot, gap20,810→20,841. Both captures and resource
envelopes should be used rather than selecting only the faster first window.

CPU49Hz and scheduler/switch profiles, plus CPU199Hz repeat, all completed without
bound stops. Unknown call ancestry and unmatched events remain explicitly
unattributed. `ops/profile-storage-summary.py profile.json --top 0` reproduces the
flush fsync/paging totals. These are thread-time classifications, not additive
feed-wall costs.

After capture, `make stop` returned bm exit0 and verified the clean checkpoint.
Thus the changed pre-publication segment inode/directory sync path also completed
on the live populated D1 store. No historical terminal store was selected.

## Measured startup follow-up

The sync-only resume spent246.402s opening the store. A bounded5s startup CPU
profile at `/home/bm/.blockmachine/logs/profile-20260912T213339Z-bm-eu-d1`
(`pilot-213339.data`) had244 samples, zero lost samples.95.08% of sampled ancestry
was File::read; stacks resolve through read_validated_state, HashingReader,
bincode fixed-array/u8 deserialization and read syscalls. Device sampling showed
essentially idle disk during that CPU-bound interval. The state file was
460,967,008 bytes.

The second candidate adds a64KiB BufReader beneath the existing bounded/hash
reader. It retains payload-consumption, checksum, envelope and trailing-byte
validation. Local store44 and full D1 gate passed. After a verified clean stop,
resume in `bm-storage-sync-2` (PID576274) opened the successor checkpoint in
**15.674s**. A subsequent diagnostic build reopened in15.455s. Checkpoint sizes,
cache residency and slot populations are not identical; these are observed
end-to-end reopen times, not a controlled speedup ratio or replay improvement.

Second-candidate diff SHA256:
`7099f96f74e778318ebf533939ea0a4b03149e9443674314193131d511901625`.
Executable SHA256:
`49534c559cd1882f98a5cb6326052271da3aee675e02dec47efe758c8fc4c6bd`.
Log: `/home/bm/.blockmachine/logs/bm-20260912T214715Z.log`.
That run also clean-stopped and passed checkpoint verification before installing
the next bounded rooted-write-shape diagnostic.
