# P1 and D1 schema-v10 cold-run terminal report

**Published:** 2026-08-12 UTC  
**Code:** `54aea8b08426f46bca91e87f823a595c335c7624`, schema v10,
Agave 4.1.2  
**Hosts:** `bm-eu-p1` and `bm-eu-d1`, Netcup Nuremberg, 12 vCPU,
31-GiB-class RAM, Linux 6.12.101, no swap  
**Ingress:** P1 Jito ShredStream proxy forwarding to P1 loopback and D1 public
UDP 8001; UDP repair on both hosts  
**Policy:** unguarded, no runtime watchdog, no automatic bm restart

## Result

Both exact schema-v10 cold runs completed bootstrap, caught up, held the tip,
and exact-matched all oracle-reconciled slots at the coordinated
2026-08-10 checkpoint. Both later terminated without a clean checkpoint. P1 was
kernel OOM-killed after a confirmation-gate stall filled the protected shred
working set. D1 later failed closed on an undecodable slot after a Jito block
engine degradation and large repair recovery burst.

These are two distinct terminal mechanisms:

- P1 directly proves that removing periodic checkpoint work did not establish
  the 32-GiB memory envelope. The immediate retained state was a 12,040-second
  gate stall with the full 8,192-slot Zone H resident, not the historical
  `checkpoint interval + flush queue + 1` geometry.
- D1 directly proves that the process received an invalid entry stream for the
  selected completed slot after Jito degradation and repair catch-up. bm
  declared `bm_fatal{reason="window"}=1`, refused checkpoint authorization, and
  exited nonzero. The existing P0-10 hash-blind slot/FEC assembly gap is a
  plausible conversion mechanism, but the retained evidence does not prove
  which shred variants formed that slot.

Neither run authorizes reuse of its mutated schema-v10 store. Both require a
fresh network snapshot. Neither closes the memory, clean-shutdown/resume,
recovery, epoch-boundary, fidelity-promotion, or 48-hour acceptance gates.

## Provenance

| Field | P1 | D1 |
|---|---|---|
| Binary SHA-256 | `baaba9c9aa24a47dc05b93214d3e87ce0dc1887dd410480ed16bfde08067c37a` | `897d9faff0131e39a0d9eddfce3b5350d6891e7425c2765cf2c9e84983d0b1b3` |
| Start | 2026-08-09 21:37:12 UTC | 2026-08-09 23:35:24 UTC tmux session; bm PID 47016 launched during commissioning |
| Stop | 2026-08-10 23:08:39 UTC | 2026-08-12 04:21:04 UTC |
| Runtime | 25h31m27s | about 52h46m |
| Snapshot pair | `438246140+438275047` | `438246140+438291752` |
| Read cache | portable 4 GiB | portable 4 GiB |
| Process manager | systemd, `Restart=no` | attended tmux, no bm systemd unit |
| Terminal class | global kernel OOM kill | bm fatal window decode, nonzero exit |

The P1 deployment and launch provenance is recorded in the
[P1 launch report](2026-08-09-p1-schema-v10-cold-launch.md). D1 host and launch
provenance is recorded in the
[D1 commissioning report](2026-08-10-bm-eu-d1-debian-commissioning.md). The
[coordinated live checkpoint](2026-08-10-p1-d1-schema-v10-live-check.md) remains
the pre-terminal tip-hold and six-hour memory sample.

## P1 OOM

### Timeline

| UTC | Event |
|---|---|
| Aug 9 21:37:12 | Exact schema-v10 process started from empty roots. |
| Aug 9 21:38:08 | 118.6-GB pure-pipe full snapshot stream began. |
| Aug 10 11:36:51 | Coordinated checkpoint: phase 9, lag 0, 2.386 slots/s, exact accounting, fatal state zero. |
| Aug 10 about 19:48 | Replay stopped advancing at frontier `438454329`; child `438454330` remained unconfirmed with zero subtree stake. |
| Aug 10 23:08:37 | Last feed sample: stall 12,040.9 s, lag 38,191, gate waiting, replay rate effectively zero. |
| Aug 10 23:08:39 | A shred receiver fault invoked the global OOM killer; Linux killed bm PID 450845. |

There was no runtime deadline, memory guard, swap, or automatic restart. The
shred receiver thread that faulted is the messenger, not an ownership
attribution for all resident memory.

### Terminal replay and fidelity

The last synchronized feed sample recorded:

| Metric | Value |
|---|---:|
| Executed frontier | `438454329` |
| Oracle-reconciled frontier | `438454328` |
| Gossip-vote tip | `438492520` |
| Replay lag | `38,191` slots |
| Frontier stall | `12,040.9` seconds |
| Fork-choice confirmed tip | `438454329` |
| Fork-choice heaviest tip | `438454330` |
| Gate waiting / child subtree stake | `1` / `0` |
| Replay buffered slots | `8,192` |
| Computed bank hashes | `177,799` |
| Matched / reconciled | `177,788` |
| Explicitly unreconciled | `10` |
| Pending | `1` |
| Reconciled mismatches | `0` |
| Cluster-only / disagreements | `0 / 0` |
| Overlay flush backlog | `0` |

Accounting closes exactly at the terminal synchronized sample:

```text
177799 computed = 177788 matched/reconciled + 10 explicitly unreconciled + 1 pending
```

As always, `mismatched=0` means among oracle-reconciled slots on this exact
artifact and run. It is not contiguous verification coverage.

### Retained shred state

The final shred sample, two seconds before the kill, recorded:

| Metric | Value |
|---|---:|
| Resident Zone-H slots | `8,192` |
| Resident primary shred payload | `13,105,886,208` bytes (12.21 GiB) |
| Complete slots in the total window | `38,187` |
| Incomplete slots | `1` |
| Window span | `38,196` slots |
| Disk overflow | `43,117,656,020` bytes (40.16 GiB) |
| Promotions | `8,245` |
| Prefetch faults | `0` |

The ring behaved according to its configured frontier anchor: the first 8,192
slots above the stalled frontier were deliberately protected in RAM, while the
far-ahead continuation spilled to disk. The problem is the host envelope under
an unbounded-duration confirmation stall: the configured resident working set
alone reached 12.21 GiB while the rest of the process continued to retain its
accounts, cache, indexes, and allocator state.

This is not the older checkpoint-pressure mechanism. Schema v10 had no periodic
generation duty, and the terminal overlay flush backlog was zero. The process
had stopped executing slots because the 52% gate would not release child
`438454330`, while ingest continued at cluster pace.

### Kernel evidence

systemd recorded `Result=oom-kill`, signal 9, no restart, and a 30.2-GiB unit
memory peak. The kernel dump identified bm as the global OOM victim:

| Kernel field | Value |
|---|---:|
| Anonymous RSS | `29,472,620 KiB` (28.11 GiB) |
| Page tables | `860,192 KiB` (0.82 GiB) |
| File RSS | `480 KiB` |
| Total virtual memory | `618,415,304 KiB` |
| Swap | `0 KiB` |

The final five-second node sample before the kill showed 30,408,241,152 bytes
of host anonymous pages, 884,744,192 bytes of page tables, and only
1,248,120,832 bytes `MemAvailable`. At the kernel dump, file cache was
effectively absent and only about 176 MiB of free pages remained.

bm had no opportunity to flush terminal counters or publish a clean checkpoint.
Under schema v10 the mutated store remains dirty and is intentionally
non-resumable.

## D1 fatal decode

### Jito degradation and recovery timeline

The P1-hosted Jito proxy supplies D1's only live shred ingress. Its journal
records the upstream incident directly:

| UTC | Event |
|---|---|
| Aug 12 04:05:22 | Heartbeat send failed with gRPC `Unknown: transport error`. |
| 04:09:52, 04:12:11, 04:14:31 | Repeated block-engine transport connection errors. |
| Through 04:16:12 | Proxy listen metrics repeatedly reported zero packets. |
| 04:16:18 | Brief receipt burst: 3,222 received, 6,396 successful destination forwards, zero forward failures. |
| 04:16:35-04:16:51 | A larger receipt burst arrived; D1's live edge jumped from `438737545` to `438741271` and then `438741551`. |
| 04:16:50 | Another transport connection error. |
| 04:16:55 onward | Block engine repeatedly returned gRPC `FailedPrecondition: "Solana network is degraded."` every five seconds. |
| 04:20:41 | Proxy interval reported zero successful heartbeats, two failed heartbeats, and 49 client restarts. |
| 04:20:59 | D1 halted while taking slot `438738659`. |

The proxy service itself remained running and reported zero UDP forward
failures. "Jito down" here means the upstream block-engine stream was degraded
and intermittently delivered no shreds; it does not mean the local proxy process
or P1-to-D1 UDP forwarding service exited.

D1's repair service reacted to the multi-thousand-slot gap. Before recovery it
was sending about 600 requests per ten-second interval with no responses. From
04:16:44 onward, intervals carried tens of thousands of signature-verified
responses, peaking at 88,592 forwarded responses in the final minute. Repair
reported zero request errors, no-peer failures, signature-verification failures,
nonce mismatches, or repair-to-decode drops.

### Fatal error

D1 replayed through slot `438738658`, then `ShredWindow::take_slot` deshredded
the completed data ranges for the next selected slot and failed wincode entry
decoding:

```text
2026-08-12T04:20:59.757666Z INFO  bm_replay::feed: slot replayed slot=438738658
2026-08-12T04:20:59.759605Z ERROR bm_replay::feed: replay feed halted \
  error=entry decode failed: Sequence length would overflow length encoding scheme: u16::MAX
```

The immediate code path is `decode_slot_entries` in
`lib/shred/src/window.rs`: ordered payloads are deshredded at each
`DATA_COMPLETE_SHRED` boundary and decoded as
`WincodeVec<Entry, MaxDataShredsLen>`. The resulting bytes were not a valid
entry vector.

bm emitted `bm_fatal{reason="window"}=1`, returned a fatal `FeedExit`, refused
checkpoint authorization, left the mutated store dirty, and exited nonzero:

```text
replay feed exited fatal without checkpoint authorization
shutdown is not checkpoint-authorized; leaving mutated store dirty
fatal replay/store halt - exiting non-zero bank_slot=438738658
```

There was no OOM, reboot, external signal, or host failure. D1 retained about
12.0 GiB `MemAvailable` at the last sample, and Alloy plus Unix-node telemetry
remained up after bm exited.

### Terminal replay and fidelity

| Metric | Value |
|---|---:|
| Executed frontier | `438738658` |
| Oracle-reconciled frontier | `438738657` |
| Gossip-vote tip | `438742151` |
| Replay lag | `3,493` slots |
| Replay rate | `5.494 slots/s` |
| Computed bank hashes | `429,493` |
| Matched / reconciled | `429,445` |
| Explicitly unreconciled | `44` |
| Pending | `4` |
| Reconciled mismatches | `0` |
| Fatal reason | `window` |
| Resident primary shred payload | `379,753,416` bytes |
| Disk overflow | `12,663,600` bytes |

Accounting closes exactly before the attempted decode of slot `438738659`:

```text
429493 computed = 429445 matched/reconciled + 44 explicitly unreconciled + 4 pending
```

### Causality qualification

The following facts are directly established:

- Jito's block engine returned transport failures and then an explicit
  `FailedPrecondition: "Solana network is degraded."` response.
- D1's live ingress edge stopped, jumped forward by about 3,700 slots during a
  brief receipt burst, and repair then supplied a high-volume verified backfill.
- The selected slot immediately above the last sealed frontier deshredded into
  bytes that failed entry decoding.

The retained metrics and terminal pane do not contain each accepted payload,
Merkle root, or erasure configuration for slot `438738659`. They therefore do
not prove whether the malformed stream came from mixed duplicate block versions,
an inconsistent FEC configuration, or another assembly defect.

P0-10 remains the leading code-level risk because the current window treats an
already-present data `(slot, index)` as a duplicate without payload or Merkle-root
comparison, stores no block identity, and does not enforce one Merkle/FEC identity
through repair and completion. The correct disposition is: Jito/Solana
degradation triggered the recovery episode; bm's failure to turn that episode
into either a valid canonical block or a recoverable conflict is confirmed; the
specific P0-10 variant-mixing path remains plausible but unproven.

## Combined disposition

The schema-v10 storage cut removed the known periodic checkpoint/queue feedback
loop, but these runs close neither host gate:

- P1 failed the 32-GiB envelope under a confirmation-gate stall and full
  configured Zone-H residency.
- D1 ran beyond 48 hours and had memory runway at termination, but a fatal
  window error prevented a controlled checkpoint and clean-resume test.
- Both dirty stores require fresh snapshots, which is the intended schema-v10
  crash contract rather than recovery evidence.
- P1's gate stall also reinforces the open fork-choice input work under P0-2;
  this report does not identify why child `438454330` retained zero subtree
  stake.
- D1 reinforces P0-10 and the need to carry block/FEC identity through window,
  completion, repair, and fork choice before malformed or duplicate-heavy
  network episodes can be considered contained.

Required follow-up remains:

1. Bound Zone-H memory for long gate stalls and prove spill/promotion recovery
   without retaining 8,192 primary slots in RAM.
2. Diagnose the P1 zero-stake confirmation stall and complete the P0-2 verified
   canonical-chain input work.
3. Preserve and compare payloads, Merkle roots, and erasure configurations on
   duplicate/conflict detection; carry block identity end to end (P0-10).
4. Add a deterministic Jito-cut plus repair-recovery test that rejects conflicting
   block/FEC variants without poisoning a valid canonical slot.
5. Repeat the cold 32-GiB gate through >=48 hours, a stable final-12-hour memory
   slope, >=2,400-slot recovery, controlled shutdown, clean restart, and the
   generated/restored epoch boundary.

## Dashboards

- [P1 terminal gate stall and OOM](https://keenrocket2582.grafana.net/d/bm-substrate?from=1786390200000&to=1786403400000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-p1)
- [D1 Jito gap, repair burst, and fatal](https://keenrocket2582.grafana.net/d/bm-substrate?from=1786507200000&to=1786508580000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
