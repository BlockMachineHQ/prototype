# `wip-frontier` P1/D1 A/B launch

**Recorded:** 2026-08-13.
**Runtime revision:** `29ea1c498879c5812a5af0c50b12edc511920e7b`.
**Agave revision:** `f64e58c0396898a2d972ff49f89d0a0d05a20328`.
**Claim:** launch provenance only; no F5 or host-acceptance item is closed.

## Deployment

The final local gate passed before deployment: 277 locked workspace tests,
locked all-target check, workspace clippy with warnings denied, rustfmt, both
release allocator builds, dependency-tree inspection, dashboard JSON parse, and
diff hygiene. Commit `29ea1c4` consists of implementation commit `d0b3939` plus
the deterministic Nix vendor-hash update required by the Agave repin. Both
commits were pushed to `origin/wip-frontier` before host use.

Both prior schema-v10 stores were already recorded as terminal and non-resumable.
Under the operator's destructive-run authorization, P1's 527-GiB ledger and
41-GiB retired shred spill and D1's 529-GiB ledger were removed. Identities,
secrets, Jito, Alloy, and unrelated host state were left intact.

P1 was built and activated from the exact committed flake. Its active Nix system
is `/nix/store/sr6clapjdq1f4nmabv9s81v0vzwiprgg-nixos-system-bm-eu-p1-26.05.20260806.445d861`;
the bm binary is
`/nix/store/izg5298m0m59sq3k20c32k354rlxd6m2-bm-0.1.0/bin/bm`, SHA-256
`ffc904320e7253cd6aea8a1ed7e310cc8ae9320d6a6d5bb4a80c06186dc1dce4`.

D1 received only `git archive` output for exact `29ea1c4`, excluding `secrets/`,
and built `cargo build -p bm --release --locked` with Rust 1.97.1. Its recorded
source revision is `29ea1c498879c5812a5af0c50b12edc511920e7b`; local and D1 hashes match for
`Cargo.toml` (`e4fe126a...8731eb5`) and `Cargo.lock`
(`5069ceb0...aef13a6`). The D1 binary SHA-256 is
`3184744911703cde5afb559525962cb22ae0a2a417ea5a05677fa100fc68522a`.

## A/B arms

P1 started under systemd at 2026-08-12 20:00:33Z with:

- shred memory: 2,147,483,648 bytes;
- slots/FEC sets/shreds/conflicts: 1,024 / 65,536 / 1,048,576 / 1,024;
- repair-to-decode channel: 32,768 shreds;
- account read cache: 4,294,967,296 bytes.

D1 started in attended tmux at 2026-08-12 20:01:06Z with:

- shred memory: 1,073,741,824 bytes;
- slots/FEC sets/shreds/conflicts: 512 / 32,768 / 524,288 / 512;
- repair-to-decode channel: 16,384 shreds;
- account read cache: 4,294,967,296 bytes.

Ingress, gossip, repair, account-cache, and metrics topology otherwise match the
documented host runbook. Neither process has an automatic bm restart policy.

## Initial checkpoint

Both hosts independently reached gossip discovery and selected the same
mainnet snapshot pair: full slot `438847900`, incremental slot `438876312`.
Both entered pure-pipe streaming download/extract. At the synchronized
2026-08-12 20:01:43Z checkpoint, P1 had 30 GiB available memory and D1 had
approximately 29.7 GiB available; no early fatal/error was observed. The shred
memory limit gauges correctly remained zero because the phase-5 cache had not
yet been constructed.

This checkpoint does not establish bounded occupancy, allocator stability,
repair effectiveness, replay fidelity, or any F5 operational gate. Required
follow-up remains fresh bootstrap completion, catch-up, tip hold, an attended
Jito cut/reconnect and repair burst, at least 2,400 repair-only slots, a stall
longer than 12,040 seconds with flat occupancy, controlled shutdown, clean
restart, and generated/restored epoch-boundary acceptance.

## First D1 arm: invalid configuration failure

D1's fast peer completed both snapshot downloads and the full extract, base
index, store open, and phase-9 handoff. The store root was `438878020`, but the
512-slot `BootstrapLiveTail` cache had retained only the newest live tail after
the root-to-tip gap exceeded its slot bound. Handoff therefore reported
`bm_spool_seed_slots=0`.

Steady-state repair started at `438878021` and eventually completed one block,
but no linked descendant vote coverage accumulated: the heaviest child subtree
stake remained zero and `bm_replay_slots_total` remained zero. The smaller
repair-to-decode channel was continuously full. At the controlled stop on
2026-08-12 20:26:03Z, preserved metrics reported:

- root/frontier `438878020`, tip `438879975`;
- 3,409,964 verified repair responses;
- 2,960,556 repair inserts dropped before decode;
- 2,325,431 push capacity drops;
- zero replayed slots and zero heaviest-child subtree stake;
- 467,597,469 retained shred bytes under the 1-GiB logical limit.

Grafana Cloud independently retained frontier `438878020` and repair handoff
drops `2,960,556`. D1 clean-stopped and published `state.bin`; the failed-run
metrics and 715-KiB log remain on D1 as
`~/wip-frontier-d1-failed.{metrics,log}`.

This arm is not a valid memory A/B: slot, FEC, shred, conflict, and repair-channel
limits changed together. The repair implementation also allowed queued inserts
plus outstanding response nonces to exceed channel capacity, making predictable
response shedding self-sustaining.

The follow-up correction caps each tick's new request datagrams to
`repair_channel_capacity - queued_inserts - in_flight_nonces`. Urgent/discovery
quota splitting remains unchanged inside available headroom. Its deterministic
response-debt test and the complete 278-test workspace, all-target check,
workspace clippy with warnings denied, rustfmt, and release build pass locally.
The corrected D1 run will reuse the clean root checkpoint and keep P1's 1,024
slots, count limits, and 32,768-shred repair channel, changing only shred memory
to 1 GiB. No F5 item is accepted from this failure or local correction.

The first corrected resume on `f5cc2fd` proved request-debt pacing: after 56,082
verified responses, pre-decode repair drops remained zero and request budget
automatically fell to 19 while queued inserts plus in-flight nonces approached
32,768. It also exposed decode scheduling unfairness. Continuous Jito batches
received batch-sized service while repair received one payload per channel
selection; the repair queue remained near 32.5K and no root-linked block
completed. The next correction drains at most 256 repair payloads before each
mixed channel selection. This retains one cache writer, bounds each burst, and
guarantees recurring opportunities for live ingest. Focused shred tests, clippy,
rustfmt, and release build pass; host proof remains pending.

The decode-fairness host iteration drained and inserted repair payloads rapidly
with zero handoff drops, but still completed no repaired slot. Agave source audit
identified a protocol mismatch: legacy `WindowIndex` repair serves data shreds,
and Agave `SlotMeta::is_full` requires only a contiguous data prefix through
`last_index`; bm additionally required coding-shred geometry before readiness.
That made data-only legacy repair unable to complete by construction. Readiness
now follows Agave for a contiguous signed data prefix whose retained FEC
identities form a valid MR/CMR chain. Exact coding geometry remains mandatory
before Reed-Solomon recovery. The replacement deterministic test deshreds and
takes a complete data-only slot; focused tests, clippy, rustfmt, and release build
pass. Host proof remains pending.

## Exact `5a175d2` host iteration

P1's original `29ea1c4` bootstrap never reached handoff. At 2026-08-13
05:10:42Z, after the nine-hour full stream completed, the selected full base had
rolled out of the available incremental set. bm failed cleanly with no reusable
store. The invalid partial extract was removed and exact `5a175d2` was deployed
declaratively; P1 restarted a fresh 2-GiB/1,024-slot bootstrap at 06:58:11Z.

D1 clean-reopened root `438878020` on exact `5a175d2` with the same 2-GiB,
1,024-slot/count and 32,768-shred channel geometry as P1. Request-debt pacing and
bounded decode bursts accepted 222,197 repair-sourced shreds with zero
`bm_repair_insert_dropped_total`. An attended P1-to-D1 UDP-8001 cut from
07:23:30Z froze the raw ingest edge while gossip tip and UDP repair continued.
The repair channel and sigverify channel drained, known missing indexes fell to
zero, and logical shred occupancy plateaued at 594,892,123 bytes under the 2-GiB
limit. No conflict, mismatch, or fatal flag appeared.

Replay nevertheless remained at `438878020`. The child `438878021` never became
ready, descendant vote coverage stayed zero, and `bm_repair_completed_total`
remained zero. Source comparison with Agave established that this is an aged
availability failure, not evidence that the data-only readiness correction
failed: without LAST, both bm and Agave issue
`HighestWindowIndex(slot, received)`, and a peer responds only when its
`meta.received > received`. The root was about 107k slots behind tip by the end
of the cut, and no peer retained a higher response. D1 therefore cannot recover
the missing LAST-bearing shred from this checkpoint. Ingress was restored and
D1 clean-checkpointed at 08:50:46Z. A fresh D1 snapshot is required to host-test
the correction while the root remains repairable; no F5 item is accepted.

The operator then authorized a fresh D1 arm. At 09:00 UTC only D1's bm ledger
and snapshot directories were removed; its independent identity, exact source
and binary, logs, Alloy, firewall, and P1 forwarding remained unchanged. Exact
`5a175d2` selected full `438948209` with incremental `438988256`, streamed the
full from `206.223.226.209:18899`, and anchored its bounded spool at root
`438987812` against launch tip `438988324`. P1's 2-GiB, 1,024-slot/count and
32,768-shred channel geometry is unchanged on D1.

At 09:04:19Z the full stream was 5.7% complete at about 33.5 MB/s, extraction had
landed 64,361,110 accounts from 23,921 append-vecs, and the spool retained 208
slots including 18 complete candidates. Logical shred occupancy was 457,182,623
bytes under the 2-GiB limit. Receive, prefilter-forward, capacity-drop, parse,
conflict, structural-reject, and fatal counters remained zero. The initial spool
burst produced 310,415 sigverify-to-decode drops. This is launch provenance only;
fresh handoff and replay advancement remain pending.
