# D1 gossip slot-port diagnostic stopped at RSS ceiling

- **Date:** 2026-08-21 UTC
- **Host:** `bm-eu-d1`, 12 vCPU, 31 GiB RAM, no swap
- **Code:** `7c23792625e970ab8869ad1bf501c315bcd8c1ad` clean
- **Authorization revision:** `a3ca540`
- **Binary SHA-256:** `d889d0349f94f583cdb88dbf45c9f1345d445b906e7e0b2d76c724eaea7df4d3`
- **Run:** `/home/bm/bm/slot-port-7c23792`, tmux `bm-slot-port-7c23792`
- **Log:** `/home/bm/bm/slot-port-7c23792/logs/bm-slot-port-7c23792-20260821T124455Z.log`
- **Process interval:** 12:44:55 through 13:27:59 UTC
- **Disposition:** stopped once at the resource bound; no restart or cleanup

## Classification

The slot-time and ALT candidate reached live replay and produced matching bank
hashes. The diagnostic then hit its explicit resource stop condition before the
45-minute replay evidence window: observed RSS reached 25,572,496 KiB (24.39
GiB), above the authorized 24 GiB ceiling. `make d1-stop` sent Ctrl-C and the
process exited with status 101. No bm process remained afterward.

This is a bounded memory stop, not an acceptance result. The extracted/replayed
store is dirty and non-reusable. The run does not authorize a restart, cleanup,
or memory fix.

## Snapshot And Bootstrap

- Gossip discovery found 94 RPC-enabled nodes and selected a three-peer
  consensus pair.
- Full snapshot:
  `440650309/5zetzCV2FGHFrEQyFYmbX3yyV6DyVH58k172jAuPvRQm`.
- Full transfer source:
  `ExCHWgfeJyKRzpfryiQn4W6aYaWhbSAEnsoUnBGNqjWD@177.54.154.225:18899`.
- The 119,411,580,350-byte full archive streamed and extracted at approximately
  95 MB/s without landing compressed on disk.
- After full extraction, bm re-resolved freshest incremental
  `440692360/4J5Dyba2p6wn7iSV9hwLMc7PU89H2XQA7pywdPYePxjd`.
- The first incremental request received HTTP 429; normal peer fallback loaded
  it from `CARBN9PY1Qej1aCg4885pfoYH8EHfjWuMy59pVa48ky@162.43.190.155:8899`.
- Bank-hash self-check passed at bank slot 440692360. Replay became ready at
  13:10:30 UTC.

## Replay Evidence

The last bounded metrics read before the stop recorded:

- 2,884 replayed slots and 2,884 reconciled bank-hash matches.
- Zero bank-hash mismatches and zero cluster disagreements.
- Replay rate approximately 3.19 slots/s with lag down to 714 slots.
- More than 25 million prefilter packets and zero receiver drops.
- Repeated successful ALT-program transactions with table lifecycle summaries;
  no ALT fatal was observed.
- Live repair responses with no request errors, signature verification failures,
  or insert drops in the sampled repair windows.

Replay continued briefly after that metrics read; the terminal pane showed slot
440695291 before shutdown. These later lines are not used to inflate the bounded
counter evidence.

## Resource Evidence

- Preflight: 957 GiB free disk and 30 GiB available memory.
- Terminal store size: 528 GiB.
- Terminal free disk: 430 GiB, above the 250 GiB floor.
- Peak bounded RSS observation: 25,572,496 KiB, above the 24 GiB ceiling.
- Post-exit: no bm process; approximately 30 GiB memory available.

The 45-minute replay window was not reached. Memory diagnosis and any replacement
run are separate follow-ons requiring an operator decision and new authorization.
