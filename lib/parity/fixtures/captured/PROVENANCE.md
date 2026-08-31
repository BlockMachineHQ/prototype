# Captured fixture samples — provenance

Source: A1 live-soak passive capture, 2026-08-31 Phase 0 window
(`/home/bm/phase0-capture/20260831T1450Z/` on bm-eu-a1; manifest and carve
summaries in the same directory). Extracted with `bm-parity-decode` from
`leg3_20260831T153322.pcap` (≈80 s of gossip intake, 13:33:20Z→13:34:34Z
true UTC) at commit `260a3e6`.

- `a1-gossip-votes-sample.ndjson` — first 2,000 recovered gossip vote
  records with the full `(from, vote_account, slot, bank hash, root,
  wallclock)` state bm's runtime listener discards. **Unverified**
  (signature verification is offline tooling's choice); slots
  ≈443.16M, mainnet epoch 1025, A1 bm `a8f18b4` soak running
  (zero bank-hash mismatches during the window).
- `a1-duplicate-shred-proofs-sample.ndjson` — first 500
  cluster-disseminated `DuplicateShred` CRDS proofs (evidence some
  validator observed two versions of `(slot, shred index)`); note the
  proofs reference historical slots (e.g. 401.7M, 363.0M) — validators
  continue disseminating proofs long after the fact.
- `a1-classified-{shred-conflicts,conflict-slots}-sample.ndjson` and
  `a1-classified-summary.ndjson` — the 2026-09-01 direction-aware,
  variant/proof-size-classified decode of the same capture window
  (`bm-parity-decode --host-ip 152.53.162.73`, commit `eadea89`; first
  300 rollup slots, first 400 events plus the first 400 coding-shred
  events of the `seg` leg; full corpus in `decoded-classified/` on A1).
  Headline: **zero data-shred identities with more than one distinct
  chained merkle root** — every mined digest conflict is same-block
  transport re-serialization (dominated by the F1/Jito feed re-serializing
  each forward; 181,604 many-version identities vs 116 two-version in the
  `seg` leg), so the only genuine duplicate-slot evidence in the window
  remains the cluster's own `DuplicateShred` proofs. The summary also
  records the operational finding that F1 delivers A1's feed to the
  GOSSIP port (`misdirected_shreds` ≈ 20.7M; A1 bm
  `bm_decode_inserted_total=0` — that soak replays entirely off repair).

Full decoded corpora remain on A1 (`.votes.ndjson`, `.dup_shreds.ndjson`,
`.shred_conflicts.ndjson`, `.conflict_slots.ndjson` per pcap leg; the
classified cut in `decoded-classified/`); these samples are for offline
test/validation only.
