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

Full decoded corpora remain on A1 (`.votes.ndjson`, `.dup_shreds.ndjson`,
`.shred_conflicts.ndjson` per pcap leg); these samples are for offline
test/validation only.
