# Blocker-3 findings: the missing-ALT fatal is a bm-side account-view hole (analysis, deferred)

Evidence in this report names the 2026-09-03 overnight legs (A1 `ce6960c`
fresh, P1 `ebf4c41` fresh) and the preserved 2026-08-31 pre-scratch
artifact. Operator decision 2026-09-04: **investigation deferred —
completing speculative replay takes priority** (this report preserves the
findings and the planned probes for the later session). No code changed.

## The overnight incidents (3rd and 4th deterministic reproductions)

Both hosts halted fatally at the **same slot**:

| Host | Revision | Leg | Fatal (UTC) | Shape |
|---|---|---|---|---|
| A1 | `ce6960c` fresh | 3h03m continuously at tip (12:40:47Z tip catch → 15:44:10Z) | 15:44 | missing-ALT at slot 444008486, entry 429 |
| P1 | `ebf4c41` fresh | 12:57Z launch, still catching up (25,335 buffered at death) | 17:59 | identical: same slot, entry 429, same table |

Failing consumer signature
`5egQffuRvrPtbPLRn5cR4wQECKzXEXPto6dcbJGyA88ubL3Dfgz2dv6AVhvbXLMtHcfoiqGPWm247TkshherZ4wx`;
the tx is a metaplex-style mint carrying an IPFS pin (artifact
`fatal_tx_wincode_hex`). Twin ~230 MB quarantine artifacts preserved at
`extracted/fatal-evidence-slot-444008485.txt` on **both** hosts (the
artifact's new scratch-view lines worked as designed). Both stores are
terminal (fatal exits, no checkpoint authorization).

## Root-cause shape (the evidence chain)

1. At slots **444008442 and 444008444** (~40 slots before the fatal), the
   cluster's blocks contained ALT-program transactions targeting table
   `43XoSt3mra9Tf9tNuJUc9MbniJf9HZFjZgtumVjyMfNt` (audit:
   `ALT-program transaction not processed (check error) — table NOT
   updated`, error **`AccountNotFound`**) — the table's create/fund
   transactions.
2. The `AccountNotFound` is the SVM account-load failure for the
   transactions' **fee payer** `FRnjTWYfotbGoMWDimK7xz2arzeSJtiUP1erwZigPCmH`
   (both txs' first writable static key). bm therefore never executed
   them; the table account was never written.
3. Artifact state at death: the table `Absent` in the overlay and
   `absent_or_shadow_deleted` in the active scratch; hot tier empty; the
   payer appears nowhere in the state dumps (delta dump truncated at 2M
   of ~3.2M entries — presence unresolvable from the artifact alone).
4. **RPC proof (2026-09-04, public mainnet, confirmed):** the payer
   **exists on-chain** — system account, 6,190,480 lamports, rent-exempt —
   and the table **exists on-chain** with real data. The cluster executed
   both transactions. **bm's account view (scratch+hot+delta+base) lost a
   live on-chain account.**

## Exonerations (what it is NOT)

- **Not a Phase-2 regression.** The preserved pre-scratch 2026-08-31 run
  (`22e48a4`, fatal at slot 443139151, artifacts at
  `/home/bm/fatal-evidence/20260831-alt-slot443139151/`) shows the
  **identical cascade**: `AccountNotFound` on ALT-program txs at slots
  443139117/443139119 (~34 slots before its fatal). This has been
  blocker 3's anatomy all along; none of `b121f9e`..`0fd8fbf` introduced
  it.
- **Not mass tombstoning.** Delta tombstone ratios are comparable pre-
  and post-scratch (08-31 baseline: live=4,929,641 / tombstones=1,584,826
  over a ~19 h leg; the overnight A1 leg: live=2,266,496 /
  tombstones=959,793 over ~3 h at tip). The loss is surgical (specific
  accounts), not systemic.

## Oracle-starvation linkage (hypothesis, unverified)

The same view hole, hitting **vote-account payers**, would make vote
transactions not-processed → their attestation never enters
`outcome.votes` (consistent with the observed `vote_scan_ms` collapse,
~0.5 ms starved vs 3-4 ms healthy) → tallies stall below 52% →
`bankhash_pending` grows while matched freezes. Supporting evidence from
the overnight: the starvation **recurred on a FRESH leg** (A1: 29,700
matched of ~36.5k replayed, pending 6,903 — onset after ~3 h at tip),
killing the resume-only theory from session 7; and both hosts ended with
**identical pending (6,903)** at the same frontier — deterministic given
the same vote stream. If the linkage holds, fixing the view hole fixes
both symptoms.

## Containment framing (recorded decision)

Per-tx failure (agave semantics) is parity where the cluster also failed
the tx — those cases stop killing legs for nothing. But where bm's skip
is **spurious** (our cases: the cluster executed the tx), the slot's
accounts delta, signature count, and fees diverge → the computed bank
hash mismatches the cluster-attested hash → the mismatch fatal fires —
**and must stay fatal** (the P0-1 fidelity discipline; tolerating a
known-divergent chain would permanently fork bm from cluster hashes).
So containment buys liveness, evidence quality, and true-parity
correctness — the real fix is the view hole.

## Planned probes for the resuming session

1. `BM_TRACE_ACCOUNTS=<pubkey,...>` diagnostic flag: log every
   load/stage/promote/tombstone touch of the named accounts through the
   load callback, ALT loader, `apply_writes`/`stage_active`,
   `promote_scratch`, and the flush worker's `commit_slot`.
2. Payer-creation-slot determination: if `FRnjTWY...` predates the
   snapshot slot → base hole or bogus tombstone shadow; if created
   inside the replay range → a lost/failed creation write (recurse one
   level: find and trace the funding tx).
3. Promote/tombstone audit against the traced evidence; replay through
   the 4440084xx region on a P1 canary with tracing enabled.

## Host state at deferral

Both hosts down with terminal stores; relaunches are fresh-snapshot. The
operator authorized all hosts (soaks and resumes) for the
speculative-replay continuation; note resumes still carry the starvation
artifact until this investigation lands.
