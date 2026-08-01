# Componentized replay Phase 6 isolated host smoke

**Date:** 2026-08-01  
**Candidate:** `wip-mod @ 7845aac3417cad9abdf8b4f895e6743bd52a68e5`  
**Host:** Nuremberg 32-GiB host (`ssh snapshot`)  
**Ingress:** Jito ShredStream on `127.0.0.1:8001`; gossip advertised on
`152.53.86.48:8002`  
**Binary SHA-256:**
`93c0249ec44e829aaf3e1e0a095949ccd34d03fa70e78487aadf2e14e348960e`

## Scope

This was a bounded, isolated startup and clean-reopen smoke after the final
deterministic Phase 6 review remediation. It is positive evidence for schema-10
base/store open, phase-5 composition, Jito ingest, repair activity, bounded-link
health, and clean shutdown/reopen. It is not catch-up, tip-hold,
duplicate-version, replay, oracle-reconciliation, bank-hash, or P0-10 closure
evidence.

The source fixture was the existing immutable snapshot base. Only `accounts/`,
`base/`, `manifest.bin`, and stake-capture artifacts were hard-linked into the
new root `/home/sol/.blockmachine/phase6-7845aac`; mutable delta, checkpoint, and
shred state were created in that isolated root. The 256 base-index shards were
migrated from schema-8 48-byte entries to schema-10 56-byte entries using each
append-vec filename's slot. No existing mutable store was opened or changed.

## Initial Run

The candidate opened bank slot `435527447`, reached phase 5, and remained there
for approximately 30 minutes. The live received-shred edge reached `436512055`,
about 985,000 slots ahead of the snapshot. The bounded observation recorded:

```text
bm_phase 9
bm_repair_responses_total 41
bm_repair_insert_dropped_total 0
bm_decode_completion_dropped_total 0
bm_shred_prefetch_faults_total 0
bm_identity_spilled_bytes 0
bm_selection_permit_used_bytes 0
bm_votelistener_forward_disconnected_total 0
no bm_fatal series
```

Repair did not complete the first child of the old snapshot frontier. Therefore
the run executed no slot and supplies no bank-hash, oracle, durable-frontier,
catch-up, or duplicate-version result. SIGINT produced a clean checkpoint at the
unchanged bank slot and removed the dirty marker.

## Clean Reopen

The same exact binary reopened the resulting schema-10 root. It mmap'd 510,576
append-vecs in 2.979 seconds and reported total store reopen in 3.354 seconds,
then restored the manifest/stake state and reached phase 5 approximately 64
seconds after process start. Jito ingest and repair resumed; before shutdown,
repair responses were accepted with zero insert drops and shred overflow remained
zero.

A second SIGINT logged:

```text
ctrl-c received, shutting down
store checkpoint persisted (clean exit) bank_slot=435527447
```

The tmux session exited. The final `state.bin` is 105 bytes with timestamp
`2026-08-01 08:44:45 +0200`; neither `delta/dirty` nor `poison` exists.

## Disposition

The isolated startup and clean-reopen smoke pass. Backlog #11, componentization
Phase 6, P0-10, and the promotion catch-up/restart gates remain open. Closing
them still requires a sufficiently fresh run that executes and exact-reconciles
slots, exercises competing identities live, catches up, holds tip, and cleanly
resumes an advanced durable frontier. Raw descendant harvest also keeps P0-2
open independently.
