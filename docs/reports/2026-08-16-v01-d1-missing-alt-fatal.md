# v0.1 D1 recurrent missing-ALT fatal

- **Date:** 2026-08-16 UTC
- **Host:** `bm-eu-d1`, Netcup Nuremberg, 12 vCPU, 31 GiB RAM, no swap
- **Build:** `v0.1 @ d47a66366fd3f8a8919798ff42a11672df5f2f08`
- **Binary SHA-256:** `7306214408150995ed31d5ca536f70b8033ecce203d61409b4f1048a61706a79`
- **Ingress:** F1 Jito fanout to D1 UDP 8001; gossip UDP 8002; repair enabled
- **Started:** 2026-08-16 15:30:37 UTC
- **Exited:** 2026-08-16 18:26:54 UTC, status 1, no terminating signal
- **Result:** fatal transaction/address-lookup-table load; no checkpoint; store dirty

## Terminal classification

This was not an OOM or an external kill. bm deliberately halted replay and
exited non-zero after the selected child of slot `439693171` failed transaction
sanitization:

```text
2026-08-16T18:26:52.375313Z ERROR bm_replay::feed:
replay feed halted — fatal divergence
error=Transaction loads an address table account that doesn't exist

2026-08-16T18:26:53.059613Z ERROR bm:
replay feed exited fatal without checkpoint authorization

2026-08-16T18:26:53.588029Z ERROR bm:
shutdown is not checkpoint-authorized; leaving mutated store dirty
feed_exit=Some(Fatal) shutdown_failed=false replay_fatal=true

2026-08-16T18:26:54.242306Z ERROR bm:
fatal replay/store halt — exiting non-zero
bank_slot=439693171 replay_fatal=true shutdown_failed=false
```

The failing selected child was slot `439693172`: its parent is `439693171`, the
terminal feed reported tip and duplicate-confirmed tip `439693172`, and no
`slot replayed` line was emitted for it. The prior slot `439693171` completed
normally with 1,626 entries and 1,586 transactions.

The terminal scrape observed `bm_fatal{reason="transaction"}=1`. Overlay flush
error remained zero. tmux pane `v01-temp-d47a663` records dead status `1` and no
signal. The process was not restarted.

## Fidelity accounting

The final forced metric flush reported:

| Metric | Terminal value |
|---|---:|
| Executed frontier | `439693171` |
| Oracle-reconciled frontier | `439691565` |
| Computed | `23354` |
| Matched/reconciled | `21746` |
| Reconciled mismatches | `0` |
| Explicitly aged-out computed hashes | `1` |
| Pending | `1607` |
| Cluster-only | `0` |
| Oldest aged-out slot | `439690175` |

The accounting closes exactly:

```text
23354 computed = 21746 matched + 1 explicitly aged out + 1607 pending
```

`mismatched=0` means only among the 21,746 oracle-reconciled slots on exact
build `d47a663`, D1, F1 Jito ingress, over the observed replay range
`439669808..=439693171`. The 1,607 pending hashes were not verified before the
fatal, and the reconciled frontier is not contiguous coverage. This result does
not close audit P0-1 or P0-2.

## Persistence result

The fatal path behaved as designed:

- no checkpoint authorization was returned;
- no `state.bin` or resume marker was published;
- the six-byte `delta/dirty` marker remains, dated at the first mutation,
  2026-08-16 15:49:19 UTC;
- the retained store must not be reopened and requires a fresh snapshot.

Terminal artifact:

```text
/home/bm/logs/v01-temp-d47a663.log
size:   9698607 bytes
sha256: be1ea4bf1cd591ab338534ae4b3eaabba8c897a1cb7da0fde2b0f2077de2b5b4
```

[Terminal Grafana interval](https://keenrocket2582.grafana.net/d/bm-substrate?from=1786904400000&to=1786905000000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)

## External block check

A post-failure diagnostic query to public mainnet RPC returned finalized block
`439693172`, parent `439693171`, blockhash
`FJy19ZZrhKFMZXe6Az7wERCLLsY2QdiMHcTZRhTypJm6`, 1,944 transactions, and 164
unique referenced address lookup tables. This query was external analysis only;
bm made no RPC calls.

This establishes that the selected child is a finalized cluster block. It does
not identify the failing transaction or table because current bm logging drops
that context when `AddressLoaderError` becomes `TransactionError`.

## Error ambiguity

The displayed error is insufficient to conclude that the account bytes were
physically absent. Current `lib/replay/src/alt.rs` maps two conditions to
`LookupTableAccountNotFound`:

1. `OverlayStore::get(table_pubkey)` returns `None`.
2. The account exists, but `AddressLookupTable::lookup_iter()` classifies it as
   inactive under the replay slot and synthesized `SlotHashes`.

Wrong owner, malformed data, and an invalid index have distinct errors. The log
contains neither the table pubkey nor the transaction signature, and the fatal
store has no clean serialized delta index, so the exact condition cannot be
reconstructed from the retained artifact.

## Historical recurrence

This error family previously appeared on the historical main replay line:

| Date | Slot/table | Preserved conclusion |
|---|---|---|
| 2026-06-18 | slot `427193888` | First concrete replay divergence after 483 slots. Frozen per-slot sysvars and zero epoch stake caused a broad missing-ALT cascade; documented at commit `55b4419`. |
| 2026-06-19 | slot `427307716` | Isolated ALT failure 408 slots after a skipped deploy panic at `427307308`; the cascade was a strong hypothesis but the confirming rerun was not captured (`62acd88`). |
| 2026-06-19 | `5GULFwG…` at `427433417` | Treated as a post-snapshot ALT whose create/update never landed. Temporary table and ALT-program transaction diagnostics were added, but their output and final RCA were not preserved (`008ac30`, `a08c270`). |

The broad 2026-06-18 cause was fixed by per-slot sysvar synthesis, real epoch
stake, processor-slot advancement, program-cache ancestry, and later
Agave-faithful ALT activation/cooldown handling. Those fixes are ancestors of
`d47a663`. The runtime paths in `v0.1` are byte-identical to historical
schema-v10 `fda733e` for `alt.rs`, `feed.rs`, `driver.rs`, `overlay.rs`, and the
store facade.

Therefore the new fatal must not be described as a demonstrated regression of
the old frozen-sysvar bug. It is a recurrence of the still-unclosed isolated
missing/inactive-ALT class.

## Candidate causes

Ranked only to direct the next diagnostic, not as established RCA:

1. An earlier unreconciled execution difference caused a post-snapshot ALT
   create/extend or prerequisite transaction to fail, so the table never became
   visible. Missing status-cache/admission parity remains P0-3.
2. The table exists but is considered inactive because its metadata,
   `SlotHashes`, or selected fork differs from canonical state. Raw descendant
   vote harvest still leaves P0-2 open.
3. A table write, close, tombstone, or hot-to-delta transition was retained or
   read incorrectly. The current handoff commits the delta before removing the
   hot value, so a generic handoff race is not demonstrated.
4. A pre-snapshot table was omitted or selected incorrectly during trusted
   snapshot extraction/base indexing. The known jump-table exclusion and
   schema-v9 tombstone defects are fixed in this build, but snapshot trust
   remains P0-5.

The 1,607 hashes pending at termination mean the oracle cannot select among
these causes for the fatal interval.

## Required next diagnostic

Do not launch another long run with the same opaque error. First make the fatal
record, without high-cardinality Prometheus labels:

- replay slot, entry index, transaction index, signature, and referenced table
  pubkeys;
- physical `get(None)` versus inactive-table classification;
- hot account/tombstone, delta live/tombstone/absent, and immutable-base
  presence;
- owner, data length, deactivation slot, last-extended slot, and active-address
  length when bytes exist;
- outcomes and resulting table writes for ALT create, extend, deactivate, and
  close transactions.

Add regression coverage for post-snapshot creation, extension activation,
deactivation cooldown, close/delete, and hot-to-delta visibility. Any rerun must
start from a fresh snapshot and preserve the exact missing table + creating
transaction chain before attempting a behavioral fix.
