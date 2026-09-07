# STRAND Reference Evidence

## Result and Provenance

Date: 2026-09-07. **The recovered ALT history is create/extend 20, then extend
six: 26 addresses, not the previously reported 27.** More importantly, the
preserved A1 log explicitly records the exact six-address extension as
**executed with failure**, `InsufficientFundsForRent { account_index: 0 }`.
It is neither an unobserved transaction nor a demonstrated successful extension
whose write was subsequently stranded.

**Final collection: primary five HTTP requests / six JSON-RPC calls; this
agent zero external RPC requests.** The final bounded pass below adds the
successful cluster ALT extension at `444595044` and closes this forensic lane
after one widening to a 16-MiB region of the same historical A1 log. It did not
locate an earlier bm discrepancy or the payer's exact losing boundary.

Evidence has two distinct producers:

- **Primary's initial RPC collection:** the primary assistant supplied results from actual credential-authorized requests: three HTTP requests carrying four JSON-RPC calls, one `getSignaturesForAddress` and three `getTransaction` calls. History returned exactly three records; all three transactions had `meta.err == null` at finalized commitment. The normalized facts below came through the primary's handoff, not a raw-response file independently inspected by this agent. HTTP statuses, exact collection times, and raw-response hashes were not supplied. The payer follow-up below adds a fourth HTTP request/fifth RPC call and indexed balances from the existing transaction responses.
- **This agent's A1 inspection:** bounded, read-only metadata and saved-text reads on 2026-09-07, `07:16:34Z` through `07:19:24Z`. The old log and fatal artifact were located and selected excerpts inspected directly. No bm process, checkout, active/new run root, database, account index, or slab was opened or changed. No remote writes, signals, stores reopened, or rotation operations occurred.

This agent made no external RPC request and received no endpoint or credential.
The initial presence-only check found `BM_EVIDENCE_RPC_URL` and `SOLANA_RPC_URL`
absent/empty; **that is no longer an evidence blocker**, because primary performed
the collection. No credential search or handoff is requested.

Initial local source inspection was at
`83f1c937a8e0b44047ea86722bdcd8df51ad4f54`, with a clean workspace. Follow-up
local HEAD was `f3240d72628d0cc9b167e5dea3ddbe111925a693`; concurrent agents'
changes were left alone. This uncommitted report is this agent's only repository
change. No product, dependency, `STATUS.md`, or `CHANGELOG.md` edit or commit was
made. Primary separately corrected `STATUS.md`.

## Primary RPC Evidence

Target table: `y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N`.
Reported authority and payer: `3Kwunm5Sv6Ha6aQocy2qT2ve3M2Kqd4dAF1FcrNLY9mi`.
The history request used the target table and `limit: 100`; no pagination was
needed for the three returned records. Bodies were inspected by primary as
`jsonParsed` transaction evidence. The record below is ordered by slot, not by
the newest-first history response.

| Slot | Transaction | Public Signature |
|---|---|---|
| `444595924` | Create table and extend with 20 addresses | `5aNmt63nqPjkKCiF6PrnBFUFYNnJEva4BqNaefpWXK2cAevNdydmeB6pSUUyeqbNTAvbCBFVEXEeKtLDLQTzRRyh` |
| `444595926` | Extend with six addresses | `3cG7AtoHFMoiPNCEXbDd18naZY4Ef6WTdRS4PwT77dUyohxv1Sk4j9ky9mgB7RJZXtzC4kgrevhzj8DX3PAmN9fe` |
| `444595992` | Deactivate table | `4UJfk3TxaJstRrdt12yVnHrFiWqwqXaG68ERvikZawvv9Ka6vdBKvmYmZbaRZjxXBriEh5MHoF7cF1m3PsVG1WzX` |

All three results were reported finalized with non-null transaction metadata and
`meta.err == null`.

| Detail | Create + Extend 20 | Extend Six | Deactivate |
|---|---|---|---|
| Slot | `444595924` | `444595926` | `444595992` |
| Primary-reported transaction index | `625` | `468` | `815` |
| Table lamports before | `0` | `5,218,392` | `6,434,328` |
| Table lamports after | `5,218,392` | `6,434,328` | `6,434,328` |
| Fee, lamports | `5,000` | `5,000` | `5,000` |
| Additional supplied details | `recentSlot=444595921`, `bumpSeed=255`, initial allocation/rent for 56 bytes, then 20 addresses | System transfer `1,215,936` lamports; compute units `7,542` | No table-balance change |

The transaction indexes are retained as primary-reported values; their raw
source was not supplied here. They must not be equated with bm's batch-local
`tx_index=0` in the execution log. The initial 56-byte allocation is not the
post-extension table size. The original 20 address values were not supplied in
the handoff and are not invented here.

The extension's `newAddresses`, in exact supplied order:

```json
[
  "5o9W6rQQu59wFMEagsTX2TTcDQnsfb2GcTxArEmoTy3r",
  "Dz9mQ9NzkBcCsuGPFJ3r1bS4wgqKMHBPiVuniW8Mbonk",
  "2qFhPKggN9MNeRZvcXuqmBLVdFRUSbdNgtcHD5qverrw",
  "8Mic7nTTaURHNz7iotEtoECLSbTz6pjAdTe3QiaixgZk",
  "ChVzxWRmrTeSgwd3Ui3UumcN8KX7VK3WaD4KGeSKpypj",
  "H5p7SA8rsJGDyoww3k72Y5NwWbteisNv6JaE3HpYAcP"
]
```

Derived from the reported lifecycle, these append at zero-based indexes
`20` through `25`. The table-balance difference is exactly
`6,434,328 - 5,218,392 = 1,215,936`, matching the reported transfer.
The successful extension precedes the failing consumer by 38 slots, and the
deactivation follows the consumer by 28 slots. Neither same-slot extension
warmup nor that later deactivation explains this consumer's missing indexes.

These are transaction-history and balance facts, **not historical RPC account
images**. No RPC blockhash or transaction `recentBlockhash` is used as a bank
hash. The earlier 27-address claim is unsupported by this recovered history.

## A1 Discovery and Bounds

The operator specifically authorized coexistence with another agent's A1
rotation for saved logs/artifact evidence only. Host procedure and both active
machine summaries were read first. Every SSH tool call had a 45-second ceiling,
10-second connection timeout, and a remote `timeout 35s` around read operations.

Discovery was metadata-only before content reads:

- Exact roots checked: `/home/bm/.blockmachine`, its `ledger`, `extracted`, and `logs` children, `/home/bm/fatal-evidence`, and `/home/bm/prototype/logs`. The standalone `extracted`, `fatal-evidence`, and checkout `logs` paths were absent.
- `/home/bm/.blockmachine` was searched only at depth one for names containing `fatal` or `evidence`; no matching child was returned.
- The historical default `ledger` was searched to maximum depth three for `extracted`, `fatal-evidence*`, and the target filename. Directories named `db`, `accounts`, `index`, `slabs`, and `snapshots` were pruned, and symlinks were not followed. Several other historical artifact names were listed but their contents were not read.
- The default `logs` directory was listed only at depth one for `bm-20260905*.log`. No home-wide scan, whole-log grep, other-host access, or active-run inspection occurred.

September 5 log candidates, with byte sizes and UTC modification times:

| Log Basename | Bytes | Modification Time, UTC |
|---|---|---|
| `bm-20260905T003955Z.log` | `766244` | `2026-09-05T01:04:04.064561757Z` |
| `bm-20260905T011227Z.log` | `3376903` | `2026-09-05T01:21:56.040172661Z` |
| `bm-20260905T012158Z.log` | `1069029537` | `2026-09-05T04:39:27.207949275Z` |
| `bm-20260905T111425Z.log` | `2746785138` | `2026-09-05T19:11:36.264459868Z` |
| `bm-20260905T213047Z.log` | `1311829499` | `2026-09-06T02:46:41.748960883Z` |

Only `bm-20260905T111425Z.log` was content-read. Its modification time aligns
with the target fatal artifact. The final 4,194,304 bytes contained the exact
creation, extension failure, consumer failure, and artifact-publication records.
Initial output selection was capped at 35 matches, then narrowed to the exact
signature/table/payer/fatal identifiers with a 30-match cap; output lines were
capped at 3,500 bytes. A separate first-65,536-byte revision-marker probe found
no exact binary revision. No full log was scanned or hashed.

| Selected Source | Size / Read Region | SHA-256 of Raw Region |
|---|---|---|
| `/home/bm/.blockmachine/logs/bm-20260905T111425Z.log` | Size `2746785138`; final `4194304` bytes, zero-based offsets `2742590834..2746785137` inclusive | `49065c02420fbda278ff4effda62ab6b1478386134cacbb0e5a5dd6920ee1030` |
| `/home/bm/.blockmachine/ledger/extracted/fatal-evidence-slot-444595963.txt` | Size `240474001`; first `65536` bytes, offsets `0..65535` | `8398871e5673d62649df9338db8d87a20f7cd10ec43966cef28313b0acaa6144` |

The artifact modification time was `2026-09-05T19:11:28.764007169Z`. Both source
sizes and modification times were unchanged when rechecked at `07:19:24Z`.
The hashes identify bounded regions, **not the full files**. Artifact reads
selected only header/transaction/table probe metadata; its large account-index
dump and encoded transaction body were not exported or decoded.

## Direct BM Evidence

The following excerpts remove terminal color escapes and omit unrelated fields;
the outcome wording with a non-ASCII separator is normalized to ASCII. `L` names
the line within the raw 4-MiB tail, not the full log. The tail starts mid-file,
potentially mid-line. Timestamps and exact public signatures provide independent
search anchors. The historical executable revision was not independently
attested by this bounded inspection; current checkout identity is not substituted.

### Creation Applied

```text
L14577 2026-09-05T19:11:10.004271Z INFO bm_replay::alt:
  ALT-program transaction executed successfully
  slot=444595924 tx_index=0
  signature=5aNmt63nqPjkKCiF6PrnBFUFYNnJEva4BqNaefpWXK2cAevNdydmeB6pSUUyeqbNTAvbCBFVEXEeKtLDLQTzRRyh
  table=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N
  address_count=20 deactivation_slot=18446744073709551615
  last_extended_slot=444595924 last_extended_slot_start_index=0
L14578 2026-09-05T19:11:10.004326Z TRACE scratch stage_write
  pubkey=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N lamports=5218392
L14598 2026-09-05T19:11:10.060731Z TRACE stage_commit
  slot=444595924 pubkey=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N
  action="WRITE" lamports=5218392
```

### Extension Executed With Failure

```text
L14681 2026-09-05T19:11:10.508232Z TRACE svm load hit
  pubkey=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N slot=444595924
L14682 2026-09-05T19:11:10.511149Z WARN bm_replay::alt:
  ALT-program transaction executed with failure - table NOT updated
  slot=444595926 tx_index=0
  signature=3cG7AtoHFMoiPNCEXbDd18naZY4Ef6WTdRS4PwT77dUyohxv1Sk4j9ky9mgB7RJZXtzC4kgrevhzj8DX3PAmN9fe
  error="Err(InsufficientFundsForRent { account_index: 0 })"
  writable_static_keys=[3Kwunm5Sv6Ha6aQocy2qT2ve3M2Kqd4dAF1FcrNLY9mi, y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N]
L14703 2026-09-05T19:11:10.600517Z INFO bm_replay::feed:
  slot replayed slot=444595926 entries=980 transactions=935
```

This is an explicit executed-failure outcome, not an inference from a missing
trace signature. It is not `AccountNotFound`, fees-only, or not-processed.
The table was found for the execution attempt; the successful cluster extension
was not successfully applied by bm.

### Consumer and Fatal Artifact

```text
L18044 2026-09-05T19:11:22.377395Z WARN bm_replay::alt:
  ALT address resolution failed slot=444595964 entry_index=Some(218)
  lookup_table=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N
  location=Scratch account_slot=444595924 address_count=20
  writable_indexes=[25, 22, 16, 17, 4, 20, 5, 23, 11, 14, 19]
  readonly_indexes=[8, 13, 10, 15, 18, 3, 9, 7, 12, 24, 21, 2, 6]
  deactivation_slot=18446744073709551615
  last_extended_slot=444595924 last_extended_slot_start_index=0
  error=InvalidLookupIndex
L18045 2026-09-05T19:11:22.377437Z WARN bm_replay::feed:
  transaction sanitation failed slot=444595964 entry_index=Some(218)
  transaction_signature=Some(3P4GcWXH8GkdyJ6KniJDb9hvYTL6XbjNL9nmtTJZLVLRCxnNnSqKmwNmR8J3wPWBCysvnXyQZfbpWRV8EzVyzuYC)
  error=InvalidAddressLookupTableIndex
L18049 2026-09-05T19:11:29.017511Z ERROR bm_replay::driver:
  fatal-evidence quarantine artifact written size_bytes=240474001
```

The consumer requests all six appended indexes, `20..25`, with maximum index
`25`, not `26`. The direct artifact header independently agrees:

```text
bm-fatal-evidence v1
bank_slot=444595927
current_slot=444595963
fatal_slot=444595964
fatal_entry_index=218
fatal_signature=3P4GcWXH8GkdyJ6KniJDb9hvYTL6XbjNL9nmtTJZLVLRCxnNnSqKmwNmR8J3wPWBCysvnXyQZfbpWRV8EzVyzuYC
fatal_error=Transaction address table lookup uses an invalid index
fatal_static_key_probe=3Kwunm5Sv6Ha6aQocy2qT2ve3M2Kqd4dAF1FcrNLY9mi hot=none pending=none cache=hit(slot=444595926) base=Delta(mod_slot=444595926,lamports=1401120)
fatal_referenced_table=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N
fatal_referenced_table_state=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N location=ReadCache slot=444595924 lamports=5218392 owner=AddressLookupTab1e1111111111111111111111111 len=696 decoded=Some(TableSummary { address_count: 20, deactivation_slot: 18446744073709551615, last_extended_slot: 444595924, last_extended_slot_start_index: 0 })
fatal_referenced_table_scratch=y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N slot=444595924 lamports=5218392 owner=AddressLookupTab1e1111111111111111111111111 len=696
```

The artifact filename/current slot is `444595963`; the actual failing consumer
slot is `444595964`. The table's 696 bytes equal `56 + 20 * 32`, consistent with
its decoded count. The payer's `1,401,120` lamports are a **bm probe at fatal
capture**, not the RPC payer balance or a directly observed pre-execution image
at slot `444595926`.

The consumer was historically reported successful on-chain in `STATUS.md`.
Primary's initial RPC results covered the three table mutations, not a new body
for this now-identified consumer. The subsequent payer history reports the exact
consumer finalized with `err == null`, as recorded in the follow-up below; a
consumer transaction body was not supplied here.

## Interpretation and Missing Boundary

The immediate chain is now evidenced:

1. Cluster and bm successfully created/extended the table to 20 addresses at `444595924`; bm traced the table through scratch staging and `stage_commit`.
2. Cluster successfully appended six at `444595926`; bm executed the exact same signature with a rent failure on account index 0 and did not apply the extension.
3. At `444595964`, bm still resolved the creation-slot 20-address table and rejected a consumer using indexes `20..25`.

**The next unresolved boundary is the extension payer's account/rent state,
not promotion of a demonstrated successful 26-address table write.** Index 0
identifies the fee payer, matching the authority/payer supplied by primary and
the first writable static key logged by bm:
`3Kwunm5Sv6Ha6aQocy2qT2ve3M2Kqd4dAF1FcrNLY9mi`.
The underlying reason for the cluster-success/bm-rent-failure difference is not
yet known: earlier account-view loss, different prior execution, or rent/feature
state must be distinguished with actual inputs rather than guessed balances.

The initial next-evidence request was the indexed payer balances and execution
details from primary's existing creation/extension responses. Those payer
balances have now been supplied and are recorded below. Correlation with actual
bm payer-state writes remains missing: the fatal probe alone does not reconstruct
the exact payer prestate, data size, owner, rent-state inputs, or feature set
during the failed execution. A historical binary/revision manifest would also
strengthen source-to-run attribution.

This does not establish a common cause with STRAND B. The separately recorded
wallet ancestry at `444428522`, `444429792`, and `444429861` still lacks public
wallet/source identities in the inspected local prose. The earlier STRAND A
payer `FRnjTWYfotbGoMWDimK7xz2arzeSJtiUP1erwZigPCmH` is another identified case,
not a substitute for either of those wallets. No other historical artifact was
opened to expand this pass.

## Source Checks and Limits

Cargo pins and the matching local dependency checkout identify Agave
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`. The initial source checks below
refer to local revision `83f1c937`, not an independently attested A1 executable:

- `lib/replay/src/driver.rs:5055-5130` calls the ALT audit before the unprocessed early exit. The success branch and executed-failure branch are distinct; touched writable ALT accounts are summarized only on success. `tx_index` enumerates the supplied execution batch, not the full RPC block.
- `lib/replay/src/alt.rs:254-348` defines the table metadata and explicit audit outcomes. Success summaries are execution diagnostics, not promotion/durability receipts. The top-level instruction trigger does not guarantee an audit for CPI-only ALT calls; absence alone would remain inconclusive.
- `lib/replay/src/alt.rs:699-747` tests same-slot extension warmup; the recovered extension is well before this consumer.
- Pinned `transaction-status/src/parse_address_lookup_table.rs:56-81` emits `extendLookupTable`, `lookupTableAccount`, ordered `newAddresses`, authority, and optional instruction payer. Instruction payer and transaction fee payer must not be conflated without actual account keys.
- Pinned `svm/src/transaction_account_state_info.rs:105-124` checks account rent-state changes using transaction account indexes. `svm/src/rent_calculator.rs:36-70` returns `InsufficientFundsForRent { account_index }` for a rejected transition. An error label alone does not reveal the input balance/data/feature state or establish a missing payer.
- `lib/replay/src/overlay.rs:444-469` implements a 256-entry birth-trace ring. Missing promotion traces, pure absence, or no tombstone do not prove pre-commit stranding. The [September 6 hardening report](2026-09-06-strand-oracle-local-hardening.md) qualifies the older session-10 narrative and does not attribute its reproduced cache race to this incident.

The [September 4 findings](2026-09-04-alt-view-hole-findings.md) and
[urgent blockers](../../STATUS.md#blockers-urgent) remain the related incident
context. No earlier 1,629-write trace claim was recounted. Archive errors, null
transaction responses, or incomplete history would be availability/coverage
gaps, not proof that a transaction never executed; this pass instead found an
explicit positive bm execution-failure record.

No code tests or runtime gates were run for this evidence-only change. No full
historical account images, independent bank-transition capture, funding ancestry,
fresh/resume equivalence, common STRAND fix, or oracle/soak acceptance is claimed.

## Payer Follow-Up (08:26Z)

Primary supplied an additional credential-authorized
`getSignaturesForAddress` request for
`3Kwunm5Sv6Ha6aQocy2qT2ve3M2Kqd4dAF1FcrNLY9mi`, with `limit: 100`.
Cumulative primary collection is now **four HTTP requests / five JSON-RPC
calls**: two address-history calls and the original three transaction-body calls.
The payer balances below came from the already-fetched bodies, not additional
`getTransaction` requests. This agent made no external request and received no
credential, endpoint, or raw RPC response file.

The primary-supplied payer history includes:

| Slot | Observation |
|---|---|
| `444595964` | Consumer `3P4GcWXH8GkdyJ6KniJDb9hvYTL6XbjNL9nmtTJZLVLRCxnNnSqKmwNmR8J3wPWBCysvnXyQZfbpWRV8EzVyzuYC`, finalized with `err == null`; primary-reported index `176` |
| `444595926` / `444595924` | The exact extension and creation signatures above are adjacent in the returned payer history. No returned payer interaction is at `444595925` between them. |
| `444595044` | The previous returned payer interaction before creation: `63Zh15nXRfkHBZy5d5T3AzihEGAof7zUsUk8o41EDRQD2c8JEyxj7UeNa7VasS3ncvRzMbzW4dV1AFF1qH78z2N4` |
| `444594944` | Next older interaction mentioned by primary; no signature/body supplied in this handoff |

This is an observation about the returned transaction history, not a historical
account image or proof of complete account-state transition coverage. Consumer
index `176` is retained as primary-reported metadata, not equated with bm entry
index `218` or a batch-local transaction index.

### Indexed Cluster Balances

Primary identified the payer's actual account-key-indexed balances:

| Transaction Slot | Payer Before | Payer After | Debit | Explained By |
|---|---|---|---|---|
| Create/extend 20, `444595924` | `501,062,805` | `495,839,413` | `5,223,392` | Table funding `5,218,392` + fee `5,000` |
| Extend six, `444595926` | `495,839,413` | `494,618,477` | `1,220,936` | Table top-up `1,215,936` + fee `5,000` |

The creation post-balance equals the extension pre-balance exactly, consistent
with the returned history adjacency. Both debits reconcile without an invented
intermediate payer transaction. bm and RPC also agree on the initial table's
`5,218,392` lamports. This makes the payer-value discrepancy the next concrete
lead; agreement on one table-funding amount does not establish parity of all
rent/feature-state inputs.

### Bounded BM Search

Follow-up local base: `b331899d2746daed8826ecef2001bcfc01b0a94e`, clean at entry;
the report was already tracked by that point. No commit was made by this agent.
A1 reads ran from `2026-09-07T08:26:38Z` through `08:28:58Z`, under the same
45-second SSH / 35-second remote-command bounds. Only the already identified
historical log `/home/bm/.blockmachine/logs/bm-20260905T111425Z.log` was read.
No artifact, runtime, store, checkout, new A1 root, or other log was opened in
this follow-up.

The final 4 MiB was searched for the full payer pubkey, previous-interaction
signature, and the exact creation/extension signatures. It returned just the
two known ALT audit lines. Because there was no payer write/load value, the
same log's tail was widened once to **8,388,608 bytes**, not scanned in full.
The widened search also returned only those two lines, at 8-MiB-tail lines
`32317` (creation success) and `32422` (extension rent failure). The 60-match
output cap was not reached; output lines were limited to 3,500 bytes with color
escapes removed and URLs redacted.

**No exact-payer `scratch stage_write`, `stage_commit`, SVM-load provenance, or
balance trace was found in either bounded tail.** The earlier SVM-load hit at
`444595924` names the ALT table, not its payer. There was also no match for the
previous payer-interaction signature at `444595044`.

| Widened Region Fact | Value |
|---|---|
| File size | `2746785138` bytes, unchanged |
| Region, zero-based inclusive | `2738396530..2746785137` |
| SHA-256 of raw 8-MiB tail | `2ee1e61d2147396f6691c0f6dff6bd0a2a4edc4c0a3b4162a9d2574d1701ac20` |
| First complete `slot replayed` record | Tail line `53`, `2026-09-05T19:09:06.116678Z`, slot `444595529`, 978 entries / 922 transactions |
| Last `slot replayed` record | Tail line `35735`, `2026-09-05T19:11:22.335798Z`, slot `444595963`, 1,028 entries / 975 transactions |
| Number of matching `slot replayed` records | `435` |

These are replay-marker bounds, not a claim that every kind of log event is
complete. The window does not reach the replay of the preceding payer interaction
at `444595044`. File size/mtime remained unchanged at `08:28:58Z`, and the
4-MiB tail's SHA-256 still matched the earlier `49065c...1030` digest above.
The 8-MiB limit was not exceeded to seek the older interaction.

### Remaining Boundary

No further exact losing stage was located. The directly observed low bm value
is still only the previously captured fatal probe: durable Delta modification
slot `444595926`, `1,401,120` lamports, with no hot or pending entry at capture.
That is **not** a direct execution-prestate observation and does not identify
which transaction or earlier boundary introduced the discrepancy. Missing traces
do not establish an uncommitted birth, scratch discard, failed promotion, or
pre-creation loss.

Conditional arithmetic only: **if** that capture value is exactly the failed
extension's fee-only rollback result, **if** bm charged the same `5,000` fee, and
**if** no other same-slot write, branch difference, or later view/overwrite issue
changed the value, then the inferred pre-fee payer balance would be
`1,401,120 + 5,000 = 1,406,120`. Those assumptions are not established by the
bounded log, so this is not a measured prestate or proof of where balance was
lost. No further pre-creation balance is inferred from it.

At this handoff the next reference anchor requested was primary's transaction
body for the known `444595044` signature. Primary subsequently supplied it, as
recorded in the final pass below; this is no longer an outstanding RPC request.
Locating the bm loss still requires an actual earlier bm payer value/load/write
receipt or other explicitly authorized preserved evidence. No additional endpoint
request, larger remote scan, source change, or diagnostic fixture was made in
the 08:26Z follow-up.

Local arithmetic checks verified both RPC debits and the bounded byte offset.
No runtime tests or fixtures were run; this follow-up changes only this report.

## Final Bounded Pass

### Earlier Cluster Operation

Primary supplied the actual `getTransaction` result for the preceding payer
interaction. This was primary's **fifth HTTP request / sixth JSON-RPC call**;
the total is two address-history calls and four transaction-body calls. The
repeated handoff of this result after an interruption is not another collection
event. No new credential access or external request was made by this agent.
As with the prior RPC evidence, the normalized fields below are primary-supplied;
no raw response file, response hash, or exact RPC collection time was provided.

| Field | Primary-Supplied Value |
|---|---|
| Signature | `63Zh15nXRfkHBZy5d5T3AzihEGAof7zUsUk8o41EDRQD2c8JEyxj7UeNa7VasS3ncvRzMbzW4dV1AFF1qH78z2N4` |
| Slot / reported transaction index | `444595044` / `696` |
| Result | Finalized, `meta.err == null` |
| Payer, account index 0 | `3Kwunm5Sv6Ha6aQocy2qT2ve3M2Kqd4dAF1FcrNLY9mi` |
| Indexed payer balance | `501,270,461 -> 501,062,805` lamports |
| Fee | `5,000` lamports |
| Target ALT | `Bw3AqAu7Yytg6XmHuvFy5BmGqRjZM2YD4h7fGpitxrEZ` |
| Indexed table balance | `6,636,984 -> 6,839,640` lamports |
| Transfer to ALT | `202,656` lamports |
| ALT instruction | One `extendLookupTable` |
| Ordered `newAddresses` | `["yPqMpwCmDuWPw6pB46uALEwwQjCvZ8Ft7g8f6FoLPo9"]` |
| Compute units | `6,100` |

**This is a payer debit for an earlier ALT extension, not wallet funding or
birth.** The payer debit is exactly `207,656 = 202,656 + 5,000`, and the table
increase is exactly `202,656`. Its payer post-balance `501,062,805` equals the
next creation transaction's pre-balance at `444595924`. Together with the
already supplied creation and extension balances, this establishes the following
cluster-side balance chain without inventing an intervening transaction:

```text
444595044: 501270461 -> 501062805  (earlier ALT top-up + fee)
444595924: 501062805 -> 495839413  (new ALT funding + fee)
444595926: 495839413 -> 494618477  (six-address top-up + fee)
```

It does not supply any bm payer balance or historical account-data image at
those execution boundaries. The transaction index is primary-reported metadata,
not a bm entry or batch index.

### Final Log Region

The permitted widening searched exactly the final **16,777,216 bytes** of
`/home/bm/.blockmachine/logs/bm-20260905T111425Z.log` at
`2026-09-07T09:44:58Z`, before the interruption. Search terms were the full
`444595044` signature, its `Bw3Aq...` table, the exact payer pubkey, and the
known creation/extension signatures. The search returned only the two existing
ALT audit records, at 16-MiB-tail line `68591` for creation success and `68696`
for the extension rent failure. The 60-match cap was not reached; output lines
were bounded to 3,500 bytes, terminal color removed, and URLs redacted.

At `2026-09-07T13:21:48Z`, after the handoff resumed, the **same region** was
read once for its raw SHA-256 and replay-marker bounds. This was not a second
widening or a new search region. Final-step log input was two 16-MiB passes
(32 MiB total read), not the full 2.7-GB file. Both SSH calls had a 45-second
tool ceiling and a remote 35-second timeout. No other log, artifact, current
runtime, checkout, ledger store, or new A1 run root was accessed in this step.

| Region Fact | Value |
|---|---|
| File size / modification time | `2746785138` bytes / `2026-09-05T19:11:36.264459868Z`, unchanged at both reads |
| Region, zero-based inclusive | `2730007922..2746785137` |
| SHA-256 of raw 16-MiB tail | `c13e9fb8865cb4dbc6b87e7767177b3092824044020a2e90531c353c45fe06a7` |
| First complete `slot replayed` marker | Tail line `186`, `2026-09-05T19:07:00.814644Z`, slot `444595131`, 1,179 entries / 1,147 transactions |
| Last `slot replayed` marker | Tail line `72009`, `2026-09-05T19:11:22.335798Z`, slot `444595963`, 1,028 entries / 975 transactions |
| Matching `slot replayed` markers | `833` |

The first complete replay marker is still **87 slots after `444595044`**.
There was no replay marker for `444595044`, no match for its signature/table,
and no payer balance, stage-write, stage-commit, or SVM-load-provenance record
in the selected region. The hash covers the raw selected bytes, not the entire
file. Replay-marker bounds do not establish complete transaction-log coverage.

### Closed-Lane Conclusion

**The earliest directly observed cluster-versus-bm execution discrepancy in
this evidence remains slot `444595926`, at `19:11:10.511149Z`:** the exact
extension succeeded on the cluster but bm recorded
`InsufficientFundsForRent { account_index: 0 }`. The `444595924` creation has
matching successful table-funding evidence, but no measured bm payer value;
that is not proof that its payer state matched the cluster. No bm outcome for
the preceding `444595044` transaction was recovered within the permitted region.

The only directly observed low bm payer value remains the fatal artifact's
`1,401,120` lamports at Delta modification slot `444595926`, captured later.
It is not promoted here into an execution prestate. The earlier conditional
`1,406,120` pre-fee calculation remains conditional; the final pass did not
establish its assumptions. Neither the source of a payer discrepancy nor a
scratch/promotion/cache loss is attributed from missing lines.

The missing input is a **revision-qualified bm payer account/rent-state value
at or before the failed extension**, with the relevant load/write provenance,
or an equivalent preserved execution receipt. The newly supplied earlier RPC
operation strengthens the cluster balance chain but cannot supply that bm-side
boundary. No further RPC or broader historical-log search is requested by this
report. **This forensic lane is stopped after the authorized 16-MiB widening.**

Local completion HEAD was `8ac2764a49527eb54076184dd96b2acd271ca85b`;
concurrent changes were left untouched. Arithmetic checks validated the earlier
RPC debit/table increase and selected byte offset. Only this evidence report
was edited; no source, fixture, runtime, store, `STATUS.md`, `CHANGELOG.md`, or
other report was changed, and no commit was made by this agent.
