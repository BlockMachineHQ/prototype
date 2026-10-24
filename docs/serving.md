# Serving

Fanout is optional in this **pre-Alpenglow research prototype**. These plugins
expose a small source-backed API, not full Solana RPC or Yellowstone compatibility,
and do not establish current-mainnet compatibility. Replay/serving acceptance
gaps remain in [`STATUS.md`](../STATUS.md); see [Architecture](architecture.md)
for the storage and replay model.

## Enabling the plugins

Both are off unless configured. Per [`cli.rs`](../bin/bm/src/cli.rs):

| Flag / environment variable | Bare-flag bind | Transport |
|---|---|---|
| `--rpc-bind` / `BM_RPC_BIND` | `127.0.0.1:8100` | JSON-RPC 2.0, HTTP `POST /` |
| `--stream-bind` / `BM_STREAM_BIND` | `127.0.0.1:8101` | `geyser.Geyser` gRPC |

An explicit socket address overrides the bare-flag bind. Plugins run private
async runtimes behind the synchronous [bridge](../lib/bridge/src/lib.rs), rather
than moving replay onto their Tokio runtimes
([startup](../bin/bm/src/main.rs), [RPC runtime](../fanout/rpc/src/runtime.rs),
[stream runtime](../fanout/stream/src/runtime.rs)).

## Bank reads and commitments

Each state query pins **one immutable bank** through
[`Bridge::pin_bank`](../lib/bridge/src/bank.rs). Accounts, context slot, block
height and recent-blockhash validity come from that same bank. There is no
fallback to a mutable latest-account reader or a diagnostic watermark. Missing
banks return errors. Validated bootstrap publishes the initial bank at all three
commitments; this is not newly collected live confirmation evidence.

- **Processed:** actual selected bank, not the most recently frozen bank. It can
  move backwards or change hash at the same slot.
- **Confirmed:** slot-selected frozen bank after exact-hash >2/3 epoch-stake
  evidence. The attested hash and served bank identity are separate internally
  and can differ; a slot-only response does not prove they match.
- **Finalized:** exact immutable applied-root bank. The known older-than-retained
  history serving-floor gap remains open; the system must preserve a valid pin
  rather than label today's accounts with an older slot.

Both plugins default unary state queries to **processed**, unlike Agave's
finalized RPC default. Commitment publication, rooted writeback, a reusable
clean-stop checkpoint, and >52% oracle reconciliation are separate events.
Sources: [bank adapter](../lib/bridge/ADAPTER.md),
[commitment tracker](../lib/replay/src/commitment.rs), and `STATUS.md`.

## Exact JSON-RPC subset

The [method table](../fanout/rpc/src/methods.rs) implements only:

| Methods | Source |
|---|---|
| `getHealth`, `getVersion` | Plugin liveness/version; health returns `"ok"`, not replay readiness or oracle coverage. |
| `getSlot`, `getBlockHeight` | Pinned bank. |
| `getLatestBlockhash`, `isBlockhashValid` | Pinned bank's recent-blockhash window and heights. |
| `getAccountInfo`, `getBalance` | Pinned bank's account and context. |

Other methods return method-not-found, including transaction submission,
simulation, block/transaction history, `getMultipleAccounts` and
`getProgramAccounts`. The [HTTP server](../fanout/rpc/src/server.rs) accepts single
requests, not JSON-RPC batches, and provides no WebSocket subscription endpoint.

State methods accept `processed`, `confirmed` or `finalized` and enforce
`minContextSlot` against the selected pin (`-32016` when too old). Address/hash
methods accept positional `["base58", {...config}]` as well as the implemented
named-object form. Account data supports only `base64` and `base64+zstd`; omitted
encoding means **base64**, another Agave-default deviation. Compression failure
falls back to correctly tagged base64. Zero-lamport accounts are absent in bank
reads. `getLatestBlockhash` also includes a `slot` in its value object.

## Exact gRPC subset

The [service implementation](../fanout/stream/src/service.rs) supports:

- Unary `Ping`, `GetVersion`, `GetSlot`, `GetBlockHeight`,
  `GetLatestBlockhash`, and `IsBlockhashValid`. The four state queries apply
  commitment; `Ping` echoes the count and `GetVersion` identifies the BM plugin.
- `Subscribe` with **slots and/or accounts** filters only.
- `SubscribeDeshred` and `SubscribeReplayInfo` return `Unimplemented`.

Transaction, transaction-status, block, block-metadata and entry subscriptions,
`accounts_data_slice`, and historical `from_slot` replay are rejected. Empty
requests without a supported filter are rejected.

### Subscription semantics

Only the first request establishes filters; later filter updates and in-stream
pings are ignored. Subscription `commitment` and slot `filter_by_commitment` are
accepted but **not applied**. This differs from the commitment-aware unary reads.

| Bridge event | gRPC status | Meaning |
|---|---|---|
| `WindowComplete` | `SLOT_COMPLETED` | Shred window completed the slot. |
| `Processed` | `SLOT_PROCESSED` | Actual selected bank changed. |
| `Confirmed` | `SLOT_CONFIRMED` | Cluster exact-hash >2/3 confirmation notification. |
| `Rooted` | `SLOT_FINALIZED` | Slot became BM's root. |

Without `interslot_updates`, slot subscriptions receive confirmed/rooted events
only. If any slot filter requests it, all observed phases are forwarded under
the supplied slot-filter names. These lifecycle notifications are not a stream
of every commitment-bank pointer change.

Account subscriptions publish **rooted net per-slot post-state for changed
accounts**, including sysvar and reward writes, not per-transaction updates or a
startup snapshot. They set `is_startup: false`, omit `txn_signature`, and use a
bridge-global monotone `write_version`, not Agave's storage version. Consequently
`nonempty_txn_signature: true` is accepted but matches nothing.

[Account filters](../fanout/stream/src/account_filters.rs) support pubkey and
owner lists, `memcmp` (raw bytes/base58/base64), exact `datasize`, and lamports
`eq`/`ne`/`lt`/`gt`. Conditions within a named filter are ANDed; list membership
matches any listed value. Delivery occurs once with all matching filter names.
An empty account filter matches all updates. `token_account_state` and
`cuckoo_accounts_filter` are rejected.

Slot and account [hubs](../lib/bridge/src/hub.rs) have separate bounded queues.
A slow subscriber is evicted rather than blocking replay or silently dropping
individual events; the gRPC forwarder reports `ResourceExhausted`. There is no
history/backfill service to recover a gap. Queue limits do not constitute an
exact process-RAM guarantee.

## Evidence scope

[Bridge bank tests](../lib/bridge/tests/banks.rs),
[RPC smoke tests](../fanout/rpc/tests/smoke.rs), and
[stream smoke tests](../fanout/stream/tests/smoke.rs) exercise the implemented
contracts. They are local capability evidence, not independent whole-validator
parity, sustained serving acceptance or a current-network support claim.
