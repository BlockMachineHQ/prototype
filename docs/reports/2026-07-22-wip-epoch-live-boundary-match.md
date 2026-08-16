# 2026-07-22 — `wip-epoch` first live exact epoch-boundary match

**Terminal report.** Two repair-backfilled replays from independent copies of the
preserved `434159999` store crossed the mainnet 1004→1005 boundary at
`434160000` and exactly matched the cluster-attested bank hash: first on the
Phase-1 generic-feature candidate, then on the complete Phase-8 candidate. The
complete candidate then clean-reopened its crossed store, reconstructed active
partitioned rewards, restored pending oracle state, and continued exact matches
through `434160084` before another clean checkpoint.

This is bm's first live exact epoch-boundary hash match and closes validation
Phases 9a/9b/9d/9e. It establishes the N→N+1 half of P0-6. It does **not** close
P0-6: a live N+1→N+2 crossing using generated/restored stakes at `434592000`
remains required.

## Identity

| | Phase 1 crossing | Complete-candidate crossing + resume |
|---|---|---|
| Branch / commit | `wip-epoch @ 3686d133bddc28aec0f9c34992d198b91d87b6d0` | `wip-epoch @ a6d0682667543941598ea5d9b422ce882c8b238a` |
| Binary | `/home/sol/bins/bm-wip-epoch-3686d13` | `/home/sol/bins/bm-wip-epoch-a6d0682` |
| SHA-256 | `f6a663196d4dc7dcc35fccca1a0b59cbc41c3231e9f8641d5c0bfd5915d45127` | `b6f8df6afd611a876e321a814f02ab5a4f9e6b25f26a11f00dfcfb6dba17dfb7` |
| On-host build | `cargo build -p bm --release --locked`, Rust 1.95.0 | Same |
| Attempt store | `/home/sol/.blockmachine/epoch9b-3686d13` | `/home/sol/.blockmachine/epoch9d-a6d0682` |
| Log | `/home/sol/logs/bm/epoch9b-3686d13.log` | `/home/sol/logs/bm/epoch9d-a6d0682.log`, `epoch9d-resume-a6d0682.log` |

- Host: `ssh snapshot`, Nuremberg, `152.53.86.48`, Debian, Linux
  `6.12.94`, 12 vCPUs (AMD EPYC 9645), 32 GiB RAM.
- Agave: 4.1.2 fork `bm-4.1.2-shred-exports @ 31086c97`.
- Ingress: Jito ShredStream proxy → `127.0.0.1:8001`; gossip
  `152.53.86.48:8002`; repair port 9001. No RPC.
- Runtime: jemalloc, 8 GiB replay read cache, 10 replay threads, 8192-slot / 10
  GiB resident shred ring, checkpoint interval 512.
- Watchdog / timer: none. Each process ran in a named tmux session and was
  stopped manually with SIGINT only after the boundary match was recorded.

## Fixture Preservation (9a)

The source `/home/sol/.blockmachine/wip-509a5b1` was offline, clean, and
unpoisoned at slot `434159999`; both outer and inner store locks were obtainable.
It occupied 527 GiB with only 411 GiB free on one ext4 filesystem, so a second
fully physical 527 GiB copy could not fit. The fixture was therefore cloned
under both store locks with this schema-aware split:

- Hard-linked only the immutable snapshot base: 504,260 `accounts/*`
  appendvecs, `base/av_registry`, and 256 `base/shard_*.idx` files.
- Physically copied all 292 mutable delta segments without reflink or sparse
  holes, `state.bin`, manifest, stake capture, jump sidecars, metadata, and
  shreds; both lock files received independent inodes.
- Byte-compared every copied delta segment plus `state.bin` and `store_id`,
  checked segment allocation, counts, poison/dirty absence, and inode sharing
  rules before atomically publishing
  `/home/sol/.blockmachine/fixture-434159999`.
- Every replay attempt used another clone with the same immutable-base / copied-
  mutable split. The master fixture itself was never opened by bm.

Backup ran `00:16:30..00:17:46 UTC`. The original and master fixture remained
clean after all attempts and retained identical `state.bin` SHA-256
`e9aca54b92c1315fb07f7cd0a05266453bc5337a0432426366849c4bf5c783e8`.
Their `state.bin` and locks are independent inodes; sampled immutable appendvecs
share an inode as intended. This protects the irreplaceable mutable generation
from replay writes and poisoning, but is not a media-independent backup of the
immutable base.

## Timeline (UTC)

| Time | Event |
|---|---|
| 00:18:06–00:18:34 | Both exact commits built on-host; binary hashes recorded. |
| 00:20:46–00:22:19 | Fresh Phase-1 disposable clone created and verified. |
| 00:22:37 | Phase-1 process started from `434159999`. |
| 00:24:35 | Jito ingest + repair steady state began. |
| 00:25:14 | Boundary preflight identified only `discard_unexpected_data_complete_shreds` pending. |
| 00:25:16 | Driver advanced to epoch 1005 and installed leader-schedule epoch 1006. |
| 00:25:24 | Exact `bank-hash match slot=434160000`. |
| 00:26:51–00:27:03 | Manual SIGINT; clean checkpoint at `434160053`; `BM_RC=0`. |
| 00:27:57–00:29:34 | Fresh complete-candidate disposable clone created and verified. |
| 00:30:08 | Complete `a6d0682` process started from `434159999`. |
| 00:31:54 | Jito ingest + repair steady state began. |
| 00:32:35 | Same one pending generic feature observed. |
| 00:32:37 | Driver advanced to epoch 1005 with identical bank/SVM stake totals to Phase 1. |
| 00:32:44 | Exact `bank-hash match slot=434160000`. |
| 00:34:15–00:34:29 | Manual SIGINT; clean checkpoint at `434160052`; `BM_RC=0`. |
| 00:35:18 | Complete candidate clean-reopened the crossed store at `434160052`. |
| 00:37:00 | Active epoch-1005 rewards and one pending oracle hash restored. |
| 00:37:41 | First resumed slot, `434160053`, exactly matched. |
| 00:39:05–00:39:16 | Manual SIGINT after matches through `434160084`; clean checkpoint at `434160091`; `BM_RC=0`. |

## Boundary Event

Both candidate logs recorded the same boundary inputs:

```text
epoch boundary will activate pending features (generic gate-account write)
  new_epoch=1005 boundary_slot=434160000
  pending_features=[disCA4efguFL6Wqa4pGdG7jpjC7C5uiKzKnhEBqchBe]
advanced replay across the epoch boundary
  new_epoch=1005 boundary_slot=434160000 leader_schedule_epoch=1006
  bank_epoch_total_stake=427210981897809623
  svm_epoch_total_stake=426264021098027022
bank-hash match slot=434160000
```

The first child was released by the designed catch-up input: repair recovered
the old boundary and descendants, and raw descendant-block vote harvest crossed
the 52% latch. That is still subject to P0-2; exact oracle reconciliation itself
used successfully replayed votes.

Because mainnet had only the generic shred-filter gate pending at this boundary,
the live event does not exercise rent, builtin, inflation, core-BPF, SIMD-0232,
VAT, reward-minimum, or hard-fork transitions. Those classes remain covered by
the deterministic eight-gate production-path fixture until mainnet schedules
them.

## Exact Accounting

Counters below are synchronized Prometheus scrapes taken immediately before
each SIGINT. They are cumulative from the original cold run. The inherited
starting identity was:

```text
239570 computed = 239523 matched/reconciled + 46 explicitly aged-out + 1 pending
```

| Run / scrape frontier | Computed | Matched / reconciled | Mismatched | Aged out | Pending | Exact identity |
|---|---:|---:|---:|---:|---:|---|
| Phase 1, executed `434160051`, reconciled `434160050` | 239622 (+52) | 239575 (+52) | 0 | 46 | 1 | `239622 = 239575 + 46 + 1` |
| Complete candidate, executed `434160047`, reconciled `434160046` | 239618 (+48) | 239571 (+48) | 0 | 46 | 1 | `239618 = 239571 + 46 + 1` |
| Clean resume, executed `434160085`, reconciled `434160084` | 239656 (+33 from reopened generation) | 239609 (+33) | 0 | 46 | 1 | `239656 = 239609 + 46 + 1` |

`mismatched=0` means among oracle-reconciled slots on each listed build. The
first two scrapes still show durable frontier `434159999`, and the resume scrape
shows `434160052`, because each scrape intentionally preceded SIGINT. Shutdown
then drained a few more slots and persisted clean frontiers `434160053`,
`434160052`, and `434160091`, respectively; these asynchronously observed
frontiers are not mixed into the scrape identities above.

Repair health at those same scrapes:

| Run | Requests | Responses | Inserted | Completed slots | Sigverify failed | No peers | Insert/completion drops | Prefetch faults |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Phase 1 | 594,894 | 59,873 | 56,776 | 56 | 0 | 0 | 0 / 0 | 0 |
| Complete candidate | 658,778 | 66,239 | 60,333 | 61 | 0 | 0 | 0 / 0 | 0 |
| Clean resume | 472,194 | 50,895 | 47,672 | 42 | 0 | 0 | 0 / 0 | 0 |

All three logs contain zero ERROR, panic, `BankHashMismatch`, fatal-halt,
poison, or SIGBUS lines. `bm_fatal` was unset.

## Restart Evidence

The complete candidate's post-boundary restart reopened the clean slot
`434160052` generation and reported:

```text
restored active partitioned epoch rewards
  current_epoch=1005 rewarded_epoch=1004 distribution_epoch=1006
  remaining_rewards=1006482 num_partitions=298
restored pending bank-hash oracle state
  pending=1 reconciled_frontier=434160051
```

It then exact-matched every observed post-restart slot through `434160084` and
cleanly checkpointed `434160091`. This validates restart inside N+1 after the
N→N+1 transition, including active reward reconstruction and generated epoch
context restoration. It is not the N+1→N+2 boundary match itself.

## Disposition

- 9a, 9b, 9d, and 9e: complete.
- First supported live boundary exact match: complete on both Phase 1 and the
  final candidate.
- Clean post-boundary resume: complete.
- P0-6: remains open only for the live 1005→1006 crossing at `434592000` using
  generated/restored N+2 state. The deterministic fixture already covers this
  shape but does not replace live evidence.
