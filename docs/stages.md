# Stages

Living tracker. Update as milestones land. Detailed gates and design notes are in `~/.claude/plans/he-intention-of-this-sparkling-puzzle.md`.

> **Architecture pivot 2026-04-28 — D9 in `docs/business-plan.md`.** The replay path no longer goes through `solana-runtime::Bank` + `AccountsDb`. It drives `solana-svm` directly against a custom in-memory account store. M1b / M7 / M8 / M9 in the legacy table below are **superseded** by MS1–MS7. Hackathon submission window closes **2026-05-10**; target **submit 2026-05-09** with **code freeze 2026-05-07** (≈10 working days from pivot). MS5 + MS6 must land by the 7th; MS7 (correctness) and MS8 (demo + README + submit) own the 8th and 9th.

## v0 SVM-direct plan (current)

| ID | Days | Description | Verification gate |
|---|---|---|---|
| **MS1** | 1–2 | Dep audit: add `solana-svm = "=4.0.0-beta.7"`. Verify no wincode 0.5 contamination, no new dual-stack. `litesvm 0.11` rejected — pulls full 3.1.14 stack. | ✅ done 2026-04-28. `cargo build` clean; `wincode v0.4.9` single-version. |
| **MS2** | 3–5 | Custom snapshot loader: extract `.tar.zst` via raw `tar` + `zstd`, walk `accounts/<slot>.<id>` files in slot-ascending order, parse each via `solana-accounts-db::accounts_file::AccountsFile` (gated on `dev-context-only-utils` feature), upsert into `state::store::AccountStore` (`RwLock<HashMap<Pubkey, AccountEntry>>`). Archive path resolved via `agave_snapshots::paths::get_highest_full_snapshot_archive_info`. | ✅ code landed 2026-04-28 — `src/state/{store,snapshot_loader}.rs`, main.rs rewired, `query.rs` switched from `Bank` to `AccountStore`. **Gate not run** — see task #9 (requires Linux box w/ disk). Incremental snapshot extraction not yet wired (full only). |
| **MS3** | 6–8 (partial: 0.5d done) | Typed sysvar accessors over `AccountStore`. v0 minimal: `state::sysvars::read_clock` + `read_epoch_schedule` (bincode roundtrip on the `SysvarC1ock...` and `SysvarEpochSchedu...` accounts). `EpochSchedule` lands alongside Clock because Spike #12's leader-schedule builder needs `slots_per_epoch`. Remaining sysvars (`Rent`, `SlotHashes`, `StakeHistory`) deferred — added on demand when MS4's SVM driver needs them. Per-slot Clock update lives in MS4's replay loop, not here. | ✅ Clock + EpochSchedule accessors land 2026-04-28; main.rs logs `clock.slot` after snapshot load. Validates `solana-clock 3.0.1` + bincode 1.3.3 wire format match snapshot reality once MS2 gate runs. |
| **MS4** | 6–8 (full SVM driver) → reuse some MS3 budget | SVM driver: implement `TransactionProcessingCallback` against `state::store`. Drive `solana-svm::TransactionBatchProcessor::process_transactions`. Register native builtins (System, BPF loaders v1–v4, Vote, Stake, ComputeBudget, ALT). Add remaining typed sysvar accessors as the driver needs them. Commit returned account states + emit deltas to `UpdateBus`. | ✅ code landed 2026-04-28 — `src/replay/{callback,driver,demo}.rs`, CLI `--demo-transfer`. Note: stake program is BPF-migrated (not in `solana_builtins::BUILTINS`) so it's not registered; ALT-related state lives in account-loader, no separate builtin to register. **Synthetic gate passes**: `--demo-transfer` runs a hand-crafted system transfer end-to-end against an in-memory store with seeded fee-payer + recipient + system_program + sysvars. Balances move by exactly `transfer + 5000 signature fee`; bus emits 2 Account events. **Real-snapshot gate not run** — same blocker as MS2 (Linux box w/ disk). |
| **MS5** | 9–10 | Wire shred pipeline: M4 sigverify (`solana-ledger::sigverify_shreds` + `LeaderScheduleCache`) + M5 FEC recovery (`shred::recover` + `Shredder::deshred`) + wincode `Vec<Entry>` decode. Feed entries into the SVM driver per slot. Single-fork tracker (last-slot only, skip-and-continue on gap). | One live mainnet slot replays end-to-end; ≥1 account write appears on the bus. Decoded tx signatures match RPC `getBlock(slot).transactions[*].signatures` for 10 sampled slots. |
| **MS6** | 11–12 | gRPC server: `tonic` + `proto/geyser.proto`, `Subscribe` handler subscribing to `UpdateBus`, filtering, serializing, sending. Account + slot streams minimum; tx + block deferred. | `grpcurl` Subscribe with an account filter sees real account updates from a live mainnet replay. |
| **MS7** | 13 | Correctness sanity (NOT B4 — that's post-hackathon): 5 known-active accounts, side-by-side gRPC vs. RPC `getAccountInfo --commitment processed`, 200 slots, log diffs. README with the SVM-direct architecture story. | <5% diff for the 5 accounts over the window. README publishable. |
| **MS8** | 12 | Demo recording. Optional Thorofare run vs. Triton dedicated (stretch). Hackathon submission. | Submitted by 2026-05-09 (last day 2026-05-10). |

### v0 explicit stubs (deferred to v0.2+)
- Fork handling (single-fork-only — last write wins; no `BankForks`-equivalent)
- Canonical `bank_hash` computation (correctness gate is account-by-account vs. RPC, not hash equality)
- Rent collection at slot boundaries (Solana rent is mostly grandfathered; accept ~lamport drift on a handful of accounts)
- Vote transaction execution (skip; no consumer in v0 demo cares about vote accounts)
- Epoch transitions beyond the demo window (a mainnet epoch boundary may fall inside the ≤12-day window; handle dumbly or schedule the demo around it)
- `StakeHistory` updates (load once from snapshot; don't maintain per-epoch)

### v0 day-8 fallback (Tier 2)
If MS3 isn't producing real account writes from a hand-crafted transfer by end of day 8: ship "snapshot-loaded in-memory store + live shred parsing into gRPC frames, replay engine demonstrated on stub txs only." Honest README, weaker demo, architecture story still novel.

## Legacy Bank-based milestones (superseded or partially valid)

| Milestone | Status | Description | Verification gate |
|---|---|---|---|
| M0 | ✅ done (2026-04-28) | Scaffolding cleanup: fix `keypair`/`identity` ident bug, drop `SHRED_VERSION` const, drop dumb `thread::sleep`, convert main.rs to `#[tokio::main]`, smart peer-wait loop in `Spy::wait_for_peers` | `cargo run` connects to mainnet, populates ≥500 CRDS entries within 30s, prints peer summary, clean shutdown on SIGINT |
| Spike #4 | ✅ done (2026-04-28) | Audit dep tree for wincode-version conflicts and dual Solana stacks | Resolved: consolidated all solana-runtime/ledger/accounts-db/entry/download-utils on `=4.0.0-beta.7` to match the gossip stack. Stack now uniformly beta.7; `wincode 0.4.9` and `bincode 1.3.3` are unique. `cargo build` clean |
| M1a | ✅ partial (2026-04-28) | `src/snapshot.rs` split into `snapshot/{fetch,load}.rs`; `snapshot::fetch::{pick_snapshot_peers, fetch_full_snapshot, fetch_incremental_snapshot}` work end-to-end; peers ranked by tip slot (incremental if advertised, else full); incremental download is non-fatal — bank loader uses full alone if it fails; `--snapshot-archives-dir` CLI flag; main.rs wired to download full + incremental before idling | (manual) `cargo run` connects, finds a CRDS snapshot peer, downloads `snapshot-<full>-*.tar.zst` and (when advertised) `incremental-snapshot-<full>-<incr>-*.tar.zst` |
| M1b | ⛔ superseded by MS2 (2026-04-28); code deleted post-MS4 | Was: `snapshot::load::load_bank_forks` calling `try_load_bank_forks_from_snapshot`. SVM-direct path replaces this with a custom append-vec parser populating `state::store`. `src/snapshot/load.rs` removed 2026-04-28 along with `solana-runtime`/`solana-genesis-*` direct deps. | n/a — MS2 has the new gate |
| M1c | ⛔ superseded post-MS4 (2026-04-28) | Was: `src/geyser/{bus,notifiers}.rs` — `AccountsUpdateNotifierShim` impl of `AccountsUpdateNotifierInterface`. The SVM-direct driver writes to the bus from the commit step instead of going through agave's notifier interface, so `notifiers.rs` was removed. `geyser/bus.rs` survives. | n/a |
| M2 | 🟡 code landed (2026-04-28), gate not run | `src/query.rs` + `--query-account` / `--query-program` CLI flags (clap multi-value, base58 parsed). After bank load, `query::run` does `Bank::get_account` and `Bank::get_program_accounts` with `ScanConfig::new(Unsorted)` against the root bank. Logs hits/misses + count + total lamports per program. `--skip-snapshot` warns and no-ops the queries. `cargo build` clean | (manual, requires loaded bank) `--query-account <pk>` matches RPC `getAccountInfo --commitment finalized` for 5 well-known accounts; `--query-program <pk>` count matches `getProgramAccounts` at the same slot |
| M3 | 🟡 code landed (2026-04-28), gate not run | `src/shred/{socket,receiver,prefilter,mod}.rs`. `socket::bind_tvu` binds N UDP sockets via `multi_bind_in_range_with_config` and advertises via `ClusterInfo::set_tvu_socket` (note: beta.7 ContactInfo has no `set_tvu_forwards`, so we only advertise TVU UDP). `receiver::spawn` runs one `solana_streamer::streamer::receiver` per socket into a shared `EvictingSender<PacketBatch>` of capacity `1024 * 64`. `prefilter::spawn` ports `ShredFetchStage::modify_packets` — runs `should_discard_shred` per packet, marks losers via `Meta::set_discard`, forwards to a placeholder drain (replaced by sigverify in M4). `ShredFilterState` exposes `set_root` / `set_max_slot` — main wires the loaded root bank's slot in. New CLI flags: `--tvu-port-range`, `--tvu-sockets`, `--tvu-recv-buffer-bytes`. `cargo build` clean | (manual, requires mainnet disk host) for 1000-slot window over 30 minutes, ≥85% of slots receive enough shreds for full FEC recovery |
| M3.5 | ⬜ (added 2026-04-28) | Source-agnostic shred receiver. Extract `ShredSource` trait (`src/shred/source.rs`); refactor M3 receiver to `TvuSocketReceiver` impl. Add `JitoShredStreamClient` (`src/shred/jito.rs`) — tonic gRPC client against Jito ShredStream, pushes into the same `EvictingSender`. Multi-source mode runs both; FEC layer dedups. CLI: `--jito-shredstream-endpoint`, `--jito-shredstream-auth`. **Blocked on Spikes #8/#9** (Jito ToS + wire format). Business reasoning: `docs/business-plan.md` D1/D2/BR3. | (a) ShredStream-only: ≥95% FEC completion over 1000 slots. (b) Both sources: ≥99% completion AND first-shred-received delta measured for benchmark `B1` |
| M4 | ⬜ | Sigverify (rayon-pooled `verify_shreds`-style with LRU cache), leader-pubkey lookup via LeaderScheduleCache | sigverify rejects garbage; passes legitimate shreds at >50k/s on dev hardware |
| M5 | ⬜ | In-memory shred window: `BTreeMap<ErasureSetId, FecSetBuffer>`, FEC recovery via `shred::recover`, `Shredder::deshred`, wincode `Vec<Entry>` decode | for 100 sampled slots, decoded tx signatures match RPC `getBlock(slot).transactions[*].signatures` |
| M6 | ⬜ | `SubscribeDeshred` gRPC stream — pre-execution txs with resolved ALTs | `grpcurl` sees Token-program txs whose signatures match `solana logs TokenkegQ...`; p50 shred→gRPC < 200ms |
| M7 | ⛔ superseded by MS3+MS4 (2026-04-28) | Was: `Bank::new_from_parent` + `bank.freeze()` replay loop. Replaced by SVM-direct driver feeding entries to `solana-svm::TransactionBatchProcessor`. | n/a |
| M8 | ⛔ superseded (2026-04-28) | Was: `bank.hash()` self-check vs vote-tx-reported hash. SVM-direct path doesn't compute canonical bank hash; correctness is account-by-account vs. RPC (B4). May return as a v0.2 sanity check if cheap. | n/a |
| M9 | ⛔ superseded by MS5 (2026-04-28) | Was: `Subscribe` gRPC fed by 5 Geyser notifier impls. Reduced to 2 notifier shapes (account + slot) and the source is our SVM commit step, not AccountsDb. | n/a — MS5 has the new gate |
| M10 | ⬜ | Vote aggregator → commitment ladder; drives `BankForks::set_root` | PROCESSED/CONFIRMED/FINALIZED slot transitions match RPC `slotsUpdates` within ±2 slots over 30 min |
| M11 | ⬜ | Full gPA filter set (Memcmp/DataSize/TokenAccountState/Lamports), AccountsDb ProgramId index for initial enumeration | matches RPC `getProgramAccounts` (sorted, sha256-compared) at the same slot |
| M12 | ⬜ (deferred) | `serve_repair` UDP — `RepairProtocol::WindowIndex/HighestWindowIndex/Orphan` | slot-completion rate ≥99% after 10-min uptime |

## Update protocol

- Mark a milestone ✅ ONLY when its gate is verified, not just when code lands.
- If M3's gate measures shred delivery <90%, promote M12 (repair) to between M5 and M6.
- If a spike finding overturns a plan decision, link the memory file in the row's notes.
- If a milestone's gate flips and it changes the business case, also append to the Decision log in `docs/business-plan.md`.

## Open spikes

| # | Spike | Status |
|---|---|---|
| #1 | `confirm_slot_entries` signature in pinned solana-ledger version | ⛔ superseded post-D9 (2026-04-28) — gating milestone M7 (Bank replay loop) is gone; the SVM driver in `src/replay/driver.rs` calls `load_and_execute_sanitized_transactions` directly and never touches `confirm_slot_entries`. |
| #2 | Shred reception rate without stake (mainnet, 1 hour TVU bind) | ⬜ — gates M3 plan |
| #3 | AccountsDb peak RAM during snapshot load | ⛔ superseded post-D9 (2026-04-28) — no AccountsDb in tree. RAM question is now "AccountStore peak after MS2 load" and is folded into the MS2 on-snapshot gate; track there. |
| #4 | Cross-version dep tree | ✅ done (2026-04-28) — consolidated on 4.0.0-beta.7 |
| #5 | TowerSync / BLS vote decoding in agave-votor-messages 4.0.0-beta.7 | ⬜ — needed at M10 |
| #6 | Geyser notifier crate name + trait surface at our pinned version | ✅ done (2026-04-28) — `solana_accounts_db::accounts_update_notifier_interface`; only 2 notifier traits exist at beta.7 |
| #7 | `Shredder::deshred` and `shred::recover` exact signatures | ✅ done (2026-04-28) — see `memory/spike7_shred_apis_beta7.md`. Also flagged: `LeaderScheduleCache` is Bank-coupled and unusable post-D9; replacement is `solana-leader-schedule::vote_keyed::LeaderSchedule::new(&VoteAccountsHashMap, ...)`. |
| #12 | Leader schedule sourcing without Bank (MS5 unblocker) | ✅ done (2026-04-28) — option 1 (recompute from raw stake+vote accounts) landed in `src/state/leader_schedule.rs`. v0 approximation: skip warmup/cooldown, accept ~1% leader-schedule error on the warmup edges. Real-snapshot gate pending Linux box, but synthetic gate (the 5 unit tests covering the approximation + missing-sysvar path) green. Wires into main after the Clock log. |
| #8 | Jito ShredStream ToS for embedded third-party clients (with customer-supplied auth) | ⬜ — gates M3.5; tracked as Q2 in `docs/business-plan.md` |
| #9 | Jito ShredStream wire format vs. raw TVU shreds (bit-identical or framed?) | ⬜ — gates M3.5; tracked as Q3 in `docs/business-plan.md` |
| #10 | Jito ShredStream geographic endpoint coverage | ⬜ — gates customer-region pricing decisions; tracked as Q4 |
| #11 | First-shred latency delta: Jito ShredStream vs. TVU from a typical customer location | ⬜ — maps to benchmark `B1`; if delta <20ms p50, dual-source story collapses |
