# Stages

Living tracker. Update as milestones land. Detailed gates and design notes are in `~/.claude/plans/he-intention-of-this-sparkling-puzzle.md`.

| Milestone | Status | Description | Verification gate |
|---|---|---|---|
| M0 | ✅ done (2026-04-28) | Scaffolding cleanup: fix `keypair`/`identity` ident bug, drop `SHRED_VERSION` const, drop dumb `thread::sleep`, convert main.rs to `#[tokio::main]`, smart peer-wait loop in `Spy::wait_for_peers` | `cargo run` connects to mainnet, populates ≥500 CRDS entries within 30s, prints peer summary, clean shutdown on SIGINT |
| Spike #4 | ✅ done (2026-04-28) | Audit dep tree for wincode-version conflicts and dual Solana stacks | Resolved: consolidated all solana-runtime/ledger/accounts-db/entry/download-utils on `=4.0.0-beta.7` to match the gossip stack. Stack now uniformly beta.7; `wincode 0.4.9` and `bincode 1.3.3` are unique. `cargo build` clean |
| M1a | ✅ partial (2026-04-28) | `src/snapshot.rs` split into `snapshot/{fetch,load}.rs`; `snapshot::fetch::{pick_snapshot_peers, fetch_full_snapshot, fetch_incremental_snapshot}` work end-to-end; peers ranked by tip slot (incremental if advertised, else full); incremental download is non-fatal — bank loader uses full alone if it fails; `--snapshot-archives-dir` CLI flag; main.rs wired to download full + incremental before idling | (manual) `cargo run` connects, finds a CRDS snapshot peer, downloads `snapshot-<full>-*.tar.zst` and (when advertised) `incremental-snapshot-<full>-<incr>-*.tar.zst` |
| M1b | 🟡 code landed (2026-04-28), gate not run | `snapshot::load::{prepare_genesis,load_bank_forks}` — calls `try_load_bank_forks_from_snapshot` with `AccountsDbConfig` carrying ProgramId/SplTokenMint/SplTokenOwner secondary indexes + `AccountsUpdateNotifierShim` wired BEFORE load. Genesis fetched via `download_genesis_if_missing` + `open_genesis_config`. New CLI flag `--ledger-dir`. `cargo build` clean | (manual, requires host w/ disk) `bank.slot()` matches snapshot manifest; capitalization re-derive succeeds; restore notifications stream through the bus |
| M1c | ✅ done (2026-04-28) | `src/geyser/{bus,notifiers}.rs` — `UpdateBus` (broadcast bus) + `AccountsUpdateNotifierShim` impl of the 4 `AccountsUpdateNotifierInterface` methods | compiles; trait shape verified against `~/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/solana-accounts-db-4.0.0-beta.7/src/accounts_update_notifier_interface.rs` |
| M2 | 🟡 code landed (2026-04-28), gate not run | `src/query.rs` + `--query-account` / `--query-program` CLI flags (clap multi-value, base58 parsed). After bank load, `query::run` does `Bank::get_account` and `Bank::get_program_accounts` with `ScanConfig::new(Unsorted)` against the root bank. Logs hits/misses + count + total lamports per program. `--skip-snapshot` warns and no-ops the queries. `cargo build` clean | (manual, requires loaded bank) `--query-account <pk>` matches RPC `getAccountInfo --commitment finalized` for 5 well-known accounts; `--query-program <pk>` count matches `getProgramAccounts` at the same slot |
| M3 | 🟡 code landed (2026-04-28), gate not run | `src/shred/{socket,receiver,prefilter,mod}.rs`. `socket::bind_tvu` binds N UDP sockets via `multi_bind_in_range_with_config` and advertises via `ClusterInfo::set_tvu_socket` (note: beta.7 ContactInfo has no `set_tvu_forwards`, so we only advertise TVU UDP). `receiver::spawn` runs one `solana_streamer::streamer::receiver` per socket into a shared `EvictingSender<PacketBatch>` of capacity `1024 * 64`. `prefilter::spawn` ports `ShredFetchStage::modify_packets` — runs `should_discard_shred` per packet, marks losers via `Meta::set_discard`, forwards to a placeholder drain (replaced by sigverify in M4). `ShredFilterState` exposes `set_root` / `set_max_slot` — main wires the loaded root bank's slot in. New CLI flags: `--tvu-port-range`, `--tvu-sockets`, `--tvu-recv-buffer-bytes`. `cargo build` clean | (manual, requires mainnet disk host) for 1000-slot window over 30 minutes, ≥85% of slots receive enough shreds for full FEC recovery |
| M4 | ⬜ | Sigverify (rayon-pooled `verify_shreds`-style with LRU cache), leader-pubkey lookup via LeaderScheduleCache | sigverify rejects garbage; passes legitimate shreds at >50k/s on dev hardware |
| M5 | ⬜ | In-memory shred window: `BTreeMap<ErasureSetId, FecSetBuffer>`, FEC recovery via `shred::recover`, `Shredder::deshred`, wincode `Vec<Entry>` decode | for 100 sampled slots, decoded tx signatures match RPC `getBlock(slot).transactions[*].signatures` |
| M6 | ⬜ | `SubscribeDeshred` gRPC stream — pre-execution txs with resolved ALTs | `grpcurl` sees Token-program txs whose signatures match `solana logs TokenkegQ...`; p50 shred→gRPC < 200ms |
| M7 | ⬜ | Replay loop: `Bank::new_from_parent` per slot, execute entries, `bank.freeze()` | `bank.freeze()` succeeds for ≥95% of completed slots over 10 minutes |
| M8 | ⬜ | `bank.hash()` self-check vs vote-tx-reported hash | matches for 100% of slots that receive a confirming vote within 5 slots |
| M9 | ⬜ | `Subscribe` gRPC (executed account/slot/tx streams) — five Geyser notifier impls feeding broadcast bus | for 50 watched accounts, gRPC matches RPC `getAccountInfo --commitment processed` for 1000 sampled slots |
| M10 | ⬜ | Vote aggregator → commitment ladder; drives `BankForks::set_root` | PROCESSED/CONFIRMED/FINALIZED slot transitions match RPC `slotsUpdates` within ±2 slots over 30 min |
| M11 | ⬜ | Full gPA filter set (Memcmp/DataSize/TokenAccountState/Lamports), AccountsDb ProgramId index for initial enumeration | matches RPC `getProgramAccounts` (sorted, sha256-compared) at the same slot |
| M12 | ⬜ (deferred) | `serve_repair` UDP — `RepairProtocol::WindowIndex/HighestWindowIndex/Orphan` | slot-completion rate ≥99% after 10-min uptime |

## Update protocol

- Mark a milestone ✅ ONLY when its gate is verified, not just when code lands.
- If M3's gate measures shred delivery <90%, promote M12 (repair) to between M5 and M6.
- If a spike finding overturns a plan decision, link the memory file in the row's notes.

## Open spikes

| # | Spike | Status |
|---|---|---|
| #1 | `confirm_slot_entries` signature in pinned solana-ledger version | ⬜ — needed at M7 |
| #2 | Shred reception rate without stake (mainnet, 1 hour TVU bind) | ⬜ — gates M3 plan |
| #3 | AccountsDb peak RAM during snapshot load | ⬜ — gates M1 viability on dev hw |
| #4 | Cross-version dep tree | ✅ done (2026-04-28) — consolidated on 4.0.0-beta.7 |
| #5 | TowerSync / BLS vote decoding in agave-votor-messages 4.0.0-beta.7 | ⬜ — needed at M10 |
| #6 | Geyser notifier crate name + trait surface at our pinned version | ✅ done (2026-04-28) — `solana_accounts_db::accounts_update_notifier_interface`; only 2 notifier traits exist at beta.7 |
| #7 | `Shredder::deshred` and `shred::recover` exact signatures | ⬜ — needed at M5 |
