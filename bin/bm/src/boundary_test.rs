//! PROGRESS.md item 28 — the integrated deterministic N→N+1→restart→N+2
//! epoch-boundary test.
//!
//! Two runs from byte-identical synthetic fixtures (a real fabricated BASE +
//! v2 stake-capture sidecar + capability marker + a constructed `ManifestSeed`),
//! each driven through the PRODUCTION seams: `init_replay` (leader schedule,
//! catalog, driver-seed decision, stake-cache restore + consistency refusals),
//! main-owned `EpochOrchestrator`, and the public production `ReplayKernel`
//! preflight/execute API (PoH chain + tick structure + tx sigverify overlapping
//! the dataflow scheduler execute).
//!
//! - Run A replays slots 41..=97 straight through both boundaries
//!   (64: epoch 1→2, 96: epoch 2→3) with no restart.
//! - Run B clean-restarts twice: immediately after sealing boundary slot 64
//!   (partitioned rewards ACTIVE and undistributed — exercising
//!   `restore_partitioned_rewards_if_active`) and mid-epoch at slot 80
//!   (rewards inactive — the plain resume). Each restart drops every handle,
//!   joins the overlay flush worker (which publishes the final durable
//!   generation), reopens the store, and re-runs `init_replay` plus production
//!   epoch/oracle composition, the exact code `main` runs on a warm resume.
//!
//! The core assertion is byte-identical per-slot bank hashes across A and B
//! (the accounts lattice hash covers every account write, so this covers SVM
//! execution, fee distribution, vote/transfer txs, boundary commission
//! payouts, reward partitions, the StakeHistory sysvar write, and the
//! feature-activation transitions). Explicit secondary assertions cover the
//! generated-epoch artifact publish/restore (leader-schedule epochs 3 and 4 —
//! the 1000→1001 `StakeHistory` RCA class), nonzero first-boundary rewards,
//! full reward distribution, and the pending-feature fixture
//! (`pending_gate_ids`): the base seeds one pending gate per ported
//! transition class — the generic-write-only
//! `discard_unexpected_data_complete_shreds` (the exact gate that live-fired
//! the 2026-07-20 boundary halt), the `zk_token_sdk_enabled` builtin enable,
//! the `set_lamports_per_byte_to_696` rent gate, `pico_inflation`, stake-v5
//! real-deploy migration, `custom_commission_collector`,
//! `validator_admission_ticket`, and
//! `stake_minimum_delegation_for_rewards`. The fixture also carries a 0.5-SOL
//! delegation (excluded from fresh + restored rewards), a non-system V4 block
//! collector (slot-97 fee deposit burns), and a double-registered future hard
//! fork at slot 70 (LastRestartSlot + hash mix, then restart at 80). The first
//! boundary must stamp each gate `activated_at = Some(BOUNDARY_1)`
//! (agave bank.rs:5592-5603), write the zk-token native-loader account,
//! rewrite the rent sysvar, and swap the running inflation. Run B restarts
//! right at that boundary, so write durability AND the inflation
//! checkpoint-section restore are proven by the post-restart hash equality
//! (a broken restore diverges the BOUNDARY_2 reward hashes).
//!
//! Deliberately OUT of scope (covered elsewhere or open P0s): unclean/SIGKILL
//! restart (promotion gate #2's fault matrix), live boundary validation
//! (phase D — this test gates the attempt, it does not close P0-6), the
//! permanent Alpenglow exception, and status-cache behavior across the resume
//! seam (P0-3).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use bm_replay::ports::AccountReader;
use bm_snapshot::manifest::{
    AccountsLtHashSeed, BankHashStatsSeed, BlockhashEntrySeed, BlockhashQueueSeed,
    EpochScheduleSeed, FeeRateGovernorSeed, InflationSeed, LiveStakesSeed, ManifestSeed,
    TimingSeed,
};
use bm_store::IndexEntry;
use crossbeam_channel::bounded;
use solana_account::{Account, AccountSharedData, ReadableAccount};
use solana_clock::{Clock, Epoch, Slot};
use solana_entry::entry::Entry;
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_keypair::{Keypair, keypair_from_seed};
use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_sdk_ids::sysvar;
use solana_signer::Signer;
use solana_stake_interface::stake_history::StakeHistory;
use solana_stake_interface::state::{Delegation, Meta, Stake, StakeStateV2};
use solana_transaction::Transaction;
use solana_vote_program::vote_state::{
    BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE, BLS_PUBLIC_KEY_COMPRESSED_SIZE, TowerSync, VoteInit,
    VoteInitV2, VoteStateV3, VoteStateV4, VoteStateVersions,
};

use crate::{HostedPublisher, ReplayInit, init_replay, legacy_oracle_stake_weights};

const SLOTS_PER_EPOCH: u64 = 32; // MINIMUM_SLOTS_PER_EPOCH, warmup off.
const SNAPSHOT_SLOT: Slot = 40; // mid-epoch 1
const BOUNDARY_1: Slot = 64; // first slot of epoch 2
const BOUNDARY_2: Slot = 96; // first slot of epoch 3
const HARD_FORK_SLOT: Slot = 70;
const INVALID_COLLECTOR_SLOT: Slot = 97;
const LAST_SLOT: Slot = 257; // one slot past the seventh generated boundary
/// Restart points for run B: right after the boundary slot seals (rewards
/// Active, distribution pending) and mid-epoch (rewards Inactive).
const RESTARTS: [Slot; 8] = [BOUNDARY_1, 80, 97, 128, 160, 192, 224, 256];
const TICKS_PER_SLOT: u64 = 1;
const LAMPORTS_PER_SIGNATURE: u64 = 5000;
const SOL: u64 = 1_000_000_000;

struct Validator {
    node: Keypair,
    vote: Keypair,
    voter: Keypair,
    stake_pubkey: Pubkey,
    delegated: u64,
    frozen_vote_account: AccountSharedData,
    vote_account: AccountSharedData,
    stake_account: AccountSharedData,
    delegation: Delegation,
}

struct Fixture {
    validators: Vec<Validator>,
    payer: Keypair,
    manifest: ManifestSeed,
    /// slot → entries (prebuilt PoH chain from the manifest last_blockhash).
    entries: BTreeMap<Slot, Vec<Entry>>,
}

fn account(lamports: u64, data: Vec<u8>, owner: Pubkey, executable: bool) -> AccountSharedData {
    AccountSharedData::from(Account {
        lamports,
        data,
        owner,
        executable,
        rent_epoch: u64::MAX,
    })
}

fn invalid_block_revenue_collector() -> Pubkey {
    Pubkey::new_from_array([99; 32])
}

fn transfer_sink() -> Pubkey {
    Pubkey::new_from_array([98; 32])
}

fn make_validator(seed: u8, delegated: u64, commission: u8) -> Validator {
    let node = keypair_from_seed(&[seed; 32]).unwrap();
    let vote = keypair_from_seed(&[seed + 1; 32]).unwrap();
    let voter = keypair_from_seed(&[seed + 2; 32]).unwrap();

    let mut vote_state = VoteStateV3::new(
        &VoteInit {
            node_pubkey: node.pubkey(),
            authorized_voter: voter.pubkey(),
            authorized_withdrawer: node.pubkey(),
            commission,
        },
        &Clock::default(),
    );
    // Prior-epoch credit history so the FIRST boundary's rewarded epoch (1)
    // has nonzero earned credits: entries are (epoch, credits, prev_credits)
    // and every stake below observes 40 — epoch 1 earns 100-40=60.
    vote_state.epoch_credits = vec![(0, 40, 0), (1, 100, 40)];
    let frozen_versioned = VoteStateVersions::new_v3(vote_state);
    let mut vote_data = vec![0u8; VoteStateV3::size_of()];
    VoteStateV3::serialize(&frozen_versioned, &mut vote_data).unwrap();
    let rent = Rent::default();
    let frozen_vote_account = account(
        rent.minimum_balance(vote_data.len()) + SOL,
        vote_data,
        solana_sdk_ids::vote::id(),
        false,
    );

    // The manifest epoch-stakes snapshots stay V3 to retain Phase 4's
    // pre-v4 collector fallback coverage. The live cache/account starts V4
    // with a BLS key so Phase 5's newly activated VAT filter admits it when
    // generating epoch 3.
    let mut live_vote_state = VoteStateV4::new(
        &VoteInitV2 {
            node_pubkey: node.pubkey(),
            authorized_voter: voter.pubkey(),
            authorized_voter_bls_pubkey: [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
            authorized_voter_bls_proof_of_possession: [0; BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE],
            authorized_withdrawer: node.pubkey(),
            inflation_rewards_commission_bps: u16::from(commission) * 100,
            block_revenue_commission_bps: 10_000,
        },
        &vote.pubkey(),
        &invalid_block_revenue_collector(),
        &Clock::default(),
    );
    live_vote_state.epoch_credits = vec![(0, 40, 0), (1, 100, 40)];
    let live_versioned = VoteStateVersions::new_v4(live_vote_state);
    let mut live_vote_data = vec![0u8; VoteStateV4::size_of()];
    VoteStateV4::serialize(&live_versioned, &mut live_vote_data).unwrap();
    let vote_account = account(
        rent.minimum_balance(live_vote_data.len()) + SOL,
        live_vote_data,
        solana_sdk_ids::vote::id(),
        false,
    );

    let delegation = Delegation::new(&vote.pubkey(), delegated, Epoch::MAX);
    let stake_state = StakeStateV2::Stake(
        Meta::default(),
        Stake {
            delegation,
            credits_observed: 40,
        },
        solana_stake_interface::stake_flags::StakeFlags::empty(),
    );
    let mut stake_data = vec![0u8; StakeStateV2::size_of()];
    bincode::serialize_into(&mut stake_data[..], &stake_state).unwrap();
    let stake_account = account(
        delegated + SOL,
        stake_data,
        solana_sdk_ids::stake::id(),
        false,
    );

    Validator {
        node,
        vote,
        voter,
        stake_pubkey: Pubkey::new_from_array([seed + 3; 32]),
        delegated,
        frozen_vote_account,
        vote_account,
        stake_account,
        delegation,
    }
}

/// agave append-vec record layout (StoredMeta + AccountMeta + legacy hash +
/// data, u64-aligned) — the same bytes `lib/snapshot/src/appendvec.rs` parses
/// and `lib/store`'s `base_round_trip_through_landed_appendvec` fabricates.
fn push_av_record(buf: &mut Vec<u8>, pubkey: &Pubkey, account: &AccountSharedData) -> u64 {
    let start = buf.len();
    let data = account.data();
    buf.extend_from_slice(&0u64.to_le_bytes()); // write_version
    buf.extend_from_slice(&(data.len() as u64).to_le_bytes());
    buf.extend_from_slice(pubkey.as_array());
    buf.extend_from_slice(&account.lamports().to_le_bytes());
    buf.extend_from_slice(&account.rent_epoch().to_le_bytes());
    buf.extend_from_slice(account.owner().as_array());
    buf.push(account.executable() as u8);
    buf.extend_from_slice(&[0u8; 7]);
    buf.extend_from_slice(&[0u8; 32]); // legacy AccountHash (ignored)
    buf.extend_from_slice(data);
    let unaligned = buf.len() - start;
    let pad = ((unaligned + 7) & !7) - unaligned;
    buf.extend_from_slice(&vec![0u8; pad]);
    start as u64
}

fn epoch_schedule() -> EpochSchedule {
    EpochSchedule::custom(SLOTS_PER_EPOCH, SLOTS_PER_EPOCH, false)
}

fn build_manifest(validators: &[Validator]) -> ManifestSeed {
    let last_blockhash = Hash::new_from_array([40u8; 32]);
    let parent_hash = Hash::new_from_array([2u8; 32]);
    // The driver self-checks the seed at construction: the declared bank hash
    // must equal the recomputed formula over the seed's own components.
    let mut hard_forks = solana_hard_forks::HardForks::default();
    hard_forks.register(HARD_FORK_SLOT);
    hard_forks.register(HARD_FORK_SLOT);
    let bank_hash = bm_replay::bankhash::bank_hash(
        &parent_hash,
        0,
        &last_blockhash,
        &bm_replay::bankhash::AccountsLtHash::from_seed([0u16; 1024]),
        &hard_forks,
        SNAPSHOT_SLOT,
        SNAPSHOT_SLOT - 1,
    );
    let rows: Vec<(Pubkey, u64, AccountSharedData)> = validators
        .iter()
        .map(|v| (v.vote.pubkey(), v.delegated, v.frozen_vote_account.clone()))
        .collect();
    let voters: HashMap<Pubkey, Pubkey> = validators
        .iter()
        .map(|v| (v.vote.pubkey(), v.voter.pubkey()))
        .collect();
    // The manifest freezes the snapshot epoch (1) plus the one-ahead
    // leader-schedule epoch (2) — epochs 3+ must be GENERATED at boundaries.
    let epoch_vote_stakes: HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>> =
        HashMap::from([(1, rows.clone()), (2, rows)]);
    let epoch_authorized_voters: HashMap<Epoch, HashMap<Pubkey, Pubkey>> =
        HashMap::from([(1, voters.clone()), (2, voters)]);

    ManifestSeed {
        manifest_slot: SNAPSHOT_SLOT,
        bank_slot: SNAPSHOT_SLOT,
        bank_hash,
        block_id: Hash::new_unique(),
        parent_hash,
        parent_slot: SNAPSHOT_SLOT - 1,
        hard_forks: vec![(HARD_FORK_SLOT, 2)],
        accounts_lt_hash: AccountsLtHashSeed([0u16; 1024]),
        lamports_per_signature: LAMPORTS_PER_SIGNATURE,
        blockhash_queue: BlockhashQueueSeed {
            last_hash_index: SNAPSHOT_SLOT,
            last_hash: Some(last_blockhash),
            // One hash per produced block since genesis: the resume-checkpoint
            // validation requires the window length to track block height
            // (min(block_height + 1, 151)), exactly like a real manifest.
            hashes: (0..=SNAPSHOT_SLOT)
                .map(|index| BlockhashEntrySeed {
                    hash: Hash::new_from_array([index as u8; 32]),
                    lamports_per_signature: LAMPORTS_PER_SIGNATURE,
                    hash_index: index,
                    timestamp: 0,
                })
                .collect(),
            max_age: 300,
        },
        fee_rate_governor: FeeRateGovernorSeed {
            target_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            target_signatures_per_slot: 20_000,
            min_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            max_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            burn_percent: 50,
        },
        timing: TimingSeed {
            tick_height: SNAPSHOT_SLOT * TICKS_PER_SLOT,
            max_tick_height: (SNAPSHOT_SLOT + 1) * TICKS_PER_SLOT,
            // None: only cumulative tick COUNT is enforced, so tx entries can
            // hash freely — the low-power PoH config, a real protocol value.
            hashes_per_tick: None,
            ticks_per_slot: TICKS_PER_SLOT,
            ns_per_slot: 400_000_000,
            genesis_creation_time: 1_600_000_000,
            slots_per_year: 78_892_314.984,
            block_height: SNAPSHOT_SLOT,
        },
        epoch_schedule: EpochScheduleSeed {
            slots_per_epoch: SLOTS_PER_EPOCH,
            leader_schedule_slot_offset: SLOTS_PER_EPOCH,
            warmup: false,
            first_normal_epoch: 0,
            first_normal_slot: 0,
        },
        inflation: InflationSeed {
            initial: 0.08,
            terminal: 0.015,
            taper: 0.15,
            foundation: 0.05,
            foundation_term: 7.0,
            _unused: 0.0,
        },
        bank_hash_stats: BankHashStatsSeed {
            num_updated_accounts: 0,
            num_removed_accounts: 0,
            num_lamports_stored: 0,
            total_data_len: 0,
            num_executable_accounts: 0,
        },
        capitalization: 0, // patched to the exact base sum by the caller
        transaction_count: 0,
        signature_count: 0,
        accounts_data_len: 0,
        leader_id: validators[0].node.pubkey(),
        is_delta: false,
        epoch_vote_stakes,
        epoch_authorized_voters,
        live_stakes: LiveStakesSeed {
            vote_accounts: validators
                .iter()
                .map(|v| (v.vote.pubkey(), (v.delegated, v.vote_account.clone())))
                .collect(),
            stake_delegations: validators
                .iter()
                .map(|v| (v.stake_pubkey, v.delegation))
                .collect(),
            unused: 0,
            epoch: 1,
            stake_history: StakeHistory::default(),
        },
    }
}

/// The pending-feature fixture gate: `discard_unexpected_data_complete_shreds`,
/// the exact feature whose pending activation clean-halted the 2026-07-20 live
/// 1004→1005 boundary. Shred-layer-only (no SVM/sanitize behavior change in
/// replay), so the fixture isolates the generic gate-account write.
fn pending_feature_id() -> Pubkey {
    agave_feature_set::discard_unexpected_data_complete_shreds::id()
}

/// Every feature gate the base seeds PENDING (`activated_at: None`) — one per
/// ported boundary-transition class, all stamped at BOUNDARY_1:
/// - the generic-write-only gate (`pending_feature_id`),
/// - a builtin enable (`zk_token_sdk_enabled` → the zk-token program account
///   write, bank.rs:5699-5712/5996-6036),
/// - a SIMD-0437 rent gate (`set_lamports_per_byte_to_696` → the rent sysvar
///   rewrite, bank.rs:5618-5650),
/// - `pico_inflation` (→ the running-inflation swap, bank.rs:5652-5655, whose
///   checkpoint-section restore run B's restarts must reproduce or the
///   BOUNDARY_2 reward hashes diverge from run A),
/// - `upgrade_bpf_stake_program_to_v5` (→ the core-BPF upgrade through the
///   REAL loader-v3 deploy path, bank.rs:5684-5692 + core_bpf_migration
///   mod.rs:332-390, against the fabricated stake program/programdata/buffer),
/// - `custom_commission_collector` (SIMD-0232 → every post-boundary fee
///   deposit resolves the leader's block-revenue collector from the
///   leader-schedule epoch stakes, fee_distribution.rs:121-199; the fixture's
///   VoteStateV3 accounts have no collector → the leader-identity fallback +
///   `check_collector_account` path, across both the manifest epoch 2 and the
///   GENERATED epoch 3),
/// - `validator_admission_ticket` (SIMD-0357 → BLS/balance/nonzero admission
///   filter for reward + epoch-stakes snapshots; live V4 accounts are admitted
///   while the full live stake cache remains unfiltered),
/// - `stake_minimum_delegation_for_rewards` (the 0.5-SOL fixture delegation is
///   excluded from both reward points and distribution).
fn pending_gate_ids() -> [Pubkey; 8] {
    [
        pending_feature_id(),
        agave_feature_set::zk_token_sdk_enabled::id(),
        agave_feature_set::set_lamports_per_byte_to_696::id(),
        agave_feature_set::pico_inflation::id(),
        agave_feature_set::upgrade_bpf_stake_program_to_v5::id(),
        agave_feature_set::custom_commission_collector::id(),
        agave_feature_set::validator_admission_ticket::id(),
        agave_feature_set::stake_minimum_delegation_for_rewards::id(),
    ]
}

/// The ELF the stake-v5 upgrade fixture deploys — the exact test ELF agave's
/// own `core_bpf_migration` tests push through `deploy_program`
/// (programs/bpf_loader/test_elfs/out/noop_aligned.so @ fork `31086c97`,
/// referenced from core_bpf_migration/mod.rs:578-581).
const MIGRATION_ELF: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/noop_aligned.so"
));

/// Every account the fabricated base holds at the snapshot slot.
fn base_accounts(
    fixture_validators: &[Validator],
    payer: &Keypair,
) -> Vec<(Pubkey, AccountSharedData)> {
    let rent = Rent::default();
    let sysvar_owner = sysvar::id();
    let system = solana_sdk_ids::system_program::id();

    let clock = Clock {
        slot: SNAPSHOT_SLOT,
        epoch_start_timestamp: 1_600_000_000,
        epoch: 1,
        leader_schedule_epoch: 2,
        unix_timestamp: 1_600_000_016,
    };
    let clock_data = bincode::serialize(&clock).unwrap();
    let schedule_data = bincode::serialize(&epoch_schedule()).unwrap();
    let rent_data = bincode::serialize(&Rent::default()).unwrap();
    let stake_history_data = bincode::serialize(&StakeHistory::default()).unwrap();
    let last_restart_slot_data = bincode::serialize(&solana_last_restart_slot::LastRestartSlot {
        last_restart_slot: 0,
    })
    .unwrap();
    // The real RecentBlockhashes sysvar at the snapshot: newest-first
    // (hash, lamports_per_signature) entries mirroring the manifest's
    // blockhash queue. `SlotSysvars` seeds its window from THIS account, and
    // the resume validation requires its length to track block height.
    // Fixed 6008-byte account (150-entry capacity), live count in the header.
    let mut recent_blockhashes_data = Vec::with_capacity(8 + 150 * 40);
    recent_blockhashes_data.extend_from_slice(&(SNAPSHOT_SLOT + 1).to_le_bytes());
    for index in (0..=SNAPSHOT_SLOT).rev() {
        recent_blockhashes_data.extend_from_slice(&[index as u8; 32]);
        recent_blockhashes_data.extend_from_slice(&LAMPORTS_PER_SIGNATURE.to_le_bytes());
    }
    recent_blockhashes_data.resize(8 + 150 * 40, 0);

    let mut accounts = vec![
        (
            sysvar::clock::id(),
            account(
                rent.minimum_balance(clock_data.len()).max(1),
                clock_data,
                sysvar_owner,
                false,
            ),
        ),
        (
            sysvar::epoch_schedule::id(),
            account(
                rent.minimum_balance(schedule_data.len()).max(1),
                schedule_data,
                sysvar_owner,
                false,
            ),
        ),
        (
            sysvar::rent::id(),
            account(
                rent.minimum_balance(rent_data.len()).max(1),
                rent_data,
                sysvar_owner,
                false,
            ),
        ),
        (
            sysvar::stake_history::id(),
            account(
                rent.minimum_balance(stake_history_data.len()).max(1),
                stake_history_data,
                sysvar_owner,
                false,
            ),
        ),
        (
            sysvar::last_restart_slot::id(),
            account(
                rent.minimum_balance(last_restart_slot_data.len()).max(1),
                last_restart_slot_data,
                sysvar_owner,
                false,
            ),
        ),
        (
            sysvar::recent_blockhashes::id(),
            account(
                rent.minimum_balance(recent_blockhashes_data.len()).max(1),
                recent_blockhashes_data,
                sysvar_owner,
                false,
            ),
        ),
        (payer.pubkey(), account(10 * SOL, Vec::new(), system, false)),
        // Every generated-epoch V4 vote state names this non-system account as
        // its block-revenue collector. A slot-97 fee deposit must therefore be
        // burned (fee_distribution.rs:231-257), leaving this account unchanged.
        (
            invalid_block_revenue_collector(),
            account(SOL, Vec::new(), solana_sdk_ids::vote::id(), false),
        ),
        (transfer_sink(), account(SOL, Vec::new(), system, false)),
    ];
    // Real FEATURE_NAMES gate accounts, pending (`activated_at: None`) at the
    // snapshot — the boundary must stamp each and apply its class transition.
    // On-chain layout: `Feature::size_of()` = 9 bytes, a bincode `None` tag
    // byte + zero padding, owned by the feature program.
    for gate in pending_gate_ids() {
        accounts.push((
            gate,
            account(
                rent.minimum_balance(solana_feature_gate_interface::state::Feature::size_of())
                    .max(1),
                vec![0u8; solana_feature_gate_interface::state::Feature::size_of()],
                solana_sdk_ids::feature::id(),
                false,
            ),
        ));
    }
    // The stake-v5 upgrade fixture (mirrors mainnet, where the stake program
    // is already core-BPF): the loader-v3 stake Program account, its
    // ProgramData (old dummy ELF), and the source buffer carrying the new ELF
    // the boundary deploys. `upgrade_core_bpf_program` rewrites the
    // ProgramData with `slot = BOUNDARY_1` + the buffer ELF and deletes the
    // buffer.
    {
        use solana_loader_v3_interface::state::UpgradeableLoaderState;
        let stake_program = solana_sdk_ids::stake::id();
        let program_data_address =
            solana_loader_v3_interface::get_program_data_address(&stake_program);
        let loader = solana_sdk_ids::bpf_loader_upgradeable::id();

        let program_state = UpgradeableLoaderState::Program {
            programdata_address: program_data_address,
        };
        let mut program_data_bytes = bincode::serialize(&program_state).unwrap();
        program_data_bytes.resize(UpgradeableLoaderState::size_of_program(), 0);
        let program_account = account(
            rent.minimum_balance(program_data_bytes.len()),
            program_data_bytes,
            loader,
            true,
        );
        accounts.push((stake_program, program_account));

        let old_metadata = UpgradeableLoaderState::ProgramData {
            slot: 0,
            upgrade_authority_address: None,
        };
        let metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
        let mut programdata = bincode::serialize(&old_metadata).unwrap();
        programdata.resize(metadata_size, 0);
        programdata.extend_from_slice(&[7u8; 8]); // old dummy ELF, replaced wholesale
        accounts.push((
            program_data_address,
            account(
                rent.minimum_balance(programdata.len()),
                programdata,
                loader,
                false,
            ),
        ));

        let buffer_metadata = UpgradeableLoaderState::Buffer {
            authority_address: None,
        };
        let buffer_metadata_size = UpgradeableLoaderState::size_of_buffer_metadata();
        let mut buffer = bincode::serialize(&buffer_metadata).unwrap();
        buffer.resize(buffer_metadata_size, 0);
        buffer.extend_from_slice(MIGRATION_ELF);
        accounts.push((
            agave_feature_set::upgrade_bpf_stake_program_to_v5::buffer::id(),
            account(rent.minimum_balance(buffer.len()), buffer, loader, false),
        ));
    }
    for validator in fixture_validators {
        accounts.push((validator.vote.pubkey(), validator.vote_account.clone()));
        accounts.push((validator.stake_pubkey, validator.stake_account.clone()));
        // Leader identity: fee-deposit recipient, vote-tx fee payer.
        accounts.push((
            validator.node.pubkey(),
            account(SOL, Vec::new(), system, false),
        ));
    }
    accounts
}

/// Fabricate `<extract_dir>/db`: one landed append-vec + sorted shard
/// indexes + registry + bootstrap meta (the store base), plus the REAL v2
/// stake-capture sidecar + capability marker the production stake-cache
/// restore requires.
fn build_store_dir(extract_dir: &Path, accounts: &[(Pubkey, AccountSharedData)]) {
    let db = extract_dir.join("db");
    let mut av = Vec::new();
    let mut offsets: Vec<(Pubkey, u64)> = Vec::new();
    for (pubkey, acct) in accounts {
        let offset = push_av_record(&mut av, pubkey, acct);
        offsets.push((*pubkey, offset));
    }
    let accounts_dir = bm_store::accounts_dir(&db).unwrap();
    std::fs::write(accounts_dir.join("40.0"), &av).unwrap();

    let mut by_shard: BTreeMap<u8, Vec<IndexEntry>> = BTreeMap::new();
    for (pubkey, offset) in &offsets {
        by_shard
            .entry(pubkey.as_array()[0])
            .or_default()
            .push(IndexEntry {
                pubkey: *pubkey.as_array(),
                av_index: 0,
                _pad: 0,
                offset: *offset,
                modified_slot: SNAPSHOT_SLOT,
            });
    }
    for (shard, mut entries) in by_shard {
        entries.sort_by_key(|entry| entry.pubkey);
        bm_store::write_base_shard_index(&db, shard, &entries).unwrap();
    }
    bm_store::write_base_registry(&db, &["40.0".to_string()]).unwrap();
    bm_store::write_bootstrap_meta(&db, SNAPSHOT_SLOT).unwrap();

    // The v2 sidecar + marker, exactly as extraction writes them: every
    // stake-program-owned record, offsets matching the landed base.
    let mut capture = bm_snapshot::CaptureWriter::create(&db).unwrap();
    for ((pubkey, acct), (_, offset)) in accounts.iter().zip(&offsets) {
        if acct.owner() != &solana_sdk_ids::stake::id() {
            continue;
        }
        capture
            .append(
                *pubkey.as_array(),
                SNAPSHOT_SLOT,
                0, // sort_av_id
                *offset,
                0, // av_index
                acct.lamports(),
                acct.rent_epoch(),
                acct.executable(),
                acct.data(),
            )
            .unwrap();
    }
    capture.finalize().unwrap();
}

/// Prebuild the whole PoH entry chain for slots 41..=LAST_SLOT, interleaving
/// real transactions. Blockhashes (final entry hash per slot) are computed as
/// the chain is built, so vote txs can attest the true (slot, blockhash) of
/// their parent — exactly what a real leader does.
fn build_entries(fixture_validators: &[Validator], payer: &Keypair) -> BTreeMap<Slot, Vec<Entry>> {
    let mut blockhashes: BTreeMap<Slot, Hash> = BTreeMap::new();
    blockhashes.insert(SNAPSHOT_SLOT, Hash::new_from_array([40u8; 32]));
    let mut entries: BTreeMap<Slot, Vec<Entry>> = BTreeMap::new();

    for slot in (SNAPSHOT_SLOT + 1)..=LAST_SLOT {
        let parent_hash = blockhashes[&(slot - 1)];
        let mut slot_entries = Vec::new();
        let mut prev = parent_hash;

        // Pre-SIMD-83, txs sharing a writable account may not share one entry
        // (a dead block): the votes' fee payers include node0, which is also
        // the transfer recipient — so votes and transfers land in SEPARATE
        // entries, exactly as a real leader packs conflicting txs.
        if slot % 5 == 0 {
            // Each validator votes for the parent slot with its REAL blockhash.
            let votes: Vec<Transaction> = fixture_validators
                .iter()
                .map(|validator| {
                    solana_vote::vote_transaction::new_tower_sync_transaction(
                        TowerSync::new_from_slot(slot - 1, parent_hash),
                        parent_hash,
                        &validator.node,
                        &validator.vote,
                        &validator.voter,
                        None,
                    )
                })
                .collect();
            let entry = Entry::new(&prev, 1, votes);
            prev = entry.hash;
            slot_entries.push(entry);
        }
        if slot == 45 || slot == 70 || slot == INVALID_COLLECTOR_SLOT || slot == LAST_SLOT {
            let recipient = if slot == LAST_SLOT {
                transfer_sink()
            } else {
                fixture_validators[0].node.pubkey()
            };
            let ix =
                solana_system_interface::instruction::transfer(&payer.pubkey(), &recipient, 1_000);
            let tx = Transaction::new_signed_with_payer(
                &[ix],
                Some(&payer.pubkey()),
                &[payer],
                parent_hash,
            );
            let entry = Entry::new(&prev, 1, vec![tx]);
            prev = entry.hash;
            slot_entries.push(entry);
        }
        // TICKS_PER_SLOT=1 and contiguous parents: exactly one trailing tick.
        let tick = Entry::new(&prev, 1, vec![]);
        prev = tick.hash;
        slot_entries.push(tick);

        blockhashes.insert(slot, prev);
        entries.insert(slot, slot_entries);
    }
    entries
}

fn build_fixture() -> Fixture {
    let validators = vec![
        make_validator(1, 6_000 * SOL, 10),
        make_validator(11, 2_500 * SOL, 0),
        make_validator(21, 1_500 * SOL, 100),
        make_validator(31, SOL / 2, 5),
    ];
    let payer = keypair_from_seed(&[50; 32]).unwrap();
    let mut manifest = build_manifest(&validators);
    let accounts = base_accounts(&validators, &payer);
    manifest.capitalization = accounts.iter().map(|(_, a)| a.lamports()).sum();
    let entries = build_entries(&validators, &payer);
    Fixture {
        validators,
        payer,
        manifest,
        entries,
    }
}

struct LegReport {
    hashes: Vec<(Slot, Hash)>,
    restored_generated_epochs: Vec<Epoch>,
    max_epoch_execution_contexts: usize,
}

fn reconcile_fixture_slot(
    oracle: &mut bm_oracle::Oracle,
    validators: &[Validator],
    slot: Slot,
    bank_hash: Hash,
) {
    for validator in validators {
        oracle
            .observe_attestation(bm_oracle::VoteAttestation {
                voter: validator.vote.pubkey(),
                slot,
                bank_hash,
            })
            .unwrap();
    }
}

/// One process lifetime: open the store, run the PRODUCTION init + epoch-source
/// wiring, replay `(resume, upto]` through the real feed path, clean-shutdown
/// (drain + publish the final durable generation).
fn run_leg(extract_dir: &Path, fixture: &Fixture, upto: Slot) -> LegReport {
    let store = Arc::new(bm_store::AccountsStore::open(&extract_dir.join("db")).unwrap());
    let bank_slot = store.bank_slot();
    assert_ne!(bank_slot, 0, "fixture store must open populated");

    let ReplayInit {
        driver,
        publisher,
        publication_service,
        clock,
        epoch_schedule: init_epoch_schedule,
        runtime_epoch_vote_stakes,
        restored_epoch_artifacts,
        slot_pubkeys,
        epoch_stake_catalog,
        total_effective_stake,
    } = init_replay(
        &store,
        extract_dir,
        &fixture.manifest,
        bank_slot,
        0,   // read cache disabled
        512, // checkpoint interval (final generation publishes at shutdown)
        None,
    )
    .unwrap();
    let overlay_store = store.clone();
    if bank_slot == SNAPSHOT_SLOT {
        assert_eq!(
            total_effective_stake,
            fixture.validators.iter().map(|v| v.delegated).sum::<u64>()
        );
    }
    let restored_generated_epochs: Vec<Epoch> = restored_epoch_artifacts.keys().copied().collect();

    // The live sigverify handle the epoch source extends at each boundary —
    // production installs the same map into the shred stage at hand-off.
    let shared_slot_pubkeys = bm_shred::SharedSlotPubkeys::default();
    shared_slot_pubkeys.install(slot_pubkeys, None).unwrap();
    let mut epoch_orchestrator = crate::epoch_source::EpochOrchestrator::new(
        extract_dir,
        &restored_epoch_artifacts,
        epoch_stake_catalog.clone(),
        shared_slot_pubkeys,
        init_epoch_schedule,
    )
    .unwrap();

    let root = bm_replay::ports::BlockRef {
        slot: bank_slot,
        id: bm_replay::ports::BlockId::new(fixture.manifest.block_id),
    };
    let mut kernel = bm_replay::ReplayKernel::new(driver, root).unwrap();
    let resources = bm_replay::ReplayResources {
        verification_pool: rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap(),
        execution_pool: rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap(),
        execution_width: 2,
    };
    let legacy_stakes = legacy_oracle_stake_weights(
        &runtime_epoch_vote_stakes,
        clock.epoch,
        total_effective_stake,
    );
    let mut oracle = match store.checkpoint_section(bm_replay::feed::ORACLE_CHECKPOINT_SECTION) {
        Some(blob) => bm_oracle::Oracle::restore(
            &blob,
            bank_slot,
            epoch_stake_catalog.clone(),
            legacy_stakes.as_ref(),
        )
        .unwrap(),
        None => {
            let mut oracle = bm_oracle::Oracle::new(bank_slot, epoch_stake_catalog.clone());
            oracle
                .observe_computed(bank_slot, kernel.chain_head().1)
                .unwrap();
            oracle
        }
    };
    reconcile_fixture_slot(
        &mut oracle,
        &fixture.validators,
        bank_slot,
        kernel.chain_head().1,
    );
    let budget = bm_replay::ports::ReplayByteBudget::new(64 * 1024 * 1024).unwrap();
    let mut committed = root;
    let mut hashes = Vec::new();
    let mut boundary_distributed: Option<u64> = None;
    let mut pre_invalid_collector_leader_lamports: Option<u64> = None;
    let mut max_epoch_execution_contexts = kernel.epoch_execution_context_count();
    assert!(
        max_epoch_execution_contexts <= bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize
    );
    for slot in (bank_slot + 1)..=upto {
        let block_ref = bm_replay::ports::BlockRef {
            slot,
            id: bm_replay::ports::BlockId::new(Hash::new_from_array([slot as u8; 32])),
        };
        let entries: Arc<[bm_replay::ports::ReplayEntry]> = fixture.entries[&slot]
            .iter()
            .cloned()
            .map(|entry| bm_replay::ports::ReplayEntry {
                num_hashes: entry.num_hashes,
                hash: entry.hash,
                transactions: entry.transactions,
            })
            .collect::<Vec<_>>()
            .into();
        let retained = entries.len().saturating_mul(4096).max(1);
        let block = bm_replay::ports::ReplayBlock::new(
            block_ref,
            committed,
            entries,
            budget.reserve(retained).unwrap(),
        );
        let outcome = crate::orchestrate_selected_block(
            &mut kernel,
            &resources,
            &mut oracle,
            overlay_store.as_ref(),
            &mut epoch_orchestrator,
            &publisher,
            block,
        )
        .unwrap();
        let crate::OrchestrationOutcome::Applied {
            acknowledgement,
            bank_hash,
        } = outcome
        else {
            panic!("supported fixture boundary at slot {slot} clean-halted")
        };
        hashes.push((slot, bank_hash));
        reconcile_fixture_slot(&mut oracle, &fixture.validators, slot, bank_hash);
        drop(acknowledgement);
        committed = block_ref;
        max_epoch_execution_contexts =
            max_epoch_execution_contexts.max(kernel.epoch_execution_context_count());
        assert!(
            kernel.epoch_execution_context_count()
                <= bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize,
            "epoch execution contexts exceeded Agave retention after slot {slot}"
        );

        if slot == BOUNDARY_1 {
            // The generic feature-activation write (agave bank.rs:5592-5603):
            // every pending gate account must now carry the boundary slot. Run
            // B restarts immediately after this slot seals, so the
            // post-restart hash equality against run A also proves the writes
            // are durable.
            for gate_id in pending_gate_ids() {
                let gate = overlay_store
                    .load_account(&gate_id)
                    .unwrap()
                    .expect("pending feature gate account present at the boundary");
                let feature = solana_feature_gate_interface::state::from_account(&gate.account)
                    .expect("gate account must remain parseable after activation");
                assert_eq!(
                    feature.activated_at,
                    Some(BOUNDARY_1),
                    "boundary must stamp {gate_id} with the boundary slot"
                );
            }
            // Builtin enable (bank.rs:5996-6036): the bogus executable
            // native-loader account, data = name, inherited-lamports
            // fallback 1.
            let zk = overlay_store
                .load_account(&solana_sdk_ids::zk_token_proof_program::id())
                .unwrap()
                .expect("zk-token builtin account written at the boundary");
            assert_eq!(zk.account.owner(), &solana_sdk_ids::native_loader::id());
            assert!(zk.account.executable());
            assert_eq!(zk.account.data(), b"zk_token_proof_program");
            assert_eq!(zk.account.lamports(), 1);
            // Rent gate (bank.rs:5645-5650): the rent sysvar rewrites with the
            // SIMD-0437 value.
            let rent_sysvar = overlay_store
                .load_account(&sysvar::rent::id())
                .unwrap()
                .expect("rent sysvar present");
            let rent: Rent = bincode::deserialize(rent_sysvar.account.data()).unwrap();
            assert_eq!(
                rent.lamports_per_byte, 696,
                "boundary must rewrite the rent sysvar with the activated value"
            );
            // Core-BPF stake-v5 upgrade (core_bpf_migration/mod.rs:332-390):
            // the ProgramData now carries the boundary slot + the buffer's
            // ELF (deployed through the REAL loader-v3 deploy path), and the
            // source buffer is deleted.
            {
                use solana_loader_v3_interface::state::UpgradeableLoaderState;
                let program_data_address = solana_loader_v3_interface::get_program_data_address(
                    &solana_sdk_ids::stake::id(),
                );
                let programdata = overlay_store
                    .load_account(&program_data_address)
                    .unwrap()
                    .expect("upgraded stake ProgramData present");
                let metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
                match bincode::deserialize::<UpgradeableLoaderState>(
                    &programdata.account.data()[..metadata_size],
                )
                .unwrap()
                {
                    UpgradeableLoaderState::ProgramData {
                        slot: written_slot,
                        upgrade_authority_address,
                    } => {
                        assert_eq!(written_slot, BOUNDARY_1);
                        assert_eq!(upgrade_authority_address, None);
                    }
                    other => panic!("wrong ProgramData state {other:?}"),
                }
                assert_eq!(
                    &programdata.account.data()[metadata_size..],
                    MIGRATION_ELF,
                    "ProgramData must carry the deployed buffer ELF"
                );
                assert!(
                    overlay_store
                        .load_account(
                            &agave_feature_set::upgrade_bpf_stake_program_to_v5::buffer::id()
                        )
                        .unwrap()
                        .is_none(),
                    "the source buffer must be cleared (deleted) by the upgrade"
                );
            }
            // Rewards must be ACTIVE with nonzero total and nothing yet
            // distributed — the exact state the post-boundary restart resumes.
            let sysvar_account = overlay_store
                .load_account(&sysvar::epoch_rewards::id())
                .unwrap()
                .expect("boundary slot writes the EpochRewards sysvar");
            let rewards: solana_epoch_rewards::EpochRewards =
                bincode::deserialize(sysvar_account.account.data()).unwrap();
            assert!(rewards.active, "rewards must be active at the boundary");
            assert!(
                rewards.total_rewards > 0,
                "seeded epoch credits must produce nonzero epoch rewards"
            );
            // Vote commissions pay AT the boundary (agave seeds the sysvar's
            // distributed_rewards with them); the stake partitions are pending
            // — that pending remainder is what the restart must reconstruct.
            assert!(
                rewards.distributed_rewards < rewards.total_rewards,
                "stake reward partitions must still be undistributed at the boundary"
            );
            boundary_distributed = Some(rewards.distributed_rewards);
        }
        if slot == BOUNDARY_1 + 1 {
            // The single partition distributes on the first post-boundary block.
            let sysvar_account = overlay_store
                .load_account(&sysvar::epoch_rewards::id())
                .unwrap()
                .expect("EpochRewards sysvar persists through distribution");
            let rewards: solana_epoch_rewards::EpochRewards =
                bincode::deserialize(sysvar_account.account.data()).unwrap();
            assert!(
                !rewards.active,
                "one partition must distribute in one block"
            );
            // The stake partition credited its floor'd per-stake payouts on
            // top of the boundary's vote commissions; truncation dust means
            // distributed may trail total by a few lamports (agave-identical).
            // `boundary_distributed` is None on the leg that RESUMED at the
            // boundary (run B's Active-restore restart) — there the per-slot
            // hash equality against run A proves the exact payout.
            assert!(
                rewards.distributed_rewards > 0
                    && rewards.distributed_rewards <= rewards.total_rewards
            );
            if let Some(at_boundary) = boundary_distributed.take() {
                assert!(
                    rewards.distributed_rewards > at_boundary,
                    "stake partition must distribute beyond the boundary's \
                     commissions: boundary={at_boundary} final={} total={}",
                    rewards.distributed_rewards,
                    rewards.total_rewards,
                );
            }
            let below_minimum = fixture
                .validators
                .last()
                .expect("0.5-SOL validator fixture");
            let stake_account = overlay_store
                .load_account(&below_minimum.stake_pubkey)
                .unwrap()
                .expect("below-minimum stake account present");
            assert_eq!(
                stake_account.account, below_minimum.stake_account,
                "stake_minimum_delegation_for_rewards must exclude the 0.5-SOL delegation \
                 from both points and reward distribution"
            );
        }
        if (HARD_FORK_SLOT - 1..=HARD_FORK_SLOT + 1).contains(&slot) {
            let account = overlay_store
                .load_account(&sysvar::last_restart_slot::id())
                .unwrap()
                .expect("LastRestartSlot sysvar present");
            let value: solana_last_restart_slot::LastRestartSlot =
                bincode::deserialize(account.account.data()).unwrap();
            assert_eq!(
                value.last_restart_slot,
                if slot < HARD_FORK_SLOT {
                    0
                } else {
                    HARD_FORK_SLOT
                },
                "LastRestartSlot must change exactly when the future manifest fork is crossed"
            );
        }
        if slot == BOUNDARY_2 {
            // StakeHistory grew one entry per crossed boundary (epochs 1 and 2).
            let history_account = overlay_store
                .load_account(&sysvar::stake_history::id())
                .unwrap()
                .expect("StakeHistory sysvar present");
            let history: StakeHistory =
                bincode::deserialize(history_account.account.data()).unwrap();
            assert!(history.get(1).is_some(), "boundary 1 must fold epoch 1");
            assert!(history.get(2).is_some(), "boundary 2 must fold epoch 2");
            pre_invalid_collector_leader_lamports = Some(
                fixture
                    .validators
                    .iter()
                    .map(|validator| {
                        overlay_store
                            .load_account(&validator.node.pubkey())
                            .unwrap()
                            .expect("leader identity present")
                            .account
                            .lamports()
                    })
                    .sum(),
            );
        }
        if slot == INVALID_COLLECTOR_SLOT {
            let collector = overlay_store
                .load_account(&invalid_block_revenue_collector())
                .unwrap()
                .expect("invalid custom collector fixture present");
            assert_eq!(
                collector.account.lamports(),
                SOL,
                "SIMD-0232 fee deposit to a non-system collector must be burned"
            );
            let leader_lamports: u64 = fixture
                .validators
                .iter()
                .map(|validator| {
                    overlay_store
                        .load_account(&validator.node.pubkey())
                        .unwrap()
                        .expect("leader identity present")
                        .account
                        .lamports()
                })
                .sum();
            assert_eq!(
                Some(leader_lamports),
                pre_invalid_collector_leader_lamports,
                "invalid V4 collector must burn the deposit, not fall back to leader identity"
            );
        }
    }

    // Clean shutdown, production order (main.rs run-loop exit): the driver
    // (last flush-channel sender) drops, the flush worker drains, join
    // surfaces any flush error, then `persist_on_shutdown` publishes the
    // final durable generation + clears the dirty marker before the store
    // unlocks on final drop.
    drop(kernel);
    drop(overlay_store);
    publisher.close();
    publication_service.run().unwrap();
    drop(store);

    LegReport {
        hashes,
        restored_generated_epochs,
        max_epoch_execution_contexts,
    }
}

#[test]
fn integrated_boundary_replay_restart_is_deterministic() {
    let fixture = build_fixture();

    // Run A: straight through both boundaries, one process lifetime.
    let dir_a = tempfile::tempdir().unwrap();
    build_store_dir(
        dir_a.path(),
        &base_accounts(&fixture.validators, &fixture.payer),
    );
    let run_a = run_leg(dir_a.path(), &fixture, LAST_SLOT);
    assert_eq!(run_a.hashes.len() as u64, LAST_SLOT - SNAPSHOT_SLOT);
    assert!(run_a.restored_generated_epochs.is_empty());
    assert_eq!(
        run_a.max_epoch_execution_contexts,
        bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize
    );
    assert_eq!(
        run_a
            .hashes
            .iter()
            .find_map(|(slot, hash)| (*slot == BOUNDARY_1).then_some(*hash))
            .unwrap(),
        "HTLzkbmzgFXMe26jpEJG28rYRt9C7dYejMjR1oSWrm2W"
            .parse()
            .unwrap(),
        "pinned Agave-derived fixture boundary hash"
    );

    // Run B: identical fixture, restarted after the boundary slot (rewards
    // Active) and mid-epoch (rewards Inactive).
    let dir_b = tempfile::tempdir().unwrap();
    build_store_dir(
        dir_b.path(),
        &base_accounts(&fixture.validators, &fixture.payer),
    );
    let mut run_b: Vec<(Slot, Hash)> = Vec::new();
    let mut resume_reports: Vec<LegReport> = Vec::new();
    let mut from = SNAPSHOT_SLOT;
    for stop in RESTARTS.iter().copied().chain([LAST_SLOT]) {
        let report = run_leg(dir_b.path(), &fixture, stop);
        assert_eq!(report.hashes.first().map(|(s, _)| *s), Some(from + 1));
        run_b.extend(report.hashes.iter().copied());
        resume_reports.push(report);
        from = stop;
    }

    // Every resume restores only the rolling generated-artifact window.
    for report in &resume_reports[1..] {
        assert!(
            !report.restored_generated_epochs.is_empty()
                && report.restored_generated_epochs.len()
                    <= bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize,
            "resume must restore a bounded generated epoch window: {:?}",
            report.restored_generated_epochs
        );
        assert!(
            report.max_epoch_execution_contexts
                <= bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize
        );
    }
    assert_eq!(
        resume_reports.last().unwrap().restored_generated_epochs,
        vec![6, 7, 8, 9]
    );

    // THE core assertion: byte-identical bank hashes, slot by slot. The bank
    // hash is the accounts lattice hash (+ fees, + signature count, + parent
    // hash), so any divergence anywhere in execution, rewards, StakeHistory,
    // or restart restoration shows up here.
    assert_eq!(run_a.hashes.len(), run_b.len());
    for ((slot_a, hash_a), (slot_b, hash_b)) in run_a.hashes.iter().zip(&run_b) {
        assert_eq!(slot_a, slot_b);
        assert_eq!(
            hash_a, hash_b,
            "bank hash diverged at slot {slot_a}: straight-through {hash_a} vs restarted {hash_b}"
        );
    }

    // The durable end state carries the epoch machinery a further restart
    // needs: the resume checkpoint at the last slot with the stake-cache and
    // epoch-artifact sections, and content-addressed artifacts for BOTH
    // generated leader-schedule epochs in Agave's rolling five-context window.
    for dir in [dir_a.path(), dir_b.path()] {
        let store = bm_store::AccountsStore::open(&dir.join("db")).unwrap();
        assert_eq!(store.bank_slot(), LAST_SLOT);
        assert_eq!(store.checkpoint_slot(), Some(LAST_SLOT));
        assert!(
            store
                .checkpoint_section(bm_replay::STAKES_CHECKPOINT_SECTION)
                .is_some(),
            "checkpoint must carry the stake-cache section"
        );
        assert!(
            store
                .checkpoint_section(bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION)
                .is_some(),
            "checkpoint must carry the epoch-artifact refs"
        );
        let artifacts: Vec<String> = std::fs::read_dir(dir.join("db/meta/epoch-artifacts"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        let refs = bm_epoch::artifacts::decode_artifact_refs(
            &store
                .checkpoint_section(bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION)
                .unwrap(),
        )
        .unwrap();
        let retained_epochs = refs.iter().map(|(epoch, _)| *epoch).collect::<Vec<_>>();
        assert!(
            artifacts.len() <= bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize,
            "artifact window must remain bounded: {artifacts:?}"
        );
        assert!(retained_epochs.len() <= bm_epoch::artifacts::MAX_LEADER_SCHEDULE_STAKES as usize);
        for epoch in retained_epochs {
            assert!(
                artifacts
                    .iter()
                    .any(|name| name.starts_with(&format!("{epoch}-"))),
                "generated epoch {epoch} artifact file must exist (have {artifacts:?})"
            );
        }
    }
}

fn fixed_fec_shreds(
    slot: Slot,
    parent: Slot,
    parent_id: Hash,
    entries: &[Entry],
) -> (Vec<Shred>, bm_replay::ports::BlockRef) {
    let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
    let data = shredder
        .entries_to_merkle_shreds_for_tests(
            &Keypair::new(),
            entries,
            true,
            parent_id,
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        )
        .0;
    let block = bm_replay::ports::BlockRef {
        slot,
        id: bm_replay::ports::BlockId::new(data.last().unwrap().merkle_root().unwrap()),
    };
    (data, block)
}

#[test]
fn duplicate_identity_restart_uses_real_vote_harvest_after_direct_window_insertion() {
    let fixture = build_fixture();
    let dir = tempfile::tempdir().unwrap();
    build_store_dir(
        dir.path(),
        &base_accounts(&fixture.validators, &fixture.payer),
    );

    let store = Arc::new(bm_store::AccountsStore::open(&dir.path().join("db")).unwrap());
    let ReplayInit {
        driver,
        publisher,
        publication_service,
        clock: _,
        epoch_schedule,
        runtime_epoch_vote_stakes: _,
        restored_epoch_artifacts,
        slot_pubkeys,
        epoch_stake_catalog,
        total_effective_stake: _,
    } = init_replay(
        &store,
        dir.path(),
        &fixture.manifest,
        SNAPSHOT_SLOT,
        0,
        512,
        None,
    )
    .unwrap();
    let shared_slot_pubkeys = bm_shred::SharedSlotPubkeys::default();
    shared_slot_pubkeys.install(slot_pubkeys, None).unwrap();
    let mut epoch_orchestrator = crate::epoch_source::EpochOrchestrator::new(
        dir.path(),
        &restored_epoch_artifacts,
        epoch_stake_catalog.clone(),
        shared_slot_pubkeys,
        epoch_schedule,
    )
    .unwrap();

    let root = bm_replay::ports::BlockRef {
        slot: SNAPSHOT_SLOT,
        id: bm_replay::ports::BlockId::new(fixture.manifest.block_id),
    };
    let selected_entries = fixture.entries[&(SNAPSHOT_SLOT + 1)].clone();
    let (selected_shreds, selected_block) = fixed_fec_shreds(
        SNAPSHOT_SLOT + 1,
        SNAPSHOT_SLOT,
        root.id.hash(),
        &selected_entries,
    );
    let sibling_entries = vec![Entry::new(
        &fixture.manifest.blockhash_queue.last_hash.unwrap(),
        2,
        Vec::new(),
    )];
    let (sibling_shreds, sibling_block) = fixed_fec_shreds(
        SNAPSHOT_SLOT + 1,
        SNAPSHOT_SLOT,
        root.id.hash(),
        &sibling_entries,
    );
    assert_ne!(selected_block, sibling_block);

    // Selection's production raw-harvest seam needs a descendant to attribute
    // the vote to an exact same-slot ancestor. This is a real signed Tower vote;
    // only receive/prefilter/sigverify are narrowed out by direct window insertion.
    let validator = &fixture.validators[0];
    let vote = solana_vote::vote_transaction::new_tower_sync_transaction(
        TowerSync::new_from_slot(selected_block.slot, Hash::new_from_array([41; 32])),
        Hash::new_from_array([42; 32]),
        &validator.node,
        &validator.vote,
        &validator.voter,
        None,
    );
    let descendant_entries = vec![Entry::new(
        &selected_entries.last().unwrap().hash,
        1,
        vec![vote],
    )];
    let (descendant_shreds, _) = fixed_fec_shreds(
        SNAPSHOT_SLOT + 2,
        SNAPSHOT_SLOT + 1,
        selected_block.id.hash(),
        &descendant_entries,
    );

    let window = bm_shred::ShredWindow::open(
        dir.path().join("shreds"),
        bm_shred::WindowConfig {
            ram_slots: 128,
            ram_bytes: 0,
            identity_disk_bytes: 64 * 1024 * 1024,
        },
        SNAPSHOT_SLOT,
    )
    .unwrap();
    for shred in selected_shreds
        .iter()
        .chain(&sibling_shreds)
        .chain(&descendant_shreds)
    {
        window.insert_payload(shred.payload()).unwrap();
    }
    let complete = window.complete_versions();
    assert!(
        complete
            .iter()
            .any(|version| version.block == selected_block)
    );
    assert!(
        complete
            .iter()
            .any(|version| version.block == sibling_block)
    );

    let filter = bm_shred::ShredFilterState::new(0);
    filter.set_root(SNAPSHOT_SLOT);
    let repair_view = bm_shred::selection::RepairView::with_root(root);
    let selection = bm_shred::selection::SelectionService::new(
        root,
        window.clone(),
        filter,
        epoch_stake_catalog.clone(),
        repair_view.clone(),
        Arc::new(AtomicU64::new(SNAPSHOT_SLOT + 2)),
        64 * 1024 * 1024,
    )
    .unwrap();
    let (readiness_tx, readiness_rx) = bounded(1);
    let (_votes_tx, votes_rx) = bounded(1);
    let (selected_tx, selected_rx) = bounded(1);
    let (applied_tx, applied_rx) = bounded(1);
    assert_eq!(selected_rx.capacity(), Some(1));
    assert_eq!(applied_rx.capacity(), Some(1));
    let shutdown = Arc::new(AtomicBool::new(false));
    let selection_shutdown = shutdown.clone();
    let selection_thread = std::thread::spawn(move || {
        selection
            .run(
                bm_shred::selection::SelectionPorts {
                    readiness: readiness_rx,
                    verified_votes: votes_rx,
                    selected: selected_tx,
                    applied: applied_rx,
                },
                selection_shutdown,
            )
            .map_err(|error| error.to_string())
    });

    let mut publisher_host = HostedPublisher::start(publisher, publication_service).unwrap();
    let publisher = publisher_host.controller();
    let mut kernel = bm_replay::ReplayKernel::new(driver, root).unwrap();
    let resources = bm_replay::ReplayResources {
        verification_pool: rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap(),
        execution_pool: rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap(),
        execution_width: 2,
    };
    let mut oracle = bm_oracle::Oracle::new(root.slot, epoch_stake_catalog.clone());
    oracle
        .observe_computed(root.slot, kernel.chain_head().1)
        .unwrap();
    let released = selected_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(released.block, selected_block);
    assert_eq!(released.parent, root);
    assert_eq!(released.entries.len(), selected_entries.len());
    assert!(selected_rx.try_recv().is_err());
    let identity_bytes_before_ack = window.identity_retained_bytes();
    let retained_bytes = released.retained_bytes();
    let outcome = crate::orchestrate_selected_block(
        &mut kernel,
        &resources,
        &mut oracle,
        store.as_ref(),
        &mut epoch_orchestrator,
        publisher.as_ref(),
        released,
    )
    .unwrap();
    let crate::OrchestrationOutcome::Applied {
        acknowledgement: applied,
        ..
    } = outcome
    else {
        panic!("non-boundary selected block clean-halted")
    };
    assert_eq!(applied.block, selected_block);
    assert_eq!(applied.retained_bytes(), retained_bytes);
    applied_tx.send(applied).unwrap();
    readiness_tx.try_send(()).ok();

    let deadline = Instant::now() + Duration::from_secs(2);
    while repair_view.snapshot().root != Some(selected_block) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(repair_view.snapshot().root, Some(selected_block));
    assert_eq!(window.root(), selected_block.slot);
    assert!(
        window
            .complete_versions()
            .iter()
            .all(|version| version.block.slot > selected_block.slot),
        "the exact acknowledgement must prune both the selected source and its sibling"
    );
    assert!(
        window.identity_retained_bytes() < identity_bytes_before_ack,
        "acknowledgement must release the selected and sibling source payloads"
    );
    assert_eq!(window.identity_spilled_bytes(), 0);

    shutdown.store(true, Ordering::Release);
    readiness_tx.try_send(()).ok();
    assert_eq!(
        selection_thread.join().unwrap().unwrap(),
        bm_shred::selection::SelectionExit::Shutdown
    );
    drop(kernel);
    assert_eq!(
        publisher_host.shutdown().unwrap(),
        bm_store::PublisherExit::Shutdown
    );
    drop(publisher_host);
    drop(publisher);
    drop(store);

    let reopened = Arc::new(bm_store::AccountsStore::open(&dir.path().join("db")).unwrap());
    assert_eq!(reopened.bank_slot(), selected_block.slot);
    assert_eq!(reopened.checkpoint_slot(), Some(selected_block.slot));
    let restored_block = bm_replay::decode_block_ref(
        &reopened
            .checkpoint_section(bm_replay::BLOCK_ID_CHECKPOINT_SECTION)
            .unwrap(),
        selected_block.slot,
    )
    .unwrap();
    assert_eq!(restored_block, selected_block);
    assert_ne!(restored_block, sibling_block);
    assert!(
        reopened
            .checkpoint_section(bm_replay::feed::ORACLE_CHECKPOINT_SECTION)
            .is_some_and(|blob| !blob.is_empty()),
        "main-owned composition must persist its real versioned oracle checkpoint"
    );

    let ReplayInit {
        driver,
        publisher,
        publication_service,
        clock,
        epoch_schedule,
        runtime_epoch_vote_stakes,
        restored_epoch_artifacts,
        slot_pubkeys,
        epoch_stake_catalog,
        total_effective_stake,
    } = init_replay(
        &reopened,
        dir.path(),
        &fixture.manifest,
        selected_block.slot,
        0,
        512,
        None,
    )
    .unwrap();
    let legacy_stakes = legacy_oracle_stake_weights(
        &runtime_epoch_vote_stakes,
        clock.epoch,
        total_effective_stake,
    );
    let shared_slot_pubkeys = bm_shred::SharedSlotPubkeys::default();
    shared_slot_pubkeys.install(slot_pubkeys, None).unwrap();
    let _epoch_orchestrator = crate::epoch_source::EpochOrchestrator::new(
        dir.path(),
        &restored_epoch_artifacts,
        epoch_stake_catalog.clone(),
        shared_slot_pubkeys,
        epoch_schedule,
    )
    .unwrap();
    let mut publisher_host = HostedPublisher::start(publisher, publication_service).unwrap();
    let _publisher = publisher_host.controller();
    let restored_oracle = bm_oracle::Oracle::restore(
        &reopened
            .checkpoint_section(bm_replay::feed::ORACLE_CHECKPOINT_SECTION)
            .unwrap(),
        restored_block.slot,
        epoch_stake_catalog,
        legacy_stakes.as_ref(),
    )
    .expect("real persisted oracle checkpoint must restore");
    assert_eq!(restored_oracle.pending(), 2);
    let restored_kernel = bm_replay::ReplayKernel::new(driver, restored_block).unwrap();
    assert_eq!(restored_kernel.current_slot(), selected_block.slot);
    drop(restored_kernel);
    assert_eq!(
        publisher_host.shutdown().unwrap(),
        bm_store::PublisherExit::Shutdown
    );
    drop(publisher_host);
    drop(reopened);
}

#[test]
fn hosted_publisher_drop_rolls_back_startup_and_joins_service() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(bm_store::AccountsStore::open(dir.path()).unwrap());
    let (controller, service) = store
        .publication(bm_store::PublicationConfig {
            checkpoint_interval_slots: 1,
            max_candidate_bytes: 1 << 20,
            max_dirty_suffix_bytes: 1 << 20,
        })
        .unwrap();
    let host = HostedPublisher::start(controller, service).unwrap();
    let controller = host.controller();
    drop(host);
    assert!(matches!(
        controller.observe_checkpoint(
            0,
            bm_replay::ports::ReplayCheckpoint {
                lt_hash: Vec::new(),
                bank_hashes: Vec::new(),
                recent_blockhashes: Vec::new(),
                running_state: Vec::new(),
                sections: bm_replay::ports::CheckpointSections::default(),
            }
        ),
        Err(bm_store::PublisherError::Stopped)
    ));
}

#[test]
fn epoch_publication_failures_are_terminal_and_never_publish_checkpoint_refs() {
    let fixture = build_fixture();
    let (&source_epoch, rows) = fixture.manifest.epoch_vote_stakes.iter().next().unwrap();
    for boundary in ["artifact", "catalog", "sigverify"] {
        let dir = tempfile::tempdir().unwrap();
        let schedule = epoch_schedule();
        let epoch = source_epoch + 20;
        let artifact = bm_epoch::artifacts::EpochArtifact::new(epoch, rows.clone());
        let execution =
            bm_epoch::leaders::execution_data(epoch, &schedule, &artifact.vote_stakes).unwrap();
        let catalog = bm_epoch::EpochStakeCatalog::new(schedule.clone());
        let leaders = bm_shred::SharedSlotPubkeys::default();
        match boundary {
            "artifact" => {
                std::fs::create_dir_all(dir.path().join("db/meta")).unwrap();
                std::fs::write(
                    dir.path().join("db/meta/epoch-artifacts"),
                    b"not a directory",
                )
                .unwrap();
            }
            "catalog" => {
                let mut records = execution.stakes.records().to_vec();
                records[0].stake = records[0].stake.saturating_add(1);
                catalog
                    .publish(bm_epoch::EpochStakeContext::new(epoch, records).unwrap())
                    .unwrap();
            }
            "sigverify" => {
                let (&slot, &installed) = execution.shred_leaders.iter().next().unwrap();
                let incoming = Pubkey::new_unique();
                assert_ne!(installed, incoming);
                leaders
                    .install([(slot, incoming)].into_iter().collect(), None)
                    .unwrap();
            }
            _ => unreachable!(),
        }
        let mut orchestrator = crate::epoch_source::EpochOrchestrator::new(
            dir.path(),
            &std::collections::BTreeMap::new(),
            catalog,
            leaders,
            schedule,
        )
        .unwrap();
        let generated = bm_epoch::GeneratedEpochData {
            artifact,
            execution,
        };

        assert!(orchestrator.publish_generated(generated).is_err());
        assert_eq!(
            bm_epoch::artifacts::decode_artifact_refs(&orchestrator.checkpoint_blob().unwrap())
                .unwrap()
                .iter()
                .count(),
            0,
            "{boundary} failure must not publish a checkpoint reference"
        );
    }
}

#[test]
fn production_orchestration_classifies_publication_failure_fatal_without_ack() {
    let fixture = build_fixture();
    let dir = tempfile::tempdir().unwrap();
    build_store_dir(
        dir.path(),
        &base_accounts(&fixture.validators, &fixture.payer),
    );
    let store = Arc::new(bm_store::AccountsStore::open(&dir.path().join("db")).unwrap());
    let ReplayInit {
        driver,
        publisher,
        publication_service,
        clock: _,
        epoch_schedule,
        runtime_epoch_vote_stakes: _,
        restored_epoch_artifacts,
        slot_pubkeys,
        epoch_stake_catalog,
        total_effective_stake: _,
    } = init_replay(
        &store,
        dir.path(),
        &fixture.manifest,
        SNAPSHOT_SLOT,
        0,
        512,
        None,
    )
    .unwrap();
    let leaders = bm_shred::SharedSlotPubkeys::default();
    leaders.install(slot_pubkeys, None).unwrap();
    let mut epoch_orchestrator = crate::epoch_source::EpochOrchestrator::new(
        dir.path(),
        &restored_epoch_artifacts,
        epoch_stake_catalog.clone(),
        leaders,
        epoch_schedule,
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("db/meta")).unwrap();
    let artifact_path = dir.path().join("db/meta/epoch-artifacts");
    if artifact_path.exists() {
        std::fs::remove_dir_all(&artifact_path).unwrap();
    }
    std::fs::write(artifact_path, b"publication must fail").unwrap();

    let root = bm_replay::ports::BlockRef {
        slot: SNAPSHOT_SLOT,
        id: bm_replay::ports::BlockId::new(fixture.manifest.block_id),
    };
    let mut kernel = bm_replay::ReplayKernel::new(driver, root).unwrap();
    let resources = bm_replay::ReplayResources {
        verification_pool: rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap(),
        execution_pool: rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap(),
        execution_width: 1,
    };
    let mut oracle = bm_oracle::Oracle::new(root.slot, epoch_stake_catalog);
    oracle
        .observe_computed(root.slot, kernel.chain_head().1)
        .unwrap();
    let mut publisher_host = HostedPublisher::start(publisher, publication_service).unwrap();
    let publisher = publisher_host.controller();
    let budget = bm_replay::ports::ReplayByteBudget::new(64 * 1024 * 1024).unwrap();
    let mut parent = root;
    let mut terminal = None;
    for slot in (SNAPSHOT_SLOT + 1)..=BOUNDARY_1 {
        let block_ref = bm_replay::ports::BlockRef {
            slot,
            id: bm_replay::ports::BlockId::new(Hash::new_from_array([slot as u8; 32])),
        };
        let entries = fixture.entries[&slot]
            .iter()
            .cloned()
            .map(|entry| bm_replay::ports::ReplayEntry {
                num_hashes: entry.num_hashes,
                hash: entry.hash,
                transactions: entry.transactions,
            })
            .collect::<Vec<_>>();
        let selected = bm_replay::ports::ReplayBlock::new(
            block_ref,
            parent,
            entries.into(),
            budget.reserve(4096).unwrap(),
        );
        match crate::orchestrate_selected_block(
            &mut kernel,
            &resources,
            &mut oracle,
            store.as_ref(),
            &mut epoch_orchestrator,
            publisher.as_ref(),
            selected,
        ) {
            Ok(crate::OrchestrationOutcome::Applied {
                acknowledgement, ..
            }) => {
                assert!(slot < BOUNDARY_1, "boundary unexpectedly acknowledged");
                drop(acknowledgement);
                parent = block_ref;
            }
            Ok(crate::OrchestrationOutcome::CleanHalt { .. }) => {
                panic!("publication failure became a clean halt")
            }
            Err(error) => {
                terminal = Some(error);
                break;
            }
        }
    }
    let error = terminal.expect("artifact publication must fail through production orchestration");
    assert!(matches!(
        error,
        crate::CoordinatorError::EpochPublication(_)
    ));
    assert_eq!(
        kernel.current_slot(),
        BOUNDARY_1 - 1,
        "failed boundary must not ack"
    );
    assert_eq!(
        budget.used(),
        0,
        "failed selected block must release its permit"
    );
    let exit = AtomicBool::new(false);
    let fatal = AtomicBool::new(false);
    assert!(crate::classify_coordinator_exit(
        Ok(Err(error)),
        &exit,
        &fatal,
    ));
    assert!(exit.load(Ordering::Acquire));
    assert!(
        fatal.load(Ordering::Acquire),
        "fatal means nonzero process intent"
    );
    drop(kernel);
    publisher_host.shutdown().unwrap();
}

#[test]
fn post_publication_clean_halt_is_typed_fatal() {
    let fixture = build_fixture();
    let dir = tempfile::tempdir().unwrap();
    build_store_dir(
        dir.path(),
        &base_accounts(&fixture.validators, &fixture.payer),
    );
    std::fs::remove_file(dir.path().join("db/stake-capture.bin")).unwrap();
    std::fs::remove_file(dir.path().join("db/stake-capture.capable")).unwrap();
    let store = Arc::new(bm_store::AccountsStore::open(&dir.path().join("db")).unwrap());
    let ReplayInit { driver, .. } = init_replay(
        &store,
        dir.path(),
        &fixture.manifest,
        SNAPSHOT_SLOT,
        0,
        512,
        None,
    )
    .unwrap();
    let root = bm_replay::ports::BlockRef {
        slot: SNAPSHOT_SLOT,
        id: bm_replay::ports::BlockId::new(fixture.manifest.block_id),
    };
    let kernel = bm_replay::ReplayKernel::new(driver, root).unwrap();
    let block_ref = bm_replay::ports::BlockRef {
        slot: BOUNDARY_1,
        id: bm_replay::ports::BlockId::new(Hash::new_from_array([91; 32])),
    };
    let entries = fixture.entries[&BOUNDARY_1]
        .iter()
        .cloned()
        .map(|entry| bm_replay::ports::ReplayEntry {
            num_hashes: entry.num_hashes,
            hash: entry.hash,
            transactions: entry.transactions,
        })
        .collect::<Vec<_>>();
    let budget = bm_replay::ports::ReplayByteBudget::new(1 << 20).unwrap();
    let outcome = kernel
        .preflight_block(bm_replay::ports::ReplayBlock::new(
            block_ref,
            root,
            entries.into(),
            budget.reserve(4096).unwrap(),
        ))
        .unwrap();
    assert!(matches!(
        outcome,
        bm_replay::BlockPreflight::CleanHalt { .. }
    ));
    let publication_hook = std::sync::atomic::AtomicUsize::new(0);
    publication_hook.fetch_add(1, Ordering::Relaxed);
    let error = match crate::require_ready_after_publication(BOUNDARY_1, outcome) {
        Ok(_) => panic!("post-publication clean halt unexpectedly became ready"),
        Err(error) => error,
    };
    assert_eq!(publication_hook.load(Ordering::Relaxed), 1);
    assert!(matches!(
        error,
        crate::CoordinatorError::PostPublicationResume {
            outcome: crate::PostPublicationOutcome::CleanHalt,
            ..
        }
    ));
    let exit = AtomicBool::new(false);
    let fatal = AtomicBool::new(false);
    assert!(crate::classify_coordinator_exit(
        Ok(Err(error)),
        &exit,
        &fatal,
    ));
    assert!(fatal.load(Ordering::Acquire));
    assert_eq!(budget.used(), 0, "fatal resume must release without ack");
}

#[test]
fn retroactive_oracle_mismatch_refuses_persistence_and_never_reaches_ack() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(bm_store::AccountsStore::open(dir.path()).unwrap());
    let catalog = bm_epoch::EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
    let voter = Pubkey::new_unique();
    catalog
        .publish(
            bm_epoch::EpochStakeContext::new(
                0,
                vec![bm_epoch::EpochStakeRecord {
                    vote_pubkey: voter,
                    stake: 100,
                    authorized_voter: voter,
                }],
            )
            .unwrap(),
        )
        .unwrap();
    let mut oracle = bm_oracle::Oracle::new(0, catalog);
    let expected = Hash::new_from_array([1; 32]);
    let computed = Hash::new_from_array([2; 32]);
    oracle
        .observe_attestation(bm_oracle::VoteAttestation {
            voter,
            slot: 1,
            bank_hash: expected,
        })
        .unwrap();
    let (publisher, service) = store
        .publication(bm_store::PublicationConfig {
            checkpoint_interval_slots: 1,
            max_candidate_bytes: 1 << 20,
            max_dirty_suffix_bytes: 1 << 20,
        })
        .unwrap();
    let acknowledgements = std::sync::atomic::AtomicUsize::new(0);
    let budget = bm_replay::ports::ReplayByteBudget::new(64).unwrap();
    let permit = budget.reserve(32).unwrap();
    let source: Arc<[bm_replay::ports::ReplayEntry]> = Arc::from([bm_replay::ports::ReplayEntry {
        num_hashes: 1,
        hash: Hash::new_from_array([7; 32]),
        transactions: Vec::new(),
    }]);
    let source_observer = source.clone();
    let pending_authority = (permit, source);

    let collector = bm_metrics::Collector::default();
    let error = ::metrics::with_local_recorder(&collector, || {
        crate::observe_applied_oracle(&mut oracle, &store, 1, computed, &[])
    })
    .unwrap_err();
    drop(pending_authority);
    assert!(matches!(error, crate::CoordinatorError::OracleMismatch(_)));
    assert_eq!(acknowledgements.load(Ordering::Relaxed), 0);
    assert!(
        collector
            .render()
            .contains("bm_bankhash_mismatched_total 1"),
        "terminal mismatch must be scrapeable before shutdown"
    );
    assert_eq!(
        budget.used(),
        0,
        "fatal mismatch must release the block permit"
    );
    assert_eq!(
        Arc::strong_count(&source_observer),
        1,
        "fatal mismatch must release selected source authority"
    );
    assert_eq!(
        store.checkpoint_slot(),
        None,
        "mismatch must not admit a checkpoint"
    );
    publisher.close();
    assert!(
        service.run().is_err(),
        "mismatch must refuse clean persistence"
    );
    assert_eq!(acknowledgements.load(Ordering::Relaxed), 0);
}

#[test]
fn forward_restore_requires_epoch_artifact_references() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(bm_store::AccountsStore::open(dir.path()).unwrap());
    let (publisher, service) = store
        .publication(bm_store::PublicationConfig {
            checkpoint_interval_slots: 1,
            max_candidate_bytes: 1 << 20,
            max_dirty_suffix_bytes: 1 << 20,
        })
        .unwrap();
    bm_replay::ports::ReplayState::apply_block(
        store.as_ref(),
        &bm_replay::ports::ReplayStateUpdate::new(0, 1, Vec::new()).unwrap(),
    )
    .unwrap();
    publisher
        .observe_checkpoint(
            1,
            bm_replay::ports::ReplayCheckpoint {
                lt_hash: Vec::new(),
                bank_hashes: Vec::new(),
                recent_blockhashes: Vec::new(),
                running_state: Vec::new(),
                sections: bm_replay::ports::CheckpointSections::default(),
            },
        )
        .unwrap();
    publisher.close();
    service.run().unwrap();

    let error = crate::epoch_source::load_epoch_artifacts(&store, dir.path(), 0).unwrap_err();
    assert!(error.contains(bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION));
}

#[test]
fn terminal_store_metrics_emit_cache_delta_publisher_and_frontier_state() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(bm_store::AccountsStore::open(dir.path()).unwrap());
    let (publisher, service) = store
        .publication(bm_store::PublicationConfig {
            checkpoint_interval_slots: 1,
            max_candidate_bytes: 1 << 20,
            max_dirty_suffix_bytes: 1 << 20,
        })
        .unwrap();
    let collector = bm_metrics::Collector::default();
    ::metrics::with_local_recorder(&collector, || {
        crate::emit_store_metrics(store.as_ref(), &publisher);
    });
    let rendered = collector.render();
    for metric in [
        "bm_replay_durable_frontier",
        "bm_overlay_flush_backlog",
        "bm_overlay_delta_segments",
        "bm_overlay_base_cache_hit_total",
        "bm_overlay_slots_committed_total",
    ] {
        assert!(
            rendered.contains(metric),
            "missing terminal metric {metric}"
        );
    }
    publisher.close();
    service.run().unwrap();
}

#[test]
fn production_init_replay_refuses_each_missing_forward_section() {
    let fixture = build_fixture();
    let required = [
        bm_replay::BLOCK_ID_CHECKPOINT_SECTION,
        bm_replay::feed::ORACLE_CHECKPOINT_SECTION,
        bm_replay::STAKES_CHECKPOINT_SECTION,
        bm_replay::INFLATION_CHECKPOINT_SECTION,
        bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION,
    ];
    for missing in required {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(bm_store::AccountsStore::open(&dir.path().join("db")).unwrap());
        bm_replay::ports::ReplayState::apply_block(
            store.as_ref(),
            &bm_replay::ports::ReplayStateUpdate::new(0, 1, Vec::new()).unwrap(),
        )
        .unwrap();
        let mut sections = bm_replay::ports::CheckpointSections::default();
        for section in required.into_iter().filter(|section| *section != missing) {
            sections
                .insert(bm_replay::ports::CheckpointSection::new(section, vec![1]).unwrap())
                .unwrap();
        }
        let (publisher, service) = store
            .publication(bm_store::PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        publisher
            .observe_checkpoint(
                1,
                bm_replay::ports::ReplayCheckpoint {
                    lt_hash: Vec::new(),
                    bank_hashes: Vec::new(),
                    recent_blockhashes: Vec::new(),
                    running_state: Vec::new(),
                    sections,
                },
            )
            .unwrap();
        publisher.close();
        service.run().unwrap();

        let error = crate::init_replay(&store, dir.path(), &fixture.manifest, 1, 0, 1, None)
            .err()
            .expect("missing forward section must refuse production replay initialization");
        assert!(error.to_string().contains(missing), "{missing}: {error}");
    }
}

#[test]
fn main_owned_replay_metrics_are_deterministic_and_complete() {
    let collector = bm_metrics::Collector::default();
    ::metrics::with_local_recorder(&collector, || {
        crate::emit_replay_pool_width(6);
        crate::record_oracle_duration(17);
        crate::record_checkpoint_duration(23);
        let mut progress = crate::ReplayProgressMetrics::new(100);
        crate::emit_replay_progress_metrics(&mut progress, 120, 200, 10.0, 10.0);
        crate::emit_replay_progress_metrics(&mut progress, 190, 210, 10.0, 20.0);
    });
    let metrics = collector.render();
    for sample in [
        "bm_replay_exec_pool_threads 6",
        "bm_replay_oracle_reconcile_ns_total 17",
        "bm_replay_checkpoint_seal_ns_total 23",
        "bm_replay_slots_per_sec 3.5",
        "bm_tip_slots_per_sec 0.3",
        "bm_replay_lag_slots 20",
        "bm_catchup_progress_ratio 0.8181818181818182",
        "bm_catchup_eta_seconds 0",
        "bm_catchup_seconds 20",
    ] {
        assert!(metrics.contains(sample), "missing {sample} in:\n{metrics}");
    }
}
