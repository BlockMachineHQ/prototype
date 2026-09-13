//! The integrated deterministic N→N+1→restart→N+2 epoch-boundary test.
//!
//! Two runs from byte-identical synthetic fixtures (a real fabricated BASE +
//! v2 stake-capture sidecar + capability marker + a constructed `ManifestSeed`),
//! each driven through the PRODUCTION seams: `init_replay` (leader schedule,
//! catalog, driver-seed decision, stake-cache restore + consistency refusals),
//! `attach_epoch_source` (the real `ManifestEpochSource`), and
//! `bm_replay::ReplayHarness` (the literal feed `replay_slot` path: PoH chain +
//! tick structure + tx sigverify overlapping the dataflow scheduler execute).
//!
//! - Run A replays slots 41..=97 straight through both boundaries
//!   (64: epoch 1→2, 96: epoch 2→3) with no restart.
//! - Run B clean-restarts three times: immediately after sealing boundary slot 64
//!   (partitioned rewards ACTIVE and undistributed — exercising
//!   `restore_partitioned_rewards_if_active`) and mid-epoch at slots 80 and 90
//!   (rewards inactive — the plain resume). Each restart drops every handle,
//!   joins the overlay flush worker, publishes the final shutdown checkpoint,
//!   reopens the store, and re-runs `init_replay` +
//!   `attach_epoch_source` — the exact code `main` runs on a warm resume.
//!
//! Run A records the signed transaction stream using its completed BANK hashes;
//! run B consumes those exact entries, never signs votes off its own hashes.
//! Staggered votes leave partial oracle tallies at every restart. The harness
//! retains and restores the live oracle and compares reconciliation per slot.
//! A self-closing source funds a newborn wallet at slot 60; the wallet spends
//! in a later entry of that slot and again in slot 61. All three account states
//! are checked through promotion, flush, and each of the three restarts.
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
//! real-deploy migration, `relax_post_exec_min_balance_check` (SIMD-0392 —
//! the epoch-1027 mainnet gate), and `validator_admission_ticket`.
//! (`custom_commission_collector` was removed
//! from this fixture when its inflation-commission collector accounting was
//! classified unported: bm now fails closed on CCC activation, and crossing
//! it here would have "covered" a knowingly divergent boundary. The SIMD-0232
//! FEE-collector path remains unit-tested in `bm_replay::fees`.) The fixture
//! also carries a 0.5-SOL delegation whose integer reward stays below the
//! commission-split's one-lamport floor (no payout, no credits advance), a
//! non-system V4 block collector (slot-97 fee deposit burns), and a
//! double-registered future hard fork at slot 70 (LastRestartSlot + hash
//! mix, then restart at 80).
//!
//! SIMD-0392 coverage: an OVER-DELEGATED validator (stake lamports 1 SOL
//! below delegation + rent minimum — payout item at the boundary, delegation
//! capped at distribution), and an ORPHAN stake account delegated to a vote
//! pubkey with no account anywhere (adjustment-only item with zero reward and
//! no credits advance, agave calculation.rs:569-617; its delegation caps at
//! distribution against CURRENT lamports, agave distribution.rs:55-76). The
//! first boundary must stamp each gate
//! `activated_at = Some(BOUNDARY_1)` (agave bank.rs:5592-5603), write the
//! zk-token native-loader account, rewrite the rent sysvar, and swap the
//! running inflation. Run B restarts right at that boundary, so write
//! durability AND the inflation checkpoint-section restore are proven by the
//! post-restart hash equality (a broken restore diverges the BOUNDARY_2
//! reward hashes).
//!
//! Deliberately OUT of scope (covered elsewhere or open P0s): unclean/SIGKILL
//! restart (promotion gate #2's fault matrix), live boundary validation
//! (phase D — this test gates the attempt, it does not close P0-6), the
//! permanent Alpenglow exception. Snapshot and checkpoint status-cache inputs
//! are exercised by isolated duplicate-rejection probes before and after resumes;
//! the valid boundary stream never includes an AlreadyProcessed transaction.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use bm_snapshot::manifest::{
    AccountsLtHashSeed, BankHashStatsSeed, BlockhashEntrySeed, BlockhashQueueSeed,
    EpochScheduleSeed, FeeRateGovernorSeed, InflationSeed, LiveStakesSeed, ManifestSeed,
    TimingSeed,
};
use bm_store::IndexEntry;
use solana_account::{Account, AccountSharedData, ReadableAccount, WritableAccount};
use solana_clock::{Clock, Epoch, Slot};
use solana_entry::entry::Entry;
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_keypair::Keypair;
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

use crate::epoch_source::attach_epoch_source;
use crate::{ReplayInit, init_replay};

const SLOTS_PER_EPOCH: u64 = 32; // MINIMUM_SLOTS_PER_EPOCH, warmup off.
const SNAPSHOT_SLOT: Slot = 40; // mid-epoch 1
const BOUNDARY_1: Slot = 64; // first slot of epoch 2
const BOUNDARY_2: Slot = 96; // first slot of epoch 3
const HARD_FORK_SLOT: Slot = 70;
const LAST_SLOT: Slot = 97; // one slot past the second boundary
/// Restart points for run B: right after the boundary slot seals (rewards
/// Active, distribution pending) and mid-epoch (rewards Inactive).
const RESTARTS: [Slot; 3] = [BOUNDARY_1, 80, 90];
const TICKS_PER_SLOT: u64 = 1;
const LAMPORTS_PER_SIGNATURE: u64 = 5000;
const SOL: u64 = 1_000_000_000;
const BIRTH_SLOT: Slot = 60;
const BIRTH_BALANCE: u64 = 2 * SOL;
const BIRTH_SPEND: u64 = 10_000_000;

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
    /// SIMD-0392 orphan: delegated to a vote pubkey with no account, funded
    /// below its delegation. Adjustment-only reward item, zero reward.
    orphan_pubkey: Pubkey,
    orphan_stake_account: AccountSharedData,
    manifest: ManifestSeed,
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

fn birth_keys() -> (Keypair, Keypair, Pubkey) {
    (
        Keypair::new_from_array([210; 32]),
        Keypair::new_from_array([211; 32]),
        Pubkey::new_from_array([212; 32]),
    )
}

fn make_validator(delegated: u64, commission: u8) -> Validator {
    let node = Keypair::new();
    let vote = Keypair::new();
    let voter = Keypair::new();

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
        stake_pubkey: Pubkey::new_unique(),
        delegated,
        frozen_vote_account,
        vote_account,
        stake_account,
        delegation,
    }
}

/// How far the over-delegated validator's stake lamports sit BELOW its
/// delegation (agove the rent minimum): the distribution-time rent cap
/// reduces its delegation by exactly this much.
const OVER_DELEGATION: u64 = SOL;

/// SIMD-0392 fixture (agave distribution.rs test vectors): a validator whose
/// stake account lamports only cover `delegated - OVER_DELEGATION` above the
/// rent minimum. The boundary calculation still emits its payout item with
/// the UNCAPPED delegation+reward; the distribution block caps the
/// delegation at the then-current `lamports - rent_minimum`.
fn make_over_delegated_validator(delegated: u64, commission: u8) -> Validator {
    let mut validator = make_validator(delegated, commission);
    let minimum = Rent::default().minimum_balance(validator.stake_account.data().len());
    validator
        .stake_account
        .set_lamports(minimum + delegated - OVER_DELEGATION);
    validator
}

/// SIMD-0392 fixture: a stake account delegated to a vote pubkey that has NO
/// account anywhere. No payout is possible (the missing-vote branch), but the
/// over-delegated lamports force an ADJUSTMENT-ONLY reward item — zero
/// reward, no credits advance, delegation capped at distribution (agave
/// calculation.rs:569-617). The BOUNDARY_1 transfer funds it +1 SOL, so the
/// distribution cap must resolve against CURRENT lamports.
fn make_orphan_stake(delegated: u64, funded_above_minimum: u64) -> (Pubkey, AccountSharedData) {
    let stake_pubkey = Pubkey::new_unique();
    let missing_vote_pubkey = Pubkey::new_unique();
    let state = StakeStateV2::Stake(
        Meta::default(),
        Stake {
            delegation: Delegation::new(&missing_vote_pubkey, delegated, Epoch::MAX),
            credits_observed: 40,
        },
        solana_stake_interface::stake_flags::StakeFlags::empty(),
    );
    let mut data = vec![0u8; StakeStateV2::size_of()];
    bincode::serialize_into(&mut data[..], &state).unwrap();
    let minimum = Rent::default().minimum_balance(data.len());
    (
        stake_pubkey,
        account(
            minimum + funded_above_minimum,
            data,
            solana_sdk_ids::stake::id(),
            false,
        ),
    )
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

fn snapshot_entries() -> Vec<Entry> {
    solana_entry::entry::create_ticks(1, 1, Hash::new_from_array([39; 32]))
}

fn snapshot_status_transaction(fixture: &Fixture) -> Transaction {
    Transaction::new_signed_with_payer(
        &[solana_system_interface::instruction::transfer(
            &fixture.payer.pubkey(),
            &transfer_sink(),
            1,
        )],
        Some(&fixture.payer.pubkey()),
        &[&fixture.payer],
        Hash::new_from_array([39; 32]),
    )
}

fn block_metadata(
    slot: Slot,
    parent: Slot,
    parent_block_id: Hash,
    entries: &[Entry],
) -> bm_shred::CompletedSlotVersion {
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    let (data, _) = Shredder::new(slot, parent, 0, 0)
        .unwrap()
        .entries_to_merkle_shreds_for_tests(
            &Keypair::new_from_array([91; 32]),
            entries,
            true,
            parent_block_id,
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
    bm_shred::CompletedSlotVersion {
        slot,
        parent_slot: parent,
        parent_block_id,
        version_tag: data[0].merkle_root().unwrap(),
        block_id: data.last().unwrap().merkle_root().unwrap(),
    }
}

fn build_manifest(validators: &[Validator], orphan: &(Pubkey, Delegation)) -> ManifestSeed {
    let last_blockhash = snapshot_entries().last().unwrap().hash;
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
        block_id: block_metadata(
            SNAPSHOT_SLOT,
            SNAPSHOT_SLOT - 1,
            Hash::new_from_array([139; 32]),
            &snapshot_entries(),
        )
        .block_id,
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
                    hash: if index == SNAPSHOT_SLOT {
                        last_blockhash
                    } else {
                        Hash::new_from_array([index as u8; 32])
                    },
                    lamports_per_signature: LAMPORTS_PER_SIGNATURE,
                    hash_index: index,
                    timestamp: 0,
                })
                .collect(),
            max_age: 300,
        },
        fee_rate_governor: FeeRateGovernorSeed {
            target_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            target_signatures_per_slot: 0,
            min_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            max_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            burn_percent: 50,
        },
        timing: TimingSeed {
            // This fixture represents a completed snapshot bank. Incomplete
            // anchors are exercised explicitly by the actual-state regressions.
            tick_height: (SNAPSHOT_SLOT + 1) * TICKS_PER_SLOT,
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
            // The orphan rides the manifest stake-delegation list (the cache
            // restores exactly these); its voter pubkey has no account, which
            // the load-time vote-account check deliberately tolerates.
            stake_delegations: validators
                .iter()
                .map(|v| (v.stake_pubkey, v.delegation))
                .chain(std::iter::once(*orphan))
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
/// - `relax_post_exec_min_balance_check` (SIMD-0392 → the reward-calculation
///   `delegation_may_need_adjustment` item emission and the
///   distribution-time rent cap, inflation_rewards/mod.rs:97-194 +
///   distribution.rs:55-76 — the gate that live-halted epoch 1027 at slot
///   443664000 and is now ported),
/// - `validator_admission_ticket` (SIMD-0357 → BLS/balance/nonzero admission
///   filter for reward + epoch-stakes snapshots; live V4 accounts are admitted
///   while the full live stake cache remains unfiltered).
fn pending_gate_ids() -> [Pubkey; 7] {
    [
        pending_feature_id(),
        agave_feature_set::zk_token_sdk_enabled::id(),
        agave_feature_set::set_lamports_per_byte_to_696::id(),
        agave_feature_set::pico_inflation::id(),
        agave_feature_set::upgrade_bpf_stake_program_to_v5::id(),
        agave_feature_set::relax_post_exec_min_balance_check::id(),
        agave_feature_set::validator_admission_ticket::id(),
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
    orphan: &(Pubkey, AccountSharedData),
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
    let mut slot_history = bm_replay::driver::SlotHistory::default();
    for slot in 1..=SNAPSHOT_SLOT {
        slot_history.add(slot);
    }
    let slot_history_data = bincode::serialize(&slot_history).unwrap();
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
        let hash = if index == SNAPSHOT_SLOT {
            snapshot_entries().last().unwrap().hash
        } else {
            Hash::new_from_array([index as u8; 32])
        };
        recent_blockhashes_data.extend_from_slice(hash.as_ref());
        recent_blockhashes_data.extend_from_slice(&LAMPORTS_PER_SIGNATURE.to_le_bytes());
    }
    recent_blockhashes_data.resize(8 + 150 * 40, 0);

    let mut accounts = vec![
        (
            sysvar::slot_history::id(),
            account(
                rent.minimum_balance(slot_history_data.len()),
                slot_history_data,
                sysvar_owner,
                false,
            ),
        ),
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
    let (source, _newborn, recipient) = birth_keys();
    accounts.extend([
        (
            source.pubkey(),
            account(BIRTH_BALANCE, Vec::new(), system, false),
        ),
        (recipient, account(SOL, Vec::new(), system, false)),
    ]);
    // Bank::add_builtin_account creates these alongside the cached builtins.
    // The SVM still loads each invoked program account before execution.
    for (program_id, name) in [
        (system, "solana_system_program"),
        (solana_sdk_ids::vote::id(), "solana_vote_program"),
    ] {
        accounts.push((
            program_id,
            AccountSharedData::from(Account {
                lamports: 1,
                data: name.as_bytes().to_vec(),
                owner: solana_sdk_ids::native_loader::id(),
                executable: true,
                rent_epoch: 0,
            }),
        ));
    }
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
    accounts.push((orphan.0, orphan.1.clone()));
    accounts
}

/// Fabricate `<extract_dir>/db`: one landed append-vec + sorted shard
/// indexes + registry + bootstrap meta (the store base), plus the REAL v2
/// stake-capture sidecar + capability marker the production stake-cache
/// restore requires.
fn build_store_dir(
    extract_dir: &Path,
    accounts: &[(Pubkey, AccountSharedData)],
    fixture: &Fixture,
) {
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
            });
    }
    for (shard, mut entries) in by_shard {
        entries.sort_by_key(|entry| entry.pubkey);
        bm_store::write_base_shard_index(&db, shard, &entries).unwrap();
    }
    bm_store::write_base_registry(&db, &["40.0".to_string()]).unwrap();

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
    // Actual pinned status wire and pristine sidecar envelope, validated by the
    // production loader on every fresh and resumed leg. One historical signed
    // transaction exercises nonempty snapshot status, including both key kinds.
    let tx = snapshot_status_transaction(fixture);
    let message = tx.message.hash();
    let mut deltas: Vec<bm_snapshot::status_codec::SlotDelta> = (0..=SNAPSHOT_SLOT)
        .map(|slot| (slot, true, vec![]))
        .collect();
    deltas.last_mut().unwrap().2.push((
        Hash::new_from_array([39; 32]),
        (
            0,
            vec![
                (message.as_ref()[..20].try_into().unwrap(), Ok(())),
                (tx.signatures[0].as_ref()[..20].try_into().unwrap(), Ok(())),
            ],
        ),
    ));
    let wire = bm_snapshot::status_codec::encode(&deltas).unwrap();
    let mut bytes = b"BMSCBOOT".to_vec();
    bytes.extend(1u32.to_le_bytes());
    bytes.extend(SNAPSHOT_SLOT.to_le_bytes());
    bytes.extend(fixture.manifest.bank_hash.as_ref());
    bytes.extend(fixture.manifest.block_id.as_ref());
    bytes.extend((wire.len() as u64).to_le_bytes());
    let mut digest = blake3::Hasher::new();
    digest.update(&bytes);
    digest.update(&wire);
    bytes.extend(digest.finalize().as_bytes());
    bytes.extend(wire);
    let status_path = db.join(bm_snapshot::status_cache::BOOTSTRAP_STATUS_FILE);
    std::fs::write(&status_path, bytes).unwrap();
    std::fs::File::open(status_path)
        .unwrap()
        .sync_all()
        .unwrap();
    std::fs::File::open(&db).unwrap().sync_all().unwrap();
    bm_store::write_bootstrap_meta(&db, SNAPSHOT_SLOT).unwrap();
}

/// Only the uninterrupted reference signs entries. The first validator's 6k
/// stake is below 52%; the second's delayed 2.5k crosses it in the next block.
fn build_entries(slot: Slot, fixture: &Fixture, driver: &bm_replay::ReplayDriver) -> Vec<Entry> {
    let parent_blockhash = driver.last_blockhash().expect("parent PoH blockhash");
    let mut entries = Vec::new();
    let votes: Vec<Transaction> = fixture
        .validators
        .iter()
        .enumerate()
        .filter_map(|(index, validator)| {
            let delay = match index {
                0 => 1,
                1 => 2,
                _ => 3,
            };
            let voted_slot = slot - delay;
            if voted_slot < SNAPSHOT_SLOT {
                return None;
            }
            let bank_hash = driver
                .bank_hash_at(voted_slot)
                .expect("reference bank already frozen");
            Some(solana_vote::vote_transaction::new_tower_sync_transaction(
                TowerSync::new_from_slot(voted_slot, bank_hash),
                parent_blockhash,
                &validator.node,
                &validator.vote,
                &validator.voter,
                None,
            ))
        })
        .collect();
    let entry = Entry::new(&parent_blockhash, 1, votes);
    let mut prev = entry.hash;
    entries.push(entry);

    // The transfer touches a vote payer, so it belongs in a separate entry.
    if slot == 45 || slot == 70 || slot == LAST_SLOT {
        let recipient = if slot == LAST_SLOT {
            transfer_sink()
        } else {
            fixture.validators[0].node.pubkey()
        };
        let ix = solana_system_interface::instruction::transfer(
            &fixture.payer.pubkey(),
            &recipient,
            1_000,
        );
        let tx = Transaction::new_signed_with_payer(
            &[ix],
            Some(&fixture.payer.pubkey()),
            &[&fixture.payer],
            parent_blockhash,
        );
        let entry = Entry::new(&prev, 1, vec![tx]);
        prev = entry.hash;
        entries.push(entry);
    }
    let (source, newborn, recipient) = birth_keys();
    if slot == BIRTH_SLOT {
        // The source pays its own fee, then drains every remaining lamport.
        let tx = Transaction::new_signed_with_payer(
            &[solana_system_interface::instruction::transfer(
                &source.pubkey(),
                &newborn.pubkey(),
                BIRTH_BALANCE - LAMPORTS_PER_SIGNATURE,
            )],
            Some(&source.pubkey()),
            &[&source],
            parent_blockhash,
        );
        let entry = Entry::new(&prev, 1, vec![tx]);
        prev = entry.hash;
        entries.push(entry);
    }
    if (BIRTH_SLOT..=BIRTH_SLOT + 1).contains(&slot) {
        // A separate entry forces the scheduler's read-after-write dependency;
        // the next block then exercises the promoted view of the same birth.
        let tx = Transaction::new_signed_with_payer(
            &[solana_system_interface::instruction::transfer(
                &newborn.pubkey(),
                &recipient,
                BIRTH_SPEND,
            )],
            Some(&newborn.pubkey()),
            &[&newborn],
            parent_blockhash,
        );
        let entry = Entry::new(&prev, 1, vec![tx]);
        prev = entry.hash;
        entries.push(entry);
    }
    // TICKS_PER_SLOT=1 and contiguous parents: exactly one trailing tick.
    entries.push(Entry::new(&prev, 1, vec![]));
    entries
}

fn build_fixture() -> Fixture {
    let validators = vec![
        make_validator(6_000 * SOL, 10),
        make_validator(2_500 * SOL, 0),
        make_validator(1_500 * SOL, 100),
        // SIMD-0392: 3-SOL delegation funded 1 SOL below delegation+minimum —
        // payout at the boundary, delegation capped at distribution.
        make_over_delegated_validator(3_000 * SOL, 20),
        make_validator(SOL / 2, 5),
    ];
    // SIMD-0392: 10-SOL orphan delegation funded only 4 SOL above the rent
    // minimum; +1 SOL arrives with the BOUNDARY_1 block, so the distribution
    // cap lands at 5 SOL (current-lamports semantics).
    let (orphan_pubkey, orphan_stake_account) = make_orphan_stake(10 * SOL, 4 * SOL);
    let orphan_delegation = {
        let state: StakeStateV2 = bincode::deserialize(orphan_stake_account.data()).unwrap();
        match state {
            StakeStateV2::Stake(_meta, stake, _flags) => stake.delegation,
            other => panic!("orphan must be a stake account, got {other:?}"),
        }
    };
    let payer = Keypair::new();
    let mut manifest = build_manifest(&validators, &(orphan_pubkey, orphan_delegation));
    let accounts = base_accounts(
        &validators,
        &(orphan_pubkey, orphan_stake_account.clone()),
        &payer,
    );
    manifest.capitalization = accounts.iter().map(|(_, a)| a.lamports()).sum();
    Fixture {
        validators,
        payer,
        orphan_pubkey,
        orphan_stake_account,
        manifest,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OracleReport {
    computed: u64,
    matched: u64,
    mismatched: u64,
    computed_unreconciled: u64,
    cluster_only: u64,
    cluster_disagreements: u64,
    pending: usize,
    oldest: Option<Slot>,
    frontier: Slot,
}

fn oracle_report(harness: &bm_replay::ReplayHarness) -> OracleReport {
    let oracle = harness.oracle();
    let stats = oracle.stats();
    OracleReport {
        computed: stats.computed,
        matched: stats.matched,
        mismatched: stats.mismatched,
        computed_unreconciled: stats.computed_unreconciled,
        cluster_only: stats.cluster_only,
        cluster_disagreements: stats.cluster_disagreements,
        pending: oracle.pending(),
        oldest: oracle.oldest_unreconciled(),
        frontier: oracle.reconciled_frontier(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SlotReport {
    hash: Hash,
    protocol_block_id: Hash,
    votes: Vec<(Pubkey, Slot, Hash)>,
    oracle: OracleReport,
    accounts: BTreeMap<Pubkey, Option<AccountSharedData>>,
}

struct LegReport {
    slots: BTreeMap<Slot, SlotReport>,
    entries: BTreeMap<Slot, Vec<Entry>>,
    restored_generated_epochs: Vec<Epoch>,
}

/// Reject a duplicate through production replay on a separate scratch workspace.
/// This driver never promotes/seals/checkpoints, so the valid leg's base and
/// initialized state remain untouched, including active reward progress.
fn assert_duplicate_rejected(
    store: &Arc<bm_store::AccountsStore>,
    extract_dir: &Path,
    fixture: &Fixture,
    transaction: solana_transaction::versioned::VersionedTransaction,
    exec_threads: usize,
) {
    let parent = store.bank_slot();
    let slot = parent + 1;
    let ReplayInit {
        mut driver,
        overlay_store,
        overlay_flush,
        epoch_schedule,
        runtime_epoch_vote_stakes,
        restored_epoch_artifacts,
        epoch_stake_catalog,
        ..
    } = init_replay(store, extract_dir, &fixture.manifest, parent, 0, None).unwrap();
    attach_epoch_source(
        &mut driver,
        runtime_epoch_vote_stakes,
        &restored_epoch_artifacts,
        extract_dir,
        epoch_schedule,
        epoch_stake_catalog,
        bm_shred::SharedSlotPubkeys::default(),
    )
    .unwrap();
    let mut harness = bm_replay::ReplayHarness::new(&driver, exec_threads).unwrap();
    let before_oracle = oracle_report(&harness);
    let payer_before = store
        .get(&fixture.payer.pubkey())
        .unwrap()
        .map(crate::account_from_view);
    let checkpoint_before = store.checkpoint_slot();
    let transactions = vec![transaction];
    let entry = Entry {
        num_hashes: 1,
        hash: solana_entry::entry::next_hash(&driver.last_blockhash().unwrap(), 1, &transactions),
        transactions,
    };
    let tick = Entry::new(&entry.hash, 1, vec![]);
    let entries = vec![entry, tick];
    driver
        .begin_bank(block_metadata(
            slot,
            parent,
            driver.current_bank_id().block_id,
            &entries,
        ))
        .unwrap();
    let error = match harness.replay(slot, parent, entries, &driver) {
        Err(error) => error,
        Ok(_) => panic!("duplicate at slot {slot} must reject the bank before freeze"),
    };
    assert_eq!(
        error,
        solana_transaction::TransactionError::AlreadyProcessed.to_string()
    );
    assert!(driver.bank_hash_at(slot).is_none());
    assert_eq!(oracle_report(&harness), before_oracle);
    assert_eq!(driver.current_slot(), parent);
    assert_eq!(
        driver
            .active_scratch()
            .unwrap()
            .get(&fixture.payer.pubkey(), slot)
            .unwrap()
            .map(|entry| entry.account),
        payer_before,
        "duplicate rejection must not charge the payer even in scratch"
    );
    driver.abort_bank().unwrap();
    drop(harness);
    drop(driver);
    drop(overlay_store);
    overlay_flush.join().unwrap();
    assert_eq!(store.bank_slot(), parent);
    assert_eq!(store.checkpoint_slot(), checkpoint_before);
    assert_eq!(
        store
            .get(&fixture.payer.pubkey())
            .unwrap()
            .map(crate::account_from_view),
        payer_before
    );
}

/// One process lifetime: open the store, run the PRODUCTION init + epoch-source
/// wiring, replay `(resume, upto]` through the real feed path, then publish the
/// one clean-shutdown checkpoint.
fn run_leg(
    extract_dir: &Path,
    fixture: &Fixture,
    upto: Slot,
    reference: Option<&LegReport>,
    exec_threads: usize,
) -> LegReport {
    let store = Arc::new(
        bm_snapshot::open_store(extract_dir)
            .unwrap()
            .expect("fixture store must be reusable"),
    );
    let bank_slot = store.bank_slot();
    assert_ne!(bank_slot, 0, "fixture store must open populated");
    let duplicate = if bank_slot == SNAPSHOT_SLOT {
        snapshot_status_transaction(fixture).into()
    } else {
        // Exact slot-45 bytes from A test B's restored processed status, rather
        // than signing a new transaction or relying on an invalid block's hash.
        reference.unwrap().entries[&45]
            .iter()
            .flat_map(|entry| &entry.transactions)
            .find(|tx| tx.message.static_account_keys()[0] == fixture.payer.pubkey())
            .unwrap()
            .clone()
    };
    assert_duplicate_rejected(&store, extract_dir, fixture, duplicate, exec_threads);

    let ReplayInit {
        mut driver,
        overlay_store,
        overlay_flush,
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
        0, // read cache disabled
        None,
    )
    .unwrap();
    assert_eq!(
        total_effective_stake,
        fixture.validators.iter().map(|v| v.delegated).sum::<u64>()
    );
    let bootstrap_bridge = bm_bridge::Bridge::new();
    crate::publish_bootstrap_bank(&driver, &bootstrap_bridge).unwrap();
    let bootstrap_bank = bootstrap_bridge
        .pin_bank(bm_bridge::Commitment::Finalized)
        .unwrap()
        .bank;
    for level in [
        bm_bridge::Commitment::Processed,
        bm_bridge::Commitment::Confirmed,
        bm_bridge::Commitment::Finalized,
    ] {
        assert_eq!(
            bootstrap_bridge.pin_bank(level).unwrap().bank.identity(),
            bootstrap_bank.identity()
        );
    }
    let bootstrap_payer = bootstrap_bank
        .account(&fixture.payer.pubkey().to_bytes())
        .unwrap();
    if bank_slot > SNAPSHOT_SLOT {
        assert_eq!(
            driver.current_bank_id().block_id,
            reference.unwrap().slots[&bank_slot].protocol_block_id
        );
    } else {
        assert_eq!(driver.current_bank_id().block_id, fixture.manifest.block_id);
    }
    let restored_generated_epochs: Vec<Epoch> = restored_epoch_artifacts.keys().copied().collect();

    // The live sigverify handle the epoch source extends at each boundary —
    // production installs the same map into the shred stage at hand-off.
    let shared_slot_pubkeys = bm_shred::SharedSlotPubkeys::default();
    shared_slot_pubkeys.install(slot_pubkeys, None).unwrap();
    attach_epoch_source(
        &mut driver,
        runtime_epoch_vote_stakes,
        &restored_epoch_artifacts,
        extract_dir,
        init_epoch_schedule,
        epoch_stake_catalog.clone(),
        shared_slot_pubkeys,
    )
    .unwrap();

    let mut harness = bm_replay::ReplayHarness::new(&driver, exec_threads).unwrap();
    if bank_slot > SNAPSHOT_SLOT {
        assert_eq!(
            oracle_report(&harness),
            reference.unwrap().slots[&bank_slot].oracle,
            "restore must retain cumulative accounting and the partial tail"
        );
        assert_eq!(harness.oracle().oldest_unreconciled(), Some(bank_slot - 1));
    } else {
        assert_eq!(
            harness.oracle().stats().computed,
            1,
            "one trusted head seed"
        );
    }
    let initial_matches = harness.oracle().stats().matched;
    let (source, newborn, recipient) = birth_keys();
    if bank_slot > SNAPSHOT_SLOT {
        for key in [source.pubkey(), newborn.pubkey(), recipient] {
            assert_eq!(
                overlay_store.get(&key).unwrap().map(|entry| entry.account),
                reference.unwrap().slots[&bank_slot].accounts[&key],
                "birth state must restore before any transaction executes: {key}"
            );
        }
    }
    let mut slots = BTreeMap::new();
    let mut recorded_entries = BTreeMap::new();
    let account_keys: Vec<_> = base_accounts(
        &fixture.validators,
        &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
        &fixture.payer,
    )
    .into_iter()
    .map(|(key, _)| key)
    .chain([
        sysvar::slot_hashes::id(),
        sysvar::slot_history::id(),
        sysvar::epoch_rewards::id(),
        newborn.pubkey(),
    ])
    .collect();
    let mut boundary_distributed: Option<u64> = None;
    let mut pre_invalid_collector_leader_lamports: Option<u64> = None;
    for slot in (bank_slot + 1)..=upto {
        if driver.epoch_beyond_support(slot).is_some() {
            // Mirrors the feed's boundary branch: Ok(false) is the fail-closed
            // clean halt — inside the supported fixture it means broken state.
            let advanced = driver.advance_epoch(slot).unwrap();
            assert!(advanced, "boundary at slot {slot} must cross, not halt");
            // Computation is branch-local; shared publication waits for the
            // exact executed root below.
            let generated = epoch_schedule().get_epoch(slot) + 1;
            let generated_context = driver.execution_epoch_stakes();
            assert_eq!(generated_context.epoch(), generated);
            assert!(epoch_stake_catalog.get(generated).is_none());
            assert_eq!(generated_context.stakes().len(), fixture.validators.len());
            for validator in &fixture.validators {
                assert!(
                    generated_context
                        .stakes()
                        .contains_key(&validator.vote.pubkey()),
                    "VAT must retain BLS-present validator {}",
                    validator.vote.pubkey()
                );
            }
            // Rewards grow published stakes; SIMD-0392's rent cap may shrink
            // one by at most its over-delegation (the BOUNDARY_2 generation
            // observes the capped delegation). BOUNDARY_1's generation
            // publishes pre-distribution stakes, so its floor is exact.
            let delegation_floor = if slot == BOUNDARY_2 {
                OVER_DELEGATION
            } else {
                0
            };
            let stakes_floor =
                fixture.validators.iter().map(|v| v.delegated).sum::<u64>() - delegation_floor;
            assert!(
                generated_context.total_stake().get() >= stakes_floor,
                "VAT-retained stake may grow through distributed rewards and may shrink only \
                 by the SIMD-0392 cap: total={} expected>={stakes_floor}",
                generated_context.total_stake().get(),
            );
        }
        let parent = driver.current_slot();
        let entries = match reference {
            Some(reference) => reference.entries[&slot].clone(),
            None => build_entries(slot, fixture, &driver),
        };
        let expected_votes: Vec<_> = fixture
            .validators
            .iter()
            .enumerate()
            .filter_map(|(index, validator)| {
                let voted_slot = slot
                    - match index {
                        0 => 1,
                        1 => 2,
                        _ => 3,
                    };
                (voted_slot >= SNAPSHOT_SLOT).then(|| {
                    (
                        validator.vote.pubkey(),
                        voted_slot,
                        driver.bank_hash_at(voted_slot).unwrap(),
                    )
                })
            })
            .collect();
        assert!(!expected_votes.is_empty());
        recorded_entries.insert(slot, entries.clone());
        let metadata = block_metadata(slot, parent, driver.current_bank_id().block_id, &entries);
        driver.begin_bank(metadata).unwrap();
        let outcome = harness
            .replay(slot, parent, entries, &driver)
            .unwrap_or_else(|error| panic!("slot {slot} failed to replay: {error}"));
        let hash = outcome.computed_hash;
        let votes = outcome.votes;
        assert_eq!(
            votes, expected_votes,
            "every signed vote must execute successfully at {slot}"
        );
        // The feed's scratch-execution order: promote the private delta
        // after replay; Phase 5 root application then advances the applied
        // root before the seal (this harness has no cluster-root feed, so
        // it roots each slot as the cluster would).
        driver.promote_scratch(slot).unwrap();
        driver.set_slot(slot);
        driver.note_canonical_block(metadata, hash);
        let frozen = driver.pin_current_bank().unwrap();
        driver.advance_status_root(&frozen).unwrap();
        driver.set_applied_root(slot);
        driver.publish_rooted_epoch_artifacts(slot, hash).unwrap();
        driver.seal_slot(slot).unwrap();
        let oracle = oracle_report(&harness);
        assert_eq!(oracle.computed, slot - SNAPSHOT_SLOT + 1);
        assert_eq!(oracle.matched, slot.saturating_sub(SNAPSHOT_SLOT + 1));
        assert_eq!(oracle.mismatched, 0);
        assert_eq!(oracle.computed_unreconciled, 0);
        assert_eq!(oracle.cluster_only, 0);
        assert_eq!(
            oracle.pending, 2,
            "current head and partially attested parent"
        );
        assert_eq!(oracle.oldest, Some(slot - 1));
        assert_eq!(oracle.computed, oracle.matched + oracle.pending as u64);
        let report = SlotReport {
            hash,
            protocol_block_id: metadata.block_id,
            votes,
            oracle,
            accounts: account_keys
                .iter()
                .map(|key| {
                    (
                        *key,
                        overlay_store.get(key).unwrap().map(|entry| entry.account),
                    )
                })
                .collect(),
        };
        if slot == SNAPSHOT_SLOT + 1 {
            assert_eq!(
                report.accounts[&fixture.payer.pubkey()]
                    .as_ref()
                    .unwrap()
                    .lamports(),
                10 * SOL,
                "valid slot 41 contains no payer transfer or fee"
            );
        }
        if slot >= BIRTH_SLOT {
            let spends = if slot == BIRTH_SLOT { 1 } else { 2 };
            assert_eq!(
                report.accounts[&source.pubkey()],
                None,
                "drained source must close"
            );
            assert_eq!(
                report.accounts[&newborn.pubkey()],
                Some(account(
                    BIRTH_BALANCE - (1 + spends) * LAMPORTS_PER_SIGNATURE - spends * BIRTH_SPEND,
                    Vec::new(),
                    solana_sdk_ids::system_program::id(),
                    false,
                )),
                "newborn must fund its own dependent spends and fees"
            );
            assert_eq!(
                report.accounts[&recipient],
                Some(account(
                    SOL + spends * BIRTH_SPEND,
                    Vec::new(),
                    solana_sdk_ids::system_program::id(),
                    false
                )),
                "both dependent spends must actually execute"
            );
        } else {
            assert_eq!(report.accounts[&newborn.pubkey()], None);
        }
        if let Some(reference) = reference {
            assert_eq!(
                report, reference.slots[&slot],
                "fresh/resume divergence at {slot}"
            );
        }
        slots.insert(slot, report);

        if slot == BOUNDARY_1 {
            // The generic feature-activation write (agave bank.rs:5592-5603):
            // every pending gate account must now carry the boundary slot. Run
            // B restarts immediately after this slot seals, so the
            // post-restart hash equality against run A also proves the writes
            // are durable.
            for gate_id in pending_gate_ids() {
                let gate = overlay_store
                    .get(&gate_id)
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
                .get(&solana_sdk_ids::zk_token_proof_program::id())
                .unwrap()
                .expect("zk-token builtin account written at the boundary");
            assert_eq!(zk.account.owner(), &solana_sdk_ids::native_loader::id());
            assert!(zk.account.executable());
            assert_eq!(zk.account.data(), b"zk_token_proof_program");
            assert_eq!(zk.account.lamports(), 1);
            // Rent gate (bank.rs:5645-5650): the rent sysvar rewrites with the
            // SIMD-0437 value.
            let rent_sysvar = overlay_store
                .get(&sysvar::rent::id())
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
                    .get(&program_data_address)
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
                        .get(&agave_feature_set::upgrade_bpf_stake_program_to_v5::buffer::id())
                        .unwrap()
                        .is_none(),
                    "the source buffer must be cleared (deleted) by the upgrade"
                );
            }
            // Rewards must be ACTIVE with nonzero total and nothing yet
            // distributed — the exact state the post-boundary restart resumes.
            let sysvar_account = overlay_store
                .get(&sysvar::epoch_rewards::id())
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
                .get(&sysvar::epoch_rewards::id())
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
                .get(&below_minimum.stake_pubkey)
                .unwrap()
                .expect("below-minimum stake account present");
            assert_eq!(
                stake_account.account, below_minimum.stake_account,
                "the 0.5-SOL delegation's integer reward stays below the commission-split \
                 one-lamport floor — no payout, no credits advance, account byte-identical"
            );

            // SIMD-0392 distribution caps (agave distribution.rs:55-76): each
            // cap resolves against the account's CURRENT post-reward lamports
            // and CURRENT rent minimum — the ACTIVATED epoch rent (the fixture
            // crosses the SIMD-0437 696-lamports-per-byte gate at the same
            // boundary), never the snapshot-time Rent::default().
            let rent_sysvar = overlay_store
                .get(&sysvar::rent::id())
                .unwrap()
                .expect("rent sysvar present");
            let activated_rent: Rent = bincode::deserialize(rent_sysvar.account.data()).unwrap();
            let stake_minimum =
                |acct: &AccountSharedData| activated_rent.minimum_balance(acct.data().len());
            let deserialized_stake = |acct: &AccountSharedData| {
                let state: StakeStateV2 = bincode::deserialize(acct.data()).unwrap();
                let StakeStateV2::Stake(_meta, stake, _flags) = state else {
                    panic!("rewarded account is not delegated stake");
                };
                stake
            };

            // Over-delegated validator: payout item at the boundary, then the
            // delegation capped down from delegation+reward to
            // lamports - minimum.
            let over = fixture
                .validators
                .iter()
                .find(|v| v.delegated == 3_000 * SOL)
                .expect("over-delegated validator fixture");
            let over_acct = overlay_store
                .get(&over.stake_pubkey)
                .unwrap()
                .expect("over-delegated stake account present");
            let over_reward = over_acct.account.lamports() - over.stake_account.lamports();
            assert!(
                over_reward > 0,
                "the over-delegated validator must earn a payout"
            );
            let over_stake = deserialized_stake(&over_acct.account);
            assert_eq!(
                over_stake.delegation.stake,
                over_acct.account.lamports() - stake_minimum(&over_acct.account),
                "distribution must cap the over-delegated validator at current \
                 lamports - rent minimum"
            );
            assert!(
                over_stake.delegation.stake < over.delegated + over_reward,
                "the cap must bind below the uncapped delegation+reward"
            );

            // Orphan: adjustment-only item — zero reward (lamports
            // byte-unchanged), credits unadvanced, delegation capped at its
            // current lamports - activated rent minimum. (A mid-window credit
            // to a stake account would need a stake-program instruction; the
            // current-lamports math is agave-identical either way and is
            // separately unit-driven in bm_replay::rewards.)
            let orphan_acct = overlay_store
                .get(&fixture.orphan_pubkey)
                .unwrap()
                .expect("orphan stake account present");
            assert_eq!(
                orphan_acct.account.lamports(),
                fixture.orphan_stake_account.lamports(),
                "an adjustment-only item must not move lamports"
            );
            let orphan_stake = deserialized_stake(&orphan_acct.account);
            assert_eq!(
                orphan_stake.delegation.stake,
                orphan_acct.account.lamports() - stake_minimum(&orphan_acct.account),
                "orphan delegation must cap at the current lamports"
            );
            assert_eq!(
                orphan_stake.credits_observed, 40,
                "an adjustment-only item must not advance credits_observed"
            );

            // A normal validator: delegation advanced by its reward, uncapped.
            let normal = &fixture.validators[0];
            let normal_acct = overlay_store
                .get(&normal.stake_pubkey)
                .unwrap()
                .expect("normal stake account present");
            let normal_reward = normal_acct.account.lamports() - normal.stake_account.lamports();
            assert!(normal_reward > 0, "normal validator must earn a payout");
            let normal_stake = deserialized_stake(&normal_acct.account);
            assert_eq!(
                normal_stake.delegation.stake,
                normal.delegated + normal_reward,
                "uncapped delegation advances by exactly the reward"
            );
            assert!(
                normal_stake.delegation.stake
                    < normal_acct.account.lamports() - stake_minimum(&normal_acct.account),
                "a rent-exempt-well-funded stake must not hit the cap"
            );
        }
        if (HARD_FORK_SLOT - 1..=HARD_FORK_SLOT + 1).contains(&slot) {
            let account = overlay_store
                .get(&sysvar::last_restart_slot::id())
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
                .get(&sysvar::stake_history::id())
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
                            .get(&validator.node.pubkey())
                            .unwrap()
                            .expect("leader identity present")
                            .account
                            .lamports()
                    })
                    .sum(),
            );
        }
        if slot == LAST_SLOT {
            // CCC is deliberately NOT activated in this fixture (its
            // inflation-commission accounting is unported and fail-closed), so
            // the slot-97 fee deposit takes the LEGACY path: 50% burned, 50%
            // credited to the slot leader's identity. The fabricated V4
            // collector account is never referenced.
            let collector = overlay_store
                .get(&invalid_block_revenue_collector())
                .unwrap()
                .expect("invalid custom collector fixture present");
            assert_eq!(
                collector.account.lamports(),
                SOL,
                "the collector account must stay untouched while CCC is inactive"
            );
            let leader_lamports: u64 = fixture
                .validators
                .iter()
                .map(|validator| {
                    overlay_store
                        .get(&validator.node.pubkey())
                        .unwrap()
                        .expect("leader identity present")
                        .account
                        .lamports()
                })
                .sum();
            assert_eq!(
                Some(leader_lamports),
                pre_invalid_collector_leader_lamports.map(|pre| {
                    let vote_fees = fixture.validators.len() as u64 * 2 * LAMPORTS_PER_SIGNATURE;
                    pre - vote_fees + (vote_fees + LAMPORTS_PER_SIGNATURE) / 2
                }),
                "vote payers pay two signatures each; half of all base fees reaches the leader"
            );
        }
    }

    assert!(
        harness.oracle().stats().matched > initial_matches,
        "every generation adds matches"
    );
    driver
        .checkpoint_on_shutdown(upto, harness.shutdown_checkpoint(&driver))
        .unwrap();
    // Clean shutdown, production order: queue one final checkpoint after every
    // sealed slot, drop senders, drain the writer, then publish state.
    drop(harness);
    drop(driver);
    drop(overlay_store);
    overlay_flush.join().unwrap();
    assert_eq!(
        bootstrap_bank
            .account(&fixture.payer.pubkey().to_bytes())
            .unwrap(),
        bootstrap_payer,
        "bootstrap account pin must survive replay and flush without keeping a sender alive"
    );
    store.persist_on_shutdown().unwrap();
    for (key, expected) in &slots[&upto].accounts {
        let durable = store.get(key).unwrap().map(crate::account_from_view);
        assert_eq!(&durable, expected, "folded account must be durable: {key}");
    }
    drop(store);

    LegReport {
        slots,
        entries: recorded_entries,
        restored_generated_epochs,
    }
}

#[test]
fn replay_init_restores_dynamic_fees_and_checkpoint_state() {
    let fixture = build_fixture();
    for checkpoint in [None, Some(43)] {
        let dir = tempfile::tempdir().unwrap();
        build_store_dir(
            dir.path(),
            &base_accounts(
                &fixture.validators,
                &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
                &fixture.payer,
            ),
            &fixture,
        );
        if let Some(slot) = checkpoint {
            run_leg(dir.path(), &fixture, slot, None, 1);
        }
        let store = Arc::new(bm_snapshot::open_store(dir.path()).unwrap().unwrap());
        let slot = checkpoint.unwrap_or(SNAPSHOT_SLOT);
        assert_eq!(store.bank_slot(), slot);
        assert_eq!(store.checkpoint_slot(), checkpoint);
        let running_before = store.running_state_blob();
        for (current, target, signatures) in [
            (5000, 10_000, 20_000),
            (5000, 5000, 20_000),
            (5000, 7000, 0),
            (7000, 5000, 0),
        ] {
            let mut manifest = fixture.manifest.clone();
            manifest.lamports_per_signature = current;
            manifest.fee_rate_governor.target_lamports_per_signature = target;
            manifest.fee_rate_governor.target_signatures_per_slot = signatures;
            // Serialized min/max do not disable governor adjustment.
            assert_eq!(manifest.fee_rate_governor.min_lamports_per_signature, 5000);
            assert_eq!(manifest.fee_rate_governor.max_lamports_per_signature, 5000);
            let init = init_replay(&store, dir.path(), &manifest, slot, 0, None).unwrap();
            let saved = init.driver.shutdown_checkpoint(slot);
            let fee_blob = &saved
                .sections
                .iter()
                .find(|(name, _)| name == bm_replay::fee_governor::CHECKPOINT_SECTION)
                .unwrap()
                .1;
            let fees: bm_replay::fee_governor::FeeGovernorState =
                bincode::deserialize(fee_blob).unwrap();
            if checkpoint.is_some() {
                // A modified/stale manifest must never replace the durable governor.
                assert_eq!(
                    *fee_blob,
                    store
                        .checkpoint_section(bm_replay::fee_governor::CHECKPOINT_SECTION)
                        .unwrap()
                );
            } else {
                assert_eq!(fees.governor, manifest.restored_fee_rate_governor());
                assert_eq!(fees.signature_count, manifest.signature_count);
            }
            drop(init.driver);
            drop(init.overlay_store);
            init.overlay_flush.join().unwrap();
            assert_eq!(store.bank_slot(), slot);
            assert_eq!(store.checkpoint_slot(), checkpoint);
            assert_eq!(store.running_state_blob(), running_before);
        }
    }
}

#[test]
fn resume_tick_state_preserves_anchor_identity_and_derives_advanced_root() {
    let mut fixture = build_fixture();
    fixture.manifest.timing.tick_height -= TICKS_PER_SLOT;
    let manifest = &fixture.manifest;
    let anchor = manifest.bank_slot;
    let hashes = |slot, hash| bincode::serialize(&HashMap::from([(slot, hash)])).unwrap();
    assert_eq!(
        super::resume_tick_heights(manifest, anchor, &hashes(anchor, manifest.bank_hash)).unwrap(),
        (manifest.timing.tick_height, manifest.timing.max_tick_height)
    );
    assert!(
        super::resume_tick_heights(manifest, anchor, &hashes(anchor, Hash::new_unique()))
            .unwrap_err()
            .contains("identity")
    );
    assert!(
        super::resume_tick_heights(
            manifest,
            anchor - 1,
            &hashes(anchor - 1, Hash::new_unique())
        )
        .is_err()
    );
    // A validated advanced applied root represents a successfully completed
    // produced bank, even when several intervening slots were skipped.
    let advanced = anchor + 7;
    assert_eq!(
        super::resume_tick_heights(manifest, advanced, &hashes(advanced, Hash::new_unique()))
            .unwrap(),
        (
            (advanced + 1) * TICKS_PER_SLOT,
            (advanced + 1) * TICKS_PER_SLOT
        )
    );
    assert!(
        super::resume_tick_heights(manifest, advanced, &hashes(anchor, manifest.bank_hash))
            .is_err()
    );
    assert!(
        super::resume_tick_heights(manifest, u64::MAX, &hashes(u64::MAX, Hash::new_unique()))
            .is_err()
    );
}

#[test]
fn tick_state_survives_fresh_anchor_and_advanced_clean_resume() {
    for checkpoint in [None, Some(SNAPSHOT_SLOT), Some(SNAPSHOT_SLOT + 3)] {
        let mut fixture = build_fixture();
        let dir = tempfile::tempdir().unwrap();
        build_store_dir(
            dir.path(),
            &base_accounts(
                &fixture.validators,
                &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
                &fixture.payer,
            ),
            &fixture,
        );
        if let Some(slot) = checkpoint.filter(|slot| *slot > SNAPSHOT_SLOT) {
            run_leg(dir.path(), &fixture, slot, None, 1);
        }
        // Tick heights are not part of the bank hash. Exercise the actual
        // incomplete anchor without changing its account or bank identity.
        fixture.manifest.timing.tick_height -= TICKS_PER_SLOT;
        if checkpoint == Some(SNAPSHOT_SLOT) {
            let store = Arc::new(bm_snapshot::open_store(dir.path()).unwrap().unwrap());
            let init = init_replay(
                &store,
                dir.path(),
                &fixture.manifest,
                SNAPSHOT_SLOT,
                0,
                None,
            )
            .unwrap();
            let harness = bm_replay::ReplayHarness::new(&init.driver, 1).unwrap();
            init.driver
                .checkpoint_on_shutdown(SNAPSHOT_SLOT, harness.shutdown_checkpoint(&init.driver))
                .unwrap();
            drop(harness);
            drop(init.driver);
            drop(init.overlay_store);
            init.overlay_flush.join().unwrap();
            store.persist_on_shutdown().unwrap();
        }
        let store = Arc::new(bm_snapshot::open_store(dir.path()).unwrap().unwrap());
        let parent = checkpoint.unwrap_or(SNAPSHOT_SLOT);
        assert_eq!(store.checkpoint_slot(), checkpoint);
        let init = init_replay(&store, dir.path(), &fixture.manifest, parent, 0, None).unwrap();
        let mut harness = bm_replay::ReplayHarness::new(&init.driver, 1).unwrap();
        let entries = solana_entry::entry::create_ticks(
            TICKS_PER_SLOT,
            1,
            init.driver.last_blockhash().unwrap(),
        );
        init.driver
            .begin_bank(block_metadata(
                parent + 1,
                parent,
                init.driver.current_bank_id().block_id,
                &entries,
            ))
            .unwrap();
        let result = harness.replay(parent + 1, parent, entries, &init.driver);
        if parent == SNAPSHOT_SLOT {
            assert!(
                result
                    .err()
                    .expect("incomplete anchor must reject short child")
                    .contains("too few ticks")
            );
        } else {
            assert!(result.is_ok());
        }
        drop(harness);
        drop(init.driver);
        drop(init.overlay_store);
        init.overlay_flush.join().unwrap();
    }
}

#[test]
fn replay_init_refuses_missing_live_stake_capture_before_execution() {
    let fixture = build_fixture();
    let dir = tempfile::tempdir().unwrap();
    build_store_dir(
        dir.path(),
        &base_accounts(
            &fixture.validators,
            &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
            &fixture.payer,
        ),
        &fixture,
    );
    // Reproduce a genuine pre-capture store, not a lost sidecar with a marker.
    std::fs::remove_file(dir.path().join("db/stake-capture.bin")).unwrap();
    std::fs::remove_file(dir.path().join("db/stake-capture.capable")).unwrap();
    let store = Arc::new(bm_snapshot::open_store(dir.path()).unwrap().unwrap());
    match init_replay(
        &store,
        dir.path(),
        &fixture.manifest,
        SNAPSHOT_SLOT,
        0,
        None,
    ) {
        Err(error) => assert!(
            error.to_string().contains("live stake cache is required"),
            "unexpected startup refusal: {error}"
        ),
        Ok(init) => {
            drop(init.driver);
            drop(init.overlay_store);
            init.overlay_flush.join().unwrap();
            panic!("replay must not start without bank-local vote statistics");
        }
    }
    assert_eq!(store.bank_slot(), SNAPSHOT_SLOT);
    assert_eq!(store.checkpoint_slot(), None);
    assert!(!dir.path().join("db/delta/dirty").exists());
}

#[test]
fn integrated_boundary_replay_restart_is_deterministic() {
    boundary_replay_restart_with_governor(false);
}

#[test]
fn dynamic_fee_governor_boundary_replay_restart_is_deterministic() {
    boundary_replay_restart_with_governor(true);
}

fn boundary_replay_restart_with_governor(dynamic: bool) {
    let mut fixture = build_fixture();
    if dynamic {
        // Low target exercises adjustment with the fixture's real vote/transfer
        // signatures, including epoch transitions and multiple clean reopens.
        fixture
            .manifest
            .fee_rate_governor
            .target_lamports_per_signature = 10_000;
        fixture
            .manifest
            .fee_rate_governor
            .target_signatures_per_slot = 1;
    }

    // Run A: straight through both boundaries, one process lifetime.
    let dir_a = tempfile::tempdir().unwrap();
    build_store_dir(
        dir_a.path(),
        &base_accounts(
            &fixture.validators,
            &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
            &fixture.payer,
        ),
        &fixture,
    );
    let run_a = run_leg(dir_a.path(), &fixture, LAST_SLOT, None, 1);
    assert_eq!(run_a.slots.len() as u64, LAST_SLOT - SNAPSHOT_SLOT);
    assert!(run_a.restored_generated_epochs.is_empty());

    // Run B: identical fixture, restarted after the boundary slot (rewards
    // Active) and mid-epoch (rewards Inactive).
    let dir_b = tempfile::tempdir().unwrap();
    build_store_dir(
        dir_b.path(),
        &base_accounts(
            &fixture.validators,
            &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
            &fixture.payer,
        ),
        &fixture,
    );
    let mut run_b = BTreeMap::new();
    let mut from = SNAPSHOT_SLOT;
    for stop in RESTARTS.iter().copied().chain([LAST_SLOT]) {
        let report = run_leg(dir_b.path(), &fixture, stop, Some(&run_a), 2);
        assert_eq!(report.slots.keys().next().copied(), Some(from + 1));
        if from > SNAPSHOT_SLOT {
            assert_eq!(report.restored_generated_epochs, vec![3]);
        }
        for (slot, entries) in &report.entries {
            assert_eq!(
                entries, &run_a.entries[slot],
                "identical signed input stream"
            );
        }
        run_b.extend(report.slots);
        from = stop;
    }

    assert_eq!(
        run_a.slots, run_b,
        "hashes, successful votes, oracle state, and account bytes"
    );

    // The durable end state carries the epoch machinery a further restart
    // needs: the resume checkpoint at the last slot with the stake-cache and
    // epoch-artifact sections, and content-addressed artifacts for BOTH
    // generated leader-schedule epochs (3 and 4).
    for dir in [dir_a.path(), dir_b.path()] {
        let store = bm_snapshot::open_store(dir)
            .unwrap()
            .expect("clean fixture checkpoint must be reusable");
        assert_eq!(store.bank_slot(), LAST_SLOT);
        assert_eq!(store.checkpoint_slot(), Some(LAST_SLOT));
        let fees: bm_replay::fee_governor::FeeGovernorState = bincode::deserialize(
            &store
                .checkpoint_section(bm_replay::fee_governor::CHECKPOINT_SECTION)
                .unwrap(),
        )
        .unwrap();
        if dynamic {
            assert!(fees.governor.lamports_per_signature > 5000);
            assert_eq!(fees.governor.target_signatures_per_slot, 1);
        }
        assert!(
            store
                .checkpoint_section(bm_replay::STAKES_CHECKPOINT_SECTION)
                .is_some(),
            "checkpoint must carry the stake-cache section"
        );
        assert!(
            store
                .checkpoint_section(bm_replay::EPOCH_SOURCE_CHECKPOINT_SECTION)
                .is_some(),
            "checkpoint must carry the epoch-artifact refs"
        );
        let artifacts: Vec<String> = std::fs::read_dir(dir.join("db/meta/epoch-artifacts"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        for epoch in [3u64, 4] {
            assert!(
                artifacts
                    .iter()
                    .any(|name| name.starts_with(&format!("{epoch}-"))),
                "generated epoch {epoch} artifact file must exist (have {artifacts:?})"
            );
        }
    }
}

#[test]
fn replay_init_requires_exact_root_status_identity_ages_and_slot_history() {
    let fixture = build_fixture();
    for case in 0..9 {
        let dir = tempfile::tempdir().unwrap();
        build_store_dir(
            dir.path(),
            &base_accounts(
                &fixture.validators,
                &(fixture.orphan_pubkey, fixture.orphan_stake_account.clone()),
                &fixture.payer,
            ),
            &fixture,
        );
        let report = run_leg(dir.path(), &fixture, 43, None, 1);
        let store = Arc::new(bm_snapshot::open_store(dir.path()).unwrap().unwrap());
        let names = [
            bm_replay::STAKES_CHECKPOINT_SECTION,
            bm_replay::EPOCH_SOURCE_CHECKPOINT_SECTION,
            bm_replay::INFLATION_CHECKPOINT_SECTION,
            bm_replay::fee_governor::CHECKPOINT_SECTION,
            bm_replay::APPLIED_ROOT_CHECKPOINT_SECTION,
            bm_replay::driver::EXECUTED_ROOT_CHECKPOINT_SECTION,
            bm_replay::driver::BLOCKHASH_AGES_CHECKPOINT_SECTION,
            bm_replay::status_cache::STATUS_CACHE_CHECKPOINT_SECTION,
            "bankhash_oracle_v1",
        ];
        let sections: Vec<_> = names
            .into_iter()
            .filter_map(|name| {
                store
                    .checkpoint_section(name)
                    .map(|bytes| (name.to_string(), bytes))
            })
            .collect();
        let mut checkpoint = bm_store::Checkpoint {
            lt_hash: store.lt_hash_blob().unwrap(),
            bank_hashes: store.bank_hashes_blob().unwrap(),
            recent_blockhashes: store.recent_blockhashes_blob().unwrap(),
            running_state: store.running_state_blob().unwrap(),
            sections,
        };
        let expected = match case {
            0..=2 => {
                let name = [
                    bm_replay::status_cache::STATUS_CACHE_CHECKPOINT_SECTION,
                    bm_replay::driver::EXECUTED_ROOT_CHECKPOINT_SECTION,
                    bm_replay::driver::BLOCKHASH_AGES_CHECKPOINT_SECTION,
                ][case];
                checkpoint.sections.retain(|(key, _)| key != name);
                name
            }
            3 => {
                let bytes = &mut checkpoint
                    .sections
                    .iter_mut()
                    .find(|(name, _)| name == bm_replay::driver::EXECUTED_ROOT_CHECKPOINT_SECTION)
                    .unwrap()
                    .1;
                let mut root: bm_replay::driver::ExecutedRoot =
                    bincode::deserialize(bytes).unwrap();
                assert_eq!(root.id.block_id, report.slots[&43].protocol_block_id);
                root.id.block_id = fixture.manifest.block_id;
                *bytes = bincode::serialize(&root).unwrap();
                "identity"
            }
            4 => {
                checkpoint
                    .sections
                    .iter_mut()
                    .find(|(name, _)| {
                        name == bm_replay::status_cache::STATUS_CACHE_CHECKPOINT_SECTION
                    })
                    .unwrap()
                    .1
                    .push(1);
                "status-cache"
            }
            5 => "SlotHistory",
            6 => {
                checkpoint
                    .sections
                    .retain(|(key, _)| key != bm_replay::fee_governor::CHECKPOINT_SECTION);
                "fee_governor_v1"
            }
            _ => {
                let bytes = &mut checkpoint
                    .sections
                    .iter_mut()
                    .find(|(name, _)| name == bm_replay::fee_governor::CHECKPOINT_SECTION)
                    .unwrap()
                    .1;
                if case == 7 {
                    bytes.truncate(1);
                } else {
                    bytes.push(1);
                }
                "corrupt fee_governor_v1"
            }
        };
        let mut wrong_history = bm_replay::driver::SlotHistory::default();
        for slot in 1..=42 {
            wrong_history.add(slot);
        }
        let history_data = bincode::serialize(&wrong_history).unwrap();
        let writes = if case == 5 {
            vec![bm_store::AccountWrite {
                pubkey: sysvar::slot_history::id(),
                lamports: Rent::default().minimum_balance(history_data.len()),
                rent_epoch: u64::MAX,
                owner: sysvar::id(),
                executable: false,
                data: &history_data,
            }]
        } else {
            vec![]
        };
        store
            .commit_slot(43, &writes, &[], Some(&checkpoint))
            .unwrap();
        match init_replay(&store, dir.path(), &fixture.manifest, 43, 0, None) {
            Err(error) => assert!(error.to_string().contains(expected), "case {case}: {error}"),
            Ok(init) => {
                drop(init.driver);
                drop(init.overlay_store);
                init.overlay_flush.join().unwrap();
                panic!("accepted invalid status/root fixture {case}");
            }
        }
    }
}
