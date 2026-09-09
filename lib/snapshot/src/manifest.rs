use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow};
use bincode::Options;
use serde::Deserialize;
use solana_account::AccountSharedData;
use solana_clock::{Epoch, MAX_PROCESSING_AGE, Slot, UnixTimestamp};
use solana_hash::Hash;
use solana_lattice_hash::lt_hash::LtHash;
use solana_pubkey::Pubkey;
use solana_stake_interface::{
    stake_history::{StakeHistory, StakeHistoryEntry},
    state::Delegation,
};

const LT_HASH_ELEMENTS: usize = LtHash::NUM_ELEMENTS;

#[derive(Clone, Debug)]
pub struct ManifestSeed {
    pub manifest_slot: Slot,
    pub bank_slot: Slot,
    pub bank_hash: Hash,
    /// Protocol block identity from trailing ExtraFields, NOT the bank hash,
    /// snapshot filename hash, or the last transaction blockhash.
    pub block_id: Hash,
    pub parent_hash: Hash,
    pub parent_slot: Slot,
    /// Sorted `(slot, registration_count)` entries from Agave's serialized
    /// `HardForks`. Replay preserves both fields: the slot drives
    /// LastRestartSlot and the count is mixed into the bank hash.
    pub hard_forks: Vec<(Slot, usize)>,
    pub accounts_lt_hash: AccountsLtHashSeed,
    pub lamports_per_signature: u64,
    pub blockhash_queue: BlockhashQueueSeed,
    pub fee_rate_governor: FeeRateGovernorSeed,
    pub timing: TimingSeed,
    pub epoch_schedule: EpochScheduleSeed,
    pub inflation: InflationSeed,
    pub bank_hash_stats: BankHashStatsSeed,
    pub capitalization: u64,
    pub transaction_count: u64,
    pub signature_count: u64,
    pub accounts_data_len: u64,
    pub leader_id: Pubkey,
    pub is_delta: bool,
    /// Frozen per-epoch vote-account stakes from the bank manifest, keyed by
    /// epoch. Each entry is `(vote_pubkey, stake, vote_account)` — the exact
    /// distribution the cluster used to compute that epoch's leader schedule.
    /// Rebuilding the schedule from *live* accounts produces a different shuffle
    /// (every shred then fails sigverify), so consumers must use this.
    pub epoch_vote_stakes: HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
    /// Frozen per-epoch `vote_pubkey → authorized voter` from the same
    /// `versioned_epoch_stakes` entries (agave `EpochStakes::epoch_authorized_voters`).
    /// The gossip vote listener verifies each vote tx was signed by the epoch's
    /// authorized voter before it may weight fork choice — the same check agave's
    /// `ClusterInfoVoteListener::filter_verified_votes` performs
    /// (`core/src/cluster_info_vote_listener.rs:548-555`).
    pub epoch_authorized_voters: HashMap<Epoch, HashMap<Pubkey, Pubkey>>,
    /// Mutable live stake cache at the snapshot bank. Unlike frozen
    /// `versioned_epoch_stakes`, this carries every live delegation plus the
    /// current StakeHistory and is the seed Agave restores before replay.
    pub live_stakes: LiveStakesSeed,
}

#[derive(Clone, Debug)]
pub struct LiveStakesSeed {
    pub vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    pub stake_delegations: Vec<(Pubkey, Delegation)>,
    pub unused: u64,
    pub epoch: Epoch,
    pub stake_history: StakeHistory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountsLtHashSeed(pub [u16; LT_HASH_ELEMENTS]);

impl ManifestSeed {
    /// Admit only the static fee regime implemented by bm. At Agave 2299355,
    /// Bank derives each child's governor with solana-fee-calculator 3.2.2
    /// `new_derived`: even disabled adjustment adopts the target fee. Serialized
    /// min/max are overwritten; burn_percent does not affect this derivation.
    /// Ordinary transaction fees use FeeStructure, while blockhash registration
    /// and nonce fees use the governor. This is not dynamic-governor support.
    pub fn validate_supported_fees(&self) -> Result<()> {
        let governor = &self.fee_rate_governor;
        anyhow::ensure!(
            self.lamports_per_signature == 5000
                && governor.target_signatures_per_slot == 0
                && governor.target_lamports_per_signature == 5000,
            "unsupported manifest fees: lamports_per_signature={}, \
             target_signatures_per_slot={}, target_lamports_per_signature={}; \
             bm requires current=5000, target_signatures_per_slot=0, target=5000 \
             (static blockhash/nonce fees; dynamic governor unsupported)",
            self.lamports_per_signature,
            governor.target_signatures_per_slot,
            governor.target_lamports_per_signature,
        );
        Ok(())
    }

    /// The snapshot-archive identity hash of this bank: the checksum of its
    /// accounts lt-hash. Pinned verbatim from agave `Bank::get_snapshot_hash`
    /// (`SnapshotHash::new(self.accounts_lt_hash.lock().unwrap().0.checksum())`,
    /// runtime/src/bank.rs) — the base58 hash in a
    /// `snapshot-<slot>-<hash>.tar.zst` / `incremental-snapshot-...` filename
    /// decodes to exactly this value, so bootstrap binds a streamed archive's
    /// bytes to its name by comparing against it.
    pub fn snapshot_hash(&self) -> Hash {
        Hash::new_from_array(LtHash(self.accounts_lt_hash.0).checksum().0)
    }
}

#[derive(Clone, Debug)]
pub struct BlockhashQueueSeed {
    pub last_hash_index: u64,
    pub last_hash: Option<Hash>,
    pub hashes: Vec<BlockhashEntrySeed>,
    pub max_age: usize,
}

#[derive(Clone, Debug)]
pub struct BlockhashEntrySeed {
    pub hash: Hash,
    pub lamports_per_signature: u64,
    pub hash_index: u64,
    pub timestamp: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FeeRateGovernorSeed {
    pub target_lamports_per_signature: u64,
    pub target_signatures_per_slot: u64,
    pub min_lamports_per_signature: u64,
    pub max_lamports_per_signature: u64,
    pub burn_percent: u8,
}

#[derive(Clone, Debug)]
pub struct TimingSeed {
    pub tick_height: u64,
    pub max_tick_height: u64,
    pub hashes_per_tick: Option<u64>,
    pub ticks_per_slot: u64,
    pub ns_per_slot: u128,
    pub genesis_creation_time: UnixTimestamp,
    pub slots_per_year: f64,
    pub block_height: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct EpochScheduleSeed {
    pub slots_per_epoch: u64,
    pub leader_schedule_slot_offset: u64,
    pub warmup: bool,
    pub first_normal_epoch: u64,
    pub first_normal_slot: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct InflationSeed {
    pub initial: f64,
    pub terminal: f64,
    pub taper: f64,
    pub foundation: f64,
    pub foundation_term: f64,
    pub _unused: f64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct BankHashStatsSeed {
    pub num_updated_accounts: u64,
    pub num_removed_accounts: u64,
    pub num_lamports_stored: u64,
    pub total_data_len: u64,
    pub num_executable_accounts: u64,
}

pub fn parse_manifest_bytes(manifest_slot: Slot, bytes: &[u8]) -> Result<ManifestSeed> {
    let (bank, accounts_db, extra): (SnapshotBank, SnapshotAccountsDbFields, SnapshotExtraFields) =
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(bytes.len() as u64)
            .reject_trailing_bytes()
            .deserialize(bytes)?;

    let SnapshotAccountsDbFields(
        _storage,
        _write_version,
        accounts_db_slot,
        bank_hash_info,
        _historical_roots,
        _historical_roots_with_hash,
    ) = accounts_db;

    anyhow::ensure!(
        bank.slot == manifest_slot,
        "manifest path slot {manifest_slot} does not match bank slot {}",
        bank.slot
    );
    anyhow::ensure!(
        accounts_db_slot == bank.slot,
        "accounts-db slot {accounts_db_slot} does not match bank slot {}",
        bank.slot
    );
    anyhow::ensure!(
        bank.unused_epoch_stakes.is_empty(),
        "legacy epoch stakes field is unexpectedly populated"
    );

    let SnapshotExtraFields {
        lamports_per_signature,
        accounts_lt_hash,
        versioned_epoch_stakes,
        block_id,
        ..
    } = extra;

    let accounts_lt_hash =
        accounts_lt_hash.ok_or_else(|| anyhow!("manifest missing accounts_lt_hash"))?;
    let block_id = block_id
        .ok_or_else(|| anyhow!("manifest missing protocol block_id; fresh snapshot required"))?;
    let blockhash_queue: BlockhashQueueSeed = bank.blockhash_queue.into();
    blockhash_queue
        .valid_window(MAX_PROCESSING_AGE)
        .context("invalid manifest blockhash_queue")?;

    // Snapshot HardForks is an internal sorted map serialized as a vector.
    // Preserve it verbatim; replay reconstructs registrations (including the
    // count at each slot) for LastRestartSlot + bank-hash mixing.
    anyhow::ensure!(
        bank.hard_forks
            .hard_forks
            .iter()
            .all(|(_, count)| *count > 0),
        "manifest hard-fork registration count must be nonzero"
    );
    anyhow::ensure!(
        bank.hard_forks
            .hard_forks
            .windows(2)
            .all(|pair| pair[0].0 < pair[1].0),
        "manifest hard-fork registrations must be strictly slot-sorted"
    );
    let mut epoch_vote_stakes = HashMap::new();
    let mut epoch_authorized_voters = HashMap::new();
    for (epoch, versioned) in versioned_epoch_stakes {
        let SnapshotVersionedEpochStakes::Current {
            stakes,
            epoch_authorized_voters: authorized_voters,
            ..
        } = versioned;
        let retained = retain_valid_vote_accounts(stakes.vote_accounts.vote_accounts, Some(epoch))?;
        let votes: Vec<(Pubkey, u64, AccountSharedData)> = retained
            .into_iter()
            .map(|(vote_pubkey, (stake, account))| (vote_pubkey, stake, account))
            .collect();
        epoch_vote_stakes.insert(epoch, votes);
        epoch_authorized_voters.insert(epoch, authorized_voters);
    }

    let live_stakes = LiveStakesSeed {
        vote_accounts: retain_valid_vote_accounts(bank.stakes.vote_accounts.vote_accounts, None)?,
        stake_delegations: bank
            .stakes
            .stake_delegations
            .into_iter()
            .map(|(pubkey, delegation)| (pubkey, delegation.into()))
            .collect(),
        unused: bank.stakes.unused,
        epoch: bank.stakes.epoch,
        stake_history: bank.stakes.stake_history.into(),
    };

    let seed = ManifestSeed {
        manifest_slot,
        bank_slot: bank.slot,
        bank_hash: bank.hash,
        block_id,
        parent_hash: bank.parent_hash,
        parent_slot: bank.parent_slot,
        hard_forks: bank.hard_forks.hard_forks,
        accounts_lt_hash,
        lamports_per_signature,
        blockhash_queue,
        fee_rate_governor: bank.fee_rate_governor,
        timing: TimingSeed {
            tick_height: bank.tick_height,
            max_tick_height: bank.max_tick_height,
            hashes_per_tick: bank.hashes_per_tick,
            ticks_per_slot: bank.ticks_per_slot,
            ns_per_slot: bank.ns_per_slot,
            genesis_creation_time: bank.genesis_creation_time,
            slots_per_year: bank.slots_per_year,
            block_height: bank.block_height,
        },
        epoch_schedule: bank.epoch_schedule,
        inflation: bank.inflation,
        bank_hash_stats: bank_hash_info.stats,
        capitalization: bank.capitalization,
        transaction_count: bank.transaction_count,
        signature_count: bank.signature_count,
        accounts_data_len: bank.accounts_data_len,
        leader_id: bank.leader_id,
        is_delta: bank.is_delta,
        epoch_vote_stakes,
        epoch_authorized_voters,
        live_stakes,
    };
    seed.validate_supported_fees()?;
    Ok(seed)
}

/// Agave's snapshot `VoteAccounts` deserializer DROPS entries whose account
/// fails `VoteAccount::try_from` with a warning instead of erroring
/// (`deserialize_accounts_hash_map`, vote/src/vote_account.rs:504-549 — a
/// compatibility shim for pre-PR#2659 snapshots that could carry invalid vote
/// accounts). It covers both the live bank stakes (serde_stakes.rs:189-190)
/// and every frozen `versioned_epoch_stakes` entry (epoch_stakes.rs:414-415),
/// so bm reproduces the drop at its single manifest-parse boundary and every
/// downstream `try_from` stays a hard internal invariant.
///
/// One divergence agave tolerates that bm cannot: agave's frozen epoch
/// `total_stake` is a SERIALIZED field carried verbatim, so a dropped
/// positive-stake entry still weights agave's 52% denominators, while bm
/// recomputes totals from surviving entries. Dropping positive stake would
/// therefore silently shift every confirmation threshold — refuse loud instead
/// (fidelity discipline). Zero-stake invalid entries (the plausible real-world
/// case) drop exactly like agave, weight- and hash-neutral. The LIVE map has
/// no serialized total (all stake weight derives from delegations), so its
/// drops are unconditionally faithful; `frozen_epoch` is `None` there.
fn retain_valid_vote_accounts(
    vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    frozen_epoch: Option<Epoch>,
) -> Result<HashMap<Pubkey, (u64, AccountSharedData)>> {
    let mut retained = HashMap::with_capacity(vote_accounts.len());
    let mut dropped = 0u64;
    let mut dropped_stake = 0u64;
    for (pubkey, (stake, account)) in vote_accounts {
        match solana_vote::vote_account::VoteAccount::try_from(account) {
            Ok(vote_account) => {
                // Keep the raw account (downstream consumers re-parse); the
                // conversion existing is the retention criterion, exactly
                // agave's.
                retained.insert(pubkey, (stake, vote_account.account().clone()));
            }
            Err(error) => {
                tracing::warn!(%pubkey, stake, ?frozen_epoch, "failed to deserialize vote account: {error}");
                dropped += 1;
                dropped_stake = dropped_stake.saturating_add(stake);
            }
        }
    }
    if let Some(epoch) = frozen_epoch
        && dropped_stake > 0
    {
        anyhow::bail!(
            "frozen epoch {epoch} stakes drop {dropped} invalid vote account(s) carrying \
             {dropped_stake} stake — agave keeps that weight in its serialized epoch total \
             while bm recomputes totals from surviving entries, which would silently shift \
             the 52% confirmation denominators; refusing the manifest"
        );
    }
    if dropped > 0 {
        tracing::warn!(
            dropped,
            dropped_stake,
            ?frozen_epoch,
            "dropped invalid snapshot vote accounts (agave deserialize_accounts_hash_map parity)",
        );
    }
    Ok(retained)
}

pub(crate) fn parse_manifest_path(path: &Path) -> Option<Slot> {
    let mut comps = path.components();
    if comps.next()?.as_os_str() != "snapshots" {
        return None;
    }
    let slot = comps.next()?.as_os_str().to_str()?.parse::<Slot>().ok()?;
    if comps.next()?.as_os_str().to_str()?.parse::<Slot>().ok()? != slot {
        return None;
    }
    if comps.next().is_some() {
        return None;
    }
    Some(slot)
}

impl BlockhashQueueSeed {
    /// The blockhash-validity window agave's transaction-age check uses: every
    /// queued hash with `age = last_hash_index - hash_index <= max_age`, ordered
    /// newest-first (age 0 == `last_hash`).
    ///
    /// `max_age` is the TRANSACTION-recency bound (`MAX_PROCESSING_AGE`, 150 →
    /// 151 hashes), NOT the queue's own retention `max_age` (300 → it physically
    /// holds 301 hashes). agave validates txs against the queue with
    /// `MAX_PROCESSING_AGE`, so only the newest 151 are valid. This is the real
    /// window — the deprecated recent_blockhashes sysvar exposes only the newest
    /// 150, missing the oldest valid (age-150) hash.
    pub fn valid_window(&self, max_age: usize) -> Result<Vec<Hash>> {
        let last_hash = self
            .last_hash
            .ok_or_else(|| anyhow!("blockhash queue has no last_hash"))?;
        let last_entry = self
            .hashes
            .iter()
            .find(|entry| entry.hash == last_hash)
            .ok_or_else(|| anyhow!("blockhash queue last_hash is absent from hashes"))?;
        anyhow::ensure!(
            last_entry.hash_index == self.last_hash_index,
            "blockhash queue last_hash index {} does not match last_hash_index {}",
            last_entry.hash_index,
            self.last_hash_index,
        );
        if let Some(entry) = self
            .hashes
            .iter()
            .find(|entry| entry.hash_index > self.last_hash_index)
        {
            anyhow::bail!(
                "blockhash queue entry {} has future index {} above last_hash_index {}",
                entry.hash,
                entry.hash_index,
                self.last_hash_index,
            );
        }

        let max_age = u64::try_from(max_age).context("blockhash max age does not fit u64")?;
        let mut entries: Vec<&BlockhashEntrySeed> = self
            .hashes
            .iter()
            .filter(|entry| self.last_hash_index - entry.hash_index <= max_age)
            .collect();
        // Newest-first: highest hash_index (age 0) at the front.
        entries.sort_by(|a, b| {
            b.hash_index.cmp(&a.hash_index).then_with(|| {
                match (a.hash == last_hash, b.hash == last_hash) {
                    (true, false) => std::cmp::Ordering::Less,
                    (false, true) => std::cmp::Ordering::Greater,
                    _ => std::cmp::Ordering::Equal,
                }
            })
        });
        let window: Vec<Hash> = entries.into_iter().map(|entry| entry.hash).collect();
        anyhow::ensure!(
            !window.is_empty(),
            "blockhash queue produced an empty validity window"
        );
        anyhow::ensure!(
            window.first() == Some(&last_hash),
            "blockhash queue validity window does not start with last_hash"
        );
        Ok(window)
    }
}

impl From<SnapshotBlockhashQueue> for BlockhashQueueSeed {
    fn from(queue: SnapshotBlockhashQueue) -> Self {
        let mut hashes: Vec<BlockhashEntrySeed> = queue
            .hashes
            .into_iter()
            .map(|(hash, info)| BlockhashEntrySeed {
                hash,
                lamports_per_signature: info.fee_calculator.lamports_per_signature,
                hash_index: info.hash_index,
                timestamp: info.timestamp,
            })
            .collect();
        hashes.sort_unstable_by_key(|entry| entry.hash_index);
        Self {
            last_hash_index: queue.last_hash_index,
            last_hash: queue.last_hash,
            hashes,
            max_age: queue.max_age,
        }
    }
}

impl<'de> Deserialize<'de> for AccountsLtHashSeed {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = AccountsLtHashSeed;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(formatter, "{LT_HASH_ELEMENTS} u16 lt-hash elements")
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut values = [0u16; LT_HASH_ELEMENTS];
                for (i, value) in values.iter_mut().enumerate() {
                    *value = seq
                        .next_element()?
                        .ok_or_else(|| serde::de::Error::invalid_length(i, &self))?;
                }
                Ok(AccountsLtHashSeed(values))
            }
        }

        deserializer.deserialize_tuple(LT_HASH_ELEMENTS, Visitor)
    }
}

// The `Snapshot*` types below mirror agave's serialized bank-manifest layout
// field-for-field. bincode is positional, so every field must be present in
// order even when bm never reads it — the unread fields are layout padding, not
// deletable dead code (hence the `#[allow(dead_code)]` on each).
#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotBank {
    blockhash_queue: SnapshotBlockhashQueue,
    _unused_ancestors: HashMap<Slot, usize>,
    hash: Hash,
    parent_hash: Hash,
    parent_slot: Slot,
    hard_forks: SnapshotHardForks,
    transaction_count: u64,
    tick_height: u64,
    signature_count: u64,
    capitalization: u64,
    max_tick_height: u64,
    hashes_per_tick: Option<u64>,
    ticks_per_slot: u64,
    ns_per_slot: u128,
    genesis_creation_time: UnixTimestamp,
    slots_per_year: f64,
    accounts_data_len: u64,
    slot: Slot,
    _unused_epoch: Epoch,
    block_height: u64,
    leader_id: Pubkey,
    _unused_collector_fees: u64,
    _unused_fee_calculator: u64,
    fee_rate_governor: FeeRateGovernorSeed,
    _unused_collected_rent: u64,
    _unused_rent_collector: SnapshotRentCollector,
    epoch_schedule: EpochScheduleSeed,
    inflation: InflationSeed,
    stakes: SnapshotStakes<SnapshotDelegation>,
    _unused_accounts: SnapshotUnusedAccounts,
    unused_epoch_stakes: HashMap<Epoch, ()>,
    is_delta: bool,
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotBlockhashQueue {
    last_hash_index: u64,
    last_hash: Option<Hash>,
    hashes: HashMap<Hash, SnapshotHashInfo>,
    max_age: usize,
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotHashInfo {
    fee_calculator: SnapshotFeeCalculator,
    hash_index: u64,
    timestamp: u64,
}

#[derive(Deserialize)]
struct SnapshotFeeCalculator {
    lamports_per_signature: u64,
}

#[derive(Deserialize)]
struct SnapshotHardForks {
    hard_forks: Vec<(u64, usize)>,
}

#[derive(Deserialize)]
struct SnapshotRentCollector {
    _epoch: Epoch,
    _epoch_schedule: EpochScheduleSeed,
    _slots_per_year: f64,
    _rent: SnapshotRent,
}

#[derive(Deserialize)]
struct SnapshotRent {
    _lamports_per_byte_year: u64,
    _exemption_threshold: f64,
    _burn_percent: u8,
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotStakes<T> {
    vote_accounts: SnapshotVoteAccounts,
    stake_delegations: Vec<(Pubkey, T)>,
    unused: u64,
    epoch: Epoch,
    stake_history: SnapshotStakeHistory,
}

#[derive(Deserialize)]
struct SnapshotVoteAccounts {
    vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
}

#[derive(Deserialize)]
#[allow(dead_code)]
struct SnapshotStakeHistory(Vec<(Epoch, SnapshotStakeHistoryEntry)>);

#[derive(Deserialize)]
struct SnapshotStakeHistoryEntry {
    effective: u64,
    activating: u64,
    deactivating: u64,
}

impl From<SnapshotStakeHistory> for StakeHistory {
    fn from(snapshot: SnapshotStakeHistory) -> Self {
        let mut history = StakeHistory::default();
        for (epoch, entry) in snapshot.0 {
            history.add(
                epoch,
                StakeHistoryEntry {
                    effective: entry.effective,
                    activating: entry.activating,
                    deactivating: entry.deactivating,
                },
            );
        }
        history
    }
}

#[derive(Deserialize)]
struct SnapshotDelegation {
    voter_pubkey: Pubkey,
    stake: u64,
    activation_epoch: Epoch,
    deactivation_epoch: Epoch,
    warmup_cooldown_rate: f64,
}

impl From<SnapshotDelegation> for Delegation {
    fn from(snapshot: SnapshotDelegation) -> Self {
        Self {
            voter_pubkey: snapshot.voter_pubkey,
            stake: snapshot.stake,
            activation_epoch: snapshot.activation_epoch,
            deactivation_epoch: snapshot.deactivation_epoch,
            // 4.3 retired the float but retained these bytes for layout and
            // serialization compatibility with existing snapshot manifests.
            _reserved: snapshot.warmup_cooldown_rate.to_le_bytes(),
        }
    }
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotStake {
    delegation: SnapshotDelegation,
    credits_observed: u64,
}

#[derive(Deserialize)]
struct SnapshotUnusedAccounts {
    _unused1: HashSet<Pubkey>,
    _unused2: HashSet<Pubkey>,
    _unused3: HashMap<Pubkey, u64>,
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotAccountsDbFields(
    Vec<(Slot, Vec<SnapshotStorageEntry>)>,
    u64,
    Slot,
    SnapshotBankHashInfo,
    Vec<Slot>,
    Vec<(Slot, Hash)>,
);

#[derive(Deserialize)]
struct SnapshotStorageEntry {
    _id: usize,
    _accounts_current_len: usize,
}

#[derive(Deserialize)]
struct SnapshotBankHashInfo {
    _unused_accounts_delta_hash: [u8; 32],
    _unused_accounts_hash: [u8; 32],
    stats: BankHashStatsSeed,
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct SnapshotExtraFields {
    lamports_per_signature: u64,
    _unused_incremental_snapshot_persistence: Option<SnapshotUnusedIncrementalSnapshotPersistence>,
    _unused_epoch_accounts_hash: Option<Hash>,
    versioned_epoch_stakes: Vec<(u64, SnapshotVersionedEpochStakes)>,
    accounts_lt_hash: Option<AccountsLtHashSeed>,
    // Agave 3e516432 runtime/src/serde_snapshot.rs ExtraFields, after lt-hash.
    // Deliberately no default_on_eof: replay cannot invent a legacy identity.
    block_id: Option<Hash>,
}

#[derive(Deserialize)]
struct SnapshotUnusedIncrementalSnapshotPersistence {
    _full_slot: u64,
    _full_hash: [u8; 32],
    _full_capitalization: u64,
    _incremental_hash: [u8; 32],
    _incremental_capitalization: u64,
}

#[allow(dead_code)]
#[derive(Deserialize)]
enum SnapshotVersionedEpochStakes {
    Current {
        stakes: SnapshotStakes<SnapshotStake>,
        total_stake: u64,
        node_id_to_vote_accounts: HashMap<Pubkey, SnapshotNodeVoteAccounts>,
        epoch_authorized_voters: HashMap<Pubkey, Pubkey>,
    },
}

#[derive(Deserialize)]
struct SnapshotNodeVoteAccounts {
    _vote_accounts: Vec<Pubkey>,
    _total_stake: u64,
}

/// Small independent positional fixture, following pinned serde_snapshot.rs.
/// `test_manifest_bytes` embeds a zero accounts lt-hash and capitalization 1;
/// use [`manifest_bytes_with_image`] when a fixture must honestly describe a
/// real account image (bootstrap verification recomputes both from winners).
#[cfg(test)]
pub(crate) fn test_manifest_bytes(slot: Slot, block_id: Option<Hash>) -> Vec<u8> {
    manifest_bytes_with_image(slot, block_id, &[0u16; LT_HASH_ELEMENTS], 1)
}

#[cfg(test)]
pub(crate) fn manifest_bytes_with_image(
    slot: Slot,
    block_id: Option<Hash>,
    accounts_lt_hash: &[u16; LT_HASH_ELEMENTS],
    capitalization: u64,
) -> Vec<u8> {
    manifest_bytes_with_fees(
        slot,
        block_id,
        accounts_lt_hash,
        capitalization,
        (5000, 5000, 0, 0, 0, 50),
    )
}

#[cfg(test)]
fn manifest_bytes_with_fees(
    slot: Slot,
    block_id: Option<Hash>,
    accounts_lt_hash: &[u16; LT_HASH_ELEMENTS],
    capitalization: u64,
    fees: (u64, u64, u64, u64, u64, u8),
) -> Vec<u8> {
    let (current, target, signatures, min, max, burn) = fees;
    let mut bytes = Vec::new();
    macro_rules! fields {
        ($value:expr) => {
            bytes.extend(bincode::serialize(&$value).unwrap());
        };
    }
    let hash = Hash::new_from_array([8; 32]);
    // BlockhashQueue, unused ancestors, bank/parent hashes and slot, HardForks.
    fields!((
        0u64,
        Some(hash),
        HashMap::from([(hash, (5000u64, 0u64, 0u64))]),
        300usize
    ));
    fields!((
        0u64,
        hash,
        Hash::new_from_array([7; 32]),
        slot.saturating_sub(1),
        0u64
    ));
    // transaction_count, tick_height, signature_count, capitalization,
    // max_tick_height, hashes_per_tick, ticks_per_slot, ns_per_slot.
    fields!((
        0u64,
        0u64,
        0u64,
        capitalization,
        64u64,
        Some(1u64),
        64u64,
        400_000_000u128
    ));
    fields!((
        0i64,
        1f64,
        0u64,
        slot,
        0u64,
        slot,
        Pubkey::new_from_array([6; 32]),
        0u64,
        0u64
    ));
    // FeeRateGovernor, collected rent, RentCollector, EpochSchedule, Inflation.
    fields!((target, signatures, min, max, burn));
    let schedule = (432000u64, 432000u64, false, 0u64, 0u64);
    fields!((0u64, 0u64, schedule, 1f64, 3480u64, 2f64, 50u8));
    fields!(schedule);
    fields!((0f64, 0f64, 0f64, 0f64, 0f64, 0f64));
    // Stakes: empty vote/delegation maps, unused, epoch, empty StakeHistory.
    fields!((0u64, 0u64, 0u64, 0u64, 0u64));
    // Three obsolete account maps, unused epoch stakes, is_delta.
    fields!((0u64, 0u64, 0u64, 0u64, true));
    // AccountsDb: storages, write_version, slot, two obsolete account hashes,
    // BankHashStats, historical roots and roots-with-hash.
    fields!((0u64, 0u64, slot, [0u8; 32], [0u8; 32]));
    fields!((0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64));
    // ExtraFields: fee, two absent obsolete options, epoch stakes, lt-hash, ID.
    fields!((current, None::<u64>, None::<Hash>, 0u64));
    bytes.push(1);
    for element in accounts_lt_hash {
        bytes.extend_from_slice(&element.to_le_bytes());
    }
    fields!(block_id);
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_supported_fee_matrix() {
        for (current, target, signatures, accepted) in [
            (5000, 5000, 0, true),
            (5000, 5000, 20_000, false),
            (5000, 7000, 0, false),
            (7000, 5000, 0, false),
        ] {
            // SDK 3.2.2 new_derived source goldens at parent signature_count=0:
            // (current,target,signatures) -> child current:
            // (5000,5000,0)->5000; (5000,5000,20000)->4750;
            // (5000,7000,0)->7000; (7000,5000,0)->5000.
            // Dynamic min/max=5000 does not pin the fee: SDK overwrites both.
            for (min, max, burn) in [(5000, 5000, 50), (1, 99_999, 0), (0, 0, 100)] {
                let bytes = manifest_bytes_with_fees(
                    10,
                    Some(Hash::new_from_array([9; 32])),
                    &[0; LT_HASH_ELEMENTS],
                    1,
                    (current, target, signatures, min, max, burn),
                );
                let result = parse_manifest_bytes(10, &bytes);
                if accepted {
                    result.unwrap().validate_supported_fees().unwrap();
                } else {
                    let error = result.unwrap_err().to_string();
                    for input in [
                        format!("lamports_per_signature={current}"),
                        format!("target_signatures_per_slot={signatures}"),
                        format!("target_lamports_per_signature={target}"),
                    ] {
                        assert!(error.contains(&input), "{error}");
                    }
                }
            }
        }
    }

    #[test]
    fn snapshot_hash_is_the_lt_hash_checksum() {
        let mut lt = [0u16; LT_HASH_ELEMENTS];
        for (i, value) in lt.iter_mut().enumerate() {
            *value = (i as u16).wrapping_mul(31).wrapping_add(7);
        }
        let bytes = manifest_bytes_with_image(10, Some(Hash::new_from_array([9; 32])), &lt, 1);
        let seed = parse_manifest_bytes(10, &bytes).unwrap();
        // Pinned Bank::get_snapshot_hash: SnapshotHash::new(lt.checksum()).
        assert_eq!(
            seed.snapshot_hash(),
            Hash::new_from_array(LtHash(lt).checksum().0)
        );
        assert_ne!(seed.snapshot_hash(), seed.bank_hash);
    }

    #[test]
    fn trailing_extra_fields_capture_real_block_id_and_refuse_legacy() {
        let id = Hash::new_from_array([9; 32]);
        let bytes = test_manifest_bytes(10, Some(id));
        let seed = parse_manifest_bytes(10, &bytes).unwrap();
        assert_eq!(seed.block_id, id);
        assert_ne!(seed.block_id, seed.bank_hash);
        assert_ne!(Some(seed.block_id), seed.blockhash_queue.last_hash);
        // Some(default) is a real serialized value (including pinned Agave
        // test/minimized snapshots), not the missing-field sentinel None.
        assert_eq!(
            parse_manifest_bytes(10, &test_manifest_bytes(10, Some(Hash::default())))
                .unwrap()
                .block_id,
            Hash::default()
        );
        assert!(parse_manifest_bytes(10, &test_manifest_bytes(10, None)).is_err());
        assert!(parse_manifest_bytes(10, &bytes[..bytes.len() - 33]).is_err());
        assert!(parse_manifest_bytes(11, &bytes).is_err());
        for end in bytes.len() - 34..bytes.len() {
            assert!(parse_manifest_bytes(10, &bytes[..end]).is_err());
        }
        let mut bad = bytes.clone();
        bad.push(0);
        assert!(parse_manifest_bytes(10, &bad).is_err());
        let mut bad = bytes;
        let option_tag = bad.len() - 33;
        bad[option_tag] = 2;
        assert!(parse_manifest_bytes(10, &bad).is_err());
    }

    fn blockhash_entry(hash: Hash, hash_index: u64) -> BlockhashEntrySeed {
        BlockhashEntrySeed {
            hash,
            lamports_per_signature: 5_000,
            hash_index,
            timestamp: 0,
        }
    }

    fn blockhash_queue(
        last_hash_index: u64,
        last_hash: Option<Hash>,
        hashes: Vec<BlockhashEntrySeed>,
    ) -> BlockhashQueueSeed {
        BlockhashQueueSeed {
            last_hash_index,
            last_hash,
            hashes,
            max_age: 300,
        }
    }

    fn valid_vote_account() -> AccountSharedData {
        use solana_vote_program::vote_state::{VoteInit, VoteStateV3, VoteStateVersions};
        let vote_state = VoteStateV3::new(
            &VoteInit {
                node_pubkey: Pubkey::new_unique(),
                authorized_voter: Pubkey::new_unique(),
                authorized_withdrawer: Pubkey::new_unique(),
                commission: 7,
            },
            &solana_clock::Clock::default(),
        );
        let versioned = VoteStateVersions::new_v3(vote_state);
        let mut data = vec![0; VoteStateV3::size_of()];
        VoteStateV3::serialize(&versioned, &mut data).unwrap();
        let account = solana_account::Account {
            lamports: 42,
            data,
            owner: solana_sdk_ids::vote::id(),
            executable: false,
            rent_epoch: u64::MAX,
        };
        AccountSharedData::from(account)
    }

    /// Agave `deserialize_accounts_hash_map` parity (vote_account.rs:504-549):
    /// invalid vote accounts drop with a warning instead of refusing the
    /// snapshot — except a frozen-epoch drop that carries stake, which would
    /// silently shift bm's recomputed 52% denominators and must refuse loud.
    #[test]
    fn invalid_vote_accounts_drop_like_agave() {
        let valid_pubkey = Pubkey::new_unique();
        let invalid_pubkey = Pubkey::new_unique();
        let invalid = AccountSharedData::from(solana_account::Account {
            lamports: 1,
            data: vec![0; 8],
            owner: solana_sdk_ids::vote::id(),
            executable: false,
            rent_epoch: u64::MAX,
        });
        let map = HashMap::from([
            (valid_pubkey, (10u64, valid_vote_account())),
            (invalid_pubkey, (0u64, invalid.clone())),
        ]);

        // Live map: unconditional drop, valid entry preserved verbatim.
        let live = retain_valid_vote_accounts(map.clone(), None).unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[&valid_pubkey].0, 10);
        assert_eq!(live[&valid_pubkey].1, map[&valid_pubkey].1);

        // Frozen map: a zero-stake invalid entry drops (weight-neutral)…
        let frozen = retain_valid_vote_accounts(map.clone(), Some(700)).unwrap();
        assert_eq!(frozen.len(), 1);
        assert!(frozen.contains_key(&valid_pubkey));

        // …but positive dropped stake refuses the manifest.
        let mut staked = map;
        staked.insert(invalid_pubkey, (5, invalid));
        let error = retain_valid_vote_accounts(staked, Some(700)).unwrap_err();
        assert!(error.to_string().contains("52%"), "{error}");
    }

    #[test]
    fn manifest_path_requires_matching_leaf() {
        assert_eq!(
            parse_manifest_path(Path::new("snapshots/123/123")),
            Some(123)
        );
        assert_eq!(parse_manifest_path(Path::new("snapshots/123/124")), None);
        assert_eq!(parse_manifest_path(Path::new("snapshots/123/123/x")), None);
        assert_eq!(parse_manifest_path(Path::new("accounts/123.0")), None);
    }

    #[test]
    fn accounts_lt_hash_deserializes_fixed_tuple_without_vec_len() {
        let mut bytes = Vec::with_capacity(LT_HASH_ELEMENTS * 2);
        for i in 0..LT_HASH_ELEMENTS {
            bytes.extend_from_slice(&(i as u16).to_le_bytes());
        }

        let hash: AccountsLtHashSeed = bincode::deserialize(&bytes).unwrap();
        assert_eq!(hash.0[0], 0);
        assert_eq!(hash.0[17], 17);
        assert_eq!(hash.0[LT_HASH_ELEMENTS - 1], (LT_HASH_ELEMENTS - 1) as u16);
    }

    #[test]
    fn blockhash_window_includes_age_150_and_excludes_age_151() {
        let last = Hash::new_unique();
        let age_1 = Hash::new_unique();
        let age_150 = Hash::new_unique();
        let age_151 = Hash::new_unique();
        let queue = blockhash_queue(
            200,
            Some(last),
            vec![
                blockhash_entry(age_151, 49),
                blockhash_entry(age_150, 50),
                blockhash_entry(last, 200),
                blockhash_entry(age_1, 199),
            ],
        );

        assert_eq!(queue.valid_window(150).unwrap(), [last, age_1, age_150]);
    }

    #[test]
    fn blockhash_window_is_newest_first_with_last_hash_first() {
        let last = Hash::new_unique();
        let older = Hash::new_unique();
        let oldest = Hash::new_unique();
        let queue = blockhash_queue(
            10,
            Some(last),
            vec![
                blockhash_entry(oldest, 8),
                blockhash_entry(last, 10),
                blockhash_entry(older, 9),
            ],
        );

        assert_eq!(queue.valid_window(150).unwrap(), [last, older, oldest]);
    }

    #[test]
    fn blockhash_window_rejects_invalid_queue_invariants() {
        let last = Hash::new_unique();
        let other = Hash::new_unique();

        assert!(
            blockhash_queue(10, None, vec![blockhash_entry(last, 10)])
                .valid_window(150)
                .is_err()
        );
        assert!(
            blockhash_queue(10, Some(last), vec![blockhash_entry(other, 10)])
                .valid_window(150)
                .is_err()
        );
        assert!(
            blockhash_queue(10, Some(last), vec![blockhash_entry(last, 9)])
                .valid_window(150)
                .is_err()
        );
        assert!(
            blockhash_queue(
                10,
                Some(last),
                vec![blockhash_entry(last, 10), blockhash_entry(other, 11)],
            )
            .valid_window(150)
            .is_err()
        );
    }
}
