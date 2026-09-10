//! Snapshot status-cache wire leaf, adapted from Agave (Apache-2.0)
//! originally at 3e516432e5d4029c16ee88c59a9bda02e997cb5a, checked against the
//! current Cargo pin: `runtime/src/serde_snapshot/status_cache.rs` and
//! `runtime/src/snapshot_bank_utils.rs::{verify_slot_deltas_structural,
//! verify_slot_deltas_with_history}`.
//! The private error mirrors are essential: BorshIoError carries a legacy String
//! on snapshot wire, unlike the current SDK error. Maps are decoded as entry
//! vectors (identical wincode layout), preserving order and detecting duplicate
//! map keys instead of silently overwriting them. No Bank/AccountsDb dependency.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use solana_clock::{MAX_RECENT_BLOCKHASHES, Slot};
use solana_hash::Hash;
use solana_instruction::error::InstructionError;
use solana_slot_history::{Check, SlotHistory};
use solana_transaction_error::TransactionError;
use wincode::{SchemaRead, SchemaWrite};

pub const CACHED_KEY_SIZE: usize = 20;
pub const MAX_ROOT_ENTRIES: usize = MAX_RECENT_BLOCKHASHES;
// runtime/src/serde_snapshot.rs::{MAX_STREAM_SIZE, MaxStreamSizeConfig},
// not wincode's default 4-MiB limit.
pub type SnapshotConfig = wincode::config::Configuration<true, { 32 * 1024 * 1024 * 1024 }>;
pub type KeySlice = [u8; CACHED_KEY_SIZE];
pub type StatusResult = Result<(), SnapshotTransactionError>;
pub type StatusEntries = Vec<(Hash, (usize, Vec<(KeySlice, StatusResult)>))>;
pub type SlotDelta = (Slot, bool, StatusEntries);

/// Strict, bounded by the input slice, with no legacy empty-cache default.
pub fn decode(bytes: &[u8]) -> Result<Vec<SlotDelta>, String> {
    let mut deltas = Vec::new();
    visit(bytes, |delta| {
        deltas.push(delta);
        Ok(())
    })?;
    Ok(deltas)
}

/// Decode the pinned Vec wire one root at a time. Extraction and sidecar
/// verification need not allocate an entire mainnet status catalog to check it.
pub fn visit(
    mut reader: impl std::io::Read,
    mut consume: impl FnMut(SlotDelta) -> Result<(), String>,
) -> Result<(), String> {
    use wincode::io::std_read::ReadAdapter;
    let count: u64 =
        wincode::config::deserialize_from(ReadAdapter::new(&mut reader), SnapshotConfig::new())
            .map_err(|e| format!("decode status-cache root count: {e}"))?;
    if count > MAX_ROOT_ENTRIES as u64 {
        return Err("too many status-cache roots".into());
    }
    for _ in 0..count {
        let delta: SlotDelta =
            wincode::config::deserialize_from(ReadAdapter::new(&mut reader), SnapshotConfig::new())
                .map_err(|e| format!("decode snapshot status cache: {e}"))?;
        let mut hashes = HashSet::new();
        for (hash, _) in &delta.2 {
            if !hashes.insert(hash) {
                return Err("duplicate transaction blockhash in snapshot status cache".into());
            }
        }
        consume(delta)?;
    }
    if reader.read(&mut [0u8]).map_err(|e| e.to_string())? != 0 {
        return Err("trailing bytes in snapshot status cache".into());
    }
    Ok(())
}

pub fn validate_wire(bytes: &[u8], bank_slot: Slot, history: &SlotHistory) -> Result<(), String> {
    let mut roots = Vec::new();
    visit(bytes, |(slot, is_root, _)| {
        roots.push((slot, is_root, Vec::new()));
        Ok(())
    })?;
    validate(&roots, bank_slot, history)
}

pub fn encode(deltas: &[SlotDelta]) -> Result<Vec<u8>, String> {
    wincode::config::serialize(deltas, SnapshotConfig::new())
        .map_err(|e| format!("encode snapshot status cache: {e}"))
}

/// Agave's structural checks, followed by its bidirectional SlotHistory checks.
/// Empty maps on rooted slots must stay present, including a valid genesis root.
pub fn validate(
    deltas: &[SlotDelta],
    bank_slot: Slot,
    history: &SlotHistory,
) -> Result<(), String> {
    if deltas.len() > MAX_ROOT_ENTRIES {
        return Err("too many status-cache roots".into());
    }
    let mut slots = HashSet::new();
    for (slot, is_root, entries) in deltas {
        if !is_root {
            return Err(format!("status-cache slot {slot} is not a root"));
        }
        if *slot > bank_slot {
            return Err(format!("status-cache slot {slot} exceeds bank {bank_slot}"));
        }
        if !slots.insert(*slot) {
            return Err(format!("duplicate status-cache slot {slot}"));
        }
        let mut hashes = HashSet::new();
        for (hash, _) in entries {
            if !hashes.insert(hash) {
                return Err("duplicate transaction blockhash in snapshot status cache".into());
            }
        }
    }
    // Check next_slot before newest(), which subtracts without a zero guard.
    if history.next_slot == 0 || history.newest() != bank_slot {
        return Err("SlotHistory newest slot does not match bank".into());
    }
    if history.bits.len() != solana_slot_history::MAX_ENTRIES {
        return Err("SlotHistory has invalid bit length".into());
    }
    for slot in &slots {
        if history.check(*slot) != Check::Found {
            return Err(format!("status-cache slot {slot} not found in SlotHistory"));
        }
    }
    for slot in (history.oldest()..=history.newest())
        .rev()
        .filter(|slot| history.check(*slot) == Check::Found)
        .take(MAX_ROOT_ENTRIES)
    {
        if !slots.contains(&slot) {
            return Err(format!(
                "SlotHistory slot {slot} missing from status-cache deltas"
            ));
        }
    }
    Ok(())
}

// Variant order and payloads are the pinned private mirrors, not SDK derives.
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub enum SnapshotTransactionError {
    AccountInUse,
    AccountLoadedTwice,
    AccountNotFound,
    ProgramAccountNotFound,
    InsufficientFundsForFee,
    InvalidAccountForFee,
    AlreadyProcessed,
    BlockhashNotFound,
    InstructionError(u8, SnapshotInstructionError),
    CallChainTooDeep,
    MissingSignatureForFee,
    InvalidAccountIndex,
    SignatureFailure,
    InvalidProgramForExecution,
    SanitizeFailure,
    ClusterMaintenance,
    AccountBorrowOutstanding,
    WouldExceedMaxBlockCostLimit,
    UnsupportedVersion,
    InvalidWritableAccount,
    WouldExceedMaxAccountCostLimit,
    WouldExceedAccountDataBlockLimit,
    TooManyAccountLocks,
    AddressLookupTableNotFound,
    InvalidAddressLookupTableOwner,
    InvalidAddressLookupTableData,
    InvalidAddressLookupTableIndex,
    InvalidRentPayingAccount,
    WouldExceedMaxVoteCostLimit,
    WouldExceedAccountDataTotalLimit,
    DuplicateInstruction(u8),
    InsufficientFundsForRent { account_index: u8 },
    MaxLoadedAccountsDataSizeExceeded,
    InvalidLoadedAccountsDataSizeLimit,
    ResanitizationNeeded,
    ProgramExecutionTemporarilyRestricted { account_index: u8 },
    UnbalancedTransaction,
    ProgramCacheHitMaxLimit,
    CommitCancelled,
}

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub enum SnapshotInstructionError {
    GenericError,
    InvalidArgument,
    InvalidInstructionData,
    InvalidAccountData,
    AccountDataTooSmall,
    InsufficientFunds,
    IncorrectProgramId,
    MissingRequiredSignature,
    AccountAlreadyInitialized,
    UninitializedAccount,
    UnbalancedInstruction,
    ModifiedProgramId,
    ExternalAccountLamportSpend,
    ExternalAccountDataModified,
    ReadonlyLamportChange,
    ReadonlyDataModified,
    DuplicateAccountIndex,
    ExecutableModified,
    RentEpochModified,
    NotEnoughAccountKeys,
    AccountDataSizeChanged,
    AccountNotExecutable,
    AccountBorrowFailed,
    AccountBorrowOutstanding,
    DuplicateAccountOutOfSync,
    Custom(u32),
    InvalidError,
    ExecutableDataModified,
    ExecutableLamportChange,
    ExecutableAccountNotRentExempt,
    UnsupportedProgramId,
    CallDepth,
    MissingAccount,
    ReentrancyNotAllowed,
    MaxSeedLengthExceeded,
    InvalidSeeds,
    InvalidRealloc,
    ComputationalBudgetExceeded,
    PrivilegeEscalation,
    ProgramEnvironmentSetupFailure,
    ProgramFailedToComplete,
    ProgramFailedToCompile,
    Immutable,
    IncorrectAuthority,
    BorshIoError(String),
    AccountNotRentExempt,
    InvalidAccountOwner,
    ArithmeticOverflow,
    UnsupportedSysvar,
    IllegalOwner,
    MaxAccountsDataAllocationsExceeded,
    MaxAccountsExceeded,
    MaxInstructionTraceLengthExceeded,
    BuiltinProgramsMustConsumeComputeUnits,
}

impl SnapshotTransactionError {
    /// The pinned SDK and mirror have identical wire except BorshIoError's
    /// retired string. Enumerated-wire tests below fence this conversion.
    pub fn from_runtime(error: &TransactionError) -> Self {
        if let TransactionError::InstructionError(index, InstructionError::BorshIoError) = error {
            return Self::InstructionError(
                *index,
                SnapshotInstructionError::BorshIoError(String::new()),
            );
        }
        wincode::deserialize(&wincode::serialize(error).expect("pinned SDK error serializes"))
            .expect("pinned SDK error matches snapshot mirror")
    }

    pub fn to_runtime(&self) -> TransactionError {
        if let Self::InstructionError(index, SnapshotInstructionError::BorshIoError(_)) = self {
            return TransactionError::InstructionError(*index, InstructionError::BorshIoError);
        }
        wincode::deserialize(&wincode::serialize(self).expect("snapshot error serializes"))
            .expect("snapshot mirror matches pinned SDK error")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_wire_keeps_offsets_keys_errors_and_empty_roots() {
        // Independent positional construction of Vec<(u64,bool,HashMap<...>)>.
        let mut wire = 2u64.to_le_bytes().to_vec();
        wire.extend(9u64.to_le_bytes());
        wire.push(1);
        wire.extend(1u64.to_le_bytes());
        wire.extend([5; 32]);
        wire.extend(37u64.to_le_bytes());
        wire.extend(1u64.to_le_bytes());
        wire.extend([7; 20]);
        wire.extend(1u32.to_le_bytes()); // Result::Err
        wire.extend(8u32.to_le_bytes()); // TransactionError::InstructionError
        wire.push(3);
        wire.extend(44u32.to_le_bytes()); // legacy BorshIoError(String)
        wire.extend(3u64.to_le_bytes());
        wire.extend(b"old");
        wire.extend(10u64.to_le_bytes());
        wire.push(1);
        wire.extend(0u64.to_le_bytes());
        let deltas = decode(&wire).unwrap();
        assert_eq!(deltas[0].2[0].1.0, 37);
        assert_eq!(deltas[0].2[0].1.1[0].0, [7; 20]);
        assert_eq!(deltas[1], (10, true, vec![]));
        assert_eq!(encode(&deltas).unwrap(), wire);
        assert_eq!(bincode::serialize(&deltas).unwrap(), wire);
        assert_eq!(
            deltas[0].2[0].1.1[0].1.as_ref().unwrap_err().to_runtime(),
            TransactionError::InstructionError(3, InstructionError::BorshIoError)
        );
        // Every truncation, unknown tag, bad bool, trailing byte must fail.
        for end in 0..wire.len() {
            assert!(decode(&wire[..end]).is_err(), "accepted truncation {end}");
        }
        let mut bad = wire.clone();
        bad[16] = 2;
        assert!(decode(&bad).is_err());
        let mut bad = wire.clone();
        bad[97..101].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode(&bad).is_err());
        wire.push(0);
        assert!(decode(&wire).is_err());
    }

    #[test]
    fn all_pinned_error_variants_match_sdk_except_legacy_borsh_string() {
        for tag in 0..39u32 {
            let mut bytes = tag.to_le_bytes().to_vec();
            match tag {
                8 => {
                    bytes.push(2);
                    bytes.extend(0u32.to_le_bytes());
                }
                30 | 31 | 35 => bytes.push(2),
                _ => {}
            }
            let error: SnapshotTransactionError = wincode::deserialize(&bytes).unwrap();
            assert_eq!(
                SnapshotTransactionError::from_runtime(&error.to_runtime()),
                error
            );
            assert_eq!(wincode::serialize(&error).unwrap(), bytes);
        }
        for tag in 0..54u32 {
            let mut bytes = 8u32.to_le_bytes().to_vec();
            bytes.push(2);
            bytes.extend(tag.to_le_bytes());
            match tag {
                25 => bytes.extend(123u32.to_le_bytes()),
                44 => bytes.extend(0u64.to_le_bytes()),
                _ => {}
            }
            let error: SnapshotTransactionError = wincode::deserialize(&bytes).unwrap();
            assert_eq!(
                SnapshotTransactionError::from_runtime(&error.to_runtime()),
                error
            );
            assert_eq!(wincode::serialize(&error).unwrap(), bytes);
        }
    }

    #[test]
    fn slot_history_validation_is_bidirectional_and_counts_empty_roots() {
        let mut history = SlotHistory::default();
        history.add(2);
        history.add(5);
        let deltas = vec![(0, true, vec![]), (2, true, vec![]), (5, true, vec![])];
        validate(&deltas, 5, &history).unwrap();
        validate_wire(&encode(&deltas).unwrap(), 5, &history).unwrap();
        assert!(validate(&deltas[1..], 5, &history).is_err());
        assert!(validate(&[], 5, &history).is_err());
        let mut bad = deltas.clone();
        bad[1].0 = 3;
        assert!(validate(&bad, 5, &history).is_err());
        bad[1].0 = 0;
        assert!(validate(&bad, 5, &history).is_err());
        bad[1].0 = 6;
        assert!(validate(&bad, 5, &history).is_err());
        bad = deltas.clone();
        bad[1].1 = false;
        assert!(validate(&bad, 5, &history).is_err());
        assert!(validate(&deltas, 6, &history).is_err());
        history.bits.truncate(solana_slot_history::MAX_ENTRIES - 1);
        assert!(validate(&deltas, 5, &history).is_err());
        history.next_slot = 0;
        assert!(validate(&deltas, 5, &history).is_err());

        let mut history = SlotHistory::default();
        for slot in 1..=MAX_ROOT_ENTRIES as u64 + 2 {
            history.add(slot);
        }
        let newest = history.newest();
        let deltas: Vec<_> = (3..=newest).map(|slot| (slot, true, vec![])).collect();
        validate(&deltas, newest, &history).unwrap();
        let mut too_many = deltas;
        too_many.push((0, true, vec![]));
        assert!(validate(&too_many, newest, &history).is_err());
    }

    #[test]
    fn streaming_wire_rejects_duplicate_maps_and_declared_root_overflow() {
        let hash = Hash::default();
        let duplicates = vec![(0, true, vec![(hash, (0, vec![])), (hash, (1, vec![]))])];
        let wire = encode(&duplicates).unwrap();
        assert!(decode(&wire).is_err());
        assert!(visit(wire.as_slice(), |_| Ok(())).is_err());
        assert!(validate(&duplicates, 0, &SlotHistory::default()).is_err());
        assert!(decode(&u64::MAX.to_le_bytes()).is_err());
        let valid = vec![(0, true, vec![]), (2, true, vec![])];
        let mut seen = Vec::new();
        visit(encode(&valid).unwrap().as_slice(), |delta| {
            seen.push(delta);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, valid);
    }
}
