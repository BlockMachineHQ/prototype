//! Core-BPF migration machinery — a verbatim port of agave
//! `runtime/src/bank/builtins/core_bpf_migration/` (v4.1.2): the target/source
//! account checks and the Program/ProgramData account synthesis that an
//! epoch-boundary builtin migration (`enshrine_slashing_program`), loader-v2
//! replacement (`replace_spl_token_with_p_token`), or Core-BPF upgrade
//! (`upgrade_bpf_stake_program_to_v5`) performs.
//!
//! Bank-coupled pieces (the loader-v3 deploy into the program cache, the
//! capitalization update, and the account stores) live in `driver.rs`
//! (`ReplayDriver` methods) — this module keeps the pure checks/synthesis so
//! they are unit-testable without a driver. Account reads go through
//! [`AccountReader`] (bm's overlay store stands in for
//! `Bank::get_account_with_fixed_root`; a store I/O error panics fail-loud at
//! the adapter, never masquerading as a missing account).

use solana_account::{AccountSharedData, ReadableAccount, WritableAccount};
use solana_builtins::core_bpf_migration::CoreBpfMigrationTargetType;
use solana_hash::Hash;
use solana_instruction::error::InstructionError;
use solana_loader_v3_interface::get_program_data_address;
use solana_loader_v3_interface::state::UpgradeableLoaderState;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_sdk_ids::{bpf_loader, bpf_loader_upgradeable, native_loader, system_program};

/// `Bank::get_account_with_fixed_root` stand-in. Implementations must be
/// infallible-or-fatal: a backing-store error is a process fault (panic), not
/// a `None`.
pub(crate) trait AccountReader {
    fn read(&self, pubkey: &Pubkey) -> Option<AccountSharedData>;
}

/// Errors returned by a Core BPF migration — verbatim agave
/// `core_bpf_migration/error.rs`.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CoreBpfMigrationError {
    #[error("Solana instruction error: {0:?}")]
    InstructionError(#[from] InstructionError),
    #[error("transaction executor error: {0}")]
    Executor(String),
    #[error("Bincode serialization error: {0:?}")]
    BincodeError(#[from] bincode::Error),
    #[error("Account not found: {0:?}")]
    AccountNotFound(Pubkey),
    #[error("Account exists: {0:?}")]
    AccountExists(Pubkey),
    #[error("Incorrect account owner for {0:?}")]
    IncorrectOwner(Pubkey),
    #[error("Program account not executable for program {0:?}")]
    ProgramAccountNotExecutable(Pubkey),
    #[error("Data account exists for program {0:?}")]
    ProgramHasDataAccount(Pubkey),
    #[error("Data account does not exist for program {0:?}")]
    ProgramHasNoDataAccount(Pubkey),
    #[error("Invalid program account: {0:?}")]
    InvalidProgramAccount(Pubkey),
    #[error("Invalid program data account: {0:?}")]
    InvalidProgramDataAccount(Pubkey),
    #[error("Invalid buffer account: {0:?}")]
    InvalidBufferAccount(Pubkey),
    #[error("Arithmetic overflow")]
    ArithmeticOverflow,
    #[error("Upgrade authority mismatch. Expected: {0:?}, Got: {1:?}")]
    UpgradeAuthorityMismatch(Pubkey, Option<Pubkey>),
    #[error("Invalid build hash. Expected: {0:?}, Got: {1:?}")]
    BuildHashMismatch(Hash, Hash),
}

pub(crate) fn checked_add(a: u64, b: u64) -> Result<u64, CoreBpfMigrationError> {
    a.checked_add(b)
        .ok_or(CoreBpfMigrationError::ArithmeticOverflow)
}

/// The account details of a buffer account slated to replace a built-in
/// program — verbatim `source_buffer.rs`.
#[derive(Debug)]
pub(crate) struct SourceBuffer {
    pub buffer_address: Pubkey,
    pub buffer_account: AccountSharedData,
}

impl SourceBuffer {
    /// Verbatim `SourceBuffer::new_checked` (source_buffer.rs:22-49).
    pub(crate) fn new_checked(
        reader: &dyn AccountReader,
        buffer_address: &Pubkey,
    ) -> Result<Self, CoreBpfMigrationError> {
        let buffer_account = reader
            .read(buffer_address)
            .ok_or(CoreBpfMigrationError::AccountNotFound(*buffer_address))?;
        if buffer_account.owner() != &bpf_loader_upgradeable::id() {
            return Err(CoreBpfMigrationError::IncorrectOwner(*buffer_address));
        }
        let buffer_metadata_size = UpgradeableLoaderState::size_of_buffer_metadata();
        if buffer_account.data().len() >= buffer_metadata_size
            && let UpgradeableLoaderState::Buffer { .. } =
                bincode::deserialize(&buffer_account.data()[..buffer_metadata_size])?
        {
            return Ok(Self {
                buffer_address: *buffer_address,
                buffer_account,
            });
        }
        Err(CoreBpfMigrationError::InvalidBufferAccount(*buffer_address))
    }

    /// Verbatim `new_checked_with_verified_build_hash`
    /// (source_buffer.rs:53-74): sha256 of the buffer ELF, trailing zeros
    /// stripped, against the config's verified build hash.
    pub(crate) fn new_checked_with_verified_build_hash(
        reader: &dyn AccountReader,
        buffer_address: &Pubkey,
        expected_hash: Hash,
    ) -> Result<Self, CoreBpfMigrationError> {
        let buffer = Self::new_checked(reader, buffer_address)?;
        let data = buffer.buffer_account.data();
        let offset = UpgradeableLoaderState::size_of_buffer_metadata();
        let end_offset = data.iter().rposition(|&x| x != 0).map_or(offset, |i| i + 1);
        let buffer_program_data = &data[offset..end_offset];
        let hash = solana_sha256_hasher::hash(buffer_program_data);
        if hash != expected_hash {
            return Err(CoreBpfMigrationError::BuildHashMismatch(
                hash,
                expected_hash,
            ));
        }
        Ok(buffer)
    }
}

/// The account details of a built-in program to be migrated to Core BPF —
/// verbatim `target_builtin.rs`.
#[derive(Debug)]
pub(crate) struct TargetBuiltin {
    pub program_address: Pubkey,
    pub program_account: AccountSharedData,
    pub program_data_address: Pubkey,
    pub program_data_account_lamports: u64,
}

impl TargetBuiltin {
    /// Verbatim `TargetBuiltin::new_checked` (target_builtin.rs:25-90).
    pub(crate) fn new_checked(
        reader: &dyn AccountReader,
        program_address: &Pubkey,
        migration_target: &CoreBpfMigrationTargetType,
        allow_prefunded: bool,
    ) -> Result<Self, CoreBpfMigrationError> {
        let program_account = match migration_target {
            CoreBpfMigrationTargetType::Builtin => {
                let program_account = reader
                    .read(program_address)
                    .ok_or(CoreBpfMigrationError::AccountNotFound(*program_address))?;
                if program_account.owner() != &native_loader::id() {
                    return Err(CoreBpfMigrationError::IncorrectOwner(*program_address));
                }
                program_account
            }
            CoreBpfMigrationTargetType::Stateless => {
                if reader.read(program_address).is_some() {
                    return Err(CoreBpfMigrationError::AccountExists(*program_address));
                }
                AccountSharedData::default()
            }
        };
        let program_data_address = get_program_data_address(program_address);
        let program_data_account_lamports = prefunded_program_data_lamports(
            reader,
            &program_data_address,
            program_address,
            allow_prefunded,
        )?;
        Ok(Self {
            program_address: *program_address,
            program_account,
            program_data_address,
            program_data_account_lamports,
        })
    }
}

/// The account details of a Core BPF program slated to be upgraded — verbatim
/// `target_core_bpf.rs`.
#[derive(Debug)]
pub(crate) struct TargetCoreBpf {
    pub program_address: Pubkey,
    pub program_data_address: Pubkey,
    pub program_data_account: AccountSharedData,
    pub upgrade_authority_address: Option<Pubkey>,
}

impl TargetCoreBpf {
    /// Verbatim `TargetCoreBpf::new_checked` (target_core_bpf.rs:26-93).
    pub(crate) fn new_checked(
        reader: &dyn AccountReader,
        program_address: &Pubkey,
    ) -> Result<Self, CoreBpfMigrationError> {
        let program_data_address = get_program_data_address(program_address);
        let program_account = reader
            .read(program_address)
            .ok_or(CoreBpfMigrationError::AccountNotFound(*program_address))?;
        if program_account.owner() != &bpf_loader_upgradeable::id() {
            return Err(CoreBpfMigrationError::IncorrectOwner(*program_address));
        }
        if !program_account.executable() {
            return Err(CoreBpfMigrationError::ProgramAccountNotExecutable(
                *program_address,
            ));
        }
        match bincode::deserialize::<UpgradeableLoaderState>(program_account.data()) {
            Ok(UpgradeableLoaderState::Program {
                programdata_address,
            }) if programdata_address == program_data_address => (),
            Ok(_) => {
                return Err(CoreBpfMigrationError::InvalidProgramAccount(
                    *program_address,
                ));
            }
            Err(error) => return Err(CoreBpfMigrationError::BincodeError(error)),
        }
        let program_data_account = reader.read(&program_data_address).ok_or(
            CoreBpfMigrationError::ProgramHasNoDataAccount(*program_address),
        )?;
        if program_data_account.owner() != &bpf_loader_upgradeable::id() {
            return Err(CoreBpfMigrationError::IncorrectOwner(program_data_address));
        }
        let programdata_metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
        if program_data_account.data().len() >= programdata_metadata_size
            && let UpgradeableLoaderState::ProgramData {
                upgrade_authority_address,
                ..
            } = bincode::deserialize(&program_data_account.data()[..programdata_metadata_size])?
        {
            return Ok(Self {
                program_address: *program_address,
                program_data_address,
                program_data_account,
                upgrade_authority_address,
            });
        }
        Err(CoreBpfMigrationError::InvalidProgramDataAccount(
            program_data_address,
        ))
    }
}

/// The account details of a Loader v2 BPF program slated to be upgraded —
/// verbatim `target_bpf_v2.rs`.
#[derive(Debug)]
pub(crate) struct TargetBpfV2 {
    pub program_address: Pubkey,
    pub program_account: AccountSharedData,
    pub program_data_address: Pubkey,
    pub program_data_account_lamports: u64,
}

impl TargetBpfV2 {
    /// Verbatim `TargetBpfV2::new_checked` (target_bpf_v2.rs:25-82).
    pub(crate) fn new_checked(
        reader: &dyn AccountReader,
        program_address: &Pubkey,
        allow_prefunded: bool,
    ) -> Result<Self, CoreBpfMigrationError> {
        let program_account = reader
            .read(program_address)
            .ok_or(CoreBpfMigrationError::AccountNotFound(*program_address))?;
        if program_account.owner() != &bpf_loader::id() {
            return Err(CoreBpfMigrationError::IncorrectOwner(*program_address));
        }
        if !program_account.executable() {
            return Err(CoreBpfMigrationError::ProgramAccountNotExecutable(
                *program_address,
            ));
        }
        let program_data_address = get_program_data_address(program_address);
        let program_data_account_lamports = prefunded_program_data_lamports(
            reader,
            &program_data_address,
            program_address,
            allow_prefunded,
        )?;
        Ok(Self {
            program_address: *program_address,
            program_account,
            program_data_address,
            program_data_account_lamports,
        })
    }
}

/// The shared program-data pre-existence check of `target_builtin.rs:57-82` /
/// `target_bpf_v2.rs:49-74`: the program data account should not exist; with
/// `allow_prefunded` (`relax_programdata_account_check_migration`) a
/// system-owned funded account is acceptable and its lamports are burned.
fn prefunded_program_data_lamports(
    reader: &dyn AccountReader,
    program_data_address: &Pubkey,
    program_address: &Pubkey,
    allow_prefunded: bool,
) -> Result<u64, CoreBpfMigrationError> {
    if allow_prefunded {
        if let Some(account) = reader.read(program_data_address) {
            if account.owner() != &system_program::id() {
                return Err(CoreBpfMigrationError::ProgramHasDataAccount(
                    *program_address,
                ));
            }
            Ok(account.lamports())
        } else {
            Ok(0)
        }
    } else {
        if reader.read(program_data_address).is_some() {
            return Err(CoreBpfMigrationError::ProgramHasDataAccount(
                *program_address,
            ));
        }
        Ok(0)
    }
}

/// Verbatim `Bank::new_target_program_account` (mod.rs:50-63): the
/// `UpgradeableLoaderState::Program` account pointing at the data account.
pub(crate) fn new_target_program_account(
    rent: &Rent,
    program_data_address: &Pubkey,
) -> Result<AccountSharedData, CoreBpfMigrationError> {
    let state = UpgradeableLoaderState::Program {
        programdata_address: *program_data_address,
    };
    let lamports = rent.minimum_balance(UpgradeableLoaderState::size_of_program());
    let mut account = AccountSharedData::new_data(lamports, &state, &bpf_loader_upgradeable::id())
        .map_err(CoreBpfMigrationError::BincodeError)?;
    account.set_executable(true);
    Ok(account)
}

/// Verbatim `Bank::new_target_program_data_account` (mod.rs:76-121): the
/// `UpgradeableLoaderState::ProgramData` account carrying the boundary slot,
/// the (validated) upgrade authority, and the source buffer's ELF.
pub(crate) fn new_target_program_data_account(
    rent: &Rent,
    slot: u64,
    source: &SourceBuffer,
    upgrade_authority_address: Option<Pubkey>,
) -> Result<AccountSharedData, CoreBpfMigrationError> {
    let buffer_metadata_size = UpgradeableLoaderState::size_of_buffer_metadata();
    if let UpgradeableLoaderState::Buffer {
        authority_address: buffer_authority,
    } = bincode::deserialize(&source.buffer_account.data()[..buffer_metadata_size])?
    {
        if let Some(provided_authority) = upgrade_authority_address
            && upgrade_authority_address != buffer_authority
        {
            return Err(CoreBpfMigrationError::UpgradeAuthorityMismatch(
                provided_authority,
                buffer_authority,
            ));
        }
        let elf = &source.buffer_account.data()[buffer_metadata_size..];
        let programdata_metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
        let space = programdata_metadata_size + elf.len();
        let lamports = rent.minimum_balance(space);
        let owner = &bpf_loader_upgradeable::id();
        let programdata_metadata = UpgradeableLoaderState::ProgramData {
            slot,
            upgrade_authority_address,
        };
        let mut account =
            AccountSharedData::new_data_with_space(lamports, &programdata_metadata, space, owner)
                .map_err(CoreBpfMigrationError::BincodeError)?;
        account.data_as_mut_slice()[programdata_metadata_size..].copy_from_slice(elf);
        Ok(account)
    } else {
        Err(CoreBpfMigrationError::InvalidBufferAccount(
            source.buffer_address,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use solana_account::Account;

    use super::*;

    struct MapReader(HashMap<Pubkey, AccountSharedData>);

    impl AccountReader for MapReader {
        fn read(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
            self.0.get(pubkey).cloned()
        }
    }

    fn buffer_account(authority: Option<Pubkey>, elf: &[u8]) -> AccountSharedData {
        let metadata = UpgradeableLoaderState::Buffer {
            authority_address: authority,
        };
        let metadata_size = UpgradeableLoaderState::size_of_buffer_metadata();
        let mut data = bincode::serialize(&metadata).unwrap();
        data.resize(metadata_size, 0);
        data.extend_from_slice(elf);
        AccountSharedData::from(Account {
            lamports: 1_000_000,
            data,
            owner: bpf_loader_upgradeable::id(),
            executable: false,
            rent_epoch: u64::MAX,
        })
    }

    #[test]
    fn source_buffer_checks() {
        let address = Pubkey::new_unique();
        let elf = [7u8, 8, 9];

        // Missing account.
        let reader = MapReader(HashMap::new());
        assert!(matches!(
            SourceBuffer::new_checked(&reader, &address),
            Err(CoreBpfMigrationError::AccountNotFound(_))
        ));

        // Wrong owner.
        let mut wrong_owner = buffer_account(None, &elf);
        wrong_owner.set_owner(system_program::id());
        let reader = MapReader(HashMap::from([(address, wrong_owner)]));
        assert!(matches!(
            SourceBuffer::new_checked(&reader, &address),
            Err(CoreBpfMigrationError::IncorrectOwner(_))
        ));

        // Non-buffer loader state.
        let bad_state = AccountSharedData::new_data_with_space(
            1,
            &UpgradeableLoaderState::Uninitialized,
            UpgradeableLoaderState::size_of_buffer_metadata(),
            &bpf_loader_upgradeable::id(),
        )
        .unwrap();
        let reader = MapReader(HashMap::from([(address, bad_state)]));
        assert!(matches!(
            SourceBuffer::new_checked(&reader, &address),
            Err(CoreBpfMigrationError::InvalidBufferAccount(_))
        ));

        // Valid buffer.
        let reader = MapReader(HashMap::from([(address, buffer_account(None, &elf))]));
        let buffer = SourceBuffer::new_checked(&reader, &address).unwrap();
        assert_eq!(buffer.buffer_address, address);

        // Verified build hash: sha256 of the ELF (trailing zeros stripped,
        // source_buffer.rs:61-64).
        let expected = solana_sha256_hasher::hash(&elf);
        assert!(
            SourceBuffer::new_checked_with_verified_build_hash(&reader, &address, expected).is_ok()
        );
        assert!(matches!(
            SourceBuffer::new_checked_with_verified_build_hash(
                &reader,
                &address,
                Hash::new_unique()
            ),
            Err(CoreBpfMigrationError::BuildHashMismatch(..))
        ));
    }

    #[test]
    fn target_builtin_stateless_checks() {
        let program_address = Pubkey::new_unique();

        // A stateless target must NOT exist (target_builtin.rs:45-52).
        let reader = MapReader(HashMap::from([(
            program_address,
            AccountSharedData::from(Account {
                lamports: 1,
                data: vec![],
                owner: system_program::id(),
                executable: false,
                rent_epoch: 0,
            }),
        )]));
        assert!(matches!(
            TargetBuiltin::new_checked(
                &reader,
                &program_address,
                &CoreBpfMigrationTargetType::Stateless,
                false
            ),
            Err(CoreBpfMigrationError::AccountExists(_))
        ));

        // Absent target + absent program data: ok, default program account.
        let reader = MapReader(HashMap::new());
        let target = TargetBuiltin::new_checked(
            &reader,
            &program_address,
            &CoreBpfMigrationTargetType::Stateless,
            false,
        )
        .unwrap();
        assert_eq!(target.program_account, AccountSharedData::default());
        assert_eq!(
            target.program_data_address,
            get_program_data_address(&program_address)
        );
        assert_eq!(target.program_data_account_lamports, 0);

        // A pre-existing program data account refuses without
        // `allow_prefunded`, and returns its lamports (to burn) with it when
        // system-owned (target_builtin.rs:57-82).
        let program_data_address = get_program_data_address(&program_address);
        let prefunded = AccountSharedData::from(Account {
            lamports: 42,
            data: vec![],
            owner: system_program::id(),
            executable: false,
            rent_epoch: 0,
        });
        let reader = MapReader(HashMap::from([(program_data_address, prefunded)]));
        assert!(matches!(
            TargetBuiltin::new_checked(
                &reader,
                &program_address,
                &CoreBpfMigrationTargetType::Stateless,
                false
            ),
            Err(CoreBpfMigrationError::ProgramHasDataAccount(_))
        ));
        let target = TargetBuiltin::new_checked(
            &reader,
            &program_address,
            &CoreBpfMigrationTargetType::Stateless,
            true,
        )
        .unwrap();
        assert_eq!(target.program_data_account_lamports, 42);
    }

    #[test]
    fn program_data_account_synthesis() {
        let rent = Rent::default();
        let slot = 123;
        let buffer_address = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let elf = [5u8; 64];
        let source = SourceBuffer {
            buffer_address,
            buffer_account: buffer_account(Some(authority), &elf),
        };

        // Authority mismatch (mod.rs:86-93).
        let other = Pubkey::new_unique();
        assert!(matches!(
            new_target_program_data_account(&rent, slot, &source, Some(other)),
            Err(CoreBpfMigrationError::UpgradeAuthorityMismatch(..))
        ));

        // Happy path: metadata carries the boundary slot + authority, the ELF
        // follows the metadata, lamports are rent-exempt for the space.
        let account =
            new_target_program_data_account(&rent, slot, &source, Some(authority)).unwrap();
        let metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
        assert_eq!(account.data().len(), metadata_size + elf.len());
        assert_eq!(&account.data()[metadata_size..], &elf);
        assert_eq!(
            account.lamports(),
            rent.minimum_balance(account.data().len())
        );
        match bincode::deserialize::<UpgradeableLoaderState>(&account.data()[..metadata_size])
            .unwrap()
        {
            UpgradeableLoaderState::ProgramData {
                slot: written_slot,
                upgrade_authority_address,
            } => {
                assert_eq!(written_slot, slot);
                assert_eq!(upgrade_authority_address, Some(authority));
            }
            other => panic!("wrong state {other:?}"),
        }

        // A `None` provided authority ignores the buffer authority and writes
        // `None` (mod.rs:69-75 doc contract).
        let account = new_target_program_data_account(&rent, slot, &source, None).unwrap();
        match bincode::deserialize::<UpgradeableLoaderState>(&account.data()[..metadata_size])
            .unwrap()
        {
            UpgradeableLoaderState::ProgramData {
                upgrade_authority_address,
                ..
            } => assert_eq!(upgrade_authority_address, None),
            other => panic!("wrong state {other:?}"),
        }
    }

    #[test]
    fn program_account_synthesis() {
        let rent = Rent::default();
        let program_data_address = Pubkey::new_unique();
        let account = new_target_program_account(&rent, &program_data_address).unwrap();
        assert!(account.executable());
        assert_eq!(account.owner(), &bpf_loader_upgradeable::id());
        assert_eq!(
            account.lamports(),
            rent.minimum_balance(UpgradeableLoaderState::size_of_program())
        );
        match bincode::deserialize::<UpgradeableLoaderState>(account.data()).unwrap() {
            UpgradeableLoaderState::Program {
                programdata_address,
            } => assert_eq!(programdata_address, program_data_address),
            other => panic!("wrong state {other:?}"),
        }
    }
}
