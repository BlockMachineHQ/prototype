//! Shared Agave Core-BPF checks and synthesis. Driver owns deployment, cache,
//! capitalization and writes; its AccountReader adapter treats store I/O as fatal.
//! Source at the Cargo.toml pin: runtime/src/bank/builtins/core_bpf_migration,
//! exported as `solana_runtime::core_bpf_migration`.

use solana_account::AccountSharedData;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_runtime::core_bpf_migration as native;

pub(crate) use native::{
    AccountReader, CoreBpfMigrationError, SourceBuffer, TargetBpfV2, TargetBuiltin, TargetCoreBpf,
    checked_add,
};

// Keep Rent-taking adapters as internal convenience for all three driver paths.
// Bank::get_minimum_balance_for_rent_exemption keeps accounts live even at zero rent.
pub(crate) fn new_target_program_account(
    rent: &Rent,
    program_data_address: &Pubkey,
) -> Result<AccountSharedData, CoreBpfMigrationError> {
    native::new_target_program_account(
        |space| rent.minimum_balance(space).max(1),
        program_data_address,
    )
}

pub(crate) fn new_target_program_data_account(
    rent: &Rent,
    slot: u64,
    source: &SourceBuffer,
    upgrade_authority_address: Option<Pubkey>,
) -> Result<AccountSharedData, CoreBpfMigrationError> {
    native::new_target_program_data_account(
        |space| rent.minimum_balance(space).max(1),
        slot,
        source,
        upgrade_authority_address,
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use solana_account::{Account, ReadableAccount, WritableAccount};
    use solana_builtins::core_bpf_migration::CoreBpfMigrationTargetType;
    use solana_hash::Hash;
    use solana_loader_v3_interface::{get_program_data_address, state::UpgradeableLoaderState};
    use solana_sdk_ids::{bpf_loader, bpf_loader_upgradeable, native_loader, system_program};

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
    fn zero_rent_synthesis_keeps_both_accounts_live() {
        let rent = Rent::free();
        let address = Pubkey::new_unique();
        let source = SourceBuffer {
            buffer_address: Pubkey::new_unique(),
            buffer_account: buffer_account(None, &[7, 8, 0]),
        };
        let program = new_target_program_account(&rent, &address).unwrap();
        let data = new_target_program_data_account(&rent, 123, &source, None).unwrap();
        for account in [&program, &data] {
            assert_eq!(rent.minimum_balance(account.data().len()), 0);
            assert_eq!(account.lamports(), 1, "zero means deletion in bm");
            assert_eq!(account.owner(), &bpf_loader_upgradeable::id());
            assert_eq!(account.rent_epoch(), 0);
        }
        assert!(program.executable());
        assert!(!data.executable());
        assert_eq!(
            program.data(),
            new_target_program_account(&Rent::default(), &address)
                .unwrap()
                .data()
        );
        assert_eq!(
            data.data(),
            new_target_program_data_account(&Rent::default(), 123, &source, None)
                .unwrap()
                .data()
        );
    }

    #[test]
    fn shared_api_error_ordering_and_generic_arithmetic() {
        assert_eq!(checked_add(2usize, 3usize).unwrap(), 5);
        assert!(matches!(
            checked_add(u64::MAX, 1),
            Err(CoreBpfMigrationError::ArithmeticOverflow)
        ));
        let address = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let source = SourceBuffer {
            buffer_address: address,
            buffer_account: buffer_account(None, &[7]),
        };
        assert!(matches!(
            native::new_target_program_data_account(
                |_| panic!("rent callback must follow authority validation"),
                123, &source, Some(authority)
            ),
            Err(CoreBpfMigrationError::UpgradeAuthorityMismatch(expected, None)) if expected == authority
        ));
        let fatal_reader = |_: &Pubkey| -> Option<AccountSharedData> { panic!("storage fault") };
        assert!(
            std::panic::catch_unwind(|| SourceBuffer::new_checked(&fatal_reader, &address))
                .is_err()
        );
        // Owner wins over malformed metadata; short metadata differs from bad bincode.
        for (owner, data, expected) in [
            (system_program::id(), vec![], "owner"),
            (bpf_loader_upgradeable::id(), vec![], "short"),
            (
                bpf_loader_upgradeable::id(),
                vec![255; UpgradeableLoaderState::size_of_buffer_metadata()],
                "bincode",
            ),
        ] {
            let account = AccountSharedData::from(Account {
                owner,
                data,
                lamports: 1,
                ..Account::default()
            });
            let reader = |_: &Pubkey| Some(account.clone());
            let error = SourceBuffer::new_checked(&reader, &address).unwrap_err();
            match (expected, error) {
                ("owner", CoreBpfMigrationError::IncorrectOwner(key))
                | ("short", CoreBpfMigrationError::InvalidBufferAccount(key)) => {
                    assert_eq!(key, address)
                }
                ("bincode", CoreBpfMigrationError::BincodeError(_)) => (),
                other => panic!("unexpected source validation: {other:?}"),
            }
        }
    }

    #[test]
    fn shared_build_hash_preserves_padding_error_arguments_and_empty_elf_panic() {
        let address = Pubkey::new_unique();
        let account = buffer_account(None, &[7, 8, 0, 0]);
        let reader = |_: &Pubkey| Some(account.clone());
        let actual = solana_sha256_hasher::hash(&[7, 8]);
        assert!(
            SourceBuffer::new_checked_with_verified_build_hash(&reader, &address, actual).is_ok()
        );
        let expected = Hash::new_unique();
        assert!(matches!(
            SourceBuffer::new_checked_with_verified_build_hash(&reader, &address, expected),
            Err(CoreBpfMigrationError::BuildHashMismatch(first, second)) if first == actual && second == expected
        ));
        // Native scans metadata too: the last nonzero byte can precede the ELF offset.
        for elf in [&[][..], &[0, 0][..]] {
            let account = buffer_account(None, elf);
            let reader = |_: &Pubkey| Some(account.clone());
            assert!(SourceBuffer::new_checked(&reader, &address).is_ok());
            assert!(
                std::panic::catch_unwind(|| SourceBuffer::new_checked_with_verified_build_hash(
                    &reader, &address, expected
                ))
                .is_err()
            );
        }
    }

    #[test]
    fn shared_targets_validate_program_before_data_and_preserve_prefunding_rules() {
        let address = Pubkey::new_unique();
        let data_address = get_program_data_address(&address);
        for owner in [bpf_loader::id(), bpf_loader_upgradeable::id()] {
            let account = AccountSharedData::new(1, 0, &owner);
            let reader = |key: &Pubkey| {
                assert_eq!(
                    *key, address,
                    "invalid program must fail before data lookup"
                );
                Some(account.clone())
            };
            let error = if owner == bpf_loader::id() {
                TargetBpfV2::new_checked(&reader, &address, true).unwrap_err()
            } else {
                TargetCoreBpf::new_checked(&reader, &address).unwrap_err()
            };
            assert!(
                matches!(error, CoreBpfMigrationError::ProgramAccountNotExecutable(key) if key == address)
            );
        }
        for lamports in [0, 42] {
            for owner in [system_program::id(), bpf_loader_upgradeable::id()] {
                // Native permits nonempty/executable system-owned prefunding too.
                let mut prefunded = AccountSharedData::new(lamports, 7, &owner);
                prefunded.set_executable(true);
                for allow in [false, true] {
                    for builtin in [false, true] {
                        let mut program = AccountSharedData::new(
                            1,
                            0,
                            &if builtin {
                                native_loader::id()
                            } else {
                                bpf_loader::id()
                            },
                        );
                        program.set_executable(true);
                        let reader = MapReader(HashMap::from([
                            (address, program),
                            (data_address, prefunded.clone()),
                        ]));
                        let result = if builtin {
                            TargetBuiltin::new_checked(
                                &reader,
                                &address,
                                &CoreBpfMigrationTargetType::Builtin,
                                allow,
                            )
                            .map(|target| target.program_data_account_lamports)
                        } else {
                            TargetBpfV2::new_checked(&reader, &address, allow)
                                .map(|target| target.program_data_account_lamports)
                        };
                        if allow && owner == system_program::id() {
                            assert_eq!(result.unwrap(), lamports);
                        } else {
                            assert!(
                                matches!(result, Err(CoreBpfMigrationError::ProgramHasDataAccount(key)) if key == address)
                            );
                        }
                    }
                }
            }
        }
        let program = new_target_program_account(&Rent::default(), &data_address).unwrap();
        let source = SourceBuffer {
            buffer_address: Pubkey::new_unique(),
            buffer_account: buffer_account(None, &[7]),
        };
        let data = new_target_program_data_account(&Rent::default(), 123, &source, None).unwrap();
        let reader = MapReader(HashMap::from([
            (address, program),
            (data_address, data.clone()),
        ]));
        let target = TargetCoreBpf::new_checked(&reader, &address).unwrap();
        assert_eq!(target.program_data_account, data);
        assert_eq!(target.upgrade_authority_address, None);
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
        // SourceBuffer::new_checked_with_verified_build_hash in source_buffer.rs).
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

        // A stateless target must NOT exist (TargetBuiltin::new_checked in target_builtin.rs).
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
        // system-owned (TargetBuiltin::new_checked in target_builtin.rs).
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

        // Authority mismatch (native::new_target_program_data_account).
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
        // `None` (native::new_target_program_data_account doc contract).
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
