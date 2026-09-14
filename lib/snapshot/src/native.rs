//! Native archive acquisition over BM's existing scatter/merge pipeline.
//! Native decoding and image/inventory verification precede Bank publication.
//! The caller retains the outer extraction lifecycle lock and supplies the actual
//! independently verified genesis configuration. Existing output is refused.

use std::{
    fs::{self, File},
    io::{BufReader, Cursor},
    path::{Path, PathBuf},
    sync::Arc,
};

use agave_snapshots::snapshot_hash::SnapshotHash;
use anyhow::Context;
use bm_native_store::View;
use solana_accounts_db::partitioned_rewards::PartitionedEpochRewardsConfig;
use solana_genesis_config::GenesisConfig;
use solana_runtime::{
    bank::Bank,
    runtime_config::RuntimeConfig,
    serde_snapshot::{SnapshotManifest, SnapshotStreams, decode_snapshot_file},
};

use crate::{av, discover, fetch, merge, unpack};

pub struct NativeBootstrap {
    pub backend: Arc<View>,
    pub bank: Bank,
}

struct Archive {
    output: unpack::UnpackOutput,
    identity: (u64, SnapshotHash),
    base: Option<u64>,
}

impl Archive {
    fn validate(&self) -> anyhow::Result<()> {
        let (slot, bytes) = self
            .output
            .manifest
            .as_ref()
            .context("missing native bank file")?;
        let decoded = decode_snapshot_file(&mut BufReader::new(Cursor::new(bytes.as_slice())))?;
        anyhow::ensure!(
            *slot == self.identity.0
                && self.output.bank_slot == *slot
                && decoded.slot() == *slot
                && decoded.accounts_slot() == *slot
                && SnapshotHash::new(decoded.accounts_lt_hash().0.checksum()) == self.identity.1,
            "native archive name/Bank/accounts identity mismatch"
        );
        anyhow::ensure!(
            self.output.status_cache.is_some(),
            "missing native status cache"
        );
        Ok(())
    }
}

/// Extract a named full archive and optional incremental, restore a native Bank
/// without constructing AccountsDb. Files are preserved for operator-controlled
/// cleanup. Native checkpointing becomes available after BankForks roots the Bank.
pub fn unpack_native(
    archives: &[PathBuf],
    extract_dir: &Path,
    genesis: &GenesisConfig,
    runtime: &RuntimeConfig,
    view_bytes: usize,
) -> anyhow::Result<NativeBootstrap> {
    anyhow::ensure!(
        (1..=2).contains(&archives.len()),
        "expected full plus optional incremental archive"
    );
    extract_native(extract_dir, genesis, runtime, view_bytes, |sender| {
        let mut inputs = Vec::with_capacity(archives.len());
        for path in archives {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .context("invalid archive filename")?;
            let (identity, base) = if let Some(full) = discover::parse_full_snapshot_name(name) {
                ((full.slot, SnapshotHash(full.hash)), None)
            } else if let Some(inc) = discover::parse_incremental_snapshot_name(name) {
                ((inc.slot, SnapshotHash(inc.hash)), Some(inc.base_slot))
            } else {
                anyhow::bail!("invalid native archive name {name}");
            };
            let archive = Archive {
                output: unpack::unpack_archive(File::open(path)?, sender, None)?,
                identity,
                base,
            };
            archive.validate()?;
            inputs.push(archive);
        }
        Ok(inputs)
    })
}

/// Stream a discovery-selected full archive, then re-resolve an incremental
/// extending that exact base. Opening another peer is allowed before any bytes
/// are admitted; failed extraction leaves its output classified as incomplete.
/// A caller must not automatically delete/reopen that output to retry.
#[allow(clippy::too_many_arguments)]
pub fn fetch_and_unpack_native(
    discovered: &crate::SnapshotPair,
    extract_dir: &Path,
    genesis: &GenesisConfig,
    runtime: &RuntimeConfig,
    view_bytes: usize,
    connect_timeout: std::time::Duration,
    min_kbps: u64,
    manifest_sender: Option<&crossbeam_channel::Sender<crate::CapturedManifest>>,
) -> anyhow::Result<NativeBootstrap> {
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(connect_timeout)
        .timeout_read(std::time::Duration::from_secs(30))
        .timeout_write(std::time::Duration::from_secs(5))
        .build();
    let name = discovered.full_filename();
    let ranked = fetch::rank_peers(&agent, &discovered.peers, &name, min_kbps, "full");
    let mut opened = None;
    for (_, address, _) in ranked {
        match fetch::open_stream(&agent, address, &name, min_kbps, "full") {
            Ok(reader) => {
                opened = Some(reader);
                break;
            }
            Err(error) => {
                tracing::warn!(%address, %error, "native full archive unavailable; trying next peer")
            }
        }
    }
    let reader = opened.context("no ranked peer served native full archive")?;
    extract_native(extract_dir, genesis, runtime, view_bytes, |sender| {
        let full = Archive {
            output: unpack::unpack_archive(reader, sender, manifest_sender)?,
            identity: (discovered.full_slot, SnapshotHash(discovered.full_hash)),
            base: None,
        };
        full.validate()?;
        fetch::mark_download_complete("full");
        let buckets =
            discover::resolve_latest_incremental(&agent, &discovered.peers, discovered.full_slot);
        for (name, peers) in buckets {
            anyhow::ensure!(
                name.base_slot == full.identity.0,
                "resolved incremental base mismatch"
            );
            let filename = format!(
                "incremental-snapshot-{}-{}-{}.tar.zst",
                name.base_slot, name.slot, name.hash
            );
            for (_, address) in peers {
                let reader = match fetch::open_stream(
                    &agent,
                    address,
                    &filename,
                    min_kbps,
                    "incremental",
                ) {
                    Ok(reader) => reader,
                    Err(error) => {
                        tracing::warn!(%address, %error, "native incremental unavailable; trying next peer");
                        continue;
                    }
                };
                let incremental = Archive {
                    output: unpack::unpack_archive(reader, sender, None)?,
                    identity: (name.slot, SnapshotHash(name.hash)),
                    base: Some(name.base_slot),
                };
                incremental.validate()?;
                fetch::mark_download_complete("incremental");
                return Ok(vec![full, incremental]);
            }
        }
        anyhow::bail!(
            "no peer served an incremental for native full snapshot {}",
            full.identity.0
        )
    })
}

fn extract_native(
    extract_dir: &Path,
    genesis: &GenesisConfig,
    runtime: &RuntimeConfig,
    view_bytes: usize,
    feed: impl FnOnce(&crossbeam_channel::Sender<(u64, u64, Vec<u8>)>) -> anyhow::Result<Vec<Archive>>,
) -> anyhow::Result<NativeBootstrap> {
    let db = extract_dir.join("db");
    let rows = extract_dir.join("rows");
    anyhow::ensure!(
        !db.exists() && !rows.exists(),
        "native extraction requires absent db and rows directories"
    );
    let accounts = bm_store::accounts_dir(&db)?;
    let scatter = av::Store::init_native(&rows, &accounts)?;
    let (sender, receiver) = crossbeam_channel::bounded(8);
    let worker = std::thread::Builder::new()
        .name("bm-native-scatter".into())
        .spawn(move || scatter.run(receiver))?;
    // A feeder unwind must also join the writer before releasing the lifecycle
    // lock. Never leave a background writer touching failed acquisition output.
    let fed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| feed(&sender)));
    drop(sender);
    let joined = worker.join();
    let fed = match fed {
        Ok(result) => result,
        Err(payload) => std::panic::resume_unwind(payload),
    };
    let (_, registry) = joined.map_err(|_| anyhow::anyhow!("native scatter panicked"))??;
    let inputs = fed?;
    let full = inputs.first().context("missing full archive")?;
    let incremental = inputs.get(1);
    anyhow::ensure!(
        full.base.is_none() && inputs.len() <= 2,
        "native input must start with one full archive"
    );
    if let Some(inc) = incremental {
        anyhow::ensure!(
            inc.base == Some(full.identity.0) && inc.identity.0 > full.identity.0,
            "native incremental archive does not extend full archive"
        );
    }
    merge::finalize(&rows, &db)?;
    bm_store::write_base_registry(&db, &registry)?;
    let latest = incremental.unwrap_or(full);
    bm_store::write_bootstrap_meta(&db, latest.identity.0)?;
    let full_bytes = &full
        .output
        .manifest
        .as_ref()
        .context("missing full manifest")?
        .1;
    let incremental_bytes = incremental
        .map(|inc| {
            inc.output
                .manifest
                .as_ref()
                .map(|(_, bytes)| bytes)
                .context("missing incremental manifest")
        })
        .transpose()?;
    let manifest = SnapshotManifest {
        full: full.identity,
        incremental: incremental.map(|inc| inc.identity),
    };
    let backend = {
        let full_decoded =
            decode_snapshot_file(&mut BufReader::new(Cursor::new(full_bytes.as_slice())))?;
        let incremental_decoded = incremental_bytes
            .map(|bytes| decode_snapshot_file(&mut BufReader::new(Cursor::new(bytes.as_slice()))))
            .transpose()?;
        View::pristine_archive(
            &db,
            view_bytes,
            &full_decoded,
            incremental_decoded.as_ref(),
            manifest,
            incremental.and_then(|inc| inc.base),
        )
        .map_err(|error| anyhow::anyhow!("native archive verification: {error}"))?
    };
    // Release decoded protocol caches before native Bank reconstruction decodes
    // its own state. Preserve raw Bank streams as one acquisition generation.
    let mut full_stream = BufReader::new(Cursor::new(full_bytes.as_slice()));
    let mut incremental_stream =
        incremental_bytes.map(|bytes| BufReader::new(Cursor::new(bytes.as_slice())));
    let bank = backend
        .restore_snapshot(
            &mut SnapshotStreams {
                full_snapshot_stream: &mut full_stream,
                incremental_snapshot_stream: incremental_stream.as_mut(),
            },
            latest
                .output
                .status_cache
                .as_deref()
                .context("missing latest status cache")?,
            manifest,
            incremental.and_then(|inc| inc.base),
            genesis,
            runtime,
            PartitionedEpochRewardsConfig::default(),
        )
        .map_err(|error| anyhow::anyhow!("native Bank restoration: {error}"))?;
    anyhow::ensure!(
        bank.block_id().is_some(),
        "native snapshot lacks original block identity"
    );
    fs::remove_dir_all(rows)?;
    Ok(NativeBootstrap { backend, bank })
}

#[cfg(test)]
mod tests {
    use super::*;
    use agave_fs::io_setup::IoSetupState;
    use agave_snapshots::{SnapshotArchiveKind, SnapshotKind, SnapshotVersion};
    use solana_runtime::{bank_forks::BankForks, snapshot_package::SnapshotPackage};
    use std::io::Read;

    fn archive(bank: &Bank, base: Option<u64>, directory: &Path) -> PathBuf {
        bank.force_flush_accounts_cache();
        let kind = base.map_or(SnapshotArchiveKind::Full, SnapshotArchiveKind::Incremental);
        let package = SnapshotPackage::new(
            SnapshotKind::Archive(kind),
            bank,
            bank.get_snapshot_storages(base),
            bank.status_cache.read().unwrap().root_slot_deltas(),
        );
        let temporary = tempfile::tempdir().unwrap();
        solana_runtime::snapshot_utils::serialize_snapshot(
            temporary.path(),
            SnapshotVersion::V1_2_0,
            package.bank_snapshot_package,
            &package.snapshot_storages,
            false,
            &IoSetupState::default(),
        )
        .unwrap();
        let name = match base {
            None => format!(
                "snapshot-{}-{}.tar.zst",
                bank.slot(),
                bank.get_snapshot_hash().0
            ),
            Some(base) => format!(
                "incremental-snapshot-{base}-{}-{}.tar.zst",
                bank.slot(),
                bank.get_snapshot_hash().0
            ),
        };
        let path = directory.join(name);
        let encoder = zstd::stream::write::Encoder::new(File::create(&path).unwrap(), 1).unwrap();
        let mut tar = tar::Builder::new(encoder);
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o600);
        header.set_size(5);
        header.set_cksum();
        tar.append_data(&mut header, "version", &b"1.2.0"[..])
            .unwrap();
        let snapshot = temporary.path().join(bank.slot().to_string());
        tar.append_path_with_name(
            snapshot.join(bank.slot().to_string()),
            format!("snapshots/{0}/{0}", bank.slot()),
        )
        .unwrap();
        tar.append_path_with_name(snapshot.join("status_cache"), "snapshots/status_cache")
            .unwrap();
        for storage in package.snapshot_storages {
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o600);
            header.set_size(storage.accounts.len() as u64);
            header.set_cksum();
            tar.append_data(
                &mut header,
                format!("accounts/{}.{}", storage.slot(), storage.id()),
                File::open(storage.accounts.path())
                    .unwrap()
                    .take(storage.accounts.len() as u64),
            )
            .unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap();
        path
    }

    #[test]
    fn native_named_archives_restore_checkpoint_and_refuse_existing_output() {
        for incremental in [false, true] {
            let genesis = solana_runtime::genesis_utils::create_genesis_config_with_vote_accounts(
                10_000_000_000,
                &[solana_runtime::genesis_utils::ValidatorVoteKeypairs::new_rand()],
                vec![1_000_000_000],
            );
            let zero = Bank::new_from_genesis(
                &genesis.genesis_config,
                Arc::default(),
                vec![],
                None,
                solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
                None,
                None,
                Arc::default(),
                None,
                None,
            );
            let forks = BankForks::new_rw_arc(zero);
            let root = forks.read().unwrap().root_bank();
            root.freeze();
            let schedule =
                solana_runtime::leader_schedule_utils::leader_schedule(0, &root).unwrap();
            let full = Bank::new_from_parent(root.clone(), schedule.get_slot_leader_at_index(3), 3);
            full.freeze();
            Bank::calculate_and_set_block_id_for_dcou(&full);
            forks.write().unwrap().insert(full);
            drop(forks.write().unwrap().set_root(3, None, None));
            let directory = tempfile::tempdir().unwrap();
            let full = forks.read().unwrap().root_bank();
            let mut paths = vec![archive(&full, None, directory.path())];
            if incremental {
                let child =
                    Bank::new_from_parent(full.clone(), schedule.get_slot_leader_at_index(7), 7);
                child.freeze();
                Bank::calculate_and_set_block_id_for_dcou(&child);
                forks.write().unwrap().insert(child);
                drop(forks.write().unwrap().set_root(7, None, None));
                paths.push(archive(
                    &forks.read().unwrap().root_bank(),
                    Some(3),
                    directory.path(),
                ));
            }
            let extract = directory.path().join("extracted");
            let _lock = crate::lock_store_lifecycle(&extract).unwrap();
            let NativeBootstrap { backend, bank } = unpack_native(
                &paths,
                &extract,
                &genesis.genesis_config,
                &RuntimeConfig::default(),
                128 * 1024 * 1024,
            )
            .unwrap();
            let control = forks.read().unwrap().root_bank();
            assert_eq!(bank.hash(), control.hash());
            assert_eq!(bank.capitalization(), control.capitalization());
            assert_eq!(bank.block_id(), control.block_id());
            assert!(bank.frozen_external_account_pin().is_some());
            assert!(
                unpack_native(
                    &paths,
                    &extract,
                    &genesis.genesis_config,
                    &RuntimeConfig::default(),
                    128 * 1024 * 1024
                )
                .is_err()
            );
            let native_forks = BankForks::new_rw_arc(bank);
            let bank = native_forks.read().unwrap().root_bank();
            drop(native_forks);
            backend
                .checkpoint_native(
                    &bank,
                    &genesis.genesis_config,
                    directory.path(),
                    16 * 1024 * 1024,
                    vec![],
                )
                .unwrap();
            drop(bank);
            drop(backend);
            let (_, reopened) = View::resume_native(
                &extract.join("db"),
                128 * 1024 * 1024,
                &genesis.genesis_config,
                &RuntimeConfig::default(),
                PartitionedEpochRewardsConfig::default(),
            )
            .unwrap();
            assert_eq!(reopened.hash(), control.hash());
            assert!(paths.iter().all(|path| path.exists()));
            if incremental {
                let files = paths
                    .iter()
                    .map(|path| {
                        (
                            path.file_name().unwrap().to_str().unwrap().to_owned(),
                            fs::read(path).unwrap(),
                        )
                    })
                    .collect();
                let (address, _, stop) =
                    discover::serving_server(files, std::time::Duration::from_millis(75));
                let discovered = crate::SnapshotPair {
                    full_slot: full.slot(),
                    full_hash: full.get_snapshot_hash().0,
                    incremental_slot: control.slot(),
                    incremental_hash: control.get_snapshot_hash().0,
                    peers: vec![(solana_pubkey::Pubkey::new_unique(), address)],
                };
                let streamed = fetch_and_unpack_native(
                    &discovered,
                    &directory.path().join("streamed"),
                    &genesis.genesis_config,
                    &RuntimeConfig::default(),
                    128 * 1024 * 1024,
                    std::time::Duration::from_secs(2),
                    0,
                    None,
                );
                stop.store(true, std::sync::atomic::Ordering::Relaxed);
                assert_eq!(streamed.unwrap().bank.hash(), control.hash());

                let wrong_base = directory.path().join(format!(
                    "incremental-snapshot-4-{}-{}.tar.zst",
                    control.slot(),
                    control.get_snapshot_hash().0
                ));
                fs::copy(&paths[1], &wrong_base).unwrap();
                let failed = directory.path().join("wrong-base");
                let error = unpack_native(
                    &[paths[0].clone(), wrong_base],
                    &failed,
                    &genesis.genesis_config,
                    &RuntimeConfig::default(),
                    128 * 1024 * 1024,
                )
                .err()
                .unwrap();
                assert!(error.to_string().contains("does not extend"), "{error:#}");
                assert!(!failed.join("db/state.bin").exists());
            }
        }
    }
}
