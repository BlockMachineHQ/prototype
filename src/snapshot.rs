//! Snapshot pipeline: pick a peer from CRDS, download its full snapshot,
//! unpack it, walk every AppendVec, and print `pubkey account_hash` per
//! stored account.

use std::net::SocketAddr;
use std::path::Path;
use std::time::Instant;

use solana_accounts_db::{
    account_storage::meta::StoredAccountMeta, accounts_db::AccountsDb, append_vec::AppendVec,
};
use solana_download_utils::download_snapshot_archive;
use solana_gossip::{cluster_info::ClusterInfo, crds_data::CrdsData};
use solana_pubkey::Pubkey;
use solana_runtime::{
    snapshot_archive_info::SnapshotArchiveInfoGetter,
    snapshot_package::SnapshotKind,
    snapshot_utils::{self, ArchiveFormat},
};

type AnyError = Box<dyn std::error::Error>;

pub fn fetch_and_print(cluster_info: &ClusterInfo, workdir: &Path) -> Result<(), AnyError> {
    let (peer, rpc_addr, snap_hash) = pick_snapshot_peer(cluster_info)?;
    tracing::info!(
        %peer,
        %rpc_addr,
        slot = snap_hash.0,
        hash = %snap_hash.1,
        "selected full-snapshot peer"
    );

    let archive_dir = workdir.join("archives");
    let unpack_dir = workdir.join("unpacked");
    std::fs::create_dir_all(&archive_dir)?;
    std::fs::create_dir_all(&unpack_dir)?;

    download_snapshot_archive(
        &rpc_addr,
        &archive_dir,
        &archive_dir, // incremental dir (unused — we only fetch full)
        snap_hash,
        SnapshotKind::FullSnapshot,
        DEFAULT_MAX_FULL_SNAPSHOT_ARCHIVES_TO_RETAIN,
        DEFAULT_MAX_INCREMENTAL_SNAPSHOT_ARCHIVES_TO_RETAIN,
        false,
        &mut None,
    )
    .map_err(|e| format!("snapshot download failed: {e}"))?;

    let archive = snapshot_utils::get_highest_loadable_bank_snapshot(&archive_dir)
        .ok_or_else(|| format!("no full snapshot archive in {}", archive_dir.display()))?;

    tracing::info!(path = %archive.path().display(), "downloaded snapshot");

    unarchive_and_print(archive.path(), &unpack_dir)?;
    Ok(())
}

/// Read CRDS and pick the peer advertising the highest-slot full snapshot
/// that also has a reachable RPC address.
fn pick_snapshot_peer(
    cluster_info: &ClusterInfo,
) -> Result<(Pubkey, SocketAddr, (Slot, Hash)), AnyError> {
    let mut best: Option<(Pubkey, SocketAddr, Slot, Hash)> = None;

    let crds = cluster_info
        .gossip
        .crds
        .read()
        .map_err(|e| format!("crds lock poisoned: {e}"))?;

    for entry in crds {
        let CrdsData::SnapshotHashes(snap) = &entry.value().data else {
            continue;
        };
        // `full` is `(Slot, Hash)` in current Agave.
        let (slot, hash) = snap.full;
        let Some(peer) = cluster_info.lookup_contact_info(&snap.from, |c| c.clone()) else {
            continue;
        };
        let Some(rpc) = peer.rpc() else { continue };

        let better = best.as_ref().map(|(_, _, s, _)| slot > *s).unwrap_or(true);
        if better {
            best = Some((snap.from, rpc, slot, hash));
        }
    }

    let (pk, rpc, slot, hash) =
        best.ok_or("no peer in CRDS is advertising a full snapshot yet — try a longer --wait")?;

    Ok((pk, rpc, (slot, hash)))
}

/// Untar `.tar.zst` then scan every AppendVec under `accounts/` and print
/// `pubkey account_hash` for each stored account.
fn unarchive_and_print(archive_path: &Path, unpack_dir: &Path) -> Result<(), AnyError> {
    tracing::info!(
        archive = %archive_path.display(),
        target = %unpack_dir.display(),
        "unarchiving snapshot"
    );

    let account_paths = vec![unpack_dir.join("accounts")];
    std::fs::create_dir_all(&account_paths[0])?;

    let unarchived = snapshot_utils::unarchive_snapshot(
        unpack_dir,
        "snapshot-unpack",
        archive_path,
        "full",
        &account_paths,
        ArchiveFormat::TarZstd,
        num_cpus::get().max(1),
        Default::default(),
    )
    .map_err(|e| format!("unarchive failed: {e}"))?;

    let accounts_root = &account_paths[0];
    tracing::info!(root = %accounts_root.display(), "scanning accounts");

    let started = Instant::now();
    let mut total: usize = 0;

    for entry in walkdir::WalkDir::new(accounts_root)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_file())
    {
        let path = entry.path();
        // AppendVec filenames look like `<slot>.<id>` — skip anything else.
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.contains('.') {
            continue;
        }

        let file_size = std::fs::metadata(path)?.len() as usize;
        let av = match AppendVec::new_from_file(path, file_size, /* skip_verify */ false) {
            Ok((av, _num_accounts)) => av,
            Err(e) => {
                tracing::warn!(file = %path.display(), error = %e, "skip append vec");
                continue;
            }
        };

        av.scan_accounts(|acct: StoredAccountMeta| {
            let pubkey = *acct.pubkey();
            let hash = AccountsDb::hash_account(&acct, &pubkey);
            // Stdout — one account per line. Pipe this; mainnet has hundreds
            // of millions of accounts.
            println!("{} {}", pubkey, hash.0);
            total += 1;
        });
    }

    tracing::info!(
        accounts = total,
        secs = started.elapsed().as_secs_f64(),
        "done"
    );

    // Hold the unarchived guard across the whole scan so its tempdirs don't
    // get cleaned up while we're still reading.
    drop(unarchived);
    Ok(())
}
