pub mod acquisition;
mod av;
mod bytes;
mod discover;
mod fetch;
mod merge;
pub mod metrics;
mod unpack;

use anyhow::Context;
use bm_gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

const STORE_LOCK_FILE: &str = ".store.lock";

/// A bank manifest captured inline during a tar walk: `(manifest_slot, blob)`.
/// Shared without copying the potentially large blob into the mid-stream hook.
pub type CapturedManifest = (Slot, std::sync::Arc<Vec<u8>>);

/// Process-lifetime lock covering acquisition, replay and checkpoint publication.
/// Retain this lock even before the inner store directory exists.
pub struct StoreLifecycleLock {
    _file: File,
}

pub fn lock_store_lifecycle(extract_dir: &Path) -> anyhow::Result<StoreLifecycleLock> {
    std::fs::create_dir_all(extract_dir)?;
    let path = extract_dir.join(STORE_LOCK_FILE);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)?;
    match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(StoreLifecycleLock { _file: file }),
        Err(rustix::io::Errno::WOULDBLOCK) => anyhow::bail!(
            "snapshot store at {} is locked by another process",
            extract_dir.display()
        ),
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

#[derive(Clone, Debug)]
pub struct SnapshotPair {
    pub full_slot: Slot,
    pub full_hash: Hash,
    pub incremental_slot: Slot,
    pub incremental_hash: Hash,
    pub peers: Vec<(Pubkey, SocketAddr)>,
}

impl SnapshotPair {
    pub fn full_filename(&self) -> String {
        format!("snapshot-{}-{}.tar.zst", self.full_slot, self.full_hash)
    }
}

/// Probe gossip-discovered RPC peers for the consensus snapshot.
pub fn discover(
    gossip_table: &GossipTable,
    probe_timeout: Duration,
) -> anyhow::Result<SnapshotPair> {
    let pair = discover::run(gossip_table, &probe_agent(probe_timeout))?;

    tracing::info!(
        full_slot = pair.full_slot,
        full_hash = %pair.full_hash,
        incremental_slot = pair.incremental_slot,
        incremental_hash = %pair.incremental_hash,
        peers = pair.peers.len(),
        "consensus snapshot pair",
    );

    Ok(pair)
}

/// Probe only operator-pinned peers. The caller decides whether to fall back to
/// gossip discovery when no compatible full + incremental pair is available.
pub fn discover_pinned(
    peers: &[(Pubkey, SocketAddr)],
    probe_timeout: Duration,
) -> anyhow::Result<SnapshotPair> {
    let agent = probe_agent(probe_timeout);
    let pair = discover::run_pinned(peers, &agent).with_context(|| {
        format!(
            "pinned snapshot peer(s) {} served no compatible full + incremental pair",
            peers
                .iter()
                .map(|(pubkey, addr)| format!("{pubkey}@{addr}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    })?;

    tracing::info!(
        full_slot = pair.full_slot,
        full_hash = %pair.full_hash,
        incremental_slot = pair.incremental_slot,
        incremental_hash = %pair.incremental_hash,
        peers = pair.peers.len(),
        "pinned consensus snapshot pair",
    );

    Ok(pair)
}

/// Overall per-request deadline includes DNS, connect, write and redirects;
/// a per-read timeout alone does not bound a probe.
fn probe_agent(probe_timeout: Duration) -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout(probe_timeout)
        .timeout_connect(Duration::from_secs(3))
        .timeout_read(probe_timeout)
        .timeout_write(Duration::from_secs(5))
        .build()
}

/// Highest-slot compatible local full + incremental archive pair in
/// `archives_dir`, ordered full first. A full archive by itself is not
/// enough for bootstrap reuse because incrementals are required.
pub fn find_archive(archives_dir: &Path) -> Option<Vec<PathBuf>> {
    let mut fulls: Vec<LocalFull> = Vec::new();
    let mut incrementals: Vec<LocalIncremental> = Vec::new();

    for entry in std::fs::read_dir(archives_dir).ok()?.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Ok(meta) = entry.metadata() else { continue };
        let Ok(mtime) = meta.modified() else { continue };

        if let Some(parsed) = discover::parse_full_snapshot_name(name) {
            fulls.push(LocalFull {
                slot: parsed.slot,
                mtime,
                path,
            });
        } else if let Some(parsed) = discover::parse_incremental_snapshot_name(name) {
            incrementals.push(LocalIncremental {
                base_slot: parsed.base_slot,
                slot: parsed.slot,
                mtime,
                path,
            });
        }
    }

    incrementals
        .into_iter()
        .filter_map(|inc| {
            let full = fulls
                .iter()
                .filter(|full| full.slot == inc.base_slot)
                .max_by_key(|full| full.mtime)?;
            Some(LocalPair {
                full_mtime: full.mtime,
                incremental_mtime: inc.mtime,
                incremental_slot: inc.slot,
                full_path: full.path.clone(),
                incremental_path: inc.path,
            })
        })
        .max_by(|a, b| {
            a.incremental_slot
                .cmp(&b.incremental_slot)
                .then_with(|| a.incremental_mtime.cmp(&b.incremental_mtime))
                .then_with(|| a.full_mtime.cmp(&b.full_mtime))
        })
        .map(|pair| vec![pair.full_path, pair.incremental_path])
}

struct LocalFull {
    slot: Slot,
    mtime: std::time::SystemTime,
    path: PathBuf,
}

struct LocalIncremental {
    base_slot: Slot,
    slot: Slot,
    mtime: std::time::SystemTime,
    path: PathBuf,
}

struct LocalPair {
    full_mtime: std::time::SystemTime,
    incremental_mtime: std::time::SystemTime,
    incremental_slot: Slot,
    full_path: PathBuf,
    incremental_path: PathBuf,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_lock_covers_bootstrap_before_db_exists() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let first = lock_store_lifecycle(&extract).unwrap();
        assert!(lock_store_lifecycle(&extract).is_err());
        drop(first);
        lock_store_lifecycle(&extract).unwrap();
    }
}
