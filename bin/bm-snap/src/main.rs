mod cli;
mod generation;
mod http;
mod metrics;

use anyhow::Context;
use bm_gossip::GossipTable;
use bm_snapshot::{
    IncrementalSnapshotName, QualifiedIncremental, QualifiedSource, SnapshotInventory,
    SnapshotPeer, SnapshotPolicy,
};
use clap::Parser;
use generation::{Generation, Layout, Mount, Publication};
use metrics::{
    ACTIVE_FULL_SLOT, ACTIVE_INCREMENTAL_SLOT, DISK_AVAILABLE, DOWNLOAD_ACTIVE, DOWNLOAD_FAILURES,
    MATCHES, PEERS, PUBLICATIONS, WAITING_FAST,
};
use solana_keypair::Keypair;
use solana_signer::Signer;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = cli::CliArgs::parse();
    args.validate()?;

    let exit = Arc::new(AtomicBool::new(false));
    let signal_exit = exit.clone();
    ctrlc::set_handler(move || signal_exit.store(true, Ordering::Relaxed))
        .context("install signal handler")?;

    let _metrics_server = bm_metrics::install(args.metrics_bind)?;
    metrics::describe();
    metrics::init();

    let layout = Layout {
        a: args.generation_a.clone(),
        b: args.generation_b.clone(),
        state: args.state_dir.clone(),
    };
    layout.prepare()?;
    let publication: Publication = Arc::new(RwLock::new(generation::Published::default()));

    // Bind before potentially long restart digest verification. Liveness is
    // immediate; readiness stays false until the complete generation recovers.
    let _http = http::HttpServer::spawn(
        args.http_bind,
        publication.clone(),
        args.http_threads,
        args.http_header_bytes,
    )?;
    let (recovered, mut pointer) = match layout.recover_interruptible(&exit) {
        Ok(recovered) => recovered,
        Err(_) if exit.load(Ordering::Relaxed) => return Ok(()),
        Err(error) => return Err(error),
    };
    publish_active_metrics(recovered.active.as_deref());
    *publication.write().unwrap() = recovered;
    let identity = Arc::new(load_or_create_identity(&args.identity)?);
    tracing::info!(identity = %identity.pubkey(), path = %args.identity.display(), "snapshot-cache identity ready");

    let gossip = connect_gossip(&args, identity, &exit)?;
    if exit.load(Ordering::Relaxed) {
        gossip.shutdown();
        return Ok(());
    }

    let policy = SnapshotPolicy {
        alias_refresh_interval: args.alias_refresh,
        peer_retention: args.peer_retention,
        qualification_retry_interval: args.qualification_retry,
        max_download_duration: args.max_download_time,
        connect_timeout: args.connect_timeout,
        request_timeout: args.request_timeout,
        ..SnapshotPolicy::default()
    };
    let mut inventory = SnapshotInventory::new();
    while !exit.load(Ordering::Relaxed) {
        let peers = current_peers(&gossip, &args.snapshot_peers);
        let snapshot = inventory.scan_interruptible(peers, &policy, &exit);
        ::metrics::gauge!(PEERS).set(snapshot.observed_peers as f64);
        ::metrics::gauge!(MATCHES).set(snapshot.matches.len() as f64);

        let Some(qualified) = inventory.qualify_current_interruptible(&policy, &exit) else {
            ::metrics::gauge!(WAITING_FAST).set(1.0);
            sleep_interruptible(&exit, args.scan_interval);
            continue;
        };
        ::metrics::gauge!(WAITING_FAST).set(0.0);
        let active_slot = publication
            .read()
            .unwrap()
            .active
            .as_ref()
            .map_or(0, |value| value.incremental_slot);
        if qualified.pair.incremental_slot <= active_slot {
            sleep_interruptible(&exit, args.scan_interval);
            continue;
        }

        let inactive = publication
            .read()
            .unwrap()
            .active
            .as_ref()
            .map_or(Mount::A, |value| value.mount.other());
        if !wait_for_mount(
            &layout,
            inactive,
            &publication,
            pointer.as_mut(),
            args.retire_grace,
            &exit,
            args.scan_interval,
        )? {
            break;
        }
        let required = qualified
            .full_sources
            .first()
            .context("qualified snapshot has no full source")?
            .content_length
            .checked_add(args.disk_reserve_bytes)
            .context("snapshot disk requirement overflow")?;
        let available = disk_available(layout.mount(inactive))?;
        ::metrics::gauge!(DISK_AVAILABLE).set(available as f64);
        if available < required {
            tracing::warn!(mount = ?inactive, available, required, "inactive snapshot mount lacks download runway");
            sleep_interruptible(&exit, args.scan_interval);
            continue;
        }
        generation::clear_mount(layout.mount(inactive))?;
        let partial = layout.partial_dir(inactive);
        fs::create_dir(&partial).with_context(|| format!("create {}", partial.display()))?;
        generation::sync_dir(layout.mount(inactive))?;

        let result = acquire_candidate(
            &gossip,
            (
                &args.snapshot_peers,
                args.scan_interval,
                args.incremental_seek_timeout,
            ),
            &policy,
            &qualified,
            inactive,
            &partial,
            &exit,
        );
        let candidate = match result {
            Ok(Some(candidate)) => candidate,
            Ok(None) => {
                let _ = generation::remove_generation(&partial);
                break;
            }
            Err(error) => {
                tracing::warn!(%error, "snapshot candidate failed");
                let _ = generation::remove_generation(&partial);
                sleep_interruptible(&exit, args.scan_interval);
                continue;
            }
        };

        let old = publication.read().unwrap().active.clone();
        if !improves(old.as_deref(), candidate.incremental_slot) {
            generation::remove_generation(&candidate.dir)?;
            continue;
        }
        let candidate = Arc::new(layout.finalize_partial(candidate)?);
        let next_pointer = layout.publish_generation(&candidate, old.as_deref())?;
        {
            let mut state = publication.write().unwrap();
            state.active = Some(candidate.clone());
            state.retired = old;
        }
        pointer = Some(next_pointer);
        publish_active_metrics(Some(&candidate));
        ::metrics::counter!(PUBLICATIONS).increment(1);
        tracing::info!(full_slot = candidate.full_slot, incremental_slot = candidate.incremental_slot, dir = %candidate.dir.display(), "snapshot generation published");
    }

    tracing::info!("shutting down snapshot cache");
    gossip.shutdown();
    Ok(())
}

fn connect_gossip(
    args: &cli::CliArgs,
    identity: Arc<Keypair>,
    exit: &AtomicBool,
) -> anyhow::Result<GossipTable> {
    loop {
        match GossipTable::connect(identity.clone(), &args.entrypoints, args.gossip_host) {
            Ok(gossip) => return Ok(gossip),
            Err(error) if !exit.load(Ordering::Relaxed) => {
                tracing::warn!(%error, "gossip connect failed; retrying");
                std::thread::sleep(Duration::from_secs(5));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn current_peers(gossip: &GossipTable, configured: &[SnapshotPeer]) -> Vec<SnapshotPeer> {
    let mut peers = configured.to_vec();
    peers.extend(gossip.all_peers().iter().filter_map(|(peer, _)| {
        peer.rpc().map(|addr| SnapshotPeer::Gossip {
            pubkey: *peer.pubkey(),
            addr,
        })
    }));
    peers
}

fn acquire_candidate(
    gossip: &GossipTable,
    scan: (&[SnapshotPeer], Duration, Duration),
    policy: &SnapshotPolicy,
    qualified: &bm_snapshot::QualifiedSnapshot,
    mount: Mount,
    partial: &Path,
    exit: &AtomicBool,
) -> anyhow::Result<Option<Generation>> {
    let (configured, retry, incremental_seek_timeout) = scan;
    let full_name = qualified.pair.full_filename();
    let full_path = partial.join(&full_name);
    let Some(full_receipt) =
        transfer_sources(&qualified.full_sources, &full_path, policy, "full", exit)?
    else {
        return Ok(None);
    };

    let incremental_started = Instant::now();
    let original_incremental = IncrementalSnapshotName {
        base_slot: qualified.pair.full_slot,
        slot: qualified.pair.incremental_slot,
        hash: qualified.pair.incremental_hash,
    };
    let incremental = loop {
        if exit.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let current = current_peers(gossip, configured);
        let fallback_peers = peer_union(&qualified.pair.peers, &current);
        let fresh =
            bm_snapshot::qualify_freshest_incremental(&current, qualified.pair.full_slot, policy);
        let exact = || {
            bm_snapshot::qualify_exact_incremental(&fallback_peers, original_incremental, policy)
        };
        let selected = choose_incremental(fresh, exact);
        if incremental_seek_expired(incremental_started.elapsed(), incremental_seek_timeout) {
            anyhow::bail!(
                "incremental seek expired after {:?} for downloaded full {}",
                incremental_seek_timeout,
                qualified.pair.full_slot,
            );
        }
        match selected {
            Ok(value) => break value,
            Err(error) => {
                ::metrics::gauge!(WAITING_FAST).set(1.0);
                tracing::info!(full_slot = qualified.pair.full_slot, %error, "waiting for fresh or originally discovered fast incremental");
                let remaining =
                    incremental_seek_timeout.saturating_sub(incremental_started.elapsed());
                sleep_interruptible(exit, retry.min(remaining));
            }
        }
    };
    ::metrics::gauge!(WAITING_FAST).set(0.0);
    let incremental_name = incremental.name.filename();
    let incremental_path = partial.join(&incremental_name);
    let Some(incremental_receipt) = transfer_sources(
        &incremental.sources,
        &incremental_path,
        policy,
        "incremental",
        exit,
    )?
    else {
        return Ok(None);
    };
    anyhow::ensure!(
        incremental.name.base_slot == qualified.pair.full_slot,
        "incremental base changed"
    );
    Ok(Some(Generation {
        mount,
        dir: partial.to_owned(),
        full_name,
        full_slot: qualified.pair.full_slot,
        full_len: full_receipt.bytes,
        full_digest: full_receipt.blake3,
        incremental_name,
        incremental_slot: incremental.name.slot,
        incremental_len: incremental_receipt.bytes,
        incremental_digest: incremental_receipt.blake3,
    }))
}

fn peer_union(original: &[SnapshotPeer], current: &[SnapshotPeer]) -> Vec<SnapshotPeer> {
    let mut peers = original.to_vec();
    for peer in current {
        if !peers.contains(peer) {
            peers.push(peer.clone());
        }
    }
    peers
}

fn choose_incremental(
    fresh: anyhow::Result<QualifiedIncremental>,
    exact: impl FnOnce() -> anyhow::Result<QualifiedIncremental>,
) -> anyhow::Result<QualifiedIncremental> {
    fresh.or_else(|_| exact())
}

fn incremental_seek_expired(elapsed: Duration, timeout: Duration) -> bool {
    elapsed >= timeout
}

fn transfer_sources(
    sources: &[QualifiedSource],
    destination: &Path,
    policy: &SnapshotPolicy,
    kind: &'static str,
    exit: &AtomicBool,
) -> anyhow::Result<Option<bm_snapshot::TransferReceipt>> {
    for source in sources {
        if exit.load(Ordering::Relaxed) {
            return Ok(None);
        }
        tracing::info!(
            source = %source.peer,
            filename = source.filename,
            content_length = source.content_length,
            qualified_kbps = source.kbps,
            projected_secs = source.projected_duration.as_secs(),
            kind,
            "archive transfer starting"
        );
        ::metrics::gauge!(DOWNLOAD_ACTIVE, "kind" => kind).set(1.0);
        let started = Instant::now();
        let result =
            bm_snapshot::transfer_to_file_interruptible_receipt(source, destination, policy, exit);
        ::metrics::gauge!(DOWNLOAD_ACTIVE, "kind" => kind).set(0.0);
        match result {
            Ok(receipt) => {
                tracing::info!(
                    source = %source.peer,
                    filename = source.filename,
                    bytes = receipt.bytes,
                    blake3 = %blake3::Hash::from_bytes(receipt.blake3),
                    elapsed_secs = started.elapsed().as_secs(),
                    kind,
                    "archive transfer completed"
                );
                return Ok(Some(receipt));
            }
            Err(error) => {
                ::metrics::counter!(DOWNLOAD_FAILURES, "kind" => kind).increment(1);
                tracing::warn!(source = %source.peer, %error, kind, "archive transfer failed");
                let _ = fs::remove_file(destination);
            }
        }
    }
    anyhow::bail!("all qualified {kind} sources failed")
}

fn wait_for_mount(
    layout: &Layout,
    mount: Mount,
    publication: &Publication,
    pointer: Option<&mut generation::Pointer>,
    grace: Duration,
    exit: &AtomicBool,
    poll: Duration,
) -> anyhow::Result<bool> {
    let mut pointer = pointer;
    loop {
        if exit.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let grace_active = pointer.as_deref().is_some_and(|value| {
            value.retired_mount == Some(mount)
                && generation::now_secs().saturating_sub(value.retired_at) < grace.as_secs()
        });
        if !grace_active {
            let mut state = publication.write().unwrap();
            let leased = state
                .retired
                .as_ref()
                .is_some_and(|value| value.mount == mount && Arc::strong_count(value) > 1);
            if !leased {
                if let Some(pointer) = pointer.as_deref_mut()
                    && pointer.retired_mount == Some(mount)
                    && let Err(error) = layout.clear_retired(pointer)
                {
                    tracing::warn!(%error, mount = ?mount, "could not durably clear retired pointer; mount reuse remains blocked");
                    drop(state);
                    sleep_interruptible(exit, poll);
                    continue;
                }
                if state
                    .retired
                    .as_ref()
                    .is_some_and(|value| value.mount == mount)
                {
                    state.retired = None;
                }
                break;
            }
        }
        let leases = publication
            .read()
            .unwrap()
            .retired
            .as_ref()
            .map_or(0, Arc::strong_count)
            .saturating_sub(1);
        tracing::info!(mount = ?mount, leases, "waiting to reuse retired snapshot mount");
        sleep_interruptible(exit, poll);
    }
    Ok(true)
}

fn publish_active_metrics(generation: Option<&Generation>) {
    ::metrics::gauge!(ACTIVE_FULL_SLOT).set(generation.map_or(0, |value| value.full_slot) as f64);
    ::metrics::gauge!(ACTIVE_INCREMENTAL_SLOT)
        .set(generation.map_or(0, |value| value.incremental_slot) as f64);
}

fn improves(active: Option<&Generation>, incremental_slot: u64) -> bool {
    active.is_none_or(|value| incremental_slot > value.incremental_slot)
}

fn disk_available(path: &Path) -> anyhow::Result<u64> {
    let stat = rustix::fs::statvfs(path).map_err(std::io::Error::from)?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

fn sleep_interruptible(exit: &AtomicBool, duration: Duration) {
    let deadline = Instant::now() + duration;
    while !exit.load(Ordering::Relaxed) && Instant::now() < deadline {
        std::thread::sleep(
            Duration::from_millis(200).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
}

fn load_or_create_identity(path: &Path) -> anyhow::Result<Keypair> {
    if path.exists() {
        secure_identity_permissions(path)?;
        return read_identity(path);
    }
    let parent = path.parent().context("identity path has no parent")?;
    fs::create_dir_all(parent)?;
    let keypair = Keypair::new();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp = parent.join(format!(".identity-{}-{nonce}.tmp", std::process::id()));
    let result = (|| -> anyhow::Result<()> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        solana_keypair::write_keypair(&keypair, &mut file)
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        match fs::hard_link(&tmp, path) {
            Ok(()) => {
                generation::sync_dir(parent)?;
                fs::remove_file(&tmp)?;
                Ok(())
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                fs::remove_file(&tmp)?;
                secure_identity_permissions(path)
            }
            Err(error) => Err(error.into()),
        }
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result?;
    read_identity(path)
}

fn read_identity(path: &Path) -> anyhow::Result<Keypair> {
    solana_keypair::read_keypair_file(path)
        .map_err(|error| anyhow::anyhow!("read identity {}: {error}", path.display()))
}

fn secure_identity_permissions(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let metadata = fs::metadata(path)?;
        if metadata.mode() & 0o777 != 0o600 {
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use generation::Mount;
    use std::path::PathBuf;

    fn active(slot: u64) -> Generation {
        Generation {
            mount: Mount::A,
            dir: PathBuf::from("generation"),
            full_name: "full".into(),
            full_slot: 1,
            full_len: 1,
            full_digest: [1; 32],
            incremental_name: "incremental".into(),
            incremental_slot: slot,
            incremental_len: 1,
            incremental_digest: [2; 32],
        }
    }

    #[test]
    fn publication_requires_strict_slot_improvement() {
        let active = active(20);
        assert!(!improves(Some(&active), 19));
        assert!(!improves(Some(&active), 20));
        assert!(improves(Some(&active), 21));
        assert!(improves(None, 1));
    }

    #[test]
    fn incremental_selection_prefers_fresh_then_exact_fallback() {
        let name = IncrementalSnapshotName {
            base_slot: 10,
            slot: 20,
            hash: solana_hash::Hash::new_unique(),
        };
        let incremental = || QualifiedIncremental {
            name,
            sources: Vec::new(),
        };
        assert_eq!(
            choose_incremental(Ok(incremental()), || panic!("exact fallback must not run"))
                .unwrap()
                .name,
            name
        );
        assert_eq!(
            choose_incremental(Err(anyhow::anyhow!("rolled")), || Ok(incremental()))
                .unwrap()
                .name,
            name
        );
        assert!(
            choose_incremental(Err(anyhow::anyhow!("rolled")), || Err(anyhow::anyhow!(
                "gone"
            )))
            .is_err()
        );
    }

    #[test]
    fn incremental_seek_deadline_is_inclusive() {
        let timeout = Duration::from_secs(30 * 60);
        assert!(!incremental_seek_expired(
            timeout - Duration::from_nanos(1),
            timeout
        ));
        assert!(incremental_seek_expired(timeout, timeout));
        assert!(incremental_seek_expired(
            timeout + Duration::from_secs(1),
            timeout
        ));
    }

    #[test]
    fn exact_fallback_uses_original_and_current_peers_once() {
        let original = SnapshotPeer::base_url("https://original.example").unwrap();
        let current = SnapshotPeer::base_url("https://current.example").unwrap();
        let current_peers = [original.clone(), current.clone()];
        assert_eq!(
            peer_union(std::slice::from_ref(&original), &current_peers),
            vec![original, current]
        );
    }

    #[test]
    fn generated_identity_is_reused() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("identity.json");
        let first = load_or_create_identity(&path).unwrap().pubkey();
        let second = load_or_create_identity(&path).unwrap().pubkey();
        assert_eq!(first, second);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
}
