use super::*;
use std::{
    io::{BufRead, Read, Write},
    net::{SocketAddr, TcpListener},
};

struct Peer {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    task: Option<JoinHandle<()>>,
}

impl Peer {
    fn new(archive: Option<Vec<u8>>, rpc_hash: Hash) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let exit = stop.clone();
        let task = std::thread::spawn(move || {
            while !exit.load(Ordering::Relaxed) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("accept: {error}"),
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let (status, body) =
                    if request.starts_with("GET /genesis.tar.bz2 ") {
                        match &archive {
                            Some(bytes) => ("200 OK", bytes.clone()),
                            None => ("404 Not Found", vec![]),
                        }
                    } else {
                        assert!(request.starts_with("POST / "), "{request}");
                        let mut body = vec![0; length];
                        reader.read_exact(&mut body).unwrap();
                        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        assert_eq!(request["method"], "getGenesisHash");
                        ("200 OK", serde_json::to_vec(&serde_json::json!({
                        "jsonrpc": "2.0", "id": request["id"], "result": rpc_hash.to_string(),
                    })).unwrap())
                    };
                write!(stream, "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                stream.write_all(&body).unwrap();
            }
        });
        Self {
            address,
            stop,
            task: Some(task),
        }
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.task.take().unwrap().join().unwrap();
    }
}

fn archive(genesis: &GenesisConfig) -> Vec<u8> {
    let directory = tempfile::tempdir().unwrap();
    genesis.write(directory.path()).unwrap();
    let encoder = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::fast());
    let mut tar = tar::Builder::new(encoder);
    tar.append_path_with_name(directory.path().join("genesis.bin"), "genesis.bin")
        .unwrap();
    tar.into_inner().unwrap().finish().unwrap()
}

fn acquire(directory: &Path, hash: Hash, peers: &[SocketAddr]) -> Result<GenesisConfig> {
    ensure_genesis(
        directory,
        hash,
        Duration::from_secs(2),
        &AtomicBool::new(false),
        || Ok(peers.to_vec()),
    )
}

#[test]
fn genesis_download_falls_back_and_cache_needs_no_discovery_or_rpc() {
    let directory = tempfile::tempdir().unwrap();
    let genesis = GenesisConfig::default();
    let unavailable = Peer::new(None, genesis.hash());
    let wrong_rpc = Peer::new(Some(archive(&genesis)), Hash::new_unique());
    let good = Peer::new(Some(archive(&genesis)), genesis.hash());
    assert_eq!(
        acquire(
            directory.path(),
            genesis.hash(),
            &[unavailable.address, wrong_rpc.address, good.address]
        )
        .unwrap()
        .hash(),
        genesis.hash()
    );
    drop((unavailable, wrong_rpc, good));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    let cached = ensure_genesis(
        directory.path(),
        genesis.hash(),
        Duration::from_secs(2),
        &AtomicBool::new(false),
        || panic!("cached genesis must not discover peers"),
    )
    .unwrap();
    assert_eq!(cached.hash(), genesis.hash());
}

#[test]
fn genesis_snapshot_candidate_404_falls_back_to_gossip_unless_pinned_only() {
    let genesis = GenesisConfig::default();
    let snapshot = Peer::new(None, genesis.hash());
    let gossip = Peer::new(Some(archive(&genesis)), genesis.hash());
    let peers = genesis_candidates(
        vec![snapshot.address],
        [snapshot.address, gossip.address],
        false,
    );
    assert_eq!(peers, vec![snapshot.address, gossip.address]);
    let directory = tempfile::tempdir().unwrap();
    assert_eq!(
        acquire(directory.path(), genesis.hash(), &peers)
            .unwrap()
            .hash(),
        genesis.hash()
    );

    let peers = genesis_candidates(vec![snapshot.address], [gossip.address], true);
    assert_eq!(peers, vec![snapshot.address]);
    let directory = tempfile::tempdir().unwrap();
    let error = acquire(directory.path(), genesis.hash(), &peers)
        .unwrap_err()
        .to_string();
    assert!(error.contains("404"), "{error}");
    assert!(
        error.contains(&format!("http://{}/genesis.tar.bz2", snapshot.address)),
        "{error}"
    );
    assert!(!error.contains("Unable to open"), "{error}");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn genesis_rejects_wrong_hash_rpc_and_malformed_archive_without_publishing() {
    let genesis = GenesisConfig::default();
    for (bytes, expected, rpc_hash) in [
        (archive(&genesis), Hash::new_unique(), genesis.hash()),
        (archive(&genesis), genesis.hash(), Hash::new_unique()),
        (b"not an archive".to_vec(), genesis.hash(), genesis.hash()),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let peer = Peer::new(Some(bytes), rpc_hash);
        assert!(acquire(directory.path(), expected, &[peer.address]).is_err());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}

#[test]
fn genesis_existing_invalid_input_is_preserved_without_discovery() {
    let directory = tempfile::tempdir().unwrap();
    let genesis = GenesisConfig::default();
    genesis.write(directory.path()).unwrap();
    let file = directory.path().join("genesis.bin");
    let original = std::fs::read(&file).unwrap();
    for bytes in [original, b"corrupt genesis".to_vec()] {
        std::fs::write(&file, &bytes).unwrap();
        assert!(
            ensure_genesis(
                directory.path(),
                Hash::new_unique(),
                Duration::from_secs(2),
                &AtomicBool::new(false),
                || panic!("invalid existing genesis must not discover peers")
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&file).unwrap(), bytes);
    }
}

#[test]
fn genesis_cancelled_before_discovery_leaves_no_output() {
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    assert!(
        ensure_genesis(
            &cache,
            Hash::new_unique(),
            Duration::from_secs(2),
            &AtomicBool::new(true),
            || panic!("cancelled acquisition must not discover peers")
        )
        .is_err()
    );
    assert!(!cache.exists());
}
