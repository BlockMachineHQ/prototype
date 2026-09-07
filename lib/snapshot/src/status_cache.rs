//! Pristine bootstrap status input. Never overwritten by replay/checkpointing.
//! A checksum detects corruption; it does not authenticate the snapshot peer.

use std::{
    fs::{File, OpenOptions},
    io::{BufReader, Read, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_slot_history::SlotHistory;

use crate::status_codec::{self, SlotDelta};

pub const BOOTSTRAP_STATUS_FILE: &str = "bootstrap-status-cache-v1.bin";
const MAGIC: &[u8; 8] = b"BMSCBOOT";
const HEADER_LEN: usize = 8 + 4 + 8 + 32 + 32 + 8 + 32;

#[derive(Clone, Debug)]
pub struct BootstrapStatusCache {
    pub root_slot: Slot,
    pub bank_hash: Hash,
    pub block_id: Hash,
    /// Original selected archive bytes, including legacy error strings and
    /// empty root deltas. Do not reconstruct message hashes from these keys.
    pub wire: Vec<u8>,
}

impl BootstrapStatusCache {
    pub fn validate(&self, history: &SlotHistory) -> Result<Vec<SlotDelta>> {
        let deltas = status_codec::decode(&self.wire).map_err(anyhow::Error::msg)?;
        status_codec::validate(&deltas, self.root_slot, history).map_err(anyhow::Error::msg)?;
        Ok(deltas)
    }

    /// Only extraction calls this, before the bootstrap ready stamp. create_new
    /// deliberately refuses an old/partial sidecar rather than repairing it.
    pub(crate) fn persist(&self, db_dir: &Path) -> Result<()> {
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend(MAGIC);
        header.extend(1u32.to_le_bytes());
        header.extend(self.root_slot.to_le_bytes());
        header.extend(self.bank_hash.as_ref());
        header.extend(self.block_id.as_ref());
        header.extend((self.wire.len() as u64).to_le_bytes());
        let mut digest = blake3::Hasher::new();
        digest.update(&header);
        digest.update(&self.wire);
        header.extend(digest.finalize().as_bytes());
        let path = db_dir.join(BOOTSTRAP_STATUS_FILE);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.write_all(&header)?;
        file.write_all(&self.wire)?;
        file.sync_all()?;
        File::open(db_dir)?.sync_all()?;
        Ok(())
    }
}

/// Mandatory for both pristine startup and checkpoint resume. Identity refers
/// to the immutable manifest, not the later checkpoint root. Checkpoint status
/// must be restored separately; this input is never a resume fallback.
pub fn load_bootstrap_status_cache(
    extract_dir: &Path,
    root_slot: Slot,
    bank_hash: Hash,
    block_id: Hash,
) -> Result<BootstrapStatusCache> {
    let (mut file, header) = open_sidecar(extract_dir, root_slot, bank_hash, block_id)?;
    let mut wire = Vec::new();
    file.read_to_end(&mut wire)?;
    ensure!(
        wire.len() as u64 == u64::from_le_bytes(header[84..92].try_into()?),
        "bootstrap status-cache length mismatch"
    );
    let mut digest = blake3::Hasher::new();
    digest.update(&header[..92]);
    digest.update(&wire);
    ensure!(
        digest.finalize().as_bytes() == &header[92..],
        "bootstrap status-cache checksum mismatch"
    );
    status_codec::visit(wire.as_slice(), |_| Ok(())).map_err(anyhow::Error::msg)?;
    Ok(BootstrapStatusCache {
        root_slot,
        bank_hash,
        block_id,
        wire,
    })
}

/// Existing manifest-only startup callers still fail on missing/corrupt status
/// input, but do not materialize and discard the whole catalog before the
/// driver's explicit load. One root at a time, one sequential sidecar read.
pub(crate) fn verify_bootstrap_status_cache(
    extract_dir: &Path,
    root_slot: Slot,
    bank_hash: Hash,
    block_id: Hash,
) -> Result<()> {
    let (file, header) = open_sidecar(extract_dir, root_slot, bank_hash, block_id)?;
    struct HashingReader {
        file: BufReader<File>,
        digest: blake3::Hasher,
        bytes: u64,
    }
    impl Read for HashingReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let len = self.file.read(buf)?;
            self.digest.update(&buf[..len]);
            self.bytes += len as u64;
            Ok(len)
        }
    }
    let mut reader = HashingReader {
        file: BufReader::new(file),
        digest: blake3::Hasher::new(),
        bytes: 0,
    };
    reader.digest.update(&header[..92]);
    status_codec::visit(&mut reader, |_| Ok(())).map_err(anyhow::Error::msg)?;
    ensure!(
        reader.bytes == u64::from_le_bytes(header[84..92].try_into()?),
        "bootstrap status-cache length mismatch"
    );
    ensure!(
        reader.digest.finalize().as_bytes() == &header[92..],
        "bootstrap status-cache checksum mismatch"
    );
    Ok(())
}

fn open_sidecar(
    extract_dir: &Path,
    root_slot: Slot,
    bank_hash: Hash,
    block_id: Hash,
) -> Result<(File, [u8; HEADER_LEN])> {
    let path = extract_dir.join("db").join(BOOTSTRAP_STATUS_FILE);
    let mut file = File::open(&path).with_context(|| format!(
        "read mandatory pristine status input {}; missing legacy input requires a fresh snapshot", path.display()))?;
    let file_len = file.metadata()?.len();
    ensure!(
        file_len >= HEADER_LEN as u64,
        "truncated bootstrap status-cache sidecar"
    );
    let mut bytes = [0u8; HEADER_LEN];
    file.read_exact(&mut bytes)?;
    ensure!(&bytes[..8] == MAGIC, "invalid bootstrap status-cache magic");
    ensure!(
        u32::from_le_bytes(bytes[8..12].try_into()?) == 1,
        "unsupported bootstrap status-cache version"
    );
    ensure!(
        u64::from_le_bytes(bytes[12..20].try_into()?) == root_slot,
        "bootstrap status-cache root mismatch"
    );
    ensure!(
        &bytes[20..52] == bank_hash.as_ref(),
        "bootstrap status-cache bank hash mismatch"
    );
    ensure!(
        &bytes[52..84] == block_id.as_ref(),
        "bootstrap status-cache protocol block ID mismatch"
    );
    let len = u64::from_le_bytes(bytes[84..92].try_into()?);
    ensure!(
        len == file_len - HEADER_LEN as u64,
        "bootstrap status-cache length mismatch"
    );
    Ok((file, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidecar_requires_exact_identity_and_pristine_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        std::fs::create_dir(&db).unwrap();
        let seed = BootstrapStatusCache {
            root_slot: 0,
            bank_hash: Hash::new_from_array([1; 32]),
            block_id: Hash::new_from_array([2; 32]),
            wire: status_codec::encode(&[(0, true, vec![])]).unwrap(),
        };
        let load = |slot, bank, block| load_bootstrap_status_cache(dir.path(), slot, bank, block);
        assert!(load(0, seed.bank_hash, seed.block_id).is_err());
        seed.validate(&SlotHistory::default()).unwrap();
        seed.persist(&db).unwrap();
        verify_bootstrap_status_cache(dir.path(), 0, seed.bank_hash, seed.block_id).unwrap();
        assert!(seed.persist(&db).is_err());
        assert_eq!(
            load(0, seed.bank_hash, seed.block_id).unwrap().wire,
            seed.wire
        );
        assert!(load(1, seed.bank_hash, seed.block_id).is_err());
        assert!(load(0, seed.block_id, seed.block_id).is_err());
        assert!(load(0, seed.bank_hash, seed.bank_hash).is_err());
        let path = db.join(BOOTSTRAP_STATUS_FILE);
        let original = std::fs::read(&path).unwrap();
        for end in [0, 12, HEADER_LEN - 1, original.len() - 1] {
            std::fs::write(&path, &original[..end]).unwrap();
            assert!(load(0, seed.bank_hash, seed.block_id).is_err());
            assert!(
                verify_bootstrap_status_cache(dir.path(), 0, seed.bank_hash, seed.block_id)
                    .is_err()
            );
        }
        let mut bad = original.clone();
        bad[HEADER_LEN] ^= 1;
        std::fs::write(&path, bad).unwrap();
        assert!(load(0, seed.bank_hash, seed.block_id).is_err());
        assert!(
            verify_bootstrap_status_cache(dir.path(), 0, seed.bank_hash, seed.block_id).is_err()
        );
        let mut bad = original;
        bad.push(0);
        std::fs::write(&path, bad).unwrap();
        assert!(load(0, seed.bank_hash, seed.block_id).is_err());
    }
}
