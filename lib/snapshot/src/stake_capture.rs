//! Sequential capture of every stake-program-owned appendvec record seen by
//! the snapshot scatter. Records are intentionally not deduplicated here: the
//! loader folds them with the same `(slot, av_id, offset)` comparator as the
//! base-index merge.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use anyhow::Context;
use solana_account::{Account, AccountSharedData};
use solana_pubkey::Pubkey;

pub const STAKE_CAPTURE_FILE: &str = "stake-capture.bin";
/// Capability marker written durably alongside the sidecar at finalize. It
/// disambiguates the two indistinguishable `NotFound` cases: a store extracted
/// by a pre-capture build (marker absent → clean intra-epoch downgrade) versus
/// a capture-capable store whose sidecar was lost or deleted (marker present →
/// hard error; the loss must never silently downgrade multi-epoch replay).
pub const STAKE_CAPTURE_MARKER_FILE: &str = "stake-capture.capable";

const MAGIC: [u8; 8] = *b"BMSTKCAP";
// v2 adds a record count + blake3 checksum over the record payload to the file
// header (patched in at finalize). The sidecar duplicates immutable base
// account bytes; without a checksum a parseable corruption (flipped
// `credits_observed`, lamports, rent_epoch…) would silently seed the replay
// stake cache with state that disagrees with the base and diverge reward math.
const VERSION: u32 = 2;
// magic[8] + version u32 + record_count u64 + payload blake3 [32].
const FILE_HEADER_SIZE: u64 = 52;
const COUNT_OFFSET: u64 = 12;

// Record layout (unchanged from v1), followed immediately by `data_len` bytes:
// pubkey[32], slot u64, av_id u64, offset u64, lamports u64,
// rent_epoch u64, data_len u64, av_index u32, executable u32.
const RECORD_HEADER_SIZE: usize = 88;
const DATA_LEN_OFFSET: usize = 72;
const AV_INDEX_OFFSET: usize = 80;
const EXECUTABLE_OFFSET: usize = 84;

fn capture_path(db_dir: &Path) -> PathBuf {
    db_dir.join(STAKE_CAPTURE_FILE)
}

fn capture_tmp_path(db_dir: &Path) -> PathBuf {
    db_dir.join(format!("{STAKE_CAPTURE_FILE}.tmp"))
}

fn marker_path(db_dir: &Path) -> PathBuf {
    db_dir.join(STAKE_CAPTURE_MARKER_FILE)
}

#[derive(Debug)]
struct RecordHeader {
    pubkey: [u8; 32],
    sort_slot: u64,
    sort_av_id: u64,
    offset: u64,
    lamports: u64,
    rent_epoch: u64,
    data_len: u64,
    av_index: u32,
    executable: bool,
}

impl RecordHeader {
    fn encode(&self) -> [u8; RECORD_HEADER_SIZE] {
        let mut bytes = [0u8; RECORD_HEADER_SIZE];
        bytes[..32].copy_from_slice(&self.pubkey);
        bytes[32..40].copy_from_slice(&self.sort_slot.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.sort_av_id.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.offset.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.lamports.to_le_bytes());
        bytes[64..72].copy_from_slice(&self.rent_epoch.to_le_bytes());
        bytes[DATA_LEN_OFFSET..AV_INDEX_OFFSET].copy_from_slice(&self.data_len.to_le_bytes());
        bytes[AV_INDEX_OFFSET..EXECUTABLE_OFFSET].copy_from_slice(&self.av_index.to_le_bytes());
        bytes[EXECUTABLE_OFFSET..].copy_from_slice(&u32::from(self.executable).to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8; RECORD_HEADER_SIZE], path: &Path) -> anyhow::Result<Self> {
        let executable = read_u32(bytes, EXECUTABLE_OFFSET);
        anyhow::ensure!(
            executable <= 1,
            "stake capture {} has invalid executable value {executable}",
            path.display()
        );

        Ok(Self {
            pubkey: bytes[..32].try_into().expect("fixed record header"),
            sort_slot: read_u64(bytes, 32),
            sort_av_id: read_u64(bytes, 40),
            offset: read_u64(bytes, 48),
            lamports: read_u64(bytes, 56),
            rent_epoch: read_u64(bytes, 64),
            data_len: read_u64(bytes, DATA_LEN_OFFSET),
            av_index: read_u32(bytes, AV_INDEX_OFFSET),
            executable: executable == 1,
        })
    }
}

fn read_u64(bytes: &[u8; RECORD_HEADER_SIZE], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("fixed record header"),
    )
}

fn read_u32(bytes: &[u8; RECORD_HEADER_SIZE], offset: usize) -> u32 {
    u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("fixed record header"),
    )
}

/// Append-only writer owned by the single appendvec scatter consumer.
/// Public so an integrated test can build a real v2 sidecar + capability
/// marker without duplicating the on-disk format.
pub struct CaptureWriter {
    out: BufWriter<File>,
    tmp_path: PathBuf,
    final_path: PathBuf,
    records: u64,
    bytes: u64,
    /// Running checksum over every record byte written after the file header;
    /// patched into the header at finalize.
    hasher: blake3::Hasher,
}

impl CaptureWriter {
    pub fn create(db_dir: &Path) -> anyhow::Result<Self> {
        fs::create_dir_all(db_dir)?;
        let final_path = capture_path(db_dir);
        let tmp_path = capture_tmp_path(db_dir);
        let file =
            File::create(&tmp_path).with_context(|| format!("create {}", tmp_path.display()))?;
        let mut out = BufWriter::with_capacity(8 * 1024 * 1024, file);
        out.write_all(&MAGIC)
            .with_context(|| format!("write {} magic", tmp_path.display()))?;
        out.write_all(&VERSION.to_le_bytes())
            .with_context(|| format!("write {} version", tmp_path.display()))?;
        // Count + checksum placeholders, patched at finalize once the record
        // stream is complete.
        out.write_all(&0u64.to_le_bytes())
            .with_context(|| format!("write {} count placeholder", tmp_path.display()))?;
        out.write_all(&[0u8; 32])
            .with_context(|| format!("write {} checksum placeholder", tmp_path.display()))?;
        Ok(Self {
            out,
            tmp_path,
            final_path,
            records: 0,
            bytes: 0,
            hasher: blake3::Hasher::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append(
        &mut self,
        pubkey: [u8; 32],
        sort_slot: u64,
        sort_av_id: u64,
        offset: u64,
        av_index: u32,
        lamports: u64,
        rent_epoch: u64,
        executable: bool,
        data: &[u8],
    ) -> anyhow::Result<()> {
        let data_len =
            u64::try_from(data.len()).context("stake capture data length exceeds u64")?;
        let header = RecordHeader {
            pubkey,
            sort_slot,
            sort_av_id,
            offset,
            lamports,
            rent_epoch,
            data_len,
            av_index,
            executable,
        };
        let encoded = header.encode();
        self.hasher.update(&encoded);
        self.hasher.update(data);
        self.out.write_all(&encoded)?;
        self.out.write_all(data)?;
        self.records = self
            .records
            .checked_add(1)
            .context("stake capture record count overflow")?;
        self.bytes = self
            .bytes
            .checked_add(RECORD_HEADER_SIZE as u64)
            .and_then(|bytes| bytes.checked_add(data_len))
            .context("stake capture byte count overflow")?;
        Ok(())
    }

    /// Publish only after the scatter channel has drained. Patch the header's
    /// record count + payload checksum, flush and sync the temporary file
    /// before the atomic rename makes it visible to readers, then fsync the
    /// db directory so the rename itself is durable — `bank_slot` (written
    /// after this returns) gates store reuse, and a reused store whose sidecar
    /// entry did not survive a crash would silently downgrade to intra-epoch.
    pub fn finalize(mut self) -> anyhow::Result<()> {
        use std::io::{Seek, SeekFrom};

        self.out
            .flush()
            .with_context(|| format!("flush {}", self.tmp_path.display()))?;
        let mut file = self
            .out
            .into_inner()
            .with_context(|| format!("flush {}", self.tmp_path.display()))?;
        file.seek(SeekFrom::Start(COUNT_OFFSET))
            .with_context(|| format!("seek {} header", self.tmp_path.display()))?;
        file.write_all(&self.records.to_le_bytes())
            .with_context(|| format!("patch {} record count", self.tmp_path.display()))?;
        file.write_all(self.hasher.finalize().as_bytes())
            .with_context(|| format!("patch {} checksum", self.tmp_path.display()))?;
        file.sync_all()
            .with_context(|| format!("sync {}", self.tmp_path.display()))?;
        drop(file);
        let db_dir = self
            .final_path
            .parent()
            .expect("capture path has a db parent")
            .to_path_buf();
        // Capability marker BEFORE the sidecar becomes visible, so the single
        // directory fsync below persists both entries and a sidecar can never
        // exist durably without its marker. Content mirrors the file header
        // (magic + version) for forensics; `load` keys on existence only.
        let marker = marker_path(&db_dir);
        let mut marker_bytes = Vec::with_capacity(MAGIC.len() + 4);
        marker_bytes.extend_from_slice(&MAGIC);
        marker_bytes.extend_from_slice(&VERSION.to_le_bytes());
        let mut marker_file = File::create(&marker)
            .with_context(|| format!("create capture marker {}", marker.display()))?;
        marker_file
            .write_all(&marker_bytes)
            .with_context(|| format!("write capture marker {}", marker.display()))?;
        marker_file
            .sync_all()
            .with_context(|| format!("sync capture marker {}", marker.display()))?;
        drop(marker_file);
        fs::rename(&self.tmp_path, &self.final_path).with_context(|| {
            format!(
                "rename {} to {}",
                self.tmp_path.display(),
                self.final_path.display()
            )
        })?;
        File::open(&db_dir)
            .and_then(|dir| dir.sync_all())
            .with_context(|| format!("sync capture directory {}", db_dir.display()))?;
        tracing::info!(
            records = self.records,
            mb = self.bytes / (1024 * 1024),
            path = %self.final_path.display(),
            "stake capture persisted",
        );
        Ok(())
    }
}

/// The exact winner selected for one captured stake pubkey.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedStakeAccount {
    pub sort_slot: u64,
    pub sort_av_id: u64,
    pub av_index: u32,
    pub offset: u64,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub executable: bool,
    pub data: Vec<u8>,
}

impl CapturedStakeAccount {
    pub fn to_account_shared_data(&self) -> AccountSharedData {
        AccountSharedData::from(Account {
            lamports: self.lamports,
            data: self.data.clone(),
            owner: solana_sdk_ids::stake::id(),
            executable: self.executable,
            rent_epoch: self.rent_epoch,
        })
    }
}

/// Load and fold `<db>/stake-capture.bin`. `None` means a genuine pre-capture
/// legacy store (sidecar AND capability marker absent); a marker without its
/// sidecar is a lost/deleted sidecar and fails loud — it must never silently
/// downgrade replay to intra-epoch. Every malformed present file is an error.
pub(super) fn load(db_dir: &Path) -> anyhow::Result<Option<HashMap<Pubkey, CapturedStakeAccount>>> {
    let path = capture_path(db_dir);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let marker = marker_path(db_dir);
            anyhow::ensure!(
                !marker.exists(),
                "stake capture {} is missing but its capability marker {} exists — the store \
                 was extracted with stake capture and the sidecar was lost or deleted; \
                 re-extract to recover (a silent intra-epoch downgrade would hide the loss)",
                path.display(),
                marker.display(),
            );
            return Ok(None);
        }
        Err(error) => return Err(error).with_context(|| format!("open {}", path.display())),
    };
    let file_len = file
        .metadata()
        .with_context(|| format!("stat {}", path.display()))?
        .len();
    let mut reader = BufReader::with_capacity(8 * 1024 * 1024, file);

    let mut magic = [0u8; MAGIC.len()];
    reader.read_exact(&mut magic).with_context(|| {
        format!(
            "stake capture {} has a truncated file header",
            path.display()
        )
    })?;
    anyhow::ensure!(
        magic == MAGIC,
        "stake capture {} has invalid magic",
        path.display()
    );

    let mut version = [0u8; 4];
    reader
        .read_exact(&mut version)
        .with_context(|| format!("stake capture {} has a truncated version", path.display()))?;
    let version = u32::from_le_bytes(version);
    anyhow::ensure!(
        version == VERSION,
        "stake capture {} has unsupported version {version} (expected {VERSION})",
        path.display()
    );
    let mut expected_records = [0u8; 8];
    reader
        .read_exact(&mut expected_records)
        .with_context(|| format!("stake capture {} has a truncated count", path.display()))?;
    let expected_records = u64::from_le_bytes(expected_records);
    let mut expected_checksum = [0u8; 32];
    reader
        .read_exact(&mut expected_checksum)
        .with_context(|| format!("stake capture {} has a truncated checksum", path.display()))?;

    let mut consumed = FILE_HEADER_SIZE;
    let mut records = 0u64;
    let mut hasher = blake3::Hasher::new();
    let mut winners: HashMap<Pubkey, CapturedStakeAccount> = HashMap::new();
    let mut header_bytes = [0u8; RECORD_HEADER_SIZE];
    loop {
        // A zero-byte read is clean EOF. Once any header byte is present, all
        // remaining bytes are mandatory and truncation is corruption.
        let first = reader
            .read(&mut header_bytes[..1])
            .with_context(|| format!("read record header from {}", path.display()))?;
        if first == 0 {
            break;
        }
        reader.read_exact(&mut header_bytes[1..]).with_context(|| {
            format!(
                "stake capture {} has a partial record header",
                path.display()
            )
        })?;
        consumed = consumed
            .checked_add(RECORD_HEADER_SIZE as u64)
            .context("stake capture file position overflow")?;

        let header = RecordHeader::decode(&header_bytes, &path)?;
        let data_len = usize::try_from(header.data_len).with_context(|| {
            format!(
                "stake capture {} record data length {} does not fit usize",
                path.display(),
                header.data_len
            )
        })?;
        let remaining = file_len.checked_sub(consumed).ok_or_else(|| {
            anyhow::anyhow!(
                "stake capture {} is shorter than its parsed headers",
                path.display()
            )
        })?;
        anyhow::ensure!(
            header.data_len <= remaining,
            "stake capture {} record claims {} data bytes with only {remaining} remaining",
            path.display(),
            header.data_len
        );

        let mut data = Vec::new();
        data.try_reserve_exact(data_len).with_context(|| {
            format!(
                "allocate {} bytes for stake capture {} record",
                data_len,
                path.display()
            )
        })?;
        data.resize(data_len, 0);
        reader
            .read_exact(&mut data)
            .with_context(|| format!("stake capture {} has short record data", path.display()))?;
        consumed = consumed
            .checked_add(header.data_len)
            .context("stake capture file position overflow")?;
        hasher.update(&header_bytes);
        hasher.update(&data);
        records = records
            .checked_add(1)
            .context("stake capture record count overflow")?;

        let key = (header.sort_slot, header.sort_av_id, header.offset);
        let pubkey = Pubkey::new_from_array(header.pubkey);
        if winners
            .get(&pubkey)
            .is_some_and(|winner| (winner.sort_slot, winner.sort_av_id, winner.offset) >= key)
        {
            continue;
        }
        winners.insert(
            pubkey,
            CapturedStakeAccount {
                sort_slot: header.sort_slot,
                sort_av_id: header.sort_av_id,
                av_index: header.av_index,
                offset: header.offset,
                lamports: header.lamports,
                rent_epoch: header.rent_epoch,
                executable: header.executable,
                data,
            },
        );
    }

    anyhow::ensure!(
        consumed == file_len,
        "stake capture {} parsed {consumed} of {file_len} bytes",
        path.display()
    );
    anyhow::ensure!(
        records == expected_records,
        "stake capture {} holds {records} records but its header claims {expected_records}",
        path.display()
    );
    let checksum = *hasher.finalize().as_bytes();
    anyhow::ensure!(
        checksum == expected_checksum,
        "stake capture {} payload checksum mismatch — the sidecar duplicates immutable base \
         account state and a corrupt copy must never seed the replay stake cache; delete it (or \
         re-extract) to recover",
        path.display()
    );
    Ok(Some(winners))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy)]
    struct TestRecord<'a> {
        pubkey: [u8; 32],
        slot: u64,
        av_id: u64,
        offset: u64,
        av_index: u32,
        lamports: u64,
        data: &'a [u8],
    }

    fn write_capture(dir: &Path, records: &[TestRecord<'_>]) {
        let mut writer = CaptureWriter::create(dir).unwrap();
        for record in records {
            writer
                .append(
                    record.pubkey,
                    record.slot,
                    record.av_id,
                    record.offset,
                    record.av_index,
                    record.lamports,
                    7,
                    false,
                    record.data,
                )
                .unwrap();
        }
        writer.finalize().unwrap();
        assert!(!capture_tmp_path(dir).exists());
    }

    #[test]
    fn absent_file_is_none() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load(dir.path()).unwrap().is_none());
    }

    /// H2 regression: a lost/deleted sidecar on a capture-capable store must
    /// fail loud (the capability marker survives), never masquerade as a
    /// legacy pre-capture store and silently downgrade to intra-epoch replay.
    #[test]
    fn lost_sidecar_with_capability_marker_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        write_capture(dir.path(), &[]);
        assert!(marker_path(dir.path()).exists());
        assert!(load(dir.path()).unwrap().is_some());

        fs::remove_file(capture_path(dir.path())).unwrap();
        let error = load(dir.path()).unwrap_err().to_string();
        assert!(error.contains("capability marker"), "{error}");

        // Marker gone too → genuine legacy store, clean downgrade.
        fs::remove_file(marker_path(dir.path())).unwrap();
        assert!(load(dir.path()).unwrap().is_none());
    }

    #[test]
    fn fold_uses_exact_merge_comparator() {
        let dir = tempfile::tempdir().unwrap();
        let pubkey = [7u8; 32];
        write_capture(
            dir.path(),
            &[
                TestRecord {
                    pubkey,
                    slot: 10,
                    av_id: 99,
                    offset: 999,
                    av_index: 1,
                    lamports: 100,
                    data: b"old-slot",
                },
                TestRecord {
                    pubkey,
                    slot: 20,
                    av_id: 1,
                    offset: 999,
                    av_index: 2,
                    lamports: 200,
                    data: b"old-av",
                },
                TestRecord {
                    pubkey,
                    slot: 20,
                    av_id: 2,
                    offset: 64,
                    av_index: 3,
                    lamports: 300,
                    data: b"old-offset",
                },
                TestRecord {
                    pubkey,
                    slot: 20,
                    av_id: 2,
                    offset: 128,
                    av_index: 4,
                    lamports: 400,
                    data: b"winner",
                },
            ],
        );

        let winners = load(dir.path()).unwrap().unwrap();
        let winner = &winners[&Pubkey::new_from_array(pubkey)];
        assert_eq!(
            (winner.sort_slot, winner.sort_av_id, winner.offset),
            (20, 2, 128)
        );
        assert_eq!(winner.av_index, 4);
        assert_eq!(winner.lamports, 400);
        assert_eq!(winner.data, b"winner");
    }

    #[test]
    fn zero_lamport_winner_is_retained() {
        let dir = tempfile::tempdir().unwrap();
        let pubkey = [9u8; 32];
        write_capture(
            dir.path(),
            &[
                TestRecord {
                    pubkey,
                    slot: 10,
                    av_id: 0,
                    offset: 0,
                    av_index: 1,
                    lamports: 500,
                    data: b"live",
                },
                TestRecord {
                    pubkey,
                    slot: 11,
                    av_id: 0,
                    offset: 0,
                    av_index: 2,
                    lamports: 0,
                    data: b"",
                },
            ],
        );

        let winners = load(dir.path()).unwrap().unwrap();
        let winner = &winners[&Pubkey::new_from_array(pubkey)];
        assert_eq!(winner.lamports, 0);
        assert_eq!(winner.av_index, 2);
    }

    #[test]
    fn partial_record_header_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        write_capture(dir.path(), &[]);
        let path = capture_path(dir.path());
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(&[1, 2, 3]).unwrap();
        drop(file);
        assert!(load(dir.path()).is_err());
    }

    #[test]
    fn short_record_data_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        write_capture(
            dir.path(),
            &[TestRecord {
                pubkey: [1u8; 32],
                slot: 1,
                av_id: 1,
                offset: 0,
                av_index: 0,
                lamports: 1,
                data: b"abc",
            }],
        );
        let path = capture_path(dir.path());
        let mut bytes = fs::read(&path).unwrap();
        bytes.pop();
        fs::write(path, bytes).unwrap();
        assert!(load(dir.path()).is_err());
    }

    #[test]
    fn bad_magic_and_version_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        write_capture(dir.path(), &[]);
        let path = capture_path(dir.path());
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 0xff;
        fs::write(&path, &bytes).unwrap();
        assert!(load(dir.path()).is_err());

        write_capture(dir.path(), &[]);
        let mut bytes = fs::read(&path).unwrap();
        bytes[MAGIC.len()..MAGIC.len() + 4].copy_from_slice(&99u32.to_le_bytes());
        fs::write(path, bytes).unwrap();
        assert!(load(dir.path()).is_err());
    }

    /// H1 regression: the sidecar duplicates immutable base account bytes, so a
    /// parseable single-byte corruption (e.g. a flipped `credits_observed` or
    /// lamports byte that preserves the record structure) must be rejected by
    /// the payload checksum, never silently seed the replay stake cache.
    #[test]
    fn parseable_payload_corruption_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        write_capture(
            dir.path(),
            &[TestRecord {
                pubkey: [3u8; 32],
                slot: 5,
                av_id: 1,
                offset: 64,
                av_index: 2,
                lamports: 1_000,
                data: b"delegation-bytes",
            }],
        );
        let path = capture_path(dir.path());
        let clean = fs::read(&path).unwrap();
        // Sanity: the untouched file loads.
        assert_eq!(load(dir.path()).unwrap().unwrap().len(), 1);

        // Flip one lamports byte (record header offset 56) — structurally valid.
        let mut corrupt = clean.clone();
        let lamports = FILE_HEADER_SIZE as usize + 56;
        corrupt[lamports] ^= 0x01;
        fs::write(&path, &corrupt).unwrap();
        let error = load(dir.path()).unwrap_err().to_string();
        assert!(error.contains("checksum mismatch"), "{error}");

        // Flip one account-data byte — also structurally valid.
        let mut corrupt = clean.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0x01;
        fs::write(&path, &corrupt).unwrap();
        let error = load(dir.path()).unwrap_err().to_string();
        assert!(error.contains("checksum mismatch"), "{error}");

        // A wrong header record count is rejected even with a matching payload.
        let mut corrupt = clean;
        corrupt[COUNT_OFFSET as usize..COUNT_OFFSET as usize + 8]
            .copy_from_slice(&2u64.to_le_bytes());
        fs::write(&path, &corrupt).unwrap();
        let error = load(dir.path()).unwrap_err().to_string();
        assert!(error.contains("header claims"), "{error}");
    }

    #[test]
    fn invalid_executable_and_data_length_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        let record = TestRecord {
            pubkey: [2u8; 32],
            slot: 1,
            av_id: 1,
            offset: 0,
            av_index: 0,
            lamports: 1,
            data: b"x",
        };
        write_capture(dir.path(), &[record]);
        let path = capture_path(dir.path());
        let mut bytes = fs::read(&path).unwrap();
        let executable = FILE_HEADER_SIZE as usize + EXECUTABLE_OFFSET;
        bytes[executable..executable + 4].copy_from_slice(&2u32.to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        assert!(load(dir.path()).is_err());

        write_capture(dir.path(), &[record]);
        let mut bytes = fs::read(&path).unwrap();
        let data_len = FILE_HEADER_SIZE as usize + DATA_LEN_OFFSET;
        bytes[data_len..data_len + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        fs::write(path, bytes).unwrap();
        assert!(load(dir.path()).is_err());
    }
}
