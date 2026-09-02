use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use memmap2::{Mmap, MmapOptions};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::base::{Base, IndexEntry};
use crate::error::{Result, StoreError};

const MAGIC: [u8; 8] = *b"BMOWNIDX";
const VERSION: u32 = 1;
const HEADER_LEN: usize = 132;
const STORE_ID_FILE: &str = "store_id";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnerIndexDisposition {
    Built,
    Kept,
}

#[derive(Clone, Debug)]
pub struct OwnerIndexReport {
    pub owner: Pubkey,
    pub disposition: OwnerIndexDisposition,
    pub entries: u64,
    pub duration_ms: u64,
}

#[derive(Clone, Debug)]
pub struct ConvergeReport {
    pub owners: Vec<OwnerIndexReport>,
    pub pruned: usize,
    pub duration_ms: u64,
}

pub(crate) struct OwnerIndex {
    mmap: Mmap,
    count: usize,
}

/// Bootstrap-only streaming writer for one canonical owner index. Snapshot
/// extraction feeds this shard-sized slices so it never retains the complete
/// owner payload in memory.
pub struct SnapshotOwnerIndexWriter {
    path: PathBuf,
    tmp: PathBuf,
    file: BufWriter<File>,
    owner: Pubkey,
    bootstrap_slot: Slot,
    base_count: u64,
    store_id: [u8; 32],
    hasher: blake3::Hasher,
    count: u64,
    last_pubkey: Option<[u8; 32]>,
}

impl SnapshotOwnerIndexWriter {
    pub(crate) fn create(
        db: &Path,
        owner: Pubkey,
        bootstrap_slot: Slot,
        base_count: u64,
    ) -> Result<Self> {
        let meta = db.join("meta");
        fs::create_dir_all(&meta)?;
        let store_id = load_or_create_store_id(&meta)?;
        let dir = db.join("owner_index");
        fs::create_dir_all(&dir)?;
        let path = dir.join(owner_filename(&owner));
        let tmp = tmp_path(&path);
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        let mut file = BufWriter::with_capacity(1024 * 1024, file);
        file.write_all(&[0u8; HEADER_LEN])?;
        Ok(Self {
            path,
            tmp,
            file,
            owner,
            bootstrap_slot,
            base_count,
            store_id,
            hasher: blake3::Hasher::new(),
            count: 0,
            last_pubkey: None,
        })
    }

    pub fn append(&mut self, entries: &[IndexEntry]) -> Result<()> {
        for entry in entries {
            if self.last_pubkey.is_some_and(|last| last >= entry.pubkey) {
                return Err(StoreError::Corrupt(
                    "snapshot owner index entries are not strictly ordered".into(),
                ));
            }
            self.last_pubkey = Some(entry.pubkey);
        }
        let payload = bytemuck::cast_slice(entries);
        self.file.write_all(payload)?;
        self.hasher.update(payload);
        self.count = self
            .count
            .checked_add(entries.len() as u64)
            .ok_or_else(|| StoreError::Corrupt("owner index count overflow".into()))?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<u64> {
        let mut header = [0u8; HEADER_LEN];
        fill_header(
            &mut header,
            self.owner,
            self.bootstrap_slot,
            self.base_count,
            self.store_id,
            self.count,
            self.hasher.finalize().as_bytes(),
        );
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&header)?;
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        drop(self.file);
        fs::rename(&self.tmp, &self.path)?;
        File::open(self.path.parent().expect("owner index has parent"))?.sync_all()?;
        Ok(self.count)
    }
}

impl OwnerIndex {
    fn entry(&self, index: usize) -> IndexEntry {
        let start = HEADER_LEN + index * std::mem::size_of::<IndexEntry>();
        bytemuck::pod_read_unaligned(&self.mmap[start..start + std::mem::size_of::<IndexEntry>()])
    }

    pub(crate) fn entries_for_shard(&self, shard: u8) -> Vec<IndexEntry> {
        let lower = self.partition_point(|entry| entry.pubkey[0] < shard);
        let upper = self.partition_point(|entry| entry.pubkey[0] <= shard);
        (lower..upper).map(|index| self.entry(index)).collect()
    }

    fn partition_point(&self, mut predicate: impl FnMut(IndexEntry) -> bool) -> usize {
        let mut left = 0usize;
        let mut right = self.count;
        while left < right {
            let middle = left + (right - left) / 2;
            if predicate(self.entry(middle)) {
                left = middle + 1;
            } else {
                right = middle;
            }
        }
        left
    }
}

pub(crate) fn load_or_create_store_id(meta: &Path) -> Result<[u8; 32]> {
    let path = meta.join(STORE_ID_FILE);
    match fs::read(&path) {
        Ok(bytes) => bytes
            .try_into()
            .map_err(|_| StoreError::Corrupt("meta/store_id must be exactly 32 bytes".into())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut store_id = [0u8; 32];
            File::open("/dev/urandom")?.read_exact(&mut store_id)?;
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&path)?;
            file.write_all(&store_id)?;
            file.sync_all()?;
            File::open(meta)?.sync_all()?;
            Ok(store_id)
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn converge(
    db: &Path,
    base: Option<&Base>,
    owners: &[Pubkey],
    bootstrap_slot: Slot,
    base_count: u64,
    store_id: [u8; 32],
) -> Result<(ConvergeReport, HashMap<Pubkey, OwnerIndex>)> {
    let started = Instant::now();
    let dir = db.join("owner_index");
    fs::create_dir_all(&dir)?;
    let expected: HashSet<String> = owners.iter().map(owner_filename).collect();
    let mut pruned = 0usize;
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.ends_with(".tmp") || !expected.contains(name.as_ref()) || base.is_none() {
            fs::remove_file(entry.path())?;
            pruned += 1;
        }
    }

    let Some(base) = base else {
        return Ok((
            ConvergeReport {
                owners: Vec::new(),
                pruned,
                duration_ms: started.elapsed().as_millis() as u64,
            },
            HashMap::new(),
        ));
    };

    let mut indexes = HashMap::new();
    let mut reports = Vec::with_capacity(owners.len());
    let mut missing = Vec::new();
    for owner in owners {
        let path = dir.join(owner_filename(owner));
        let validation_started = Instant::now();
        match load_validated(&path, *owner, bootstrap_slot, base_count, store_id) {
            Ok(index) => {
                reports.push(OwnerIndexReport {
                    owner: *owner,
                    disposition: OwnerIndexDisposition::Kept,
                    entries: index.count as u64,
                    duration_ms: validation_started.elapsed().as_millis() as u64,
                });
                indexes.insert(*owner, index);
            }
            Err(StoreError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(*owner);
            }
            Err(StoreError::Io(error)) => return Err(error.into()),
            Err(error) => {
                tracing::warn!(owner = %owner, %error, "rebuilding invalid owner index");
                fs::remove_file(&path)?;
                missing.push(*owner);
            }
        }
    }

    if !missing.is_empty() {
        let built = base.build_owner_entries(&missing)?;
        for (owner, entries) in missing.into_iter().zip(built) {
            let build_started = Instant::now();
            let path = dir.join(owner_filename(&owner));
            write_index(&path, owner, bootstrap_slot, base_count, store_id, &entries)?;
            let index = load_validated(&path, owner, bootstrap_slot, base_count, store_id)?;
            reports.push(OwnerIndexReport {
                owner,
                disposition: OwnerIndexDisposition::Built,
                entries: index.count as u64,
                duration_ms: build_started.elapsed().as_millis() as u64,
            });
            indexes.insert(owner, index);
        }
    }
    reports.sort_by_key(|report| report.owner);
    Ok((
        ConvergeReport {
            owners: reports,
            pruned,
            duration_ms: started.elapsed().as_millis() as u64,
        },
        indexes,
    ))
}

fn write_index(
    path: &Path,
    owner: Pubkey,
    bootstrap_slot: Slot,
    base_count: u64,
    store_id: [u8; 32],
    entries: &[IndexEntry],
) -> Result<()> {
    let tmp = tmp_path(path);
    let payload = bytemuck::cast_slice(entries);
    let checksum = blake3::hash(payload);
    let mut header = [0u8; HEADER_LEN];
    fill_header(
        &mut header,
        owner,
        bootstrap_slot,
        base_count,
        store_id,
        entries.len() as u64,
        checksum.as_bytes(),
    );

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(&header)?;
    file.write_all(payload)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, path)?;
    File::open(path.parent().expect("owner index has parent"))?.sync_all()?;
    Ok(())
}

fn fill_header(
    header: &mut [u8; HEADER_LEN],
    owner: Pubkey,
    bootstrap_slot: Slot,
    base_count: u64,
    store_id: [u8; 32],
    count: u64,
    checksum: &[u8; 32],
) {
    header[0..8].copy_from_slice(&MAGIC);
    header[8..12].copy_from_slice(&VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&count.to_le_bytes());
    header[20..28].copy_from_slice(&bootstrap_slot.to_le_bytes());
    header[28..36].copy_from_slice(&base_count.to_le_bytes());
    header[36..68].copy_from_slice(owner.as_array());
    header[68..100].copy_from_slice(&store_id);
    header[100..132].copy_from_slice(checksum);
}

fn load_validated(
    path: &Path,
    owner: Pubkey,
    bootstrap_slot: Slot,
    base_count: u64,
    store_id: [u8; 32],
) -> Result<OwnerIndex> {
    let file = File::open(path)?;
    let len = usize::try_from(file.metadata()?.len())
        .map_err(|_| StoreError::Corrupt("owner index length exceeds usize".into()))?;
    if len < HEADER_LEN {
        return Err(StoreError::Corrupt(
            "owner index header is truncated".into(),
        ));
    }
    // SAFETY: owner index files are immutable after atomic publication.
    let mmap = unsafe { MmapOptions::new().map(&file)? };
    if mmap[0..8] != MAGIC {
        return Err(StoreError::Corrupt("owner index magic mismatch".into()));
    }
    if read_u32(&mmap, 8) != VERSION {
        return Err(StoreError::Corrupt("owner index version mismatch".into()));
    }
    let count = usize::try_from(read_u64(&mmap, 12))
        .map_err(|_| StoreError::Corrupt("owner index count exceeds usize".into()))?;
    let expected_len = HEADER_LEN
        .checked_add(
            count
                .checked_mul(std::mem::size_of::<IndexEntry>())
                .ok_or_else(|| StoreError::Corrupt("owner index length overflow".into()))?,
        )
        .ok_or_else(|| StoreError::Corrupt("owner index length overflow".into()))?;
    if len != expected_len {
        return Err(StoreError::Corrupt(format!(
            "owner index length {len} disagrees with count {count}"
        )));
    }
    if read_u64(&mmap, 20) != bootstrap_slot {
        return Err(StoreError::Corrupt(
            "owner index bootstrap slot mismatch".into(),
        ));
    }
    if read_u64(&mmap, 28) != base_count {
        return Err(StoreError::Corrupt(
            "owner index base count mismatch".into(),
        ));
    }
    if &mmap[36..68] != owner.as_array() {
        return Err(StoreError::Corrupt("owner index owner mismatch".into()));
    }
    if mmap[68..100] != store_id {
        return Err(StoreError::Corrupt("owner index store id mismatch".into()));
    }
    if mmap[100..132] != *blake3::hash(&mmap[HEADER_LEN..]).as_bytes() {
        return Err(StoreError::Corrupt("owner index checksum mismatch".into()));
    }
    Ok(OwnerIndex { mmap, count })
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("validated header"),
    )
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("validated header"),
    )
}

fn owner_filename(owner: &Pubkey) -> String {
    let mut name = String::with_capacity(68);
    for byte in owner.as_array() {
        use std::fmt::Write as _;
        write!(&mut name, "{byte:02x}").expect("writing to String cannot fail");
    }
    name.push_str(".idx");
    name
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    PathBuf::from(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn entry(shard: u8, suffix: u8) -> IndexEntry {
        let mut pubkey = [0u8; 32];
        pubkey[0] = shard;
        pubkey[31] = suffix;
        IndexEntry {
            pubkey,
            av_index: suffix as u32,
            _pad: 0,
            offset: suffix as u64 * 8,
        }
    }

    #[test]
    fn format_round_trips_unaligned_payload_and_shard_ranges() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let path = dir.path().join(owner_filename(&owner));
        let entries = [entry(1, 1), entry(1, 2), entry(9, 3)];
        write_index(&path, owner, 42, 3, [7u8; 32], &entries).unwrap();
        let index = load_validated(&path, owner, 42, 3, [7u8; 32]).unwrap();

        assert_eq!(index.entries_for_shard(1).len(), 2);
        assert_eq!(index.entries_for_shard(9)[0].pubkey, entries[2].pubkey);
        assert!(index.entries_for_shard(2).is_empty());
    }

    #[test]
    fn validation_binds_owner_store_and_payload() {
        let dir = tempdir().unwrap();
        let owner = Pubkey::new_unique();
        let path = dir.path().join(owner_filename(&owner));
        write_index(&path, owner, 42, 1, [7u8; 32], &[entry(1, 1)]).unwrap();

        assert!(load_validated(&path, Pubkey::new_unique(), 42, 1, [7u8; 32]).is_err());
        assert!(load_validated(&path, owner, 42, 1, [8u8; 32]).is_err());
        let mut bytes = fs::read(&path).unwrap();
        bytes[HEADER_LEN] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(load_validated(&path, owner, 42, 1, [7u8; 32]).is_err());
    }

    #[test]
    fn snapshot_writer_matches_canonical_format_and_rejects_disorder() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("db");
        let owner = Pubkey::new_unique();
        let entries = [entry(1, 1), entry(1, 2), entry(9, 3)];

        let mut writer = SnapshotOwnerIndexWriter::create(&db, owner, 42, 3).unwrap();
        writer.append(&entries[..1]).unwrap();
        writer.append(&entries[1..]).unwrap();
        assert_eq!(writer.finish().unwrap(), 3);

        let store_id: [u8; 32] = fs::read(db.join("meta/store_id"))
            .unwrap()
            .try_into()
            .unwrap();
        let canonical = db.join("owner_index").join(owner_filename(&owner));
        let expected = db.join("expected.idx");
        write_index(&expected, owner, 42, 3, store_id, &entries).unwrap();
        assert_eq!(fs::read(&canonical).unwrap(), fs::read(expected).unwrap());
        load_validated(&canonical, owner, 42, 3, store_id).unwrap();

        let mut disordered =
            SnapshotOwnerIndexWriter::create(&db, Pubkey::new_unique(), 42, 3).unwrap();
        assert!(disordered.append(&[entries[1], entries[0]]).is_err());
    }
}
