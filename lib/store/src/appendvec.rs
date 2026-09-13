//! Read-side parser for the agave AppendVec on-disk record layout. The base
//! tier mmaps the snapshot's landed append-vec files verbatim and decodes one
//! record at a known byte offset — there is no rewrite of account data.
//!
//! Byte layout mirrors agave (and bm-snapshot's `av.rs` scatter): 48B
//! `StoredMeta` + 56B `AccountMeta` (u64-padded) + 32B legacy `AccountHash`
//! = 136B fixed overhead, then `data_len` payload bytes, then u64 alignment to
//! the next record.
//!
//! ```text
//! off+0    8   write_version (u64, ignored)
//! off+8    8   data_len (u64)
//! off+16   32  pubkey
//! off+48   8   lamports (u64)         <- AccountMeta
//! off+56   8   rent_epoch (u64)
//! off+64   32  owner
//! off+96   1   executable (u8)
//! off+136  ..  data[data_len]
//! ```

/// 48 (StoredMeta) + 56 (AccountMeta, u64-padded) + 32 (legacy AccountHash).
pub(crate) const STORE_META_OVERHEAD: usize = 136;
/// `AccountMeta` starts immediately after the 48B `StoredMeta`.
const ACCOUNT_META_OFFSET: usize = 48;

/// Borrowed decode of one agave account record. `data` aliases the mmap.
pub struct AvRecord<'a> {
    pub pubkey: [u8; 32],
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub data: &'a [u8],
}

#[inline]
fn read_u64(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(
        buf[off..off + 8]
            .try_into()
            .expect("bounds-checked by caller"),
    )
}

#[inline]
fn read_pubkey(buf: &[u8], off: usize) -> [u8; 32] {
    buf[off..off + 32]
        .try_into()
        .expect("bounds-checked by caller")
}

/// Discover the encoded size from a complete header before bounded payload I/O.
#[cfg(target_os = "linux")]
pub(crate) fn record_size(buf: &[u8], off: usize) -> Result<usize, &'static str> {
    if off
        .checked_add(STORE_META_OVERHEAD)
        .is_none_or(|end| end > buf.len())
    {
        return Err("record header out of bounds");
    }
    let len = usize::try_from(read_u64(buf, off + 8)).map_err(|_| "data_len overflow")?;
    STORE_META_OVERHEAD
        .checked_add(len)
        .ok_or("data_len overflow")
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn header_size_discovery_rejects_truncation_and_overflow() {
    let mut header = vec![0; STORE_META_OVERHEAD];
    assert_eq!(record_size(&header, 0).unwrap(), STORE_META_OVERHEAD);
    assert!(record_size(&header[..STORE_META_OVERHEAD - 1], 0).is_err());
    assert!(record_size(&header, usize::MAX).is_err());
    header[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(record_size(&header, 0).is_err());
}

/// Decode the record whose `StoredMeta` starts at `off`. Errors carry a
/// `&'static str` reason — `Base::get` wraps into `StoreError::Malformed`.
pub fn parse_at(buf: &[u8], off: usize) -> Result<AvRecord<'_>, &'static str> {
    if off
        .checked_add(STORE_META_OVERHEAD)
        .is_none_or(|end| end > buf.len())
    {
        return Err("record header out of bounds");
    }

    let data_len = read_u64(buf, off + 8) as usize;
    let pubkey = read_pubkey(buf, off + 16);

    let am = off + ACCOUNT_META_OFFSET;
    let lamports = read_u64(buf, am);
    let rent_epoch = read_u64(buf, am + 8);
    let owner = read_pubkey(buf, am + 16);
    let executable = buf[am + 48] != 0;

    let data_start = off + STORE_META_OVERHEAD;
    let data_end = data_start
        .checked_add(data_len)
        .ok_or("data_len overflow")?;
    if data_end > buf.len() {
        return Err("record data out of bounds");
    }

    Ok(AvRecord {
        pubkey,
        lamports,
        rent_epoch,
        owner,
        executable,
        data: &buf[data_start..data_end],
    })
}
