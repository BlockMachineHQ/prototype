//! AccountRecord byte layout. The only place in the crate that touches the
//! on-disk delta record format. Any layout change requires a `SCHEMA_VERSION`
//! bump + rebuild.
//!
//! ```text
//! off  size  field
//! 0    8     modification_slot: u64 LE
//! 8    8     lamports: u64 LE
//! 16   8     rent_epoch: u64 LE
//! 24   32    owner: [u8; 32]
//! 56   1     executable: u8
//! 57   3     _pad: [u8; 3]      (align next u32)
//! 60   4     data_len: u32 LE
//! 64   ..    data: [u8; data_len]
//! ```
//!
//! No per-record hash (no bank-hash verification, by design).

pub const HEADER_LEN: usize = 64;

const OFF_MODIFICATION_SLOT: usize = 0;
const OFF_LAMPORTS: usize = 8;
const OFF_RENT_EPOCH: usize = 16;
const OFF_OWNER: usize = 24;
const OFF_EXECUTABLE: usize = 56;
const OFF_DATA_LEN: usize = 60;
const OFF_DATA: usize = 64;

/// Borrowed view over a freshly-decoded record. `data` aliases into the
/// caller's buffer; copy out via `.to_vec()` when ownership is needed.
pub struct RecordView<'a> {
    pub modification_slot: u64,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub data: &'a [u8],
}

/// Encode a full record into `out`, REPLACING its contents (the buffer is
/// cleared first — callers reuse a single `Vec<u8>` across many writes
/// without reallocating; `commit_slot` relies on the clearing).
pub fn write_record(
    out: &mut Vec<u8>,
    modification_slot: u64,
    lamports: u64,
    rent_epoch: u64,
    owner: &[u8; 32],
    executable: bool,
    data: &[u8],
) {
    let data_len: u32 = data
        .len()
        .try_into()
        .expect("account data exceeds u32::MAX; agave caps at 10 MiB");

    out.clear();
    out.reserve(HEADER_LEN + data.len());

    out.extend_from_slice(&modification_slot.to_le_bytes());
    out.extend_from_slice(&lamports.to_le_bytes());
    out.extend_from_slice(&rent_epoch.to_le_bytes());
    out.extend_from_slice(owner);
    out.push(executable as u8);
    out.extend_from_slice(&[0u8; 3]);
    out.extend_from_slice(&data_len.to_le_bytes());
    out.extend_from_slice(data);
    debug_assert_eq!(out.len(), HEADER_LEN + data.len());
}

/// Decode a record. Errors carry a `&'static str` reason — the caller
/// (`AccountsStore::get`) wraps into `StoreError::Malformed`.
pub fn read_record(bytes: &[u8]) -> Result<RecordView<'_>, &'static str> {
    if bytes.len() < HEADER_LEN {
        return Err("record shorter than 64-byte header");
    }
    let modification_slot = u64::from_le_bytes(
        bytes[OFF_MODIFICATION_SLOT..OFF_MODIFICATION_SLOT + 8]
            .try_into()
            .expect("len-checked above"),
    );
    let lamports = u64::from_le_bytes(
        bytes[OFF_LAMPORTS..OFF_LAMPORTS + 8]
            .try_into()
            .expect("len-checked above"),
    );
    let rent_epoch = u64::from_le_bytes(
        bytes[OFF_RENT_EPOCH..OFF_RENT_EPOCH + 8]
            .try_into()
            .expect("len-checked above"),
    );
    let mut owner = [0u8; 32];
    owner.copy_from_slice(&bytes[OFF_OWNER..OFF_OWNER + 32]);
    let executable = bytes[OFF_EXECUTABLE] != 0;
    let data_len = u32::from_le_bytes(
        bytes[OFF_DATA_LEN..OFF_DATA_LEN + 4]
            .try_into()
            .expect("len-checked above"),
    ) as usize;

    if bytes.len() != HEADER_LEN + data_len {
        return Err("record length disagrees with data_len header");
    }
    let data = &bytes[OFF_DATA..OFF_DATA + data_len];

    Ok(RecordView {
        modification_slot,
        lamports,
        rent_epoch,
        owner,
        executable,
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(
        modification_slot: u64,
        lamports: u64,
        rent_epoch: u64,
        owner: [u8; 32],
        executable: bool,
        data: &[u8],
    ) {
        let mut buf = Vec::new();
        write_record(
            &mut buf,
            modification_slot,
            lamports,
            rent_epoch,
            &owner,
            executable,
            data,
        );
        let view = read_record(&buf).unwrap();
        assert_eq!(view.modification_slot, modification_slot);
        assert_eq!(view.lamports, lamports);
        assert_eq!(view.rent_epoch, rent_epoch);
        assert_eq!(view.owner, owner);
        assert_eq!(view.executable, executable);
        assert_eq!(view.data, data);
    }

    #[test]
    fn empty_data() {
        roundtrip(0, 0, 0, [0xAA; 32], false, &[]);
    }

    #[test]
    fn small_data() {
        roundtrip(99, 1_000_000, 42, [0x42; 32], true, b"hello");
    }

    #[test]
    fn ten_kib_data() {
        let data: Vec<u8> = (0..10 * 1024).map(|i| (i % 251) as u8).collect();
        roundtrip(u64::MAX, u64::MAX, u64::MAX - 1, [0x7F; 32], false, &data);
    }

    #[test]
    fn truncated_header_errors() {
        assert!(read_record(&[0u8; 63]).is_err());
    }

    #[test]
    fn data_len_mismatch_errors() {
        let mut buf = Vec::new();
        write_record(&mut buf, 7, 1, 0, &[0; 32], false, b"abc");
        buf.truncate(buf.len() - 1);
        assert!(read_record(&buf).is_err());
    }
}
