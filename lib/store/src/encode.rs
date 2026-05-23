//! AccountRecord byte layout. The only place in the crate that touches
//! the on-disk value format for the `accounts` CF.
//!
//! ```text
//! off  size  field
//! 0    8     lamports: u64 LE
//! 8    32    owner: [u8; 32]
//! 40   1     executable: u8
//! 41   3     _pad: [u8; 3]      (align next u32)
//! 44   4     data_len: u32 LE
//! 48   ..    data: [u8; data_len]
//! ```
//!
//! No `rent_epoch` (matches the columnar predecessor; wire serves 0).
//! No per-record hash (no bank-hash verification, by design).

pub const HEADER_LEN: usize = 48;

const OFF_LAMPORTS: usize = 0;
const OFF_OWNER: usize = 8;
const OFF_EXECUTABLE: usize = 40;
const OFF_DATA_LEN: usize = 44;
const OFF_DATA: usize = 48;

/// Borrowed view over a freshly-decoded record. `data` aliases into the
/// caller's buffer; copy out via `.to_vec()` when ownership is needed.
pub struct RecordView<'a> {
    pub lamports: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub data: &'a [u8],
}

/// Append a full record into `out`. Pre-sizes the buffer so callers can
/// reuse a single `Vec<u8>` across many writes without reallocating.
pub fn write_record(
    out: &mut Vec<u8>,
    lamports: u64,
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

    out.extend_from_slice(&lamports.to_le_bytes());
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
        return Err("record shorter than 48-byte header");
    }
    let lamports = u64::from_le_bytes(
        bytes[OFF_LAMPORTS..OFF_LAMPORTS + 8]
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
        lamports,
        owner,
        executable,
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(lamports: u64, owner: [u8; 32], executable: bool, data: &[u8]) {
        let mut buf = Vec::new();
        write_record(&mut buf, lamports, &owner, executable, data);
        let view = read_record(&buf).unwrap();
        assert_eq!(view.lamports, lamports);
        assert_eq!(view.owner, owner);
        assert_eq!(view.executable, executable);
        assert_eq!(view.data, data);
    }

    #[test]
    fn empty_data() {
        roundtrip(0, [0xAA; 32], false, &[]);
    }

    #[test]
    fn small_data() {
        roundtrip(1_000_000, [0x42; 32], true, b"hello");
    }

    #[test]
    fn ten_kib_data() {
        let data: Vec<u8> = (0..10 * 1024).map(|i| (i % 251) as u8).collect();
        roundtrip(u64::MAX, [0x7F; 32], false, &data);
    }

    #[test]
    fn truncated_header_errors() {
        assert!(read_record(&[0u8; 47]).is_err());
    }

    #[test]
    fn data_len_mismatch_errors() {
        let mut buf = Vec::new();
        write_record(&mut buf, 1, &[0; 32], false, b"abc");
        buf.truncate(buf.len() - 1);
        assert!(read_record(&buf).is_err());
    }
}
