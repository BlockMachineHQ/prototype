//! Opt-in bounded rooted-write shape capture, not account contents or replay input.
//! Binary format: BMWRITE1; frames tagged 1 (slot:u64, writes:u32, deletes:u32,
//! writes=[pubkey:32,data_len:u64,live:u8], deletes=[pubkey:32]); terminal tag 0
//! followed by completed frame count:u32. Integers are little-endian. A missing
//! terminal record means interrupted/failed capture and must be rejected.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;

use solana_pubkey::Pubkey;

use crate::store::AccountWrite;

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_SLOTS: u32 = 256;

pub(crate) struct WriteTrace {
    writer: BufWriter<File>,
    bytes: usize,
    slots: u32,
}

impl WriteTrace {
    pub(crate) fn from_env() -> io::Result<Option<Self>> {
        std::env::var_os("BM_STORAGE_WRITE_TRACE")
            .map(|path| Self::create(Path::new(&path)))
            .transpose()
    }

    fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        writer.write_all(b"BMWRITE1")?;
        Ok(Self {
            writer,
            bytes: 8,
            slots: 0,
        })
    }

    /// Returns true after writing a terminal record. Never partially admits a
    /// frame due to the configured byte bound. I/O failure leaves no valid footer.
    pub(crate) fn record(
        &mut self,
        slot: u64,
        writes: &[AccountWrite<'_>],
        deletes: &[Pubkey],
    ) -> io::Result<bool> {
        let size = writes
            .len()
            .checked_mul(41)
            .and_then(|n| deletes.len().checked_mul(32).and_then(|d| n.checked_add(d)))
            .and_then(|n| n.checked_add(17));
        if self.slots == MAX_SLOTS || size.is_none_or(|n| n > MAX_BYTES - self.bytes - 5) {
            self.finish()?;
            return Ok(true);
        }
        let size = size.expect("bounded frame size checked");
        self.writer.write_all(&[1])?;
        self.writer.write_all(&slot.to_le_bytes())?;
        self.writer
            .write_all(&(writes.len() as u32).to_le_bytes())?;
        self.writer
            .write_all(&(deletes.len() as u32).to_le_bytes())?;
        for write in writes {
            self.writer.write_all(write.pubkey.as_array())?;
            self.writer
                .write_all(&(write.data.len() as u64).to_le_bytes())?;
            self.writer.write_all(&[u8::from(write.lamports != 0)])?;
        }
        for key in deletes {
            self.writer.write_all(key.as_array())?;
        }
        self.bytes += size;
        self.slots += 1;
        if self.slots == MAX_SLOTS {
            self.finish()?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn finish(&mut self) -> io::Result<()> {
        self.writer.write_all(&[0])?;
        self.writer.write_all(&self.slots.to_le_bytes())?;
        self.writer.flush()?;
        tracing::info!(
            slots = self.slots,
            bytes = self.bytes + 5,
            "rooted write shape capture complete"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capture_is_bounded_and_refuses_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("writes.bin");
        let mut trace = WriteTrace::create(&path).unwrap();
        assert!(WriteTrace::create(&path).is_err());
        for slot in 0..u64::from(MAX_SLOTS) {
            assert_eq!(
                trace.record(slot, &[], &[]).unwrap(),
                slot + 1 == u64::from(MAX_SLOTS)
            );
        }
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(&bytes[..8], b"BMWRITE1");
        assert_eq!(bytes.len(), 8 + 17 * MAX_SLOTS as usize + 5);
        assert_eq!(&bytes[bytes.len() - 5..], &[0, 0, 1, 0, 0]);
    }

    #[test]
    fn oversized_frame_is_not_partially_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("writes.bin");
        let mut trace = WriteTrace::create(&path).unwrap();
        let deletes = vec![Pubkey::default(); MAX_BYTES / 32];
        assert!(trace.record(7, &[], &deletes).unwrap());
        assert_eq!(std::fs::read(path).unwrap(), b"BMWRITE1\0\0\0\0\0");
    }
}
