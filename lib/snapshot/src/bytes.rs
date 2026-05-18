#[inline]
pub fn read_u64_le(buf: &[u8], off: usize) -> Option<u64> {
    let bytes: [u8; 8] = buf.get(off..off + 8)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

#[inline]
pub fn read_pubkey(buf: &[u8], off: usize) -> Option<[u8; 32]> {
    buf.get(off..off + 32)?.try_into().ok()
}

#[inline]
pub fn u64_align(x: usize) -> usize {
    (x + 7) & !7
}
