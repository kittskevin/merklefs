//! Canonical `DirShard` binary encoder and strict zero-copy validator.

use std::sync::Arc;

use crate::error::FormatError;
use crate::hash::{hash_blob, hash_dir_shard, Hash256};

pub const DIR_SHARD_MAGIC: [u8; 4] = *b"MKDS";
pub const FORMAT_VERSION: u16 = 1;
pub const DIR_HEADER_LEN: usize = 64;
pub const DIR_ENTRY_LEN: usize = 64;

/// Frozen format-v1 encoding and safety constants.
pub const MAX_SHARD_BYTES: usize = 256 * 1024;
pub const INLINE_MAX_BYTES: usize = 4 * 1024;
pub const CHUNK_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_ROUTING_DEPTH: usize = 16;
pub const MAX_NAMESPACE_DEPTH: usize = 64;

pub const SHARD_FLAG_RADIX_INTERNAL: u16 = 1 << 0;
pub const ENTRY_FLAG_CHUNKED: u8 = 1 << 0;
pub const ENTRY_FLAG_INLINE: u8 = 1 << 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum EntryKind {
    File = 1,
    Dir = 2,
    Symlink = 3,
    RadixChild = 4,
}

impl EntryKind {
    pub fn from_u8(v: u8) -> Result<Self, FormatError> {
        match v {
            1 => Ok(Self::File),
            2 => Ok(Self::Dir),
            3 => Ok(Self::Symlink),
            4 => Ok(Self::RadixChild),
            _ => Err(FormatError::InvalidKind(v)),
        }
    }
}

/// Owned entry description passed to `DirShardBuilder` and `build_prolly_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntryInput {
    pub name: Vec<u8>,
    pub kind: EntryKind,
    pub flags: u8,
    pub mode: u32,
    pub size: u64,
    pub mtime_ns: i64,
    pub target_id: Hash256,
    /// Inline payload bytes (required for `ENTRY_FLAG_INLINE` and `EntryKind::Symlink`).
    pub inline_data: Option<Vec<u8>>,
}

impl DirEntryInput {
    /// Construct a regular file entry backed by a CAS blob (or inline when `<= INLINE_MAX_BYTES`).
    pub fn file_inline(name: impl Into<Vec<u8>>, mode: u32, mtime_ns: i64, data: Vec<u8>) -> Self {
        let target_id = hash_blob(&data);
        let size = data.len() as u64;
        Self {
            name: name.into(),
            kind: EntryKind::File,
            flags: ENTRY_FLAG_INLINE,
            mode: mode & 0o7777,
            size,
            mtime_ns,
            target_id,
            inline_data: Some(data),
        }
    }

    pub fn file_blob(
        name: impl Into<Vec<u8>>,
        mode: u32,
        size: u64,
        mtime_ns: i64,
        content_id: Hash256,
    ) -> Self {
        Self {
            name: name.into(),
            kind: EntryKind::File,
            flags: 0,
            mode: mode & 0o7777,
            size,
            mtime_ns,
            target_id: content_id,
            inline_data: None,
        }
    }

    pub fn file_chunked(
        name: impl Into<Vec<u8>>,
        mode: u32,
        size: u64,
        mtime_ns: i64,
        extent_id: Hash256,
    ) -> Self {
        Self {
            name: name.into(),
            kind: EntryKind::File,
            flags: ENTRY_FLAG_CHUNKED,
            mode: mode & 0o7777,
            size,
            mtime_ns,
            target_id: extent_id,
            inline_data: None,
        }
    }

    pub fn dir(name: impl Into<Vec<u8>>, mode: u32, mtime_ns: i64, shard_id: Hash256) -> Self {
        Self {
            name: name.into(),
            kind: EntryKind::Dir,
            flags: 0,
            mode: mode & 0o7777,
            size: 0,
            mtime_ns,
            target_id: shard_id,
            inline_data: None,
        }
    }

    pub fn symlink(name: impl Into<Vec<u8>>, mtime_ns: i64, target: impl Into<Vec<u8>>) -> Self {
        let target_vec = target.into();
        let size = target_vec.len() as u64;
        Self {
            name: name.into(),
            kind: EntryKind::Symlink,
            flags: 0,
            mode: 0o777,
            size,
            mtime_ns,
            target_id: Hash256::ZERO,
            inline_data: Some(target_vec),
        }
    }

    pub fn radix_child(min_key: impl Into<Vec<u8>>, child_shard_id: Hash256) -> Self {
        Self {
            name: min_key.into(),
            kind: EntryKind::RadixChild,
            flags: 0,
            mode: 0,
            size: 0,
            mtime_ns: 0,
            target_id: child_shard_id,
            inline_data: None,
        }
    }

    /// Exact incremental byte cost of adding this entry to a `DirShard`.
    pub fn encoded_bytes_cost(&self) -> usize {
        DIR_ENTRY_LEN + self.name.len() + self.inline_data.as_ref().map_or(0, Vec::len)
    }
}

/// Zero-copy entry reference into a `ValidatedShard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirEntryRef<'a> {
    pub name: &'a [u8],
    pub kind: EntryKind,
    pub flags: u8,
    pub mode: u32,
    pub size: u64,
    pub mtime_ns: i64,
    pub target_id: Hash256,
    pub inline_data: Option<&'a [u8]>,
}

impl<'a> DirEntryRef<'a> {
    pub fn to_input(&self) -> DirEntryInput {
        DirEntryInput {
            name: self.name.to_vec(),
            kind: self.kind,
            flags: self.flags,
            mode: self.mode,
            size: self.size,
            mtime_ns: self.mtime_ns,
            target_id: self.target_id,
            inline_data: self.inline_data.map(|s| s.to_vec()),
        }
    }
}

pub fn validate_entry_name(name: &[u8]) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > 255 {
        return Err("name_len must be in 1..=255");
    }
    if name == b"." || name == b".." {
        return Err("name must not be '.' or '..'");
    }
    if name.iter().any(|&b| b == b'/' || b == 0) {
        return Err("name must not contain '/' or NUL");
    }
    Ok(())
}

fn compute_dir_shard_crc(buf: &[u8]) -> u32 {
    let mut crc = crc32c::crc32c(&buf[..36]);
    crc = crc32c::crc32c_append(crc, &[0u8; 4]);
    crc32c::crc32c_append(crc, &buf[40..])
}

pub struct DirShardBuilder;

impl DirShardBuilder {
    /// Encode strictly sorted entries into a canonical `DirShard` and return `(shard_id, bytes)`.
    pub fn encode(
        is_internal: bool,
        entries: &[DirEntryInput],
    ) -> Result<(Hash256, Vec<u8>), FormatError> {
        if is_internal && entries.is_empty() {
            return Err(FormatError::InvalidLayout(
                "radix internal shard must have at least 1 child",
            ));
        }

        let mut string_pool_len: usize = 0;
        let mut inline_pool_len: usize = 0;
        let mut prev_name: Option<&[u8]> = None;

        for (i, e) in entries.iter().enumerate() {
            validate_entry_name(&e.name)
                .map_err(|reason| FormatError::InvalidEntry { index: i, reason })?;
            if let Some(prev) = prev_name {
                if e.name.as_slice() <= prev {
                    return Err(FormatError::UnsortedOrDuplicateEntry { index: i });
                }
            }
            prev_name = Some(&e.name);

            validate_input_fields(is_internal, i, e)?;
            string_pool_len = string_pool_len
                .checked_add(e.name.len())
                .ok_or(FormatError::InvalidLayout("string pool overflow"))?;
            if let Some(ref data) = e.inline_data {
                inline_pool_len = inline_pool_len
                    .checked_add(data.len())
                    .ok_or(FormatError::InvalidLayout("inline pool overflow"))?;
            }
        }

        let entries_bytes = entries
            .len()
            .checked_mul(DIR_ENTRY_LEN)
            .ok_or(FormatError::InvalidLayout("entries section overflow"))?;
        let string_pool_off = DIR_HEADER_LEN
            .checked_add(entries_bytes)
            .ok_or(FormatError::InvalidLayout("string_pool_off overflow"))?;
        let inline_pool_off = string_pool_off
            .checked_add(string_pool_len)
            .ok_or(FormatError::InvalidLayout("inline_pool_off overflow"))?;
        let total_len = inline_pool_off
            .checked_add(inline_pool_len)
            .ok_or(FormatError::InvalidLayout("total_len overflow"))?;

        if total_len > MAX_SHARD_BYTES {
            return Err(FormatError::TooLarge {
                got: total_len,
                max: MAX_SHARD_BYTES,
            });
        }

        let mut buf = vec![0u8; total_len];
        let flags: u16 = if is_internal {
            SHARD_FLAG_RADIX_INTERNAL
        } else {
            0
        };

        // Header (64 bytes, explicit little-endian offsets)
        buf[0..4].copy_from_slice(&DIR_SHARD_MAGIC);
        buf[4..6].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        buf[6..8].copy_from_slice(&flags.to_le_bytes());
        buf[8..12].copy_from_slice(&(entries.len() as u32).to_le_bytes());
        buf[12..16].copy_from_slice(&(DIR_HEADER_LEN as u32).to_le_bytes());
        buf[16..20].copy_from_slice(&(string_pool_off as u32).to_le_bytes());
        buf[20..24].copy_from_slice(&(string_pool_len as u32).to_le_bytes());
        buf[24..28].copy_from_slice(&(inline_pool_off as u32).to_le_bytes());
        buf[28..32].copy_from_slice(&(inline_pool_len as u32).to_le_bytes());
        buf[32..36].copy_from_slice(&(total_len as u32).to_le_bytes());
        // buf[36..40] = crc32c filled below; buf[40..64] = reserved zeros

        let mut str_cursor: usize = 0;
        let mut inline_cursor: usize = 0;

        for (i, e) in entries.iter().enumerate() {
            let off = DIR_HEADER_LEN + i * DIR_ENTRY_LEN;
            let entry_inline_off = if let Some(ref data) = e.inline_data {
                let ioff = inline_cursor as u32;
                buf[inline_pool_off + inline_cursor..inline_pool_off + inline_cursor + data.len()]
                    .copy_from_slice(data);
                inline_cursor += data.len();
                ioff
            } else {
                0u32
            };

            buf[string_pool_off + str_cursor..string_pool_off + str_cursor + e.name.len()]
                .copy_from_slice(&e.name);

            buf[off..off + 4].copy_from_slice(&(str_cursor as u32).to_le_bytes());
            buf[off + 4..off + 6].copy_from_slice(&(e.name.len() as u16).to_le_bytes());
            buf[off + 6] = e.kind as u8;
            buf[off + 7] = e.flags;
            buf[off + 8..off + 12].copy_from_slice(&e.mode.to_le_bytes());
            buf[off + 12..off + 16].copy_from_slice(&entry_inline_off.to_le_bytes());
            buf[off + 16..off + 24].copy_from_slice(&e.size.to_le_bytes());
            buf[off + 24..off + 32].copy_from_slice(&e.mtime_ns.to_le_bytes());
            buf[off + 32..off + 64].copy_from_slice(e.target_id.as_bytes());

            str_cursor += e.name.len();
        }

        let crc = compute_dir_shard_crc(&buf);
        buf[36..40].copy_from_slice(&crc.to_le_bytes());

        let id = hash_dir_shard(&buf);
        Ok((id, buf))
    }
}

fn validate_input_fields(
    is_internal: bool,
    index: usize,
    e: &DirEntryInput,
) -> Result<(), FormatError> {
    if e.flags & !(ENTRY_FLAG_CHUNKED | ENTRY_FLAG_INLINE) != 0 {
        return Err(FormatError::UnknownFlags(e.flags as u32));
    }
    if e.mode & !0o7777 != 0 {
        return Err(FormatError::InvalidEntry {
            index,
            reason: "mode must only contain permission bits 0o7777",
        });
    }
    if is_internal {
        if e.kind != EntryKind::RadixChild {
            return Err(FormatError::InvalidEntry {
                index,
                reason: "internal shard may only contain RadixChild entries",
            });
        }
    } else if e.kind == EntryKind::RadixChild {
        return Err(FormatError::InvalidEntry {
            index,
            reason: "leaf shard must not contain RadixChild entries",
        });
    }

    let is_chunked = (e.flags & ENTRY_FLAG_CHUNKED) != 0;
    let is_inline = (e.flags & ENTRY_FLAG_INLINE) != 0;
    if is_chunked && is_inline {
        return Err(FormatError::InvalidEntry {
            index,
            reason: "CHUNKED and INLINE flags are mutually exclusive",
        });
    }

    match e.kind {
        EntryKind::File => {
            if is_inline {
                let data = e.inline_data.as_ref().ok_or(FormatError::InvalidEntry {
                    index,
                    reason: "INLINE file requires inline_data",
                })?;
                if data.len() > INLINE_MAX_BYTES || data.len() as u64 != e.size {
                    return Err(FormatError::InvalidEntry {
                        index,
                        reason: "INLINE file size exceeds INLINE_MAX_BYTES or mismatches payload",
                    });
                }
                if hash_blob(data) != e.target_id {
                    return Err(FormatError::InvalidEntry {
                        index,
                        reason: "INLINE file target_id must equal BLAKE3 of inline payload",
                    });
                }
            } else {
                if e.inline_data.is_some() {
                    return Err(FormatError::InvalidEntry {
                        index,
                        reason: "non-inline file must not carry inline_data",
                    });
                }
                if is_chunked && e.size == 0 {
                    return Err(FormatError::InvalidEntry {
                        index,
                        reason: "CHUNKED file must have size > 0",
                    });
                }
            }
        }
        EntryKind::Dir => {
            if e.flags != 0 || e.size != 0 || e.inline_data.is_some() {
                return Err(FormatError::InvalidEntry {
                    index,
                    reason: "Dir entry must have flags=0, size=0, no inline_data",
                });
            }
        }
        EntryKind::Symlink => {
            let data = e.inline_data.as_ref().ok_or(FormatError::InvalidEntry {
                index,
                reason: "Symlink requires inline target bytes",
            })?;
            if e.flags != 0
                || e.mode != 0o777
                || !e.target_id.is_zero()
                || data.is_empty()
                || data.len() > INLINE_MAX_BYTES
                || data.len() as u64 != e.size
            {
                return Err(FormatError::InvalidEntry {
                    index,
                    reason: "Symlink must have flags=0, mode=0o777, target_id=ZERO, valid target",
                });
            }
        }
        EntryKind::RadixChild => {
            if e.flags != 0
                || e.mode != 0
                || e.size != 0
                || e.mtime_ns != 0
                || e.inline_data.is_some()
            {
                return Err(FormatError::InvalidEntry {
                    index,
                    reason: "RadixChild must have flags=0, mode=0, size=0, mtime_ns=0",
                });
            }
        }
    }
    Ok(())
}

/// Strictly validated, zero-copy directory shard safe to cache and share across all mounts.
#[derive(Debug, Clone)]
pub struct ValidatedShard {
    id: Hash256,
    bytes: Arc<[u8]>,
    flags: u16,
    entry_count: usize,
    string_pool_off: usize,
    string_pool_len: usize,
    inline_pool_off: usize,
    inline_pool_len: usize,
}

#[inline]
fn read_u16_le(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(b[off..off + 2].try_into().unwrap())
}

#[inline]
fn read_u32_le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(b[off..off + 4].try_into().unwrap())
}

#[inline]
fn read_u64_le(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(b[off..off + 8].try_into().unwrap())
}

#[inline]
fn read_i64_le(b: &[u8], off: usize) -> i64 {
    i64::from_le_bytes(b[off..off + 8].try_into().unwrap())
}

impl ValidatedShard {
    /// Validate raw bytes against every canonical format-v1 invariant.
    ///
    /// When `expected_id` is `Some`, verifies the domain-separated BLAKE3 digest matches.
    pub fn parse(bytes: Arc<[u8]>, expected_id: Option<Hash256>) -> Result<Self, FormatError> {
        if bytes.len() < DIR_HEADER_LEN {
            return Err(FormatError::TooShort {
                got: bytes.len(),
                min: DIR_HEADER_LEN,
            });
        }
        if bytes.len() > MAX_SHARD_BYTES {
            return Err(FormatError::TooLarge {
                got: bytes.len(),
                max: MAX_SHARD_BYTES,
            });
        }

        let magic: [u8; 4] = bytes[0..4].try_into().unwrap();
        if magic != DIR_SHARD_MAGIC {
            return Err(FormatError::InvalidMagic {
                expected: DIR_SHARD_MAGIC,
                got: magic,
            });
        }
        let version = read_u16_le(&bytes, 4);
        if version != FORMAT_VERSION {
            return Err(FormatError::UnsupportedVersion(version));
        }
        let flags = read_u16_le(&bytes, 6);
        if flags & !SHARD_FLAG_RADIX_INTERNAL != 0 {
            return Err(FormatError::UnknownFlags(flags as u32));
        }
        if bytes[40..64].iter().any(|&b| b != 0) {
            return Err(FormatError::NonZeroReserved);
        }

        let entry_count = read_u32_le(&bytes, 8) as usize;
        let entries_off = read_u32_le(&bytes, 12) as usize;
        let string_pool_off = read_u32_le(&bytes, 16) as usize;
        let string_pool_len = read_u32_le(&bytes, 20) as usize;
        let inline_pool_off = read_u32_le(&bytes, 24) as usize;
        let inline_pool_len = read_u32_le(&bytes, 28) as usize;
        let total_len = read_u32_le(&bytes, 32) as usize;
        let header_crc = read_u32_le(&bytes, 36);

        if total_len != bytes.len() {
            return Err(FormatError::LengthMismatch {
                header: total_len,
                actual: bytes.len(),
            });
        }

        // Verify CRC32C and mandatory BLAKE3 digest.
        let computed_crc = compute_dir_shard_crc(&bytes);
        if computed_crc != header_crc {
            return Err(FormatError::CrcMismatch {
                expected: header_crc,
                actual: computed_crc,
            });
        }
        let id = hash_dir_shard(&bytes);
        if let Some(exp) = expected_id {
            if id != exp {
                return Err(FormatError::DigestMismatch {
                    expected: exp,
                    actual: id,
                });
            }
        }

        // Canonical contiguous section layout checks (checked arithmetic, zero slack).
        if entries_off != DIR_HEADER_LEN {
            return Err(FormatError::InvalidLayout("entries_off must be 64"));
        }
        let entries_bytes = entry_count
            .checked_mul(DIR_ENTRY_LEN)
            .ok_or(FormatError::InvalidLayout("entries_bytes overflow"))?;
        let expected_str_off = entries_off
            .checked_add(entries_bytes)
            .ok_or(FormatError::InvalidLayout("string_pool_off overflow"))?;
        if string_pool_off != expected_str_off {
            return Err(FormatError::InvalidLayout(
                "string_pool_off must immediately follow entries",
            ));
        }
        let expected_inline_off = string_pool_off
            .checked_add(string_pool_len)
            .ok_or(FormatError::InvalidLayout("inline_pool_off overflow"))?;
        if inline_pool_off != expected_inline_off {
            return Err(FormatError::InvalidLayout(
                "inline_pool_off must immediately follow string_pool",
            ));
        }
        let expected_total = inline_pool_off
            .checked_add(inline_pool_len)
            .ok_or(FormatError::InvalidLayout("total_len overflow"))?;
        if total_len != expected_total {
            return Err(FormatError::InvalidLayout(
                "total_len must equal inline_pool_off + inline_pool_len",
            ));
        }

        let is_internal = (flags & SHARD_FLAG_RADIX_INTERNAL) != 0;
        if is_internal && entry_count == 0 {
            return Err(FormatError::InvalidLayout(
                "radix internal shard must have entry_count >= 1",
            ));
        }

        let string_pool = &bytes[string_pool_off..string_pool_off + string_pool_len];
        let inline_pool = &bytes[inline_pool_off..inline_pool_off + inline_pool_len];

        let mut str_cursor: usize = 0;
        let mut inline_cursor: usize = 0;
        let mut prev_name: Option<&[u8]> = None;

        for i in 0..entry_count {
            let off = DIR_HEADER_LEN + i * DIR_ENTRY_LEN;
            let name_off = read_u32_le(&bytes, off) as usize;
            let name_len = read_u16_le(&bytes, off + 4) as usize;
            let kind = EntryKind::from_u8(bytes[off + 6])?;
            let eflags = bytes[off + 7];
            let mode = read_u32_le(&bytes, off + 8);
            let inline_off = read_u32_le(&bytes, off + 12) as usize;
            let size = read_u64_le(&bytes, off + 16);
            let mtime_ns = read_i64_le(&bytes, off + 24);
            let target_id = Hash256(bytes[off + 32..off + 64].try_into().unwrap());

            if eflags & !(ENTRY_FLAG_CHUNKED | ENTRY_FLAG_INLINE) != 0 {
                return Err(FormatError::UnknownFlags(eflags as u32));
            }
            if mode & !0o7777 != 0 {
                return Err(FormatError::InvalidEntry {
                    index: i,
                    reason: "mode has bits outside 0o7777",
                });
            }
            if name_off != str_cursor {
                return Err(FormatError::InvalidEntry {
                    index: i,
                    reason: "non-canonical name_off in string_pool",
                });
            }
            let name_end = name_off.checked_add(name_len).ok_or(FormatError::InvalidEntry {
                index: i,
                reason: "name_off + name_len overflow",
            })?;
            if name_end > string_pool_len {
                return Err(FormatError::InvalidEntry {
                    index: i,
                    reason: "name exceeds string_pool",
                });
            }
            let name = &string_pool[name_off..name_end];
            validate_entry_name(name)
                .map_err(|reason| FormatError::InvalidEntry { index: i, reason })?;
            if let Some(prev) = prev_name {
                if name <= prev {
                    return Err(FormatError::UnsortedOrDuplicateEntry { index: i });
                }
            }
            prev_name = Some(name);
            str_cursor = name_end;

            if is_internal {
                if kind != EntryKind::RadixChild {
                    return Err(FormatError::InvalidEntry {
                        index: i,
                        reason: "internal shard contains non-RadixChild entry",
                    });
                }
            } else if kind == EntryKind::RadixChild {
                return Err(FormatError::InvalidEntry {
                    index: i,
                    reason: "leaf shard contains RadixChild entry",
                });
            }

            let is_chunked = (eflags & ENTRY_FLAG_CHUNKED) != 0;
            let is_inline = (eflags & ENTRY_FLAG_INLINE) != 0;
            if is_chunked && is_inline {
                return Err(FormatError::InvalidEntry {
                    index: i,
                    reason: "CHUNKED and INLINE flags are mutually exclusive",
                });
            }

            match kind {
                EntryKind::File => {
                    if is_inline {
                        if size > INLINE_MAX_BYTES as u64 {
                            return Err(FormatError::InvalidEntry {
                                index: i,
                                reason: "INLINE file exceeds INLINE_MAX_BYTES",
                            });
                        }
                        if inline_off != inline_cursor {
                            return Err(FormatError::InvalidEntry {
                                index: i,
                                reason: "non-canonical inline_off",
                            });
                        }
                        let iend = inline_off
                            .checked_add(size as usize)
                            .ok_or(FormatError::InvalidEntry {
                                index: i,
                                reason: "inline_off + size overflow",
                            })?;
                        if iend > inline_pool_len {
                            return Err(FormatError::InvalidEntry {
                                index: i,
                                reason: "inline payload exceeds inline_pool",
                            });
                        }
                        let slice = &inline_pool[inline_off..iend];
                        if hash_blob(slice) != target_id {
                            return Err(FormatError::InvalidEntry {
                                index: i,
                                reason: "INLINE payload BLAKE3 does not match target_id",
                            });
                        }
                        inline_cursor = iend;
                    } else {
                        if inline_off != 0 {
                            return Err(FormatError::InvalidEntry {
                                index: i,
                                reason: "non-inline file must have inline_off=0",
                            });
                        }
                        if is_chunked && size == 0 {
                            return Err(FormatError::InvalidEntry {
                                index: i,
                                reason: "CHUNKED file must have size > 0",
                            });
                        }
                    }
                }
                EntryKind::Dir => {
                    if eflags != 0 || size != 0 || inline_off != 0 {
                        return Err(FormatError::InvalidEntry {
                            index: i,
                            reason: "Dir entry must have flags=0, size=0, inline_off=0",
                        });
                    }
                }
                EntryKind::Symlink => {
                    if eflags != 0
                        || mode != 0o777
                        || !target_id.is_zero()
                        || size == 0
                        || size > INLINE_MAX_BYTES as u64
                    {
                        return Err(FormatError::InvalidEntry {
                            index: i,
                            reason: "invalid Symlink fields",
                        });
                    }
                    if inline_off != inline_cursor {
                        return Err(FormatError::InvalidEntry {
                            index: i,
                            reason: "non-canonical symlink inline_off",
                        });
                    }
                    let iend = inline_off
                        .checked_add(size as usize)
                        .ok_or(FormatError::InvalidEntry {
                            index: i,
                            reason: "symlink inline_off + size overflow",
                        })?;
                    if iend > inline_pool_len {
                        return Err(FormatError::InvalidEntry {
                            index: i,
                            reason: "symlink target exceeds inline_pool",
                        });
                    }
                    inline_cursor = iend;
                }
                EntryKind::RadixChild => {
                    if eflags != 0 || mode != 0 || size != 0 || mtime_ns != 0 || inline_off != 0 {
                        return Err(FormatError::InvalidEntry {
                            index: i,
                            reason: "RadixChild unused fields must be zero",
                        });
                    }
                }
            }
        }

        if str_cursor != string_pool_len {
            return Err(FormatError::InvalidLayout("trailing unused bytes in string_pool"));
        }
        if inline_cursor != inline_pool_len {
            return Err(FormatError::InvalidLayout("trailing unused bytes in inline_pool"));
        }

        Ok(Self {
            id,
            bytes,
            flags,
            entry_count,
            string_pool_off,
            string_pool_len,
            inline_pool_off,
            inline_pool_len,
        })
    }

    #[inline]
    pub fn id(&self) -> Hash256 {
        self.id
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[inline]
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub fn is_radix_internal(&self) -> bool {
        (self.flags & SHARD_FLAG_RADIX_INTERNAL) != 0
    }

    #[inline]
    pub fn entry_count(&self) -> usize {
        self.entry_count
    }

    #[inline]
    pub fn entry_name(&self, idx: usize) -> &[u8] {
        debug_assert!(idx < self.entry_count);
        let off = DIR_HEADER_LEN + idx * DIR_ENTRY_LEN;
        let name_off = read_u32_le(&self.bytes, off) as usize;
        let name_len = read_u16_le(&self.bytes, off + 4) as usize;
        let start = self.string_pool_off + name_off;
        &self.bytes[start..start + name_len]
    }

    pub fn entry(&self, idx: usize) -> DirEntryRef<'_> {
        assert!(idx < self.entry_count);
        let off = DIR_HEADER_LEN + idx * DIR_ENTRY_LEN;
        let name_off = read_u32_le(&self.bytes, off) as usize;
        let name_len = read_u16_le(&self.bytes, off + 4) as usize;
        let kind = EntryKind::from_u8(self.bytes[off + 6]).expect("validated shard");
        let flags = self.bytes[off + 7];
        let mode = read_u32_le(&self.bytes, off + 8);
        let inline_off = read_u32_le(&self.bytes, off + 12) as usize;
        let size = read_u64_le(&self.bytes, off + 16);
        let mtime_ns = read_i64_le(&self.bytes, off + 24);
        let target_id = Hash256(self.bytes[off + 32..off + 64].try_into().unwrap());

        let name_start = self.string_pool_off + name_off;
        let name = &self.bytes[name_start..name_start + name_len];
        let has_inline = (flags & ENTRY_FLAG_INLINE) != 0 || kind == EntryKind::Symlink;
        let inline_data = if has_inline {
            let istart = self.inline_pool_off + inline_off;
            Some(&self.bytes[istart..istart + size as usize])
        } else {
            None
        };

        DirEntryRef {
            name,
            kind,
            flags,
            mode,
            size,
            mtime_ns,
            target_id,
            inline_data,
        }
    }

    pub fn get_entry(&self, idx: usize) -> Option<DirEntryRef<'_>> {
        if idx < self.entry_count {
            Some(self.entry(idx))
        } else {
            None
        }
    }

    pub fn min_key(&self) -> Option<&[u8]> {
        if self.entry_count == 0 {
            None
        } else {
            Some(self.entry_name(0))
        }
    }

    pub fn max_key(&self) -> Option<&[u8]> {
        if self.entry_count == 0 {
            None
        } else {
            Some(self.entry_name(self.entry_count - 1))
        }
    }

    /// Verify that a child shard descended from an internal routing node honors its key bounds.
    pub fn verify_child_bounds(
        &self,
        expected_min: &[u8],
        next_upper_bound: Option<&[u8]>,
    ) -> Result<(), FormatError> {
        let Some(min) = self.min_key() else {
            return Err(FormatError::ChildBoundsMismatch);
        };
        if min != expected_min {
            return Err(FormatError::ChildBoundsMismatch);
        }
        if let Some(upper) = next_upper_bound {
            let max = self.max_key().unwrap();
            if max >= upper {
                return Err(FormatError::ChildBoundsMismatch);
            }
        }
        Ok(())
    }

    /// O(log N) binary search for an exact raw-byte filename. Returns entry index.
    pub fn binary_search_index(&self, name: &[u8]) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.entry_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.entry_name(mid).cmp(name) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    pub fn binary_search(&self, name: &[u8]) -> Option<DirEntryRef<'_>> {
        self.binary_search_index(name).map(|i| self.entry(i))
    }

    /// Returns the number of entries whose `name <= key` (standard `partition_point`).
    pub fn partition_point_le(&self, key: &[u8]) -> usize {
        let mut lo = 0usize;
        let mut hi = self.entry_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.entry_name(mid) <= key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    pub fn iter(&self) -> impl Iterator<Item = DirEntryRef<'_>> {
        (0..self.entry_count).map(|i| self.entry(i))
    }

    #[inline]
    pub fn pool_sizes(&self) -> (usize, usize) {
        (self.string_pool_len, self.inline_pool_len)
    }
}
