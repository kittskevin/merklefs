//! Canonical `ExtentShard` binary encoder and strict validator for large chunked files.

use std::sync::Arc;

use crate::error::FormatError;
use crate::hash::{hash_extent_shard, Hash256};

pub const EXTENT_SHARD_MAGIC: [u8; 4] = *b"MKEX";
pub const EXTENT_VERSION: u16 = 1;
pub const EXTENT_HEADER_LEN: usize = 32;
pub const MIN_CHUNK_SIZE: u32 = 64 * 1024;
pub const DEFAULT_CHUNK_SIZE: u32 = 4 * 1024 * 1024;
pub const MAX_CHUNK_SIZE: u32 = 16 * 1024 * 1024;
pub const MAX_EXTENT_SHARD_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_EXTENT_CHUNKS: usize = (MAX_EXTENT_SHARD_BYTES - EXTENT_HEADER_LEN) / 32;

fn compute_extent_crc(buf: &[u8]) -> u32 {
    let mut crc = crc32c::crc32c(&buf[..24]);
    crc = crc32c::crc32c_append(crc, &[0u8; 4]);
    crc32c::crc32c_append(crc, &buf[28..])
}

fn validate_chunk_params(file_size: u64, chunk_size: u32, chunk_count: usize) -> Result<(), FormatError> {
    if file_size == 0 {
        return Err(FormatError::InvalidExtent("file_size must be > 0"));
    }
    if !chunk_size.is_power_of_two() || !(MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE).contains(&chunk_size) {
        return Err(FormatError::InvalidExtent(
            "chunk_size must be a power of two in [64 KiB, 16 MiB]",
        ));
    }
    let cs = chunk_size as u64;
    let expected_count = file_size.div_ceil(cs);
    if expected_count != chunk_count as u64 || chunk_count == 0 {
        return Err(FormatError::InvalidExtent(
            "chunk_count must equal ceil(file_size / chunk_size)",
        ));
    }
    Ok(())
}

pub struct ExtentShardBuilder;

impl ExtentShardBuilder {
    pub fn encode(
        file_size: u64,
        chunk_size: u32,
        chunk_ids: &[Hash256],
    ) -> Result<(Hash256, Vec<u8>), FormatError> {
        validate_chunk_params(file_size, chunk_size, chunk_ids.len())?;

        let body_len = chunk_ids
            .len()
            .checked_mul(32)
            .ok_or(FormatError::InvalidExtent("chunk_ids byte length overflow"))?;
        let total_len = EXTENT_HEADER_LEN
            .checked_add(body_len)
            .ok_or(FormatError::InvalidExtent("total extent length overflow"))?;
        if total_len > MAX_EXTENT_SHARD_BYTES {
            return Err(FormatError::TooLarge {
                got: total_len,
                max: MAX_EXTENT_SHARD_BYTES,
            });
        }

        let mut buf = vec![0u8; total_len];
        buf[0..4].copy_from_slice(&EXTENT_SHARD_MAGIC);
        buf[4..6].copy_from_slice(&EXTENT_VERSION.to_le_bytes());
        buf[6..8].copy_from_slice(&0u16.to_le_bytes()); // flags = 0
        buf[8..12].copy_from_slice(&chunk_size.to_le_bytes());
        buf[12..16].copy_from_slice(&(chunk_ids.len() as u32).to_le_bytes());
        buf[16..24].copy_from_slice(&file_size.to_le_bytes());
        // buf[24..28] = crc32c; buf[28..32] = reserved = 0

        for (i, cid) in chunk_ids.iter().enumerate() {
            let off = EXTENT_HEADER_LEN + i * 32;
            buf[off..off + 32].copy_from_slice(cid.as_bytes());
        }

        let crc = compute_extent_crc(&buf);
        buf[24..28].copy_from_slice(&crc.to_le_bytes());

        let id = hash_extent_shard(&buf);
        Ok((id, buf))
    }
}

#[derive(Debug, Clone)]
pub struct ValidatedExtent {
    id: Hash256,
    bytes: Arc<[u8]>,
    chunk_size: u32,
    chunk_count: usize,
    file_size: u64,
}

impl ValidatedExtent {
    pub fn parse(
        bytes: Arc<[u8]>,
        expected_id: Option<Hash256>,
        expected_file_size: Option<u64>,
    ) -> Result<Self, FormatError> {
        if bytes.len() < EXTENT_HEADER_LEN {
            return Err(FormatError::TooShort {
                got: bytes.len(),
                min: EXTENT_HEADER_LEN,
            });
        }
        if bytes.len() > MAX_EXTENT_SHARD_BYTES {
            return Err(FormatError::TooLarge {
                got: bytes.len(),
                max: MAX_EXTENT_SHARD_BYTES,
            });
        }

        let magic: [u8; 4] = bytes[0..4].try_into().unwrap();
        if magic != EXTENT_SHARD_MAGIC {
            return Err(FormatError::InvalidMagic {
                expected: EXTENT_SHARD_MAGIC,
                got: magic,
            });
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
        if version != EXTENT_VERSION {
            return Err(FormatError::UnsupportedVersion(version));
        }
        let flags = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
        if flags != 0 {
            return Err(FormatError::UnknownFlags(flags as u32));
        }
        let chunk_size = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let chunk_count = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
        let file_size = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let header_crc = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
        let reserved = u32::from_le_bytes(bytes[28..32].try_into().unwrap());
        if reserved != 0 {
            return Err(FormatError::NonZeroReserved);
        }

        validate_chunk_params(file_size, chunk_size, chunk_count)?;
        if let Some(exp_size) = expected_file_size {
            if file_size != exp_size {
                return Err(FormatError::FileSizeMismatch {
                    expected: exp_size,
                    actual: file_size,
                });
            }
        }

        let expected_len = EXTENT_HEADER_LEN
            .checked_add(
                chunk_count
                    .checked_mul(32)
                    .ok_or(FormatError::InvalidExtent("chunk table overflow"))?,
            )
            .ok_or(FormatError::InvalidExtent("total extent length overflow"))?;
        if bytes.len() != expected_len {
            return Err(FormatError::LengthMismatch {
                header: expected_len,
                actual: bytes.len(),
            });
        }

        let computed_crc = compute_extent_crc(&bytes);
        if computed_crc != header_crc {
            return Err(FormatError::CrcMismatch {
                expected: header_crc,
                actual: computed_crc,
            });
        }
        let id = hash_extent_shard(&bytes);
        if let Some(exp) = expected_id {
            if id != exp {
                return Err(FormatError::DigestMismatch {
                    expected: exp,
                    actual: id,
                });
            }
        }

        Ok(Self {
            id,
            bytes,
            chunk_size,
            chunk_count,
            file_size,
        })
    }

    #[inline]
    pub fn id(&self) -> Hash256 {
        self.id
    }

    #[inline]
    pub fn chunk_size(&self) -> u32 {
        self.chunk_size
    }

    #[inline]
    pub fn chunk_count(&self) -> usize {
        self.chunk_count
    }

    #[inline]
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    #[inline]
    pub fn chunk_id(&self, idx: usize) -> Hash256 {
        assert!(idx < self.chunk_count);
        let off = EXTENT_HEADER_LEN + idx * 32;
        Hash256(self.bytes[off..off + 32].try_into().unwrap())
    }

    /// Exact logical length of chunk `idx` (final chunk is unpadded).
    #[inline]
    pub fn chunk_len(&self, idx: usize) -> u32 {
        assert!(idx < self.chunk_count);
        let cs = self.chunk_size as u64;
        let start = (idx as u64) * cs;
        let rem = self.file_size - start;
        rem.min(cs) as u32
    }

    #[inline]
    pub fn chunk_index_for_offset(&self, offset: u64) -> Option<(usize, u32)> {
        if offset >= self.file_size {
            return None;
        }
        let cs = self.chunk_size as u64;
        Some(((offset / cs) as usize, (offset % cs) as u32))
    }
}
