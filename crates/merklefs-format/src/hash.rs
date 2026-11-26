//! Domain-separated streaming BLAKE3 content addressing (`Hash256`).

use crate::error::FormatError;
use std::fmt;

pub const CTX_DIR_SHARD_V1: &str = "merklefs.dir_shard.v1";
pub const CTX_EXTENT_SHARD_V1: &str = "merklefs.extent_shard.v1";
pub const CTX_BLOB_V1: &str = "merklefs.blob.v1";
pub const CTX_TRIGRAM_INDEX_V1: &str = "merklefs.trigram_index.v1";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Hash256(pub [u8; 32]);

impl Hash256 {
    pub const ZERO: Self = Self([0u8; 32]);

    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0 == [0u8; 32]
    }

    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(64);
        for &b in &self.0 {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        out
    }

    pub fn from_hex(s: &str) -> Result<Self, FormatError> {
        let bytes = s.as_bytes();
        if bytes.len() != 64 {
            return Err(FormatError::InvalidHex("expected 64 hex chars"));
        }
        let mut out = [0u8; 32];
        for i in 0..32 {
            let hi = decode_nibble(bytes[i * 2])?;
            let lo = decode_nibble(bytes[i * 2 + 1])?;
            out[i] = (hi << 4) | lo;
        }
        Ok(Self(out))
    }
}

fn decode_nibble(b: u8) -> Result<u8, FormatError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(FormatError::InvalidHex("non-hex character")),
    }
}

impl fmt::Display for Hash256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for Hash256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hash256({})", &self.to_hex()[..16])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Domain {
    DirShard,
    ExtentShard,
    Blob,
    TrigramIndex,
}

impl Domain {
    #[inline]
    pub const fn context(self) -> &'static str {
        match self {
            Domain::DirShard => CTX_DIR_SHARD_V1,
            Domain::ExtentShard => CTX_EXTENT_SHARD_V1,
            Domain::Blob => CTX_BLOB_V1,
            Domain::TrigramIndex => CTX_TRIGRAM_INDEX_V1,
        }
    }
}

/// Streaming domain-separated BLAKE3 hasher (never requires buffering multi-GB payloads).
pub struct DomainHasher {
    inner: blake3::Hasher,
}

impl DomainHasher {
    pub fn new(domain: Domain) -> Self {
        Self {
            inner: blake3::Hasher::new_derive_key(domain.context()),
        }
    }

    #[inline]
    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    #[inline]
    pub fn finalize(self) -> Hash256 {
        Hash256(*self.inner.finalize().as_bytes())
    }
}

#[inline]
pub fn hash_dir_shard(bytes: &[u8]) -> Hash256 {
    let mut h = DomainHasher::new(Domain::DirShard);
    h.update(bytes);
    h.finalize()
}

#[inline]
pub fn hash_extent_shard(bytes: &[u8]) -> Hash256 {
    let mut h = DomainHasher::new(Domain::ExtentShard);
    h.update(bytes);
    h.finalize()
}

#[inline]
pub fn hash_blob(bytes: &[u8]) -> Hash256 {
    let mut h = DomainHasher::new(Domain::Blob);
    h.update(bytes);
    h.finalize()
}

#[inline]
pub fn hash_trigram_index(bytes: &[u8]) -> Hash256 {
    let mut h = DomainHasher::new(Domain::TrigramIndex);
    h.update(bytes);
    h.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domain_separation_and_streaming_equivalence() {
        let payload = b"hello merklefs";
        let h_shard = hash_dir_shard(payload);
        let h_ext = hash_extent_shard(payload);
        let h_blob = hash_blob(payload);
        assert_ne!(h_shard, h_ext);
        assert_ne!(h_shard, h_blob);
        assert_ne!(h_ext, h_blob);

        let mut streaming = DomainHasher::new(Domain::Blob);
        streaming.update(&payload[..5]);
        streaming.update(&payload[5..]);
        assert_eq!(streaming.finalize(), h_blob);

        let hex = h_blob.to_hex();
        assert_eq!(Hash256::from_hex(&hex).unwrap(), h_blob);
    }
}
