//! Canonical `MKTG` v1 binary `TrigramShard` format, strict untrusted validator,
//! canonical LEB128 delta-varint postings, `DocTable` vs `DirShard` Merkle verifier,
//! and unified `Inline` / `Blob` / `ExtentShard` file readers.

use std::os::unix::fs::FileExt;

use merklefs_cas::CasStore;
use merklefs_format::{
    EntryKind, Hash256, ProllyCursor, ENTRY_FLAG_CHUNKED, ENTRY_FLAG_INLINE, MAX_NAMESPACE_DEPTH,
};

use crate::error::IndexError;

pub const TRIGRAM_MAGIC: [u8; 4] = *b"MKTG";
pub const TRIGRAM_VERSION: u16 = 1;
pub const TRIGRAM_HEADER_LEN: usize = 80;
pub const TRIGRAM_ENTRY_LEN: usize = 12;

/// Header flag: trigrams are ASCII-lowercased (`b'A'..=b'Z'` -> `b'a'..=b'z'`). Required in v1.
pub const TG_FLAG_ASCII_LOWER: u16 = 1 << 0;

/// DocRecord flags. `DOC_FLAG_BINARY` and `DOC_FLAG_TOO_LARGE` are mutually exclusive.
pub const DOC_FLAG_BINARY: u8 = 1 << 0;
pub const DOC_FLAG_TOO_LARGE: u8 = 1 << 1;
pub const DOC_FLAG_INLINE: u8 = 1 << 2;
pub const DOC_FLAG_CHUNKED: u8 = 1 << 3;
pub const DOC_FLAGS_KNOWN_MASK: u8 =
    DOC_FLAG_BINARY | DOC_FLAG_TOO_LARGE | DOC_FLAG_INLINE | DOC_FLAG_CHUNKED;

pub const MAX_INDEX_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_INDEX_DOCS: u32 = 4_000_000;
pub const MAX_INDEX_TRIGRAMS: u32 = 16_777_216;
pub const MAX_REL_PATH_LEN: usize = 4096;
pub const DEFAULT_MAX_INDEXED_FILE_BYTES: u32 = 4 * 1024 * 1024;
pub const BINARY_SNIFF_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocInput {
    pub target_id: Hash256,
    pub file_size: u64,
    pub doc_flags: u8,
    pub rel_path: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
pub struct DocRef<'a> {
    pub doc_id: u32,
    pub target_id: Hash256,
    pub file_size: u64,
    pub doc_flags: u8,
    pub rel_path: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrigramEntry {
    pub trigram: [u8; 3],
    pub post_off: u32,
    pub post_len: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrigramHeader {
    pub target_shard_id: Hash256,
    pub doc_count: u32,
    pub trigram_count: u32,
    pub doc_offsets_off: u32,
    pub doc_records_off: u32,
    pub trigrams_off: u32,
    pub postings_off: u32,
    pub postings_len: u32,
    pub max_indexed_file_bytes: u32,
}

/// Validated, immutable `MKTG` v1 trigram index decoded strictly with `from_le_bytes` (zero unsafe).
#[derive(Debug)]
pub struct ValidatedTrigramIndex {
    buf: Vec<u8>,
    header: TrigramHeader,
}

impl ValidatedTrigramIndex {
    /// Encode a canonical, deterministic `MKTG` v1 binary index.
    pub fn encode(
        target_shard_id: Hash256,
        max_indexed_file_bytes: u32,
        docs: &[DocInput],
        postings: &[([u8; 3], Vec<u32>)],
    ) -> Result<Vec<u8>, IndexError> {
        if docs.len() > MAX_INDEX_DOCS as usize {
            return Err(IndexError::InvalidFormat("doc_count exceeds MAX_INDEX_DOCS"));
        }
        if postings.len() > MAX_INDEX_TRIGRAMS as usize {
            return Err(IndexError::InvalidFormat(
                "trigram_count exceeds MAX_INDEX_TRIGRAMS",
            ));
        }

        let doc_count = docs.len() as u32;
        let trigram_count = postings.len() as u32;
        let doc_offsets_off = TRIGRAM_HEADER_LEN as u32;
        let doc_records_off = doc_offsets_off
            .checked_add(
                doc_count
                    .checked_mul(4)
                    .ok_or(IndexError::InvalidFormat("doc_offsets overflow"))?,
            )
            .ok_or(IndexError::InvalidFormat("doc_records_off overflow"))?;

        let mut doc_offsets: Vec<u32> = Vec::with_capacity(docs.len());
        let mut doc_records_buf: Vec<u8> = Vec::new();

        for (i, d) in docs.iter().enumerate() {
            validate_canonical_rel_path(&d.rel_path)?;
            if i > 0 && docs[i - 1].rel_path >= d.rel_path {
                return Err(IndexError::InvalidFormat("docs not strictly sorted by rel_path"));
            }
            if (d.doc_flags & !DOC_FLAGS_KNOWN_MASK) != 0 {
                return Err(IndexError::InvalidFormat("unknown doc_flags bits"));
            }
            if (d.doc_flags & DOC_FLAG_BINARY) != 0 && (d.doc_flags & DOC_FLAG_TOO_LARGE) != 0 {
                return Err(IndexError::InvalidFormat(
                    "DOC_FLAG_BINARY and DOC_FLAG_TOO_LARGE are mutually exclusive",
                ));
            }
            if (d.doc_flags & DOC_FLAG_INLINE) != 0 && (d.doc_flags & DOC_FLAG_CHUNKED) != 0 {
                return Err(IndexError::InvalidFormat(
                    "DOC_FLAG_INLINE and DOC_FLAG_CHUNKED are mutually exclusive",
                ));
            }
            let off: u32 = doc_records_buf
                .len()
                .try_into()
                .map_err(|_| IndexError::InvalidFormat("doc_records exceeds u32"))?;
            doc_offsets.push(off);
            doc_records_buf.extend_from_slice(d.target_id.as_bytes());
            doc_records_buf.extend_from_slice(&d.file_size.to_le_bytes());
            doc_records_buf.push(d.doc_flags);
            doc_records_buf.extend_from_slice(&(d.rel_path.len() as u16).to_le_bytes());
            doc_records_buf.extend_from_slice(&d.rel_path);
        }

        // Pad DocRecords end to 4-byte boundary for TrigramTable alignment.
        let pad_len = (4 - (doc_records_buf.len() % 4)) % 4;
        doc_records_buf.resize(doc_records_buf.len() + pad_len, 0u8);

        let trigrams_off = doc_records_off
            .checked_add(
                doc_records_buf
                    .len()
                    .try_into()
                    .map_err(|_| IndexError::InvalidFormat("doc_records_buf overflow"))?,
            )
            .ok_or(IndexError::InvalidFormat("trigrams_off overflow"))?;
        let trigrams_bytes = trigram_count
            .checked_mul(TRIGRAM_ENTRY_LEN as u32)
            .ok_or(IndexError::InvalidFormat("trigrams_bytes overflow"))?;
        let postings_off = trigrams_off
            .checked_add(trigrams_bytes)
            .ok_or(IndexError::InvalidFormat("postings_off overflow"))?;

        let mut trigram_table_buf: Vec<u8> = Vec::with_capacity(trigrams_bytes as usize);
        let mut postings_pool: Vec<u8> = Vec::new();

        for (i, (tg, doc_ids)) in postings.iter().enumerate() {
            if i > 0 && postings[i - 1].0 >= *tg {
                return Err(IndexError::InvalidFormat("trigrams not strictly sorted"));
            }
            if doc_ids.is_empty() {
                return Err(IndexError::InvalidFormat("empty posting list not allowed"));
            }
            let post_off: u32 = postings_pool
                .len()
                .try_into()
                .map_err(|_| IndexError::InvalidFormat("postings_pool exceeds u32"))?;
            let start = postings_pool.len();
            encode_delta_postings(doc_ids, doc_count, &mut postings_pool)?;
            let post_len: u32 = (postings_pool.len() - start)
                .try_into()
                .map_err(|_| IndexError::InvalidFormat("post_len exceeds u32"))?;

            trigram_table_buf.extend_from_slice(tg);
            trigram_table_buf.push(0u8);
            trigram_table_buf.extend_from_slice(&post_off.to_le_bytes());
            trigram_table_buf.extend_from_slice(&post_len.to_le_bytes());
        }

        let postings_len: u32 = postings_pool
            .len()
            .try_into()
            .map_err(|_| IndexError::InvalidFormat("postings_len exceeds u32"))?;
        let total_len = (postings_off as usize)
            .checked_add(postings_len as usize)
            .ok_or(IndexError::InvalidFormat("total_len overflow"))?;
        if total_len > MAX_INDEX_BYTES {
            return Err(IndexError::InvalidFormat(
                "encoded index exceeds MAX_INDEX_BYTES",
            ));
        }

        let mut out = Vec::with_capacity(total_len);
        out.extend_from_slice(&TRIGRAM_MAGIC);
        out.extend_from_slice(&TRIGRAM_VERSION.to_le_bytes());
        out.extend_from_slice(&TG_FLAG_ASCII_LOWER.to_le_bytes());
        out.extend_from_slice(target_shard_id.as_bytes());
        out.extend_from_slice(&doc_count.to_le_bytes());
        out.extend_from_slice(&trigram_count.to_le_bytes());
        out.extend_from_slice(&doc_offsets_off.to_le_bytes());
        out.extend_from_slice(&doc_records_off.to_le_bytes());
        out.extend_from_slice(&trigrams_off.to_le_bytes());
        out.extend_from_slice(&postings_off.to_le_bytes());
        out.extend_from_slice(&postings_len.to_le_bytes());
        out.extend_from_slice(&max_indexed_file_bytes.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        debug_assert_eq!(out.len(), TRIGRAM_HEADER_LEN);

        for off in doc_offsets {
            out.extend_from_slice(&off.to_le_bytes());
        }
        out.extend_from_slice(&doc_records_buf);
        out.extend_from_slice(&trigram_table_buf);
        out.extend_from_slice(&postings_pool);
        debug_assert_eq!(out.len(), total_len);

        let crc = crc32c::crc32c(&out);
        out[76..80].copy_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    /// Parse and strictly validate an untrusted `MKTG` v1 buffer.
    pub fn parse_and_validate(
        buf: Vec<u8>,
        expected_shard_id: Option<Hash256>,
    ) -> Result<Self, IndexError> {
        if buf.len() < TRIGRAM_HEADER_LEN || buf.len() > MAX_INDEX_BYTES {
            return Err(IndexError::InvalidFormat("index length out of bounds"));
        }
        if buf[0..4] != TRIGRAM_MAGIC {
            return Err(IndexError::InvalidFormat("invalid MKTG magic"));
        }
        let version = read_u16(&buf, 4);
        if version != TRIGRAM_VERSION {
            return Err(IndexError::InvalidFormat("unsupported MKTG version"));
        }
        let flags = read_u16(&buf, 6);
        if flags != TG_FLAG_ASCII_LOWER {
            return Err(IndexError::InvalidFormat("unsupported or missing MKTG flags"));
        }
        let target_shard_id = Hash256(buf[8..40].try_into().unwrap());
        if let Some(exp) = expected_shard_id {
            if target_shard_id != exp {
                return Err(IndexError::TargetShardMismatch {
                    expected: exp,
                    actual: target_shard_id,
                });
            }
        }
        let doc_count = read_u32(&buf, 40);
        let trigram_count = read_u32(&buf, 44);
        let doc_offsets_off = read_u32(&buf, 48);
        let doc_records_off = read_u32(&buf, 52);
        let trigrams_off = read_u32(&buf, 56);
        let postings_off = read_u32(&buf, 60);
        let postings_len = read_u32(&buf, 64);
        let max_indexed_file_bytes = read_u32(&buf, 68);
        let reserved = read_u32(&buf, 72);
        let stored_crc = read_u32(&buf, 76);

        if reserved != 0 {
            return Err(IndexError::InvalidFormat("non-zero header reserved field"));
        }

        let mut crc = crc32c::crc32c(&buf[0..76]);
        crc = crc32c::crc32c_append(crc, &[0u8; 4]);
        crc = crc32c::crc32c_append(crc, &buf[80..]);
        if crc != stored_crc {
            return Err(IndexError::CrcMismatch {
                expected: stored_crc,
                actual: crc,
            });
        }

        if doc_count > MAX_INDEX_DOCS || trigram_count > MAX_INDEX_TRIGRAMS {
            return Err(IndexError::InvalidFormat("counts exceed limits"));
        }

        if doc_offsets_off != TRIGRAM_HEADER_LEN as u32 {
            return Err(IndexError::InvalidFormat("doc_offsets_off must be 80"));
        }
        let expected_doc_records_off = (TRIGRAM_HEADER_LEN as u32)
            .checked_add(
                doc_count
                    .checked_mul(4)
                    .ok_or(IndexError::InvalidFormat("doc_offsets size overflow"))?,
            )
            .ok_or(IndexError::InvalidFormat("doc_records_off overflow"))?;
        if doc_records_off != expected_doc_records_off {
            return Err(IndexError::InvalidFormat("doc_records_off mismatch"));
        }
        if trigrams_off < doc_records_off || (trigrams_off % 4) != 0 {
            return Err(IndexError::InvalidFormat("invalid or unaligned trigrams_off"));
        }
        let expected_postings_off = trigrams_off
            .checked_add(
                trigram_count
                    .checked_mul(TRIGRAM_ENTRY_LEN as u32)
                    .ok_or(IndexError::InvalidFormat("trigrams table overflow"))?,
            )
            .ok_or(IndexError::InvalidFormat("postings_off overflow"))?;
        if postings_off != expected_postings_off {
            return Err(IndexError::InvalidFormat("postings_off mismatch"));
        }
        let expected_total = (postings_off as usize)
            .checked_add(postings_len as usize)
            .ok_or(IndexError::InvalidFormat("postings end overflow"))?;
        if expected_total != buf.len() {
            return Err(IndexError::InvalidFormat(
                "file length does not match postings end",
            ));
        }

        let doc_records_bytes = (trigrams_off - doc_records_off) as usize;
        let mut cursor = 0usize;
        let mut prev_path: Option<&[u8]> = None;

        for i in 0..(doc_count as usize) {
            let off_pos = (doc_offsets_off as usize) + i * 4;
            let rel_off = read_u32(&buf, off_pos) as usize;
            if rel_off != cursor {
                return Err(IndexError::InvalidFormat(
                    "doc_offsets must be strictly contiguous and non-overlapping",
                ));
            }
            if cursor + 43 > doc_records_bytes {
                return Err(IndexError::InvalidFormat("truncated DocRecord header"));
            }
            let abs = (doc_records_off as usize) + cursor;
            let doc_flags = buf[abs + 40];
            if (doc_flags & !DOC_FLAGS_KNOWN_MASK) != 0 {
                return Err(IndexError::InvalidFormat("unknown doc_flags bits"));
            }
            if (doc_flags & DOC_FLAG_BINARY) != 0 && (doc_flags & DOC_FLAG_TOO_LARGE) != 0 {
                return Err(IndexError::InvalidFormat(
                    "DOC_FLAG_BINARY and DOC_FLAG_TOO_LARGE both set",
                ));
            }
            if (doc_flags & DOC_FLAG_INLINE) != 0 && (doc_flags & DOC_FLAG_CHUNKED) != 0 {
                return Err(IndexError::InvalidFormat(
                    "DOC_FLAG_INLINE and DOC_FLAG_CHUNKED both set",
                ));
            }
            let path_len = read_u16(&buf, abs + 41) as usize;
            if path_len == 0 || path_len > MAX_REL_PATH_LEN {
                return Err(IndexError::InvalidFormat("invalid rel_path length"));
            }
            if cursor + 43 + path_len > doc_records_bytes {
                return Err(IndexError::InvalidFormat("truncated DocRecord rel_path"));
            }
            let rel_path = &buf[abs + 43..abs + 43 + path_len];
            validate_canonical_rel_path(rel_path)?;
            if let Some(prev) = prev_path {
                if prev >= rel_path {
                    return Err(IndexError::InvalidFormat("DocRecords not strictly sorted"));
                }
            }
            prev_path = Some(rel_path);
            cursor += 43 + path_len;
        }

        let rem_pad = doc_records_bytes - cursor;
        if rem_pad > 3 {
            return Err(IndexError::InvalidFormat("excess trailing bytes in DocRecords"));
        }
        let pad_abs = (doc_records_off as usize) + cursor;
        if buf[pad_abs..pad_abs + rem_pad].iter().any(|&b| b != 0) {
            return Err(IndexError::InvalidFormat(
                "non-zero alignment padding in DocRecords",
            ));
        }

        let mut prev_tg: Option<[u8; 3]> = None;
        let mut expected_post_off = 0u32;
        for i in 0..(trigram_count as usize) {
            let pos = (trigrams_off as usize) + i * TRIGRAM_ENTRY_LEN;
            let tg = [buf[pos], buf[pos + 1], buf[pos + 2]];
            if buf[pos + 3] != 0 {
                return Err(IndexError::InvalidFormat(
                    "non-zero TrigramEntry reserved byte",
                ));
            }
            if let Some(prev) = prev_tg {
                if prev >= tg {
                    return Err(IndexError::InvalidFormat("TrigramTable not strictly sorted"));
                }
            }
            prev_tg = Some(tg);

            let post_off = read_u32(&buf, pos + 4);
            let post_len = read_u32(&buf, pos + 8);
            if post_len == 0 {
                return Err(IndexError::InvalidFormat("zero-length posting slice"));
            }
            if post_off != expected_post_off {
                return Err(IndexError::InvalidFormat(
                    "posting slices must be strictly contiguous and non-overlapping",
                ));
            }
            expected_post_off = post_off
                .checked_add(post_len)
                .ok_or(IndexError::InvalidFormat("post_off overflow"))?;
            if expected_post_off > postings_len {
                return Err(IndexError::InvalidFormat("posting slice out of bounds"));
            }
            let slice_start = (postings_off as usize) + (post_off as usize);
            let slice = &buf[slice_start..slice_start + (post_len as usize)];
            validate_delta_postings(slice, doc_count)?;
        }
        if expected_post_off != postings_len {
            return Err(IndexError::InvalidFormat(
                "unused trailing bytes in PostingsPool",
            ));
        }

        Ok(Self {
            buf,
            header: TrigramHeader {
                target_shard_id,
                doc_count,
                trigram_count,
                doc_offsets_off,
                doc_records_off,
                trigrams_off,
                postings_off,
                postings_len,
                max_indexed_file_bytes,
            },
        })
    }

    #[inline]
    pub fn header(&self) -> TrigramHeader {
        self.header
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }

    #[inline]
    pub fn doc_count(&self) -> u32 {
        self.header.doc_count
    }

    #[inline]
    pub fn trigram_count(&self) -> u32 {
        self.header.trigram_count
    }

    pub fn doc(&self, doc_id: u32) -> DocRef<'_> {
        debug_assert!(doc_id < self.header.doc_count);
        let off_pos = (self.header.doc_offsets_off as usize) + (doc_id as usize) * 4;
        let rel_off = read_u32(&self.buf, off_pos) as usize;
        let abs = (self.header.doc_records_off as usize) + rel_off;
        let target_id = Hash256(self.buf[abs..abs + 32].try_into().unwrap());
        let file_size = read_u64(&self.buf, abs + 32);
        let doc_flags = self.buf[abs + 40];
        let path_len = read_u16(&self.buf, abs + 41) as usize;
        let rel_path = &self.buf[abs + 43..abs + 43 + path_len];
        DocRef {
            doc_id,
            target_id,
            file_size,
            doc_flags,
            rel_path,
        }
    }

    pub fn lookup_trigram(&self, tg: [u8; 3]) -> Option<TrigramEntry> {
        let mut lo = 0usize;
        let mut hi = self.header.trigram_count as usize;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let pos = (self.header.trigrams_off as usize) + mid * TRIGRAM_ENTRY_LEN;
            let cur = [self.buf[pos], self.buf[pos + 1], self.buf[pos + 2]];
            match cur.cmp(&tg) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    return Some(TrigramEntry {
                        trigram: cur,
                        post_off: read_u32(&self.buf, pos + 4),
                        post_len: read_u32(&self.buf, pos + 8),
                    });
                }
            }
        }
        None
    }

    pub fn decode_postings(&self, entry: TrigramEntry) -> Result<Vec<u32>, IndexError> {
        let start = (self.header.postings_off as usize) + (entry.post_off as usize);
        let slice = &self.buf[start..start + (entry.post_len as usize)];
        decode_delta_postings(slice, self.header.doc_count)
    }
}

pub fn validate_canonical_rel_path(path: &[u8]) -> Result<(), IndexError> {
    if path.is_empty() || path.len() > MAX_REL_PATH_LEN {
        return Err(IndexError::InvalidFormat("rel_path length out of bounds"));
    }
    if path[0] == b'/' || path[path.len() - 1] == b'/' {
        return Err(IndexError::InvalidFormat(
            "rel_path has leading or trailing '/'",
        ));
    }
    if path.contains(&0) {
        return Err(IndexError::InvalidFormat("rel_path contains NUL"));
    }
    for comp in path.split(|&b| b == b'/') {
        if comp.is_empty() || comp == b"." || comp == b".." {
            return Err(IndexError::InvalidFormat(
                "rel_path contains illegal component",
            ));
        }
    }
    Ok(())
}

pub fn encode_delta_postings(
    doc_ids: &[u32],
    doc_count: u32,
    out: &mut Vec<u8>,
) -> Result<(), IndexError> {
    let mut prev = 0u32;
    for (i, &id) in doc_ids.iter().enumerate() {
        if id >= doc_count {
            return Err(IndexError::InvalidFormat("posting doc_id >= doc_count"));
        }
        let delta = if i == 0 {
            id
        } else {
            if id <= prev {
                return Err(IndexError::InvalidFormat(
                    "posting doc_ids not strictly increasing",
                ));
            }
            id - prev
        };
        prev = id;
        encode_uleb128(delta, out);
    }
    Ok(())
}

fn encode_uleb128(mut v: u32, out: &mut Vec<u8>) {
    loop {
        let mut byte = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

fn decode_uleb128_canonical(slice: &[u8], pos: &mut usize) -> Result<u32, IndexError> {
    let mut result = 0u32;
    let mut shift = 0u32;
    let start = *pos;
    loop {
        if *pos >= slice.len() {
            return Err(IndexError::InvalidFormat("truncated LEB128 varint"));
        }
        let b = slice[*pos];
        *pos += 1;
        let idx = *pos - start;
        if idx > 5 {
            return Err(IndexError::InvalidFormat("LEB128 exceeds 5 bytes"));
        }
        if idx == 5 && b > 0x0F {
            return Err(IndexError::InvalidFormat("LEB128 u32 overflow on 5th byte"));
        }
        if (b & 0x80) == 0 && idx > 1 && b == 0 {
            return Err(IndexError::InvalidFormat("non-canonical overlong LEB128"));
        }
        result |= ((b & 0x7F) as u32) << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

fn validate_delta_postings(slice: &[u8], doc_count: u32) -> Result<(), IndexError> {
    let mut pos = 0usize;
    let mut prev = 0u32;
    let mut first = true;
    while pos < slice.len() {
        let delta = decode_uleb128_canonical(slice, &mut pos)?;
        let cur = if first {
            first = false;
            delta
        } else {
            if delta == 0 {
                return Err(IndexError::InvalidFormat(
                    "zero delta after first posting doc_id",
                ));
            }
            prev.checked_add(delta)
                .ok_or(IndexError::InvalidFormat("posting doc_id u32 overflow"))?
        };
        if cur >= doc_count {
            return Err(IndexError::InvalidFormat("posting doc_id >= doc_count"));
        }
        prev = cur;
    }
    if first {
        return Err(IndexError::InvalidFormat("empty posting slice"));
    }
    Ok(())
}

pub fn decode_delta_postings(slice: &[u8], doc_count: u32) -> Result<Vec<u32>, IndexError> {
    let mut out = Vec::with_capacity(slice.len().min(4096));
    let mut pos = 0usize;
    let mut prev = 0u32;
    let mut first = true;
    while pos < slice.len() {
        let delta = decode_uleb128_canonical(slice, &mut pos)?;
        let cur = if first {
            first = false;
            delta
        } else {
            if delta == 0 {
                return Err(IndexError::InvalidFormat("zero delta after first posting"));
            }
            prev.checked_add(delta)
                .ok_or(IndexError::InvalidFormat("posting doc_id overflow"))?
        };
        if cur >= doc_count {
            return Err(IndexError::InvalidFormat("posting doc_id >= doc_count"));
        }
        prev = cur;
        out.push(cur);
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeFileEntry {
    pub rel_path: Vec<u8>,
    pub target_id: Hash256,
    pub size: u64,
    pub entry_flags: u8,
    pub inline_data: Option<Vec<u8>>,
}

/// Metadata-only recursive walk of a Merkle `DirShard` tree (hydrates **0 file blobs**!).
pub fn walk_merkle_files_metadata(
    cas: &CasStore,
    root_shard_id: Hash256,
    include_inline_bytes: bool,
) -> Result<Vec<TreeFileEntry>, IndexError> {
    let mut out = Vec::new();
    walk_dir_rec(cas, root_shard_id, &[], 0, include_inline_bytes, &mut out)?;
    out.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Ok(out)
}

fn walk_dir_rec(
    cas: &CasStore,
    dir_shard_id: Hash256,
    prefix: &[u8],
    depth: usize,
    include_inline_bytes: bool,
    out: &mut Vec<TreeFileEntry>,
) -> Result<(), IndexError> {
    if depth > MAX_NAMESPACE_DEPTH {
        return Err(IndexError::InvalidFormat(
            "namespace depth exceeded MAX_NAMESPACE_DEPTH",
        ));
    }
    let mut cursor = ProllyCursor::new(dir_shard_id, cas)?;
    while let Some((leaf, idx)) = cursor.next_entry(cas)? {
        let e = leaf.entry(idx);
        let mut rel = Vec::with_capacity(if prefix.is_empty() {
            e.name.len()
        } else {
            prefix.len() + 1 + e.name.len()
        });
        if !prefix.is_empty() {
            rel.extend_from_slice(prefix);
            rel.push(b'/');
        }
        rel.extend_from_slice(e.name);

        match e.kind {
            EntryKind::Dir => {
                walk_dir_rec(cas, e.target_id, &rel, depth + 1, include_inline_bytes, out)?;
            }
            EntryKind::File => {
                let inline_data = if include_inline_bytes && (e.flags & ENTRY_FLAG_INLINE) != 0 {
                    Some(e.inline_data.unwrap_or(&[]).to_vec())
                } else {
                    None
                };
                out.push(TreeFileEntry {
                    rel_path: rel,
                    target_id: e.target_id,
                    size: e.size,
                    entry_flags: e.flags,
                    inline_data,
                });
            }
            EntryKind::Symlink | EntryKind::RadixChild => {}
        }
    }
    Ok(())
}

/// Cryptographically verify that `index.docs` matches the exact set of regular files in
/// `target_shard_id` via a metadata-only `DirShard` walk (0 file blobs hydrated!).
pub fn verify_doc_table_against_tree(
    cas: &CasStore,
    target_shard_id: Hash256,
    index: &ValidatedTrigramIndex,
) -> Result<(), IndexError> {
    if index.header().target_shard_id != target_shard_id {
        return Err(IndexError::TargetShardMismatch {
            expected: target_shard_id,
            actual: index.header().target_shard_id,
        });
    }
    let tree_files = walk_merkle_files_metadata(cas, target_shard_id, false)?;
    if tree_files.len() != index.doc_count() as usize {
        return Err(IndexError::DocTableMismatch(format!(
            "doc_count mismatch: tree has {} files, index has {}",
            tree_files.len(),
            index.doc_count()
        )));
    }
    for (i, tf) in tree_files.iter().enumerate() {
        let doc = index.doc(i as u32);
        if doc.rel_path != tf.rel_path.as_slice() {
            return Err(IndexError::DocTableMismatch(format!(
                "path mismatch at doc {i}"
            )));
        }
        if doc.target_id != tf.target_id {
            return Err(IndexError::DocTableMismatch(format!(
                "target_id mismatch at doc {i}"
            )));
        }
        if doc.file_size != tf.size {
            return Err(IndexError::DocTableMismatch(format!(
                "size mismatch at doc {i}"
            )));
        }
        let exp_inline = (tf.entry_flags & ENTRY_FLAG_INLINE) != 0;
        let exp_chunked = (tf.entry_flags & ENTRY_FLAG_CHUNKED) != 0;
        let got_inline = (doc.doc_flags & DOC_FLAG_INLINE) != 0;
        let got_chunked = (doc.doc_flags & DOC_FLAG_CHUNKED) != 0;
        if exp_inline != got_inline || exp_chunked != got_chunked {
            return Err(IndexError::DocTableMismatch(format!(
                "entry flags mismatch at doc {i}"
            )));
        }
    }
    Ok(())
}

/// Sniff up to the first `BINARY_SNIFF_BYTES` (8 KiB) of a Merkle file (`Inline`, `Blob`, or
/// chunked `ExtentShard`) to detect a NUL (`0x00`) byte.
pub fn sniff_merkle_file_is_binary(
    cas: &CasStore,
    entry: &TreeFileEntry,
) -> Result<bool, IndexError> {
    if entry.size == 0 {
        return Ok(false);
    }
    if (entry.entry_flags & ENTRY_FLAG_INLINE) != 0 {
        if let Some(ref bytes) = entry.inline_data {
            let n = bytes.len().min(BINARY_SNIFF_BYTES);
            return Ok(bytes[..n].contains(&0));
        }
        return Ok(false);
    }
    if (entry.entry_flags & ENTRY_FLAG_CHUNKED) != 0 {
        let ext = cas.ensure_extent_shard(entry.target_id, Some(entry.size))?;
        if ext.chunk_count() == 0 {
            return Ok(false);
        }
        let c0 = ext.chunk_id(0);
        if c0.is_zero() {
            return Ok(true);
        }
        let fd = cas.ensure_blob(c0)?;
        let to_read = (fd.size() as usize).min(BINARY_SNIFF_BYTES);
        let mut buf = vec![0u8; to_read];
        let n = read_full_at(fd.file(), &mut buf, 0)?;
        return Ok(buf[..n].contains(&0));
    }
    let fd = cas.ensure_blob(entry.target_id)?;
    let to_read = (fd.size() as usize).min(BINARY_SNIFF_BYTES);
    let mut buf = vec![0u8; to_read];
    let n = read_full_at(fd.file(), &mut buf, 0)?;
    Ok(buf[..n].contains(&0))
}

pub fn read_merkle_file_bytes(
    cas: &CasStore,
    root_shard_id: Hash256,
    rel_path: &[u8],
    max_bytes: usize,
) -> Result<Option<(Vec<u8>, bool, u64, u64)>, IndexError> {
    let Some(entry) = resolve_merkle_file_entry(cas, root_shard_id, rel_path)? else {
        return Ok(None);
    };
    let (bytes, truncated, blobs_opened, bytes_from_blobs) =
        read_tree_entry_bytes(cas, &entry, max_bytes)?;
    Ok(Some((bytes, truncated, blobs_opened, bytes_from_blobs)))
}

pub fn read_tree_entry_bytes(
    cas: &CasStore,
    entry: &TreeFileEntry,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool, u64, u64), IndexError> {
    let to_read = (entry.size as usize).min(max_bytes);
    let truncated = (entry.size as usize) > max_bytes;
    if to_read == 0 {
        return Ok((Vec::new(), truncated, 0, 0));
    }
    if (entry.entry_flags & ENTRY_FLAG_INLINE) != 0 {
        let data = entry.inline_data.as_deref().unwrap_or(&[]);
        let take = data.len().min(to_read);
        return Ok((data[..take].to_vec(), truncated, 0, 0));
    }
    if (entry.entry_flags & ENTRY_FLAG_CHUNKED) != 0 {
        let ext = cas.ensure_extent_shard(entry.target_id, Some(entry.size))?;
        let chunk_size = ext.chunk_size() as usize;
        let mut out = Vec::with_capacity(to_read);
        let mut blobs_opened = 0u64;
        let mut bytes_from_blobs = 0u64;
        let mut remaining = to_read;
        for cidx in 0..ext.chunk_count() {
            if remaining == 0 {
                break;
            }
            let want = remaining.min(chunk_size);
            let cid = ext.chunk_id(cidx);
            if cid.is_zero() {
                out.resize(out.len() + want, 0u8);
                remaining -= want;
            } else {
                let fd = cas.ensure_blob(cid)?;
                blobs_opened += 1;
                let start = out.len();
                out.resize(start + want, 0u8);
                let n = read_full_at(fd.file(), &mut out[start..start + want], 0)?;
                out.truncate(start + n);
                bytes_from_blobs += n as u64;
                remaining = remaining.saturating_sub(n);
                if n < want {
                    break;
                }
            }
        }
        return Ok((out, truncated, blobs_opened, bytes_from_blobs));
    }

    let fd = cas.ensure_blob(entry.target_id)?;
    let mut out = vec![0u8; to_read];
    let n = read_full_at(fd.file(), &mut out, 0)?;
    out.truncate(n);
    Ok((out, truncated, 1, n as u64))
}

pub fn resolve_merkle_file_entry(
    cas: &CasStore,
    root_shard_id: Hash256,
    rel_path: &[u8],
) -> Result<Option<TreeFileEntry>, IndexError> {
    let mut cur_dir = root_shard_id;
    let mut parts = rel_path.split(|&b| b == b'/').peekable();
    let mut depth = 0usize;
    while let Some(comp) = parts.next() {
        depth += 1;
        if depth > MAX_NAMESPACE_DEPTH {
            return Err(IndexError::InvalidFormat("namespace depth exceeded"));
        }
        let Some((leaf, idx)) = merklefs_format::lookup_prolly_dir(cur_dir, comp, cas)? else {
            return Ok(None);
        };
        let e = leaf.entry(idx);
        if parts.peek().is_some() {
            if e.kind != EntryKind::Dir {
                return Ok(None);
            }
            cur_dir = e.target_id;
        } else {
            if e.kind != EntryKind::File {
                return Ok(None);
            }
            let inline_data = if (e.flags & ENTRY_FLAG_INLINE) != 0 {
                Some(e.inline_data.unwrap_or(&[]).to_vec())
            } else {
                None
            };
            return Ok(Some(TreeFileEntry {
                rel_path: rel_path.to_vec(),
                target_id: e.target_id,
                size: e.size,
                entry_flags: e.flags,
                inline_data,
            }));
        }
    }
    Ok(None)
}

fn read_full_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        let n = file.read_at(&mut buf[done..], offset + done as u64)?;
        if n == 0 {
            break;
        }
        done += n;
    }
    Ok(done)
}

#[inline]
fn read_u16(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(buf[off..off + 2].try_into().unwrap())
}

#[inline]
fn read_u32(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(buf[off..off + 4].try_into().unwrap())
}

#[inline]
fn read_u64(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(buf[off..off + 8].try_into().unwrap())
}
