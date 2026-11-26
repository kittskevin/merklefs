//! Binary framed wire protocol (`MKR1`) for content-addressed CAS RPC.

use std::io::{self, Read, Write};

use merklefs_cas::{CasError, MetaKind, ObjectKind};
use merklefs_format::Hash256;
use thiserror::Error;

pub const RPC_MAGIC: [u8; 4] = *b"MKR1";
pub const RPC_VERSION: u16 = 1;
pub const FRAME_HEADER_LEN: usize = 24;

pub const FLAG_EOF: u32 = 1 << 0;

pub const MAX_PREAUTH_FRAME: usize = 4 * 1024;
pub const MAX_FRAME_PAYLOAD: usize = 4 * 1024 * 1024 + 64;
pub const STREAM_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_BLOB_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_INDEX_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_HAS_BATCH: usize = 4_096;

// Request & upload stream opcodes
pub const OP_HELLO: u16 = 0x0001;
pub const OP_GET_META: u16 = 0x0002;
pub const OP_GET_BLOB: u16 = 0x0003;
pub const OP_HAS_OBJECTS: u16 = 0x0004;
pub const OP_PUT_META: u16 = 0x0005;
pub const OP_PUT_BLOB: u16 = 0x0006;
pub const OP_PUT_CHUNK: u16 = 0x0007;
pub const OP_PIN_ROOT: u16 = 0x0008;
pub const OP_GET_ROOT: u16 = 0x0009;
pub const OP_GET_INDEX: u16 = 0x000A;

// Response opcodes
pub const OP_RESP_OK: u16 = 0x8001;
pub const OP_RESP_ERR: u16 = 0x8002;
pub const OP_RESP_BLOB_HEAD: u16 = 0x8003;
pub const OP_RESP_CHUNK: u16 = 0x8004;

pub const SERVER_CAP_WRITABLE: u32 = 1 << 0;
pub const SERVER_CAP_TRIGRAM_INDEX: u32 = 1 << 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum WireErrCode {
    NotFound = 1,
    InvalidData = 2,
    PermissionDenied = 3,
    ReadOnly = 4,
    TooLarge = 5,
    Internal = 6,
    MissingChild = 7,
    Conflict = 8,
}

impl WireErrCode {
    pub fn from_u32(v: u32) -> Self {
        match v {
            1 => Self::NotFound,
            2 => Self::InvalidData,
            3 => Self::PermissionDenied,
            4 => Self::ReadOnly,
            5 => Self::TooLarge,
            7 => Self::MissingChild,
            8 => Self::Conflict,
            _ => Self::Internal,
        }
    }
}

#[derive(Debug, Error)]
pub enum RpcError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("protocol framing error: {0}")]
    Protocol(&'static str),

    #[error("remote error ({code:?}): {message}")]
    Remote { code: WireErrCode, message: String },

    #[error("CAS error: {0}")]
    Cas(#[from] CasError),
}

impl RpcError {
    pub fn into_cas_error(self, requested_id: Option<Hash256>) -> CasError {
        match self {
            RpcError::Remote {
                code: WireErrCode::NotFound,
                ..
            } => CasError::NotFound(requested_id.unwrap_or(Hash256::ZERO)),
            RpcError::Remote {
                code: WireErrCode::MissingChild,
                ..
            } => CasError::MissingChild(requested_id.unwrap_or(Hash256::ZERO)),
            RpcError::Remote {
                code: WireErrCode::Conflict,
                ..
            } => CasError::PinConflict,
            RpcError::Io(e) => CasError::Io(e),
            RpcError::Cas(e) => e,
            other => CasError::Remote(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub op: u16,
    pub flags: u32,
    pub req_id: u64,
    pub payload_len: u32,
}

impl FrameHeader {
    pub fn encode(&self) -> [u8; FRAME_HEADER_LEN] {
        let mut b = [0u8; FRAME_HEADER_LEN];
        b[0..4].copy_from_slice(&RPC_MAGIC);
        b[4..6].copy_from_slice(&RPC_VERSION.to_le_bytes());
        b[6..8].copy_from_slice(&self.op.to_le_bytes());
        b[8..12].copy_from_slice(&self.flags.to_le_bytes());
        b[12..20].copy_from_slice(&self.req_id.to_le_bytes());
        b[20..24].copy_from_slice(&self.payload_len.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8; FRAME_HEADER_LEN], max_payload: usize) -> Result<Self, RpcError> {
        if b[0..4] != RPC_MAGIC {
            return Err(RpcError::Protocol("invalid RPC magic"));
        }
        let version = u16::from_le_bytes(b[4..6].try_into().unwrap());
        if version != RPC_VERSION {
            return Err(RpcError::Protocol("unsupported RPC version"));
        }
        let op = u16::from_le_bytes(b[6..8].try_into().unwrap());
        let flags = u32::from_le_bytes(b[8..12].try_into().unwrap());
        if flags & !FLAG_EOF != 0 {
            return Err(RpcError::Protocol("unknown frame flags"));
        }
        let req_id = u64::from_le_bytes(b[12..20].try_into().unwrap());
        let payload_len = u32::from_le_bytes(b[20..24].try_into().unwrap());
        if (payload_len as usize) > max_payload {
            return Err(RpcError::Protocol("frame payload exceeds limit"));
        }
        Ok(Self {
            op,
            flags,
            req_id,
            payload_len,
        })
    }
}

pub fn write_frame(
    w: &mut impl Write,
    op: u16,
    flags: u32,
    req_id: u64,
    payload: &[u8],
) -> Result<(), RpcError> {
    if payload.len() > MAX_FRAME_PAYLOAD {
        return Err(RpcError::Protocol("outgoing payload exceeds MAX_FRAME_PAYLOAD"));
    }
    let hdr = FrameHeader {
        op,
        flags,
        req_id,
        payload_len: payload.len() as u32,
    };
    w.write_all(&hdr.encode())?;
    if !payload.is_empty() {
        w.write_all(payload)?;
    }
    Ok(())
}

pub fn read_frame(r: &mut impl Read, max_payload: usize) -> Result<(FrameHeader, Vec<u8>), RpcError> {
    let mut hdr_buf = [0u8; FRAME_HEADER_LEN];
    r.read_exact(&mut hdr_buf)?;
    let hdr = FrameHeader::decode(&hdr_buf, max_payload)?;
    let mut payload = vec![0u8; hdr.payload_len as usize];
    if !payload.is_empty() {
        r.read_exact(&mut payload)?;
    }
    Ok((hdr, payload))
}

pub fn encode_err_payload(code: WireErrCode, msg: &str) -> Vec<u8> {
    let msg_bytes = msg.as_bytes();
    let take = msg_bytes.len().min(1024);
    let mut out = Vec::with_capacity(6 + take);
    out.extend_from_slice(&(code as u32).to_le_bytes());
    out.extend_from_slice(&(take as u16).to_le_bytes());
    out.extend_from_slice(&msg_bytes[..take]);
    out
}

pub fn decode_err_payload(payload: &[u8]) -> Result<(WireErrCode, String), RpcError> {
    if payload.len() < 6 {
        return Err(RpcError::Protocol("short error payload"));
    }
    let code = WireErrCode::from_u32(u32::from_le_bytes(payload[0..4].try_into().unwrap()));
    let msg_len = u16::from_le_bytes(payload[4..6].try_into().unwrap()) as usize;
    if payload.len() != 6 + msg_len {
        return Err(RpcError::Protocol("malformed error payload length"));
    }
    let msg = String::from_utf8_lossy(&payload[6..]).into_owned();
    Ok((code, msg))
}

pub fn meta_kind_to_u8(k: MetaKind) -> u8 {
    match k {
        MetaKind::DirShard => 1,
        MetaKind::ExtentShard => 2,
    }
}

pub fn meta_kind_from_u8(v: u8) -> Result<MetaKind, RpcError> {
    match v {
        1 => Ok(MetaKind::DirShard),
        2 => Ok(MetaKind::ExtentShard),
        _ => Err(RpcError::Protocol("invalid meta_kind")),
    }
}

pub fn object_kind_to_u8(k: ObjectKind) -> u8 {
    match k {
        ObjectKind::DirShard => 1,
        ObjectKind::ExtentShard => 2,
        ObjectKind::Blob => 3,
    }
}

pub fn object_kind_from_u8(v: u8) -> Result<ObjectKind, RpcError> {
    match v {
        1 => Ok(ObjectKind::DirShard),
        2 => Ok(ObjectKind::ExtentShard),
        3 => Ok(ObjectKind::Blob),
        _ => Err(RpcError::Protocol("invalid object_kind")),
    }
}

/// Fixed-time byte equality check (avoids early-exit timing leaks on auth tokens).
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff: u8 = if a.len() == b.len() { 0 } else { 1 };
    for i in 0..max_len {
        let ba = a.get(i).copied().unwrap_or(0);
        let bb = b.get(i).copied().unwrap_or(0);
        diff |= ba ^ bb;
    }
    diff == 0
}
