//! Framed control-plane messages exchanged over the Mini-USRBIO Unix domain socket.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;

pub const OP_ATTACH_RING: u32 = 1;
pub const OP_REGISTER_FILE: u32 = 2;
pub const OP_UNREGISTER_FILE: u32 = 3;

pub const REG_FLAG_DIRECT: u32 = 1 << 0;

#[derive(Debug, Clone, Copy)]
pub struct AttachRingReq {
    pub capacity: u32,
    pub ior_size: u64,
    pub iov_size: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct AttachRingResp {
    pub status: i32,
    pub ring_id: u32,
}

#[derive(Debug, Clone)]
pub struct RegisterFileReq {
    pub flags: u32,
    pub rel_path: String,
}

#[derive(Debug, Clone, Copy)]
pub struct RegisterFileResp {
    pub status: i32,
    pub file_id: u32,
    pub file_size: u64,
}

impl AttachRingReq {
    pub const WIRE_LEN: usize = 24;

    pub fn encode(&self) -> [u8; Self::WIRE_LEN] {
        let mut b = [0u8; Self::WIRE_LEN];
        b[0..4].copy_from_slice(&OP_ATTACH_RING.to_le_bytes());
        b[4..8].copy_from_slice(&self.capacity.to_le_bytes());
        b[8..16].copy_from_slice(&self.ior_size.to_le_bytes());
        b[16..24].copy_from_slice(&self.iov_size.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> io::Result<Self> {
        if b.len() < Self::WIRE_LEN {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short AttachRingReq",
            ));
        }
        Ok(Self {
            capacity: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            ior_size: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            iov_size: u64::from_le_bytes(b[16..24].try_into().unwrap()),
        })
    }
}

impl AttachRingResp {
    pub fn write_to(&self, s: &mut UnixStream) -> io::Result<()> {
        let mut b = [0u8; 8];
        b[0..4].copy_from_slice(&self.status.to_le_bytes());
        b[4..8].copy_from_slice(&self.ring_id.to_le_bytes());
        s.write_all(&b)
    }

    pub fn read_from(s: &mut UnixStream) -> io::Result<Self> {
        let mut b = [0u8; 8];
        s.read_exact(&mut b)?;
        Ok(Self {
            status: i32::from_le_bytes(b[0..4].try_into().unwrap()),
            ring_id: u32::from_le_bytes(b[4..8].try_into().unwrap()),
        })
    }
}

impl RegisterFileReq {
    pub fn write_to(&self, s: &mut UnixStream) -> io::Result<()> {
        let path_bytes = self.rel_path.as_bytes();
        let mut hdr = [0u8; 12];
        hdr[0..4].copy_from_slice(&OP_REGISTER_FILE.to_le_bytes());
        hdr[4..8].copy_from_slice(&self.flags.to_le_bytes());
        hdr[8..12].copy_from_slice(&(path_bytes.len() as u32).to_le_bytes());
        s.write_all(&hdr)?;
        s.write_all(path_bytes)
    }

    pub fn read_body(s: &mut UnixStream, hdr_rest: &[u8; 8]) -> io::Result<Self> {
        let flags = u32::from_le_bytes(hdr_rest[0..4].try_into().unwrap());
        let path_len = u32::from_le_bytes(hdr_rest[4..8].try_into().unwrap()) as usize;
        if path_len == 0 || path_len > 4096 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid rel_path length",
            ));
        }
        let mut path_buf = vec![0u8; path_len];
        s.read_exact(&mut path_buf)?;
        let rel_path = String::from_utf8(path_buf)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 path"))?;
        Ok(Self { flags, rel_path })
    }
}

impl RegisterFileResp {
    pub fn write_to(&self, s: &mut UnixStream) -> io::Result<()> {
        let mut b = [0u8; 16];
        b[0..4].copy_from_slice(&self.status.to_le_bytes());
        b[4..8].copy_from_slice(&self.file_id.to_le_bytes());
        b[8..16].copy_from_slice(&self.file_size.to_le_bytes());
        s.write_all(&b)
    }

    pub fn read_from(s: &mut UnixStream) -> io::Result<Self> {
        let mut b = [0u8; 16];
        s.read_exact(&mut b)?;
        Ok(Self {
            status: i32::from_le_bytes(b[0..4].try_into().unwrap()),
            file_id: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            file_size: u64::from_le_bytes(b[8..16].try_into().unwrap()),
        })
    }
}
