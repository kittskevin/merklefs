//! Authenticated JSON-RPC protocol over Unix domain socket (`SO_PEERCRED` + `SCM_RIGHTS`).

use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;

use serde::{Deserialize, Serialize};
use usrbio_proto::shm::{recv_with_fds, send_with_fds};

pub const DEFAULT_SOCK_PATH: &str = "/run/merklefs.sock";

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RpcRequest {
    /// Source directory fd passed out-of-band via `SCM_RIGHTS` (opened under caller's UID).
    IngestDir,
    Mount {
        root_shard_id: String,
        mountpoint: String,
        mount_id: Option<String>,
        read_only: bool,
        strict_posix: bool,
    },
    Unmount {
        mount_id: String,
    },
    Snapshot {
        mount_id: String,
        pin_name: Option<String>,
        #[serde(default)]
        push: bool,
    },
    Clone {
        root_shard_id: String,
        mountpoint: String,
        mount_id: Option<String>,
        read_only: bool,
    },
    SwapSubtree {
        mount_id: String,
        rel_path: String,
        new_shard_id: String,
    },
    Prehydrate {
        shard_id: String,
        depth: usize,
    },
    Stats {
        mount_id: Option<String>,
    },
    Shutdown,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RpcResponse {
    Ok { data: serde_json::Value },
    Err { message: String },
}

/// Verify peer UID via Linux `SO_PEERCRED` (allow root or same UID as daemon).
pub fn verify_peer_cred(stream: &UnixStream) -> io::Result<()> {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred) as *mut libc::c_void,
            &mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let my_uid = unsafe { libc::geteuid() };
    if cred.uid != 0 && cred.uid != my_uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("unauthorized peer uid={} (expected 0 or {my_uid})", cred.uid),
        ));
    }
    Ok(())
}

/// Send length-prefixed JSON request with optional `SCM_RIGHTS` fds attached to the 4-byte length.
pub fn send_request(stream: &mut UnixStream, req: &RpcRequest, fds: &[RawFd]) -> io::Result<()> {
    let payload = serde_json::to_vec(req)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let len_hdr = (payload.len() as u32).to_le_bytes();
    send_with_fds(stream, &len_hdr, fds)?;
    stream.write_all(&payload)?;
    stream.flush()
}

/// Receive length-prefixed JSON request and any attached `SCM_RIGHTS` fds.
pub fn recv_request(stream: &mut UnixStream) -> io::Result<(RpcRequest, Vec<OwnedFd>)> {
    let mut len_hdr = [0u8; 4];
    let (n, fds) = recv_with_fds(stream, &mut len_hdr, 2)?;
    if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed"));
    }
    if n < 4 {
        stream.read_exact(&mut len_hdr[n..4])?;
    }
    let len = u32::from_le_bytes(len_hdr) as usize;
    if len == 0 || len > 1024 * 1024 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid RPC length"));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    let req: RpcRequest = serde_json::from_slice(&payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok((req, fds))
}

pub fn send_response(stream: &mut UnixStream, resp: &RpcResponse) -> io::Result<()> {
    let payload = serde_json::to_vec(resp)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let len_hdr = (payload.len() as u32).to_le_bytes();
    stream.write_all(&len_hdr)?;
    stream.write_all(&payload)?;
    stream.flush()
}

pub fn recv_response(stream: &mut UnixStream) -> io::Result<RpcResponse> {
    let mut len_hdr = [0u8; 4];
    stream.read_exact(&mut len_hdr)?;
    let len = u32::from_le_bytes(len_hdr) as usize;
    if len == 0 || len > 16 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid RPC response length",
        ));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    serde_json::from_slice(&payload).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}
