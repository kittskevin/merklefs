//! Pluggable stream transports for `merklefs-cas-rpc`:
//! - `unix:///path/to/cas.sock` (0600 + `SO_PEERCRED`)
//! - `tcp://host:port` (optional bearer auth, loopback-only default unless token configured)
//! - `vsock://<cid>:<port>` (Linux `AF_VSOCK` `virtio-vsock` for Firecracker / Kata microVMs)

use std::fs;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcEndpoint {
    Unix(PathBuf),
    Tcp(String),
    #[cfg(target_os = "linux")]
    Vsock {
        cid: u32,
        port: u32,
    },
}

impl RpcEndpoint {
    pub fn parse(uri: &str) -> Result<Self, String> {
        if let Some(rest) = uri.strip_prefix("unix://") {
            if rest.is_empty() {
                return Err("empty unix socket path".into());
            }
            Ok(Self::Unix(PathBuf::from(rest)))
        } else if let Some(rest) = uri.strip_prefix("tcp://") {
            if rest.is_empty() {
                return Err("empty tcp host:port".into());
            }
            Ok(Self::Tcp(rest.to_string()))
        } else if let Some(rest) = uri.strip_prefix("vsock://") {
            #[cfg(target_os = "linux")]
            {
                let (cid_s, port_s) = rest
                    .split_once(':')
                    .ok_or_else(|| "expected vsock://<cid>:<port>".to_string())?;
                let cid: u32 = cid_s.parse().map_err(|_| "invalid vsock cid")?;
                let port: u32 = port_s.parse().map_err(|_| "invalid vsock port")?;
                Ok(Self::Vsock { cid, port })
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = rest;
                Err("vsock transport is only supported on Linux".into())
            }
        } else {
            Err(format!(
                "unsupported endpoint URI '{uri}' (expected unix://, tcp://, or vsock://)"
            ))
        }
    }
}

#[derive(Debug, Clone)]
pub enum PeerIdentity {
    UnixUid(u32),
    TcpAddr(SocketAddr),
    VsockCid(u32),
}

impl PeerIdentity {
    pub fn principal_name(&self) -> String {
        match self {
            PeerIdentity::UnixUid(uid) => format!("uid-{uid}"),
            PeerIdentity::TcpAddr(addr) => {
                if addr.ip().is_loopback() {
                    "tcp-local".to_string()
                } else {
                    "tcp-remote".to_string()
                }
            }
            PeerIdentity::VsockCid(cid) => format!("cid-{cid}"),
        }
    }

    pub fn is_loopback_tcp(&self) -> bool {
        matches!(self, PeerIdentity::TcpAddr(a) if a.ip().is_loopback())
    }
}

pub enum RpcStream {
    Unix(UnixStream),
    Tcp(TcpStream),
    #[cfg(target_os = "linux")]
    Vsock(OwnedFd),
}

impl RpcStream {
    pub fn connect(ep: &RpcEndpoint, timeout: Duration) -> io::Result<Self> {
        match ep {
            RpcEndpoint::Unix(p) => {
                let s = UnixStream::connect(p)?;
                let st = Self::Unix(s);
                st.set_timeouts(timeout)?;
                Ok(st)
            }
            RpcEndpoint::Tcp(addr) => {
                let s = TcpStream::connect(addr)?;
                let _ = s.set_nodelay(true);
                let st = Self::Tcp(s);
                st.set_timeouts(timeout)?;
                Ok(st)
            }
            #[cfg(target_os = "linux")]
            RpcEndpoint::Vsock { cid, port } => {
                let fd = vsock_connect(*cid, *port)?;
                let st = Self::Vsock(fd);
                st.set_timeouts(timeout)?;
                Ok(st)
            }
        }
    }

    pub fn set_timeouts(&self, timeout: Duration) -> io::Result<()> {
        let timeout = if timeout.is_zero() {
            Duration::from_millis(1)
        } else {
            timeout
        };
        match self {
            RpcStream::Unix(s) => {
                s.set_read_timeout(Some(timeout))?;
                s.set_write_timeout(Some(timeout))
            }
            RpcStream::Tcp(s) => {
                s.set_read_timeout(Some(timeout))?;
                s.set_write_timeout(Some(timeout))
            }
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(fd) => set_fd_timeouts(fd.as_raw_fd(), timeout),
        }
    }

    pub fn set_read_timeout(&self, timeout: Duration) -> io::Result<()> {
        let timeout = if timeout.is_zero() {
            Duration::from_millis(1)
        } else {
            timeout
        };
        match self {
            RpcStream::Unix(s) => s.set_read_timeout(Some(timeout)),
            RpcStream::Tcp(s) => s.set_read_timeout(Some(timeout)),
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(fd) => set_fd_timeout(fd.as_raw_fd(), libc::SO_RCVTIMEO, timeout),
        }
    }

    pub fn shutdown_both(&self) {
        match self {
            RpcStream::Unix(s) => {
                let _ = s.shutdown(std::net::Shutdown::Both);
            }
            RpcStream::Tcp(s) => {
                let _ = s.shutdown(std::net::Shutdown::Both);
            }
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(fd) => unsafe {
                libc::shutdown(fd.as_raw_fd(), libc::SHUT_RDWR);
            },
        }
    }

    pub fn as_raw_fd(&self) -> i32 {
        match self {
            RpcStream::Unix(s) => s.as_raw_fd(),
            RpcStream::Tcp(s) => s.as_raw_fd(),
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(fd) => fd.as_raw_fd(),
        }
    }
}

impl Read for RpcStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            RpcStream::Unix(s) => s.read(buf),
            RpcStream::Tcp(s) => s.read(buf),
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(fd) => {
                let n = unsafe {
                    libc::recv(
                        fd.as_raw_fd(),
                        buf.as_mut_ptr() as *mut libc::c_void,
                        buf.len(),
                        0,
                    )
                };
                if n < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            }
        }
    }
}

impl Write for RpcStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            RpcStream::Unix(s) => s.write(buf),
            RpcStream::Tcp(s) => s.write(buf),
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(fd) => {
                let n = unsafe {
                    libc::send(
                        fd.as_raw_fd(),
                        buf.as_ptr() as *const libc::c_void,
                        buf.len(),
                        libc::MSG_NOSIGNAL,
                    )
                };
                if n < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            RpcStream::Unix(s) => s.flush(),
            RpcStream::Tcp(s) => s.flush(),
            #[cfg(target_os = "linux")]
            RpcStream::Vsock(_) => Ok(()),
        }
    }
}

pub enum RpcListener {
    Unix { listener: UnixListener, path: PathBuf },
    Tcp(TcpListener),
    #[cfg(target_os = "linux")]
    Vsock(OwnedFd),
}

impl RpcListener {
    pub fn bind(ep: &RpcEndpoint) -> io::Result<Self> {
        match ep {
            RpcEndpoint::Unix(p) => {
                if let Some(parent) = p.parent() {
                    fs::create_dir_all(parent)?;
                }
                if p.exists() {
                    let _ = fs::remove_file(p);
                }
                let listener = UnixListener::bind(p)?;
                fs::set_permissions(p, fs::Permissions::from_mode(0o600))?;
                listener.set_nonblocking(true)?;
                Ok(Self::Unix {
                    listener,
                    path: p.clone(),
                })
            }
            RpcEndpoint::Tcp(addr) => {
                let listener = TcpListener::bind(addr)?;
                listener.set_nonblocking(true)?;
                Ok(Self::Tcp(listener))
            }
            #[cfg(target_os = "linux")]
            RpcEndpoint::Vsock { cid, port } => {
                let fd = vsock_listen(*cid, *port)?;
                Ok(Self::Vsock(fd))
            }
        }
    }

    pub fn local_tcp_addr(&self) -> Option<SocketAddr> {
        match self {
            RpcListener::Tcp(l) => l.local_addr().ok(),
            _ => None,
        }
    }

    pub fn accept(&self) -> io::Result<(RpcStream, PeerIdentity)> {
        match self {
            RpcListener::Unix { listener, .. } => {
                let (s, _) = listener.accept()?;
                s.set_nonblocking(false)?;
                let uid = unix_peer_uid(&s)?;
                Ok((RpcStream::Unix(s), PeerIdentity::UnixUid(uid)))
            }
            RpcListener::Tcp(listener) => {
                let (s, addr) = listener.accept()?;
                s.set_nonblocking(false)?;
                let _ = s.set_nodelay(true);
                Ok((RpcStream::Tcp(s), PeerIdentity::TcpAddr(addr)))
            }
            #[cfg(target_os = "linux")]
            RpcListener::Vsock(fd) => {
                let (client_fd, cid) = vsock_accept(fd.as_raw_fd())?;
                Ok((RpcStream::Vsock(client_fd), PeerIdentity::VsockCid(cid)))
            }
        }
    }
}

impl Drop for RpcListener {
    fn drop(&mut self) {
        if let RpcListener::Unix { path, .. } = self {
            let _ = fs::remove_file(path);
        }
    }
}

fn unix_peer_uid(stream: &UnixStream) -> io::Result<u32> {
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
    Ok(cred.uid)
}

#[cfg(target_os = "linux")]
fn set_fd_timeout(fd: i32, opt: libc::c_int, timeout: Duration) -> io::Result<()> {
    let mut tv_sec = timeout.as_secs() as libc::time_t;
    let mut tv_usec = timeout.subsec_micros() as libc::suseconds_t;
    if tv_sec == 0 && tv_usec == 0 {
        // SO_RCVTIMEO/SO_SNDTIMEO of 0 disables timeouts (waits forever) on Linux.
        tv_sec = 0;
        tv_usec = 1;
    }
    let tv = libc::timeval { tv_sec, tv_usec };
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            (&tv as *const libc::timeval) as *const libc::c_void,
            std::mem::size_of::<libc::timeval>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn set_fd_timeouts(fd: i32, timeout: Duration) -> io::Result<()> {
    set_fd_timeout(fd, libc::SO_RCVTIMEO, timeout)?;
    set_fd_timeout(fd, libc::SO_SNDTIMEO, timeout)
}

#[cfg(target_os = "linux")]
fn vsock_connect(cid: u32, port: u32) -> io::Result<OwnedFd> {
    let raw = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut sa: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
    sa.svm_family = libc::AF_VSOCK as libc::sa_family_t;
    sa.svm_cid = cid;
    sa.svm_port = port;
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&sa as *const libc::sockaddr_vm) as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

#[cfg(target_os = "linux")]
fn vsock_listen(cid: u32, port: u32) -> io::Result<OwnedFd> {
    let raw = unsafe {
        libc::socket(
            libc::AF_VSOCK,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut sa: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
    sa.svm_family = libc::AF_VSOCK as libc::sa_family_t;
    sa.svm_cid = cid;
    sa.svm_port = port;
    let rc = unsafe {
        libc::bind(
            fd.as_raw_fd(),
            (&sa as *const libc::sockaddr_vm) as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let rc = unsafe { libc::listen(fd.as_raw_fd(), 128) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

#[cfg(target_os = "linux")]
fn vsock_accept(listen_fd: i32) -> io::Result<(OwnedFd, u32)> {
    let mut sa: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
    let raw = unsafe {
        libc::accept4(
            listen_fd,
            (&mut sa as *mut libc::sockaddr_vm) as *mut libc::sockaddr,
            &mut len,
            libc::SOCK_CLOEXEC,
        )
    };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((unsafe { OwnedFd::from_raw_fd(raw) }, sa.svm_cid))
}
