//! Shared wire protocol, lock-free SPSC `Ior` ring buffer, and `memfd`/`SCM_RIGHTS`
//! shared-memory helpers for Mini-USRBIO.

pub mod ipc;
pub mod ring;
pub mod shm;

pub use ipc::{AttachRingReq, AttachRingResp, RegisterFileReq, RegisterFileResp};
pub use ring::{Cqe, IorRing, Sqe, IOR_MAGIC, IOR_VERSION};
pub use shm::{create_memfd, recv_with_fds, send_with_fds, ShmRegion};
