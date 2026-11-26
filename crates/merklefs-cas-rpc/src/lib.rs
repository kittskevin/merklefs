//! Transport-agnostic, content-addressed binary streaming CAS RPC client & server
//! over Unix sockets, TCP, and Linux `AF_VSOCK` (`virtio-vsock`).

pub mod client;
pub mod proto;
pub mod server;
pub mod transport;

pub use client::{CasRpcClient, ClientConfig, PushStats};
pub use proto::{RpcError, WireErrCode};
pub use server::{CasRpcServer, CasRpcServerHandle, ServerConfig};
pub use transport::RpcEndpoint;
