//! Linux FUSE low-level frontend for `merklefs` built on `libfuse 3.18+`
//! with FUSE-over-`io_uring` and kernel-compliant selective `FUSE_PASSTHROUGH`.

pub mod backing;
mod ffi;
pub mod server;

pub use backing::{BackingIdTable, HandleMode, OpenDecision};
pub use server::{
    build_fuse_mount_options, mount_merklefs, FuseError, FuseMountHandle, FuseMountOptions,
    FuseTransportMode, DEFAULT_PASSTHROUGH_MIN_BYTES,
};
