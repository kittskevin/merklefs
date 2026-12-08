//! Portable, OS-transport-agnostic VFS engine for `merklefs`:
//! combines `merklefs-format`, `merklefs-cas`, and `merklefs-delta` into a thread-safe
//! `MountInstance` with `SNAPSHOT`/`ADVANCE_BASE`, `SWAP_SUBTREE`, and `ingest_dir`.

pub mod error;
pub mod ingest;
pub mod mount;
pub mod snapshot;

pub use error::FsError;
pub use ingest::{ingest_dir, ingest_dir_fd, IngestReport};
pub use mount::{
    DirEntryView, DirHandle, MountConfig, MountInstance, MountStats, OpenFileBacking,
    OverlayChild, OverlayDir, SearchOverlaySnapshot, SnapshotResult, SwapResult,
};
