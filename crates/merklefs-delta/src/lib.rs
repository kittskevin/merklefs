//! Per-mount in-daemon CoW Delta Map, scratch file manager, immutable `FrozenLayer`
//! snapshot representation, and atomic `RebasePlan` types.
//!
//! Strictly OS-transport-agnostic: zero Linux FUSE `backing_id` or request state lives here.

pub mod layer;
pub mod scratch;
pub mod types;

pub use layer::{DeltaEntry, DeltaLayer, FrozenInode, FrozenLayer, PromotedFileTarget, RebasePlan};
pub use scratch::{validate_mount_id, ScratchManager, MAX_MOUNT_ID_LEN};
pub use types::{
    FileBacking, InodeAttrs, InodeId, InodeRecord, InodeState, ROOT_INO, SYNTHETIC_INO_BIT,
};
