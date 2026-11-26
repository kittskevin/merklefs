//! Host-wide shared NVMe Content-Addressed Store (`CasStore`), sharded validated
//! shard cache, detached single-flight fault coalescing, and background prehydration.

pub mod cache;
pub mod error;
pub mod singleflight;
pub mod store;

pub use cache::{CacheStats, ShardCache};
pub use error::CasError;
pub use store::{
    ficlone_or_copy, validate_root_name, CasConfig, CasFd, CasStats, CasStore, GcPinGuard,
    GcReport, MetaKind, NoopFetcher, ObjectFetcher, ObjectKind, Prehydrator, StagingWriter,
};
