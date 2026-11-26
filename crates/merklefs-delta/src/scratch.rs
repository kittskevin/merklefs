//! Per-mount CoW scratch directory manager (same filesystem as CAS for O(1) `FICLONE`).

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use merklefs_cas::ficlone_or_copy;

use crate::types::InodeId;

pub struct ScratchManager {
    mount_dir: PathBuf,
    seq: AtomicU64,
    cleanup_on_drop: bool,
}

impl ScratchManager {
    pub fn new(scratch_root: &Path, mount_id: &str) -> io::Result<Self> {
        let mount_dir = scratch_root.join(mount_id);
        if mount_dir.exists() {
            let _ = fs::remove_dir_all(&mount_dir);
        }
        fs::create_dir_all(&mount_dir)?;
        Ok(Self {
            mount_dir,
            seq: AtomicU64::new(1),
            cleanup_on_drop: true,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.mount_dir
    }

    pub fn create_empty(&self, prefix: &str, ino: InodeId) -> io::Result<(Arc<File>, PathBuf, u64)> {
        let gen = self.seq.fetch_add(1, Ordering::Relaxed);
        let path = self.mount_dir.join(format!("{prefix}-{ino}-{gen}.cow"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok((Arc::new(file), path, gen))
    }

    /// Create a fresh CoW file cloned from `src` via O(1) `FICLONE` (falling back to `copy_file_range`).
    pub fn clone_from_file(
        &self,
        prefix: &str,
        ino: InodeId,
        src: &File,
        len: u64,
    ) -> io::Result<(Arc<File>, PathBuf, u64, bool)> {
        let (dst, path, gen) = self.create_empty(prefix, ino)?;
        match ficlone_or_copy(src, &dst, len) {
            Ok(reflinked) => Ok((dst, path, gen, reflinked)),
            Err(e) => {
                drop(dst);
                let _ = fs::remove_file(&path);
                Err(e)
            }
        }
    }

    pub fn remove_scratch_file(&self, path: &Path) {
        let _ = fs::remove_file(path);
    }
}

impl Drop for ScratchManager {
    fn drop(&mut self) {
        if self.cleanup_on_drop {
            let _ = fs::remove_dir_all(&self.mount_dir);
        }
    }
}
