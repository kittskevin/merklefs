//! Per-mount CoW scratch directory manager (same filesystem as CAS for O(1) `FICLONE`).

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use merklefs_cas::ficlone_or_copy;

use crate::types::InodeId;

/// Maximum permitted length for a `mount_id` label.
pub const MAX_MOUNT_ID_LEN: usize = 64;

static SCRATCH_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

/// Strictly validate an external `mount_id` label (`^[A-Za-z0-9_-]{1,64}$`).
///
/// Rejects empty strings, `.`, `..`, path separators (`/`, `\`), FUSE option delimiters
/// (`,`, `=`, whitespace), NUL/control characters, non-ASCII bytes, and overly long IDs.
pub fn validate_mount_id(mount_id: &str) -> Result<(), &'static str> {
    if mount_id.is_empty() {
        return Err("mount_id must not be empty");
    }
    if mount_id.len() > MAX_MOUNT_ID_LEN {
        return Err("mount_id exceeds maximum length of 64 bytes");
    }
    if !mount_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err("mount_id must contain only ASCII [A-Za-z0-9_-]");
    }
    Ok(())
}

fn is_single_normal_component(name: &str) -> bool {
    let mut comps = Path::new(name).components();
    matches!(
        (comps.next(), comps.next()),
        (Some(Component::Normal(_)), None)
    )
}

fn create_unique_scratch_subdir(canonical_root: &Path) -> io::Result<PathBuf> {
    let pid = std::process::id();
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);

    for _ in 0..64 {
        let seq = SCRATCH_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let dir_name = format!("s-{pid}-{nanos:016x}-{seq:08x}");
        debug_assert!(is_single_normal_component(&dir_name));

        let candidate = canonical_root.join(&dir_name);
        match builder.create(&candidate) {
            Ok(()) => {
                let meta = fs::symlink_metadata(&candidate)?;
                if !meta.is_dir() || meta.file_type().is_symlink() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "scratch subdir is not a real directory",
                    ));
                }
                let canonical_mount = fs::canonicalize(&candidate)?;
                if canonical_mount.parent() != Some(canonical_root)
                    || canonical_mount == canonical_root
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "scratch subdir escaped scratch_root",
                    ));
                }
                return Ok(canonical_mount);
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }

    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "failed to allocate unique scratch directory",
    ))
}

pub struct ScratchManager {
    scratch_root: PathBuf,
    mount_dir: PathBuf,
    seq: AtomicU64,
    cleanup_on_drop: bool,
}

impl ScratchManager {
    pub fn new(scratch_root: &Path, mount_id: &str) -> io::Result<Self> {
        validate_mount_id(mount_id)
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;

        fs::create_dir_all(scratch_root)?;
        let canonical_root = fs::canonicalize(scratch_root)?;
        if !canonical_root.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "scratch_root is not a directory",
            ));
        }

        // Decouple on-disk scratch directory from the external `mount_id` label so
        // reusing a `mount_id` while an earlier instance is still alive can never collide.
        let mount_dir = create_unique_scratch_subdir(&canonical_root)?;
        Ok(Self {
            scratch_root: canonical_root,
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
        if path.parent() == Some(self.mount_dir.as_path()) {
            let _ = fs::remove_file(path);
        }
    }
}

impl Drop for ScratchManager {
    fn drop(&mut self) {
        if !self.cleanup_on_drop {
            return;
        }
        if self.mount_dir == self.scratch_root
            || self.mount_dir.parent() != Some(self.scratch_root.as_path())
        {
            return;
        }
        if let Ok(meta) = fs::symlink_metadata(&self.mount_dir) {
            if meta.is_dir() && !meta.file_type().is_symlink() {
                let _ = fs::remove_dir_all(&self.mount_dir);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};

    fn test_temp_dir(tag: &str) -> PathBuf {
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!(
            "merklefs-scratch-test-{tag}-{}-{ns}",
            std::process::id()
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn validate_mount_id_accepts_valid_and_rejects_malicious() {
        for ok in [
            "m1",
            "mnt-1",
            "rw_cow",
            "A-Z_0-9",
            &"a".repeat(MAX_MOUNT_ID_LEN),
        ] {
            assert!(validate_mount_id(ok).is_ok(), "expected valid: {ok:?}");
        }

        let too_long = "a".repeat(MAX_MOUNT_ID_LEN + 1);
        for bad in [
            "",
            ".",
            "..",
            "../escape",
            "a/b",
            "a\\b",
            "/tmp/evil",
            "x,allow_other",
            "foo=bar",
            "has space",
            "tab\there",
            "line\nbreak",
            "nul\0byte",
            "dot.name",
            "unicode-\u{00e9}",
            too_long.as_str(),
        ] {
            assert!(validate_mount_id(bad).is_err(), "expected invalid: {bad:?}");
        }
    }

    #[test]
    fn scratch_manager_rejects_traversal_without_deleting_anything() {
        let base = test_temp_dir("traversal");
        let scratch_root = base.join("scratch");
        let sibling_escape = base.join("escape");
        fs::create_dir_all(&scratch_root).unwrap();
        fs::create_dir_all(&sibling_escape).unwrap();

        let live_sentinel = scratch_root.join("live-sentinel.txt");
        let escape_sentinel = sibling_escape.join("do-not-delete.txt");
        fs::write(&live_sentinel, b"keep-me").unwrap();
        fs::write(&escape_sentinel, b"keep-escape").unwrap();

        let abs_target = sibling_escape.to_string_lossy().into_owned();
        for bad in [
            "",
            ".",
            "..",
            "../escape",
            "/tmp/evil",
            abs_target.as_str(),
            "x,allow_other",
        ] {
            let err = ScratchManager::new(&scratch_root, bad)
                .err()
                .unwrap_or_else(|| panic!("mount_id {bad:?} should be rejected"));
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }

        assert_eq!(fs::read(&live_sentinel).unwrap(), b"keep-me");
        assert_eq!(fs::read(&escape_sentinel).unwrap(), b"keep-escape");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn scratch_manager_reuse_while_earlier_instance_alive_does_not_collide() {
        let base = test_temp_dir("reuse");
        let scratch_root = base.join("scratch");
        fs::create_dir_all(&scratch_root).unwrap();
        let canonical_root = fs::canonicalize(&scratch_root).unwrap();

        let s1 = ScratchManager::new(&scratch_root, "shared-id").unwrap();
        let s1_dir = s1.dir().to_path_buf();
        assert_eq!(s1_dir.parent(), Some(canonical_root.as_path()));
        assert_ne!(
            s1_dir.file_name().and_then(|n| n.to_str()),
            Some("shared-id")
        );

        let (f1, p1, _) = s1.create_empty("cow", 10).unwrap();
        (&*f1).write_all(b"old-mount-data").unwrap();

        // Reuse the same mount_id while `s1` is still alive.
        let s2 = ScratchManager::new(&scratch_root, "shared-id").unwrap();
        let s2_dir = s2.dir().to_path_buf();
        assert_ne!(s1_dir, s2_dir);
        assert_eq!(s2_dir.parent(), Some(canonical_root.as_path()));

        let (f2, p2, _) = s2.create_empty("cow", 10).unwrap();
        (&*f2).write_all(b"new-mount-data").unwrap();

        // Old mount's files must not have been wiped when `s2` was created.
        assert!(p1.exists());
        assert!(p2.exists());

        // Dropping the old ScratchManager must remove ONLY `s1_dir` and leave `s2` intact.
        drop(f1);
        drop(s1);
        assert!(!s1_dir.exists());
        assert!(s2_dir.exists());
        assert!(p2.exists());

        let mut buf = Vec::new();
        (&*f2).seek(SeekFrom::Start(0)).unwrap();
        (&*f2).read_to_end(&mut buf).unwrap();
        assert_eq!(buf, b"new-mount-data");
        assert_eq!(fs::read(&p2).unwrap(), b"new-mount-data");

        // Dropping `s2` removes `s2_dir` without removing `scratch_root`.
        drop(f2);
        drop(s2);
        assert!(!s2_dir.exists());
        assert!(canonical_root.exists());

        let _ = fs::remove_dir_all(&base);
    }
}
