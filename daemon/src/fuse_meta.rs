//! Minimal read-only FUSE metadata filesystem exposing a backing directory.
//!
//! Clients discover and stat/open files through this FUSE mount, then hand off bulk
//! reads to the out-of-band Mini-USRBIO shared-memory (`Ior`/`Iov`) data plane.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::RwLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    FileAttr, FileType, Filesystem, ReplyAttr, ReplyData, ReplyDirectory, ReplyEntry, ReplyOpen,
    Request,
};

const TTL: Duration = Duration::from_secs(60);

struct InodeTable {
    next_ino: u64,
    ino_to_rel: HashMap<u64, PathBuf>,
    rel_to_ino: HashMap<PathBuf, u64>,
}

impl InodeTable {
    fn new() -> Self {
        let mut ino_to_rel = HashMap::new();
        let mut rel_to_ino = HashMap::new();
        ino_to_rel.insert(1, PathBuf::new());
        rel_to_ino.insert(PathBuf::new(), 1);
        Self {
            next_ino: 2,
            ino_to_rel,
            rel_to_ino,
        }
    }

    fn get_or_insert(&mut self, rel: PathBuf) -> u64 {
        if let Some(&ino) = self.rel_to_ino.get(&rel) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.ino_to_rel.insert(ino, rel.clone());
        self.rel_to_ino.insert(rel, ino);
        ino
    }
}

pub struct ReadOnlyMetaFs {
    source_root: PathBuf,
    inodes: RwLock<InodeTable>,
    open_files: RwLock<HashMap<u64, File>>,
    next_fh: std::sync::atomic::AtomicU64,
}

impl ReadOnlyMetaFs {
    pub fn new(source_root: PathBuf) -> Self {
        Self {
            source_root,
            inodes: RwLock::new(InodeTable::new()),
            open_files: RwLock::new(HashMap::new()),
            next_fh: std::sync::atomic::AtomicU64::new(1),
        }
    }

    fn full_path(&self, ino: u64) -> Option<PathBuf> {
        let tbl = self.inodes.read().ok()?;
        let rel = tbl.ino_to_rel.get(&ino)?;
        Some(if rel.as_os_str().is_empty() {
            self.source_root.clone()
        } else {
            self.source_root.join(rel)
        })
    }

    fn meta_to_attr(ino: u64, meta: &fs::Metadata) -> FileAttr {
        let kind = if meta.is_dir() {
            FileType::Directory
        } else if meta.is_symlink() {
            FileType::Symlink
        } else {
            FileType::RegularFile
        };
        let to_sys = |sec: i64, nsec: i64| {
            if sec >= 0 {
                UNIX_EPOCH + Duration::new(sec as u64, nsec.max(0) as u32)
            } else {
                SystemTime::UNIX_EPOCH
            }
        };
        FileAttr {
            ino,
            size: meta.len(),
            blocks: meta.blocks(),
            atime: to_sys(meta.atime(), meta.atime_nsec()),
            mtime: to_sys(meta.mtime(), meta.mtime_nsec()),
            ctime: to_sys(meta.ctime(), meta.ctime_nsec()),
            crtime: UNIX_EPOCH,
            kind,
            perm: (meta.mode() & 0o7777) as u16,
            nlink: meta.nlink() as u32,
            uid: meta.uid(),
            gid: meta.gid(),
            rdev: meta.rdev() as u32,
            blksize: meta.blksize() as u32,
            flags: 0,
        }
    }

    fn child_rel(parent_rel: &Path, name: &OsStr) -> PathBuf {
        if parent_rel.as_os_str().is_empty() {
            PathBuf::from(name)
        } else {
            parent_rel.join(name)
        }
    }
}

impl Filesystem for ReadOnlyMetaFs {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let parent_rel = {
            let tbl = self.inodes.read().unwrap();
            match tbl.ino_to_rel.get(&parent) {
                Some(p) => p.clone(),
                None => {
                    reply.error(libc::ENOENT);
                    return;
                }
            }
        };
        let child_rel = Self::child_rel(&parent_rel, name);
        let full = self.source_root.join(&child_rel);
        match fs::symlink_metadata(&full) {
            Ok(meta) => {
                let ino = self.inodes.write().unwrap().get_or_insert(child_rel);
                let attr = Self::meta_to_attr(ino, &meta);
                reply.entry(&TTL, &attr, 0);
            }
            Err(e) => reply.error(e.raw_os_error().unwrap_or(libc::ENOENT)),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        let Some(full) = self.full_path(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        match fs::symlink_metadata(&full) {
            Ok(meta) => reply.attr(&TTL, &Self::meta_to_attr(ino, &meta)),
            Err(e) => reply.error(e.raw_os_error().unwrap_or(libc::ENOENT)),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let parent_rel = {
            let tbl = self.inodes.read().unwrap();
            match tbl.ino_to_rel.get(&ino) {
                Some(p) => p.clone(),
                None => {
                    reply.error(libc::ENOENT);
                    return;
                }
            }
        };
        let full = if parent_rel.as_os_str().is_empty() {
            self.source_root.clone()
        } else {
            self.source_root.join(&parent_rel)
        };

        let mut entries: Vec<(u64, FileType, std::ffi::OsString)> = vec![
            (ino, FileType::Directory, ".".into()),
            (1, FileType::Directory, "..".into()),
        ];

        match fs::read_dir(&full) {
            Ok(rd) => {
                for item in rd.flatten() {
                    let name = item.file_name();
                    let child_rel = Self::child_rel(&parent_rel, &name);
                    let kind = match item.file_type() {
                        Ok(ft) if ft.is_dir() => FileType::Directory,
                        Ok(ft) if ft.is_symlink() => FileType::Symlink,
                        _ => FileType::RegularFile,
                    };
                    let child_ino = self.inodes.write().unwrap().get_or_insert(child_rel);
                    entries.push((child_ino, kind, name));
                }
            }
            Err(e) => {
                reply.error(e.raw_os_error().unwrap_or(libc::EIO));
                return;
            }
        }

        for (idx, (e_ino, kind, name)) in entries.into_iter().enumerate().skip(offset as usize) {
            if reply.add(e_ino, (idx + 1) as i64, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let acc = flags & libc::O_ACCMODE;
        if acc != libc::O_RDONLY {
            reply.error(libc::EROFS);
            return;
        }
        let Some(full) = self.full_path(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        match File::open(&full) {
            Ok(file) => {
                let fh = self
                    .next_fh
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.open_files.write().unwrap().insert(fh, file);
                reply.opened(fh, 0);
            }
            Err(e) => reply.error(e.raw_os_error().unwrap_or(libc::EIO)),
        }
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        let mut files = self.open_files.write().unwrap();
        let Some(file) = files.get_mut(&fh) else {
            reply.error(libc::EBADF);
            return;
        };
        if let Err(e) = file.seek(SeekFrom::Start(offset.max(0) as u64)) {
            reply.error(e.raw_os_error().unwrap_or(libc::EIO));
            return;
        }
        let mut buf = vec![0u8; size as usize];
        match file.read(&mut buf) {
            Ok(n) => reply.data(&buf[..n]),
            Err(e) => reply.error(e.raw_os_error().unwrap_or(libc::EIO)),
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: fuser::ReplyEmpty,
    ) {
        self.open_files.write().unwrap().remove(&fh);
        reply.ok();
    }
}
