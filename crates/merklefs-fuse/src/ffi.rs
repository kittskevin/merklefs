//! FFI declarations matching `csrc/fuse_shim.c`.

use std::ffi::c_void;
use std::os::raw::{c_char, c_double, c_int};

pub type FuseReq = *mut c_void;
pub type FuseSessionRaw = *mut c_void;
pub type MkSessionRaw = *mut c_void;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct MkStat {
    pub ino: u64,
    pub size: u64,
    pub mtime_ns: i64,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
}

#[repr(C)]
pub struct MkCallbacks {
    pub want_passthrough: c_int,
    pub rust_ctx: *mut c_void,

    pub on_init: Option<extern "C" fn(*mut c_void, c_int)>,
    pub on_lookup: Option<extern "C" fn(*mut c_void, FuseReq, u64, *const c_char)>,
    pub on_forget: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64)>,
    pub on_getattr: Option<extern "C" fn(*mut c_void, FuseReq, u64)>,
    pub on_setattr: Option<extern "C" fn(*mut c_void, FuseReq, u64, c_int, u32, u64, i64, c_int)>,
    pub on_readlink: Option<extern "C" fn(*mut c_void, FuseReq, u64)>,
    pub on_mkdir: Option<extern "C" fn(*mut c_void, FuseReq, u64, *const c_char, u32)>,
    pub on_unlink: Option<extern "C" fn(*mut c_void, FuseReq, u64, *const c_char)>,
    pub on_rmdir: Option<extern "C" fn(*mut c_void, FuseReq, u64, *const c_char)>,
    pub on_symlink: Option<extern "C" fn(*mut c_void, FuseReq, *const c_char, u64, *const c_char)>,
    pub on_rename: Option<extern "C" fn(*mut c_void, FuseReq, u64, *const c_char, u64, *const c_char, u32)>,
    pub on_open: Option<extern "C" fn(*mut c_void, FuseReq, u64, c_int)>,
    pub on_read: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64, usize, i64)>,
    pub on_write: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64, *const u8, usize, i64)>,
    pub on_release: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64)>,
    pub on_fsync: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64, c_int)>,
    pub on_opendir: Option<extern "C" fn(*mut c_void, FuseReq, u64)>,
    pub on_readdir: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64, usize, i64)>,
    pub on_releasedir: Option<extern "C" fn(*mut c_void, FuseReq, u64, u64)>,
    pub on_create: Option<extern "C" fn(*mut c_void, FuseReq, u64, *const c_char, u32, c_int)>,
    pub on_statfs: Option<extern "C" fn(*mut c_void, FuseReq, u64)>,
    pub on_unsupported: Option<extern "C" fn(*mut c_void, FuseReq)>,
}

extern "C" {
    pub fn mk_reply_err(req: FuseReq, err: c_int) -> c_int;
    pub fn mk_reply_none(req: FuseReq);
    pub fn mk_reply_entry(
        req: FuseReq,
        st: *const MkStat,
        entry_timeout: c_double,
        attr_timeout: c_double,
    ) -> c_int;
    pub fn mk_reply_attr(req: FuseReq, st: *const MkStat, attr_timeout: c_double) -> c_int;
    pub fn mk_reply_readlink(req: FuseReq, target: *const c_char) -> c_int;
    pub fn mk_reply_open(req: FuseReq, fh: u64, backing_id: c_int, direct_io: c_int) -> c_int;
    pub fn mk_reply_create(
        req: FuseReq,
        st: *const MkStat,
        entry_timeout: c_double,
        attr_timeout: c_double,
        fh: u64,
        direct_io: c_int,
    ) -> c_int;
    pub fn mk_reply_buf(req: FuseReq, buf: *const u8, size: usize) -> c_int;
    pub fn mk_reply_write(req: FuseReq, count: usize) -> c_int;
    pub fn mk_reply_statfs(req: FuseReq) -> c_int;
    pub fn mk_add_direntry(
        req: FuseReq,
        buf: *mut u8,
        bufsize: usize,
        name: *const c_char,
        ino: u64,
        mode: u32,
        next_off: i64,
    ) -> usize;
    pub fn mk_passthrough_open(req: FuseReq, fd: c_int) -> c_int;
    pub fn mk_passthrough_close(req: FuseReq, backing_id: c_int) -> c_int;
    pub fn mk_notify_inval_entry(
        se: FuseSessionRaw,
        parent: u64,
        name: *const u8,
        namelen: usize,
    ) -> c_int;
    pub fn mk_notify_inval_inode(se: FuseSessionRaw, ino: u64, off: i64, len: i64) -> c_int;

    pub fn mk_session_create(
        mount_opts: *const c_char,
        num_threads: c_int,
        cb: *mut MkCallbacks,
    ) -> MkSessionRaw;
    pub fn mk_session_raw(s: MkSessionRaw) -> FuseSessionRaw;
    pub fn mk_session_mount(s: MkSessionRaw, mountpoint: *const c_char) -> c_int;
    pub fn mk_session_loop(s: MkSessionRaw) -> c_int;
    pub fn mk_session_exit(s: MkSessionRaw);
    pub fn mk_session_unmount_and_destroy(s: MkSessionRaw);
}
