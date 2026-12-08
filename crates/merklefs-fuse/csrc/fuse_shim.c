/*
 * Thin C ABI shim over libfuse 3.18+ low-level API (`fuse_lowlevel.h`).
 *
 * Isolates Rust from version-dependent C bitfields in `fuse_file_info` and
 * `fuse_conn_info` while giving direct access to FUSE-over-io_uring (`-o io_uring`)
 * and `FUSE_PASSTHROUGH` (`fuse_passthrough_open` / `fuse_passthrough_close`).
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <fcntl.h>
#include <fuse_lowlevel.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

typedef struct {
    uint64_t ino;
    uint64_t size;
    int64_t mtime_ns;
    uint32_t mode; /* includes S_IF* file type + 0o7777 perm bits */
    uint32_t nlink;
    uint32_t uid;
    uint32_t gid;
} mk_stat_t;

typedef struct {
    int want_passthrough;
    void *rust_ctx;

    void (*on_init)(void *ctx, int passthrough_enabled);
    void (*on_lookup)(void *ctx, fuse_req_t req, uint64_t parent, const char *name);
    void (*on_forget)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t nlookup);
    void (*on_getattr)(void *ctx, fuse_req_t req, uint64_t ino);
    void (*on_setattr)(void *ctx, fuse_req_t req, uint64_t ino, int valid,
                       uint32_t mode, uint64_t size, int64_t mtime_ns, int mtime_now);
    void (*on_readlink)(void *ctx, fuse_req_t req, uint64_t ino);
    void (*on_mkdir)(void *ctx, fuse_req_t req, uint64_t parent, const char *name, uint32_t mode);
    void (*on_unlink)(void *ctx, fuse_req_t req, uint64_t parent, const char *name);
    void (*on_rmdir)(void *ctx, fuse_req_t req, uint64_t parent, const char *name);
    void (*on_symlink)(void *ctx, fuse_req_t req, const char *link, uint64_t parent, const char *name);
    void (*on_rename)(void *ctx, fuse_req_t req, uint64_t parent, const char *name,
                      uint64_t newparent, const char *newname, uint32_t flags);
    void (*on_open)(void *ctx, fuse_req_t req, uint64_t ino, int flags);
    void (*on_read)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t fh, size_t size, int64_t off);
    void (*on_write)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t fh,
                     const uint8_t *buf, size_t size, int64_t off);
    void (*on_release)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t fh);
    void (*on_fsync)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t fh, int datasync);
    void (*on_opendir)(void *ctx, fuse_req_t req, uint64_t ino);
    void (*on_readdir)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t fh, size_t size, int64_t off);
    void (*on_releasedir)(void *ctx, fuse_req_t req, uint64_t ino, uint64_t fh);
    void (*on_create)(void *ctx, fuse_req_t req, uint64_t parent, const char *name,
                      uint32_t mode, int flags);
    void (*on_statfs)(void *ctx, fuse_req_t req, uint64_t ino);
    void (*on_unsupported)(void *ctx, fuse_req_t req);
} mk_callbacks_t;

static void fill_stat(const mk_stat_t *src, struct stat *dst) {
    memset(dst, 0, sizeof(*dst));
    dst->st_ino = src->ino;
    dst->st_mode = src->mode;
    dst->st_nlink = src->nlink;
    dst->st_uid = src->uid;
    dst->st_gid = src->gid;
    dst->st_size = (off_t)src->size;
    dst->st_blksize = 4096;
    dst->st_blocks = (blkcnt_t)((src->size + 511) / 512);
    int64_t sec = src->mtime_ns / 1000000000LL;
    int64_t nsec = src->mtime_ns % 1000000000LL;
    if (nsec < 0) {
        nsec += 1000000000LL;
        sec -= 1;
    }
    dst->st_mtim.tv_sec = (time_t)sec;
    dst->st_mtim.tv_nsec = (long)nsec;
    dst->st_atim = dst->st_mtim;
    dst->st_ctim = dst->st_mtim;
}

static void shim_init(void *userdata, struct fuse_conn_info *conn) {
    mk_callbacks_t *cb = (mk_callbacks_t *)userdata;
    int pt_enabled = 0;
#ifdef FUSE_CAP_PASSTHROUGH
    if (cb->want_passthrough) {
        if (fuse_set_feature_flag(conn, FUSE_CAP_PASSTHROUGH)) {
            pt_enabled = 1;
        }
    }
#endif
#ifdef FUSE_CAP_DIRECT_IO_ALLOW_MMAP
    fuse_set_feature_flag(conn, FUSE_CAP_DIRECT_IO_ALLOW_MMAP);
#endif
    /* Never negotiate FUSE_CAP_WRITEBACK_CACHE: it conflicts with FUSE_PASSTHROUGH. */
    conn->max_write = 1024 * 1024;
    if (cb->on_init) {
        cb->on_init(cb->rust_ctx, pt_enabled);
    }
}

static void shim_lookup(fuse_req_t req, fuse_ino_t parent, const char *name) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_lookup(cb->rust_ctx, req, (uint64_t)parent, name);
}

static void shim_forget(fuse_req_t req, fuse_ino_t ino, uint64_t nlookup) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_forget(cb->rust_ctx, req, (uint64_t)ino, nlookup);
}

static void shim_getattr(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi) {
    (void)fi;
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_getattr(cb->rust_ctx, req, (uint64_t)ino);
}

static void shim_setattr(fuse_req_t req, fuse_ino_t ino, struct stat *attr,
                         int to_set, struct fuse_file_info *fi) {
    (void)fi;
    if (to_set & (FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID)) {
        fuse_reply_err(req, EPERM);
        return;
    }
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    int valid = 0;
    uint32_t mode = 0;
    uint64_t size = 0;
    int64_t mtime_ns = 0;
    int mtime_now = 0;
    if (to_set & FUSE_SET_ATTR_MODE) {
        valid |= 1;
        mode = attr->st_mode & 07777;
    }
    if (to_set & FUSE_SET_ATTR_SIZE) {
        valid |= 2;
        size = (uint64_t)attr->st_size;
    }
    if (to_set & FUSE_SET_ATTR_MTIME_NOW) {
        valid |= 4;
        mtime_now = 1;
    } else if (to_set & FUSE_SET_ATTR_MTIME) {
        valid |= 4;
        mtime_ns = (int64_t)attr->st_mtim.tv_sec * 1000000000LL + attr->st_mtim.tv_nsec;
    }
    cb->on_setattr(cb->rust_ctx, req, (uint64_t)ino, valid, mode, size, mtime_ns, mtime_now);
}

static void shim_readlink(fuse_req_t req, fuse_ino_t ino) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_readlink(cb->rust_ctx, req, (uint64_t)ino);
}

static void shim_mkdir(fuse_req_t req, fuse_ino_t parent, const char *name, mode_t mode) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_mkdir(cb->rust_ctx, req, (uint64_t)parent, name, (uint32_t)mode);
}

static void shim_unlink(fuse_req_t req, fuse_ino_t parent, const char *name) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_unlink(cb->rust_ctx, req, (uint64_t)parent, name);
}

static void shim_rmdir(fuse_req_t req, fuse_ino_t parent, const char *name) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_rmdir(cb->rust_ctx, req, (uint64_t)parent, name);
}

static void shim_symlink(fuse_req_t req, const char *link, fuse_ino_t parent, const char *name) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_symlink(cb->rust_ctx, req, link, (uint64_t)parent, name);
}

static void shim_rename(fuse_req_t req, fuse_ino_t parent, const char *name,
                        fuse_ino_t newparent, const char *newname, unsigned int flags) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_rename(cb->rust_ctx, req, (uint64_t)parent, name, (uint64_t)newparent, newname, flags);
}

static void shim_open(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_open(cb->rust_ctx, req, (uint64_t)ino, fi->flags);
}

static void shim_read(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off,
                      struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_read(cb->rust_ctx, req, (uint64_t)ino, fi->fh, size, (int64_t)off);
}

static void shim_write(fuse_req_t req, fuse_ino_t ino, const char *buf, size_t size,
                       off_t off, struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_write(cb->rust_ctx, req, (uint64_t)ino, fi->fh, (const uint8_t *)buf, size, (int64_t)off);
}

static void shim_release(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_release(cb->rust_ctx, req, (uint64_t)ino, fi->fh);
}

static void shim_fsync(fuse_req_t req, fuse_ino_t ino, int datasync, struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_fsync(cb->rust_ctx, req, (uint64_t)ino, fi->fh, datasync);
}

static void shim_opendir(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi) {
    (void)fi;
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_opendir(cb->rust_ctx, req, (uint64_t)ino);
}

static void shim_readdir(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off,
                         struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_readdir(cb->rust_ctx, req, (uint64_t)ino, fi->fh, size, (int64_t)off);
}

static void shim_releasedir(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_releasedir(cb->rust_ctx, req, (uint64_t)ino, fi->fh);
}

static void shim_create(fuse_req_t req, fuse_ino_t parent, const char *name,
                        mode_t mode, struct fuse_file_info *fi) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_create(cb->rust_ctx, req, (uint64_t)parent, name, (uint32_t)mode, fi->flags);
}

static void shim_statfs(fuse_req_t req, fuse_ino_t ino) {
    mk_callbacks_t *cb = (mk_callbacks_t *)fuse_req_userdata(req);
    cb->on_statfs(cb->rust_ctx, req, (uint64_t)ino);
}

/* Explicit EOPNOTSUPP (never ENOSYS) for unsupported ops per design spec. */
static void shim_link(fuse_req_t req, fuse_ino_t ino, fuse_ino_t np, const char *name) {
    (void)ino; (void)np; (void)name;
    fuse_reply_err(req, EOPNOTSUPP);
}
static void shim_mknod(fuse_req_t req, fuse_ino_t p, const char *n, mode_t m, dev_t r) {
    (void)p; (void)n; (void)m; (void)r;
    fuse_reply_err(req, EOPNOTSUPP);
}
static void shim_setxattr(fuse_req_t req, fuse_ino_t i, const char *n, const char *v, size_t s, int f) {
    (void)i; (void)n; (void)v; (void)s; (void)f;
    fuse_reply_err(req, EOPNOTSUPP);
}
static void shim_getxattr(fuse_req_t req, fuse_ino_t i, const char *n, size_t s) {
    (void)i; (void)n; (void)s;
    fuse_reply_err(req, EOPNOTSUPP);
}
static void shim_listxattr(fuse_req_t req, fuse_ino_t i, size_t s) {
    (void)i; (void)s;
    fuse_reply_err(req, EOPNOTSUPP);
}
static void shim_removexattr(fuse_req_t req, fuse_ino_t i, const char *n) {
    (void)i; (void)n;
    fuse_reply_err(req, EOPNOTSUPP);
}

/* --- Reply & helper wrappers exported to Rust --- */

int mk_reply_err(fuse_req_t req, int err) {
    return fuse_reply_err(req, err);
}

void mk_reply_none(fuse_req_t req) {
    fuse_reply_none(req);
}

int mk_reply_entry(fuse_req_t req, const mk_stat_t *st, double entry_timeout, double attr_timeout) {
    struct fuse_entry_param e;
    memset(&e, 0, sizeof(e));
    e.ino = st->ino;
    e.generation = 1;
    fill_stat(st, &e.attr);
    e.attr_timeout = attr_timeout;
    e.entry_timeout = entry_timeout;
    return fuse_reply_entry(req, &e);
}

int mk_reply_attr(fuse_req_t req, const mk_stat_t *st, double attr_timeout) {
    struct stat s;
    fill_stat(st, &s);
    return fuse_reply_attr(req, &s, attr_timeout);
}

int mk_reply_readlink(fuse_req_t req, const char *target) {
    return fuse_reply_readlink(req, target);
}

int mk_reply_open(fuse_req_t req, uint64_t fh, int backing_id, int direct_io) {
    struct fuse_file_info fi;
    memset(&fi, 0, sizeof(fi));
    fi.fh = fh;
    if (direct_io) {
        fi.direct_io = 1;
    }
#ifdef FUSE_CAP_PASSTHROUGH
    if (backing_id > 0) {
        fi.backing_id = backing_id;
        fi.keep_cache = 0; /* FOPEN_KEEP_CACHE + FOPEN_PASSTHROUGH is rejected by kernel */
    }
#endif
    return fuse_reply_open(req, &fi);
}

int mk_reply_create(fuse_req_t req, const mk_stat_t *st, double entry_timeout,
                    double attr_timeout, uint64_t fh, int direct_io) {
    struct fuse_entry_param e;
    memset(&e, 0, sizeof(e));
    e.ino = st->ino;
    e.generation = 1;
    fill_stat(st, &e.attr);
    e.attr_timeout = attr_timeout;
    e.entry_timeout = entry_timeout;

    struct fuse_file_info fi;
    memset(&fi, 0, sizeof(fi));
    fi.fh = fh;
    if (direct_io) {
        fi.direct_io = 1;
    }
    return fuse_reply_create(req, &e, &fi);
}

int mk_reply_buf(fuse_req_t req, const uint8_t *buf, size_t size) {
    return fuse_reply_buf(req, (const char *)buf, size);
}

int mk_reply_write(fuse_req_t req, size_t count) {
    return fuse_reply_write(req, count);
}

int mk_reply_statfs(fuse_req_t req) {
    struct statvfs st;
    memset(&st, 0, sizeof(st));
    st.f_bsize = 4096;
    st.f_frsize = 4096;
    st.f_blocks = 1024ULL * 1024ULL * 64ULL;
    st.f_bfree = 1024ULL * 1024ULL * 32ULL;
    st.f_bavail = st.f_bfree;
    st.f_files = 1024ULL * 1024ULL * 16ULL;
    st.f_ffree = st.f_files / 2;
    st.f_namemax = 255;
    return fuse_reply_statfs(req, &st);
}

size_t mk_add_direntry(fuse_req_t req, uint8_t *buf, size_t bufsize,
                       const char *name, uint64_t ino, uint32_t mode, int64_t next_off) {
    struct stat st;
    memset(&st, 0, sizeof(st));
    st.st_ino = ino;
    st.st_mode = mode;
    return fuse_add_direntry(req, (char *)buf, bufsize, name, &st, (off_t)next_off);
}

int mk_passthrough_open(fuse_req_t req, int fd) {
#ifdef FUSE_CAP_PASSTHROUGH
    return fuse_passthrough_open(req, fd);
#else
    (void)req; (void)fd;
    return 0;
#endif
}

int mk_passthrough_close(fuse_req_t req, int backing_id) {
#ifdef FUSE_CAP_PASSTHROUGH
    return fuse_passthrough_close(req, backing_id);
#else
    (void)req; (void)backing_id;
    return 0;
#endif
}

int mk_notify_inval_entry(struct fuse_session *se, uint64_t parent,
                          const uint8_t *name, size_t namelen) {
    return fuse_lowlevel_notify_inval_entry(se, (fuse_ino_t)parent, (const char *)name, namelen);
}

int mk_notify_inval_inode(struct fuse_session *se, uint64_t ino, int64_t off, int64_t len) {
    return fuse_lowlevel_notify_inval_inode(se, (fuse_ino_t)ino, (off_t)off, (off_t)len);
}

/* --- Session lifecycle --- */

typedef struct {
    struct fuse_session *se;
    struct fuse_loop_config *loop_cfg;
    mk_callbacks_t *cb;
} mk_session_t;

mk_session_t *mk_session_create(const char *mount_opts, int num_threads, mk_callbacks_t *cb) {
    struct fuse_lowlevel_ops ops;
    memset(&ops, 0, sizeof(ops));
    ops.init = shim_init;
    ops.lookup = shim_lookup;
    ops.forget = shim_forget;
    ops.getattr = shim_getattr;
    ops.setattr = shim_setattr;
    ops.readlink = shim_readlink;
    ops.mkdir = shim_mkdir;
    ops.unlink = shim_unlink;
    ops.rmdir = shim_rmdir;
    ops.symlink = shim_symlink;
    ops.rename = shim_rename;
    ops.open = shim_open;
    ops.read = shim_read;
    ops.write = shim_write;
    ops.release = shim_release;
    ops.fsync = shim_fsync;
    ops.opendir = shim_opendir;
    ops.readdir = shim_readdir;
    ops.releasedir = shim_releasedir;
    ops.create = shim_create;
    ops.statfs = shim_statfs;
    ops.link = shim_link;
    ops.mknod = shim_mknod;
    ops.setxattr = shim_setxattr;
    ops.getxattr = shim_getxattr;
    ops.listxattr = shim_listxattr;
    ops.removexattr = shim_removexattr;

    struct fuse_args args = FUSE_ARGS_INIT(0, NULL);
    fuse_opt_add_arg(&args, "merklefsd");
    if (mount_opts && mount_opts[0] != '\0') {
        fuse_opt_add_arg(&args, "-o");
        fuse_opt_add_arg(&args, mount_opts);
    }

    struct fuse_session *se = fuse_session_new(&args, &ops, sizeof(ops), cb);
    fuse_opt_free_args(&args);
    if (!se) {
        return NULL;
    }

    struct fuse_loop_config *cfg = fuse_loop_cfg_create();
    if (!cfg) {
        fuse_session_destroy(se);
        return NULL;
    }
    if (num_threads > 0) {
        fuse_loop_cfg_set_max_threads(cfg, (unsigned int)num_threads);
    }

    mk_session_t *handle = (mk_session_t *)calloc(1, sizeof(mk_session_t));
    if (!handle) {
        fuse_loop_cfg_destroy(cfg);
        fuse_session_destroy(se);
        return NULL;
    }
    handle->se = se;
    handle->loop_cfg = cfg;
    handle->cb = cb;
    return handle;
}

struct fuse_session *mk_session_raw(mk_session_t *s) {
    return s ? s->se : NULL;
}

int mk_session_mount(mk_session_t *s, const char *mountpoint) {
    return fuse_session_mount(s->se, mountpoint);
}

int mk_session_loop(mk_session_t *s) {
    return fuse_session_loop_mt(s->se, s->loop_cfg);
}

void mk_session_exit(mk_session_t *s) {
    if (s && s->se) {
        fuse_session_exit(s->se);
    }
}

void mk_session_unmount_and_destroy(mk_session_t *s) {
    if (!s) return;
    if (s->se) {
        fuse_session_unmount(s->se);
        fuse_session_destroy(s->se);
    }
    if (s->loop_cfg) {
        fuse_loop_cfg_destroy(s->loop_cfg);
    }
    free(s);
}
