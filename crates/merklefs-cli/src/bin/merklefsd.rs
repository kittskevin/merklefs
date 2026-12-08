//! `merklefsd`: Multi-mount host daemon for `merklefs` sharing one NVMe CAS and Shard Cache.

use std::collections::HashMap;
use std::fs;
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use merklefs_cas::{CasConfig, CasStore, NoopFetcher, ObjectFetcher, Prehydrator};
use merklefs_cas_rpc::{CasRpcClient, ClientConfig, RpcEndpoint};
use merklefs_cli::rpc::{
    recv_request, send_response, verify_peer_cred, RpcRequest, RpcResponse, DEFAULT_SOCK_PATH,
    MAX_RPC_RESPONSE_PAYLOAD,
};
use merklefs_delta::validate_mount_id;
use merklefs_format::Hash256;
use merklefs_fs::{ingest_dir, MountConfig, MountInstance};
use merklefs_fuse::{mount_merklefs, FuseMountHandle, FuseMountOptions, FuseTransportMode};
use merklefs_index::{
    build_trigram_index, SearchEngine, SearchOptions, TrigramIndexCache,
    DEFAULT_MAX_INDEXED_FILE_BYTES,
};
use parking_lot::Mutex;
use serde_json::json;

static STOP_FLAG: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_sig: libc::c_int) {
    STOP_FLAG.store(true, Ordering::SeqCst);
}

struct DaemonState {
    cas: Arc<CasStore>,
    remote: Option<Arc<CasRpcClient>>,
    index_cache: Arc<TrigramIndexCache>,
    default_transport: FuseTransportMode,
    prehydrator: Prehydrator,
    scratch_root: PathBuf,
    mounts: Mutex<HashMap<String, Arc<FuseMountHandle>>>,
    next_mount_seq: AtomicU64,
}

impl DaemonState {
    fn mount_inner(
        &self,
        root_hex: &str,
        mountpoint: &str,
        mount_id: Option<String>,
        read_only: bool,
        strict_posix: bool,
    ) -> Result<serde_json::Value, String> {
        if let Some(ref explicit_id) = mount_id {
            validate_mount_id(explicit_id).map_err(|e| format!("invalid mount_id: {e}"))?;
        }
        let root_id = Hash256::from_hex(root_hex).map_err(|e| e.to_string())?;

        let mut mounts = self.mounts.lock();
        let id = match mount_id {
            Some(id) => {
                if mounts.contains_key(&id) {
                    return Err(format!("mount_id '{id}' already exists"));
                }
                id
            }
            None => loop {
                let candidate = format!(
                    "mnt-{}",
                    self.next_mount_seq.fetch_add(1, Ordering::Relaxed)
                );
                if !mounts.contains_key(&candidate) {
                    break candidate;
                }
            },
        };

        let mnt_path = PathBuf::from(mountpoint);
        fs::create_dir_all(&mnt_path).map_err(|e| format!("create mountpoint failed: {e}"))?;

        let inst = MountInstance::new(
            MountConfig {
                mount_id: id.clone(),
                root_shard_id: root_id,
                scratch_root: self.scratch_root.clone(),
                read_only,
            },
            Arc::clone(&self.cas),
        )
        .map_err(|e| e.to_string())?;

        let mut opts = FuseMountOptions::default();
        opts.strict_posix = strict_posix;
        opts.transport = self.default_transport;
        let handle = Arc::new(mount_merklefs(inst, &mnt_path, opts).map_err(|e| e.to_string())?);
        let passthrough = handle.passthrough_active();
        mounts.insert(id.clone(), handle);

        Ok(json!({
            "mount_id": id,
            "mountpoint": mountpoint,
            "root_shard_id": root_id.to_hex(),
            "read_only": read_only,
            "passthrough_negotiated": passthrough,
        }))
    }
}

fn handle_client(mut stream: UnixStream, state: Arc<DaemonState>) {
    if let Err(e) = verify_peer_cred(&stream) {
        let _ = send_response(
            &mut stream,
            &RpcResponse::Err {
                message: e.to_string(),
            },
        );
        return;
    }

    let (req, fds) = match recv_request(&mut stream) {
        Ok(v) => v,
        Err(e) => {
            let _ = send_response(
                &mut stream,
                &RpcResponse::Err {
                    message: format!("bad request: {e}"),
                },
            );
            return;
        }
    };

    let resp = match req {
        RpcRequest::IngestDir { build_index } => {
            if let Some(dir_fd) = fds.first() {
                let proc_path = PathBuf::from(format!("/proc/self/fd/{}", dir_fd.as_raw_fd()));
                match ingest_dir(&state.cas, &proc_path) {
                    Ok(rep) => {
                        let index_stats = if build_index {
                            match build_trigram_index(
                                &state.cas,
                                rep.root_shard_id,
                                DEFAULT_MAX_INDEXED_FILE_BYTES,
                            ) {
                                Ok((validated, stats)) => {
                                    state
                                        .index_cache
                                        .insert_verified(rep.root_shard_id, Arc::new(validated));
                                    Some(stats)
                                }
                                Err(e) => {
                                    let _ = send_response(
                                        &mut stream,
                                        &RpcResponse::Err {
                                            message: format!("index build failed: {e}"),
                                        },
                                    );
                                    return;
                                }
                            }
                        } else {
                            None
                        };
                        RpcResponse::Ok {
                            data: json!({
                                "root_shard_id": rep.root_shard_id.to_hex(),
                                "dirs": rep.dirs,
                                "files_inline": rep.files_inline,
                                "files_blob": rep.files_blob,
                                "files_chunked": rep.files_chunked,
                                "symlinks": rep.symlinks,
                                "skipped_special": rep.skipped_special,
                                "total_bytes": rep.total_bytes,
                                "index": index_stats,
                            }),
                        }
                    }
                    Err(e) => RpcResponse::Err {
                        message: e.to_string(),
                    },
                }
            } else {
                RpcResponse::Err {
                    message: "ingest_dir requires caller directory fd via SCM_RIGHTS".into(),
                }
            }
        }
        RpcRequest::IndexBuild {
            root_shard_id,
            mount_id,
            max_indexed_file_bytes,
        } => {
            let max_bytes = max_indexed_file_bytes.unwrap_or(DEFAULT_MAX_INDEXED_FILE_BYTES);
            let target_res: Result<(Hash256, Option<Arc<FuseMountHandle>>), String> =
                if let Some(mid) = mount_id {
                    if let Err(e) = validate_mount_id(&mid) {
                        Err(format!("invalid mount_id: {e}"))
                    } else {
                        let handle_opt = state.mounts.lock().get(&mid).cloned();
                        match handle_opt {
                            Some(h) => Ok((h.mount_instance().base_root(), Some(h))),
                            None => Err(format!("unknown mount_id '{mid}'")),
                        }
                    }
                } else if let Some(hex) = root_shard_id {
                    Hash256::from_hex(&hex)
                        .map(|h| (h, None))
                        .map_err(|e| e.to_string())
                } else {
                    Err("index_build requires root_shard_id or mount_id".into())
                };
            match target_res {
                Ok((root_id, mount_opt)) => match build_trigram_index(&state.cas, root_id, max_bytes) {
                    Ok((validated, stats)) => {
                        state
                            .index_cache
                            .insert_verified(root_id, Arc::new(validated));
                        if let Some(h) = mount_opt {
                            h.mount_instance().note_indexed_root(root_id);
                        }
                        RpcResponse::Ok {
                            data: serde_json::to_value(stats).unwrap(),
                        }
                    }
                    Err(e) => RpcResponse::Err {
                        message: e.to_string(),
                    },
                },
                Err(msg) => RpcResponse::Err { message: msg },
            }
        }
        RpcRequest::Candidates {
            mount_id,
            pattern,
            fixed_strings,
            ignore_case,
            include_binary,
            path_prefix,
            max_candidates,
            require_index,
        } => {
            if let Err(e) = validate_mount_id(&mount_id) {
                RpcResponse::Err {
                    message: format!("invalid mount_id: {e}"),
                }
            } else {
                let handle_opt = state.mounts.lock().get(&mount_id).cloned();
                match handle_opt {
                    Some(handle) => {
                        let mut opts = SearchOptions::default();
                        opts.fixed_strings = fixed_strings;
                        opts.ignore_case = ignore_case;
                        opts.include_binary = include_binary;
                        opts.path_prefix = path_prefix.map(|s| s.into_bytes());
                        if let Some(mc) = max_candidates {
                            opts.max_candidates = mc;
                        }
                        opts.require_index = require_index;
                        let engine = SearchEngine::new(Arc::clone(&state.index_cache));
                        match engine.candidates(handle.mount_instance(), &pattern, &opts) {
                            Ok(mut res) => {
                                // Keep serialized payload safely below 16 MiB socket limit.
                                while serde_json::to_vec(&res)
                                    .map(|v| v.len())
                                    .unwrap_or(usize::MAX)
                                    > MAX_RPC_RESPONSE_PAYLOAD
                                    && !res.candidates.is_empty()
                                {
                                    let new_len = res.candidates.len() / 2;
                                    res.candidates.truncate(new_len);
                                    res.stats.truncated = true;
                                }
                                RpcResponse::Ok {
                                    data: serde_json::to_value(res).unwrap(),
                                }
                            }
                            Err(e) => RpcResponse::Err {
                                message: e.to_string(),
                            },
                        }
                    }
                    None => RpcResponse::Err {
                        message: format!("unknown mount_id '{mount_id}'"),
                    },
                }
            }
        }
        RpcRequest::Grep {
            mount_id,
            pattern,
            fixed_strings,
            ignore_case,
            include_binary,
            path_prefix,
            max_matches,
            max_hydrate_bytes,
            require_index,
        } => {
            if let Err(e) = validate_mount_id(&mount_id) {
                RpcResponse::Err {
                    message: format!("invalid mount_id: {e}"),
                }
            } else {
                let handle_opt = state.mounts.lock().get(&mount_id).cloned();
                match handle_opt {
                    Some(handle) => {
                        let mut opts = SearchOptions::default();
                        opts.fixed_strings = fixed_strings;
                        opts.ignore_case = ignore_case;
                        opts.include_binary = include_binary;
                        opts.path_prefix = path_prefix.map(|s| s.into_bytes());
                        if let Some(mm) = max_matches {
                            opts.max_matches = mm;
                        }
                        if let Some(mb) = max_hydrate_bytes {
                            opts.max_hydrate_bytes = mb;
                        }
                        opts.require_index = require_index;
                        let engine = SearchEngine::new(Arc::clone(&state.index_cache));
                        match engine.grep(handle.mount_instance(), &pattern, &opts) {
                            Ok(mut res) => {
                                while serde_json::to_vec(&res)
                                    .map(|v| v.len())
                                    .unwrap_or(usize::MAX)
                                    > MAX_RPC_RESPONSE_PAYLOAD
                                    && !res.matches.is_empty()
                                {
                                    let new_len = res.matches.len() / 2;
                                    res.matches.truncate(new_len);
                                    res.stats.truncated = true;
                                }
                                RpcResponse::Ok {
                                    data: serde_json::to_value(res).unwrap(),
                                }
                            }
                            Err(e) => RpcResponse::Err {
                                message: e.to_string(),
                            },
                        }
                    }
                    None => RpcResponse::Err {
                        message: format!("unknown mount_id '{mount_id}'"),
                    },
                }
            }
        }
        RpcRequest::Mount {
            root_shard_id,
            mountpoint,
            mount_id,
            read_only,
            strict_posix,
        } => match state.mount_inner(&root_shard_id, &mountpoint, mount_id, read_only, strict_posix)
        {
            Ok(data) => RpcResponse::Ok { data },
            Err(message) => RpcResponse::Err { message },
        },
        RpcRequest::Clone {
            root_shard_id,
            mountpoint,
            mount_id,
            read_only,
        } => match state.mount_inner(&root_shard_id, &mountpoint, mount_id, read_only, false) {
            Ok(data) => RpcResponse::Ok { data },
            Err(message) => RpcResponse::Err { message },
        },
        RpcRequest::Unmount { mount_id } => {
            if let Err(e) = validate_mount_id(&mount_id) {
                RpcResponse::Err {
                    message: format!("invalid mount_id: {e}"),
                }
            } else {
                let removed = state.mounts.lock().remove(&mount_id);
                match removed {
                    Some(handle) => {
                        drop(handle);
                        RpcResponse::Ok {
                            data: json!({ "unmounted": mount_id }),
                        }
                    }
                    None => RpcResponse::Err {
                        message: format!("unknown mount_id '{mount_id}'"),
                    },
                }
            }
        }
        RpcRequest::Snapshot {
            mount_id,
            pin_name,
            push,
        } => {
            if let Err(e) = validate_mount_id(&mount_id) {
                RpcResponse::Err {
                    message: format!("invalid mount_id: {e}"),
                }
            } else {
                let inst_opt = state
                    .mounts
                    .lock()
                    .get(&mount_id)
                    .map(|h| Arc::clone(h.mount_instance()));
                match inst_opt {
                    Some(inst) => match inst.snapshot(pin_name.as_deref()) {
                        Ok(res) => {
                            let push_info = if push {
                                match &state.remote {
                                    Some(rpc) => match rpc.push_tree_delta(
                                        &state.cas,
                                        res.new_root_shard_id,
                                        pin_name.as_deref(),
                                    ) {
                                        Ok(ps) => Some(json!({
                                            "pruned_subtrees": ps.pruned_subtrees,
                                            "blobs_uploaded": ps.blobs_uploaded,
                                            "extents_uploaded": ps.extents_uploaded,
                                            "shards_uploaded": ps.shards_uploaded,
                                            "bytes_uploaded": ps.bytes_uploaded,
                                        })),
                                        Err(e) => {
                                            let _ = send_response(
                                                &mut stream,
                                                &RpcResponse::Err {
                                                    message: format!("snapshot push failed: {e}"),
                                                },
                                            );
                                            return;
                                        }
                                    },
                                    None => {
                                        let _ = send_response(
                                            &mut stream,
                                            &RpcResponse::Err {
                                                message: "--push requires merklefsd --remote".into(),
                                            },
                                        );
                                        return;
                                    }
                                }
                            } else {
                                None
                            };
                            RpcResponse::Ok {
                                data: json!({
                                    "mount_id": mount_id,
                                    "new_root_shard_id": res.new_root_shard_id.to_hex(),
                                    "seal_us": res.seal_us,
                                    "materialize_us": res.materialize_us,
                                    "advance_us": res.advance_us,
                                    "changed_files": res.changed_files,
                                    "push": push_info,
                                }),
                            }
                        }
                        Err(e) => RpcResponse::Err {
                            message: e.to_string(),
                        },
                    },
                    None => RpcResponse::Err {
                        message: format!("unknown mount_id '{mount_id}'"),
                    },
                }
            }
        }
        RpcRequest::SwapSubtree {
            mount_id,
            rel_path,
            new_shard_id,
        } => {
            if let Err(e) = validate_mount_id(&mount_id) {
                RpcResponse::Err {
                    message: format!("invalid mount_id: {e}"),
                }
            } else {
                match Hash256::from_hex(&new_shard_id) {
                    Err(e) => RpcResponse::Err {
                        message: e.to_string(),
                    },
                    Ok(shard_id) => {
                        let comps: Vec<&[u8]> = rel_path
                            .split('/')
                            .filter(|s| !s.is_empty())
                            .map(|s| s.as_bytes())
                            .collect();
                        // Clone Arc and drop global mounts lock BEFORE swap_subtree (may fault remotely!).
                        let handle_opt = state.mounts.lock().get(&mount_id).cloned();
                        match handle_opt {
                            Some(handle) => {
                                match handle.mount_instance().swap_subtree(&comps, shard_id) {
                                    Ok(sw) => {
                                        handle.notify_inval_entry_and_parent_sync(
                                            sw.parent_ino,
                                            sw.leaf_name,
                                        );
                                        RpcResponse::Ok {
                                            data: json!({
                                                "mount_id": mount_id,
                                                "rel_path": rel_path,
                                                "new_shard_id": shard_id.to_hex(),
                                                "new_subtree_ino": sw.new_subtree_ino,
                                            }),
                                        }
                                    }
                                    Err(e) => RpcResponse::Err {
                                        message: e.to_string(),
                                    },
                                }
                            }
                            None => RpcResponse::Err {
                                message: format!("unknown mount_id '{mount_id}'"),
                            },
                        }
                    }
                }
            }
        }
        RpcRequest::Prehydrate { shard_id, depth } => match Hash256::from_hex(&shard_id) {
            Ok(id) => {
                let queued = state.prehydrator.enqueue(id, depth);
                RpcResponse::Ok {
                    data: json!({ "queued": queued, "shard_id": shard_id, "depth": depth }),
                }
            }
            Err(e) => RpcResponse::Err {
                message: e.to_string(),
            },
        },
        RpcRequest::Stats { mount_id } => {
            if let Some(ref mid) = mount_id {
                if let Err(e) = validate_mount_id(mid) {
                    let _ = send_response(
                        &mut stream,
                        &RpcResponse::Err {
                            message: format!("invalid mount_id: {e}"),
                        },
                    );
                    return;
                }
            }
            let cs = state.cas.stats();
            let mounts = state.mounts.lock();
            let mount_list: Vec<serde_json::Value> = mounts
                .iter()
                .filter(|(k, _)| mount_id.as_ref().is_none_or(|m| m == *k))
                .map(|(k, h)| {
                    let ms = h.mount_instance().stats();
                    let (pt_opens, d_opens, cached_bids) = h.open_stats();
                    json!({
                        "mount_id": k,
                        "mountpoint": h.mountpoint().to_string_lossy(),
                        "base_root": h.mount_instance().base_root().to_hex(),
                        "base_epoch": ms.base_epoch,
                        "instantiated_inodes": ms.instantiated_inodes,
                        "active_dirty_entries": ms.active_dirty_entries,
                        "cow_reflinks": ms.cow_reflinks,
                        "cow_copies": ms.cow_copies,
                        "passthrough_active": h.passthrough_active(),
                        "passthrough_opens": pt_opens,
                        "daemon_opens": d_opens,
                        "cached_backing_ids": cached_bids,
                    })
                })
                .collect();
            RpcResponse::Ok {
                data: json!({
                    "cas": {
                        "shard_cache_hits": cs.shard_cache.hits,
                        "shard_cache_misses": cs.shard_cache.misses,
                        "shard_cache_entries": cs.shard_cache.entries,
                        "shard_cache_bytes": cs.shard_cache.bytes,
                        "local_only_objects": cs.local_only_objects,
                        "pinned_fds": cs.pinned_fds,
                        "blob_hits": cs.blob_hits,
                        "blob_misses": cs.blob_misses,
                    },
                    "mounts": mount_list,
                }),
            }
        }
        RpcRequest::Shutdown => {
            STOP_FLAG.store(true, Ordering::SeqCst);
            RpcResponse::Ok {
                data: json!({ "shutting_down": true }),
            }
        }
    };

    let _ = send_response(&mut stream, &resp);
}

fn usage(prog: &str) {
    eprintln!(
        "Usage: {prog} --cas <dir> --scratch <dir> [options]\n\
         \n\
         Options:\n\
           --cas <dir>               Shared local NVMe CAS directory\n\
           --scratch <dir>           Per-mount CoW scratch directory (same FS as --cas)\n\
           --sock <path>             Control Unix socket path (default: {DEFAULT_SOCK_PATH})\n\
           --remote <uri>            Optional remote CAS RPC endpoint (unix://, tcp://, vsock://)\n\
           --auth-token <tok>        Bearer auth token for --remote (or set MERKLEFS_AUTH_TOKEN)\n\
           --auth-token-file <path>  Read bearer auth token for --remote from file\n\
           --async-faults            Use ClassicAsync off-ring fault pool (for high-latency remotes)\n\
           --no-fsync                Disable fdatasync/dir fsync (ephemeral benchmark mode)\n"
    );
}

fn read_token_file(path: &str) -> String {
    fs::read_to_string(path)
        .unwrap_or_else(|e| {
            eprintln!("Failed to read auth token file '{path}': {e}");
            std::process::exit(2);
        })
        .trim_end_matches(['\r', '\n'])
        .to_string()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut cas_dir: Option<PathBuf> = None;
    let mut scratch_dir: Option<PathBuf> = None;
    let mut sock_path = PathBuf::from(DEFAULT_SOCK_PATH);
    let mut remote_uri: Option<String> = None;
    let mut auth_token: Option<String> = None;
    let mut default_transport = FuseTransportMode::IoUring;
    let mut durable_fsync = true;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--cas" if i + 1 < args.len() => {
                cas_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--scratch" if i + 1 < args.len() => {
                scratch_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--sock" if i + 1 < args.len() => {
                sock_path = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--remote" if i + 1 < args.len() => {
                remote_uri = Some(args[i + 1].clone());
                i += 2;
            }
            "--auth-token" if i + 1 < args.len() => {
                auth_token = Some(args[i + 1].clone());
                i += 2;
            }
            "--auth-token-file" if i + 1 < args.len() => {
                auth_token = Some(read_token_file(&args[i + 1]));
                i += 2;
            }
            "--async-faults" => {
                default_transport = FuseTransportMode::ClassicAsync;
                i += 1;
            }
            "--no-fsync" => {
                durable_fsync = false;
                i += 1;
            }
            "-h" | "--help" => {
                usage(&args[0]);
                return;
            }
            other => {
                eprintln!("Unknown argument: {other}");
                usage(&args[0]);
                std::process::exit(2);
            }
        }
    }

    if auth_token.is_none() {
        if let Ok(env_tok) = std::env::var("MERKLEFS_AUTH_TOKEN") {
            if !env_tok.is_empty() {
                auth_token = Some(env_tok);
            }
        }
    }

    let (Some(cas_dir), Some(scratch_dir)) = (cas_dir, scratch_dir) else {
        usage(&args[0]);
        std::process::exit(2);
    };

    unsafe {
        libc::signal(libc::SIGINT, handle_signal as *const () as usize);
        libc::signal(libc::SIGTERM, handle_signal as *const () as usize);
    }

    let remote_client: Option<Arc<CasRpcClient>> = remote_uri.as_ref().map(|uri| {
        let ep = RpcEndpoint::parse(uri).unwrap_or_else(|e| {
            eprintln!("Invalid --remote URI: {e}");
            std::process::exit(2);
        });
        let mut ccfg = ClientConfig::new(ep);
        ccfg.auth_token = auth_token.clone();
        CasRpcClient::new(ccfg)
    });
    let fetcher: Arc<dyn ObjectFetcher> = match &remote_client {
        Some(c) => Arc::clone(c) as Arc<dyn ObjectFetcher>,
        None => Arc::new(NoopFetcher),
    };

    fs::create_dir_all(&scratch_dir).expect("create scratch dir");
    let mut cas_cfg = CasConfig::new(&cas_dir);
    cas_cfg.durable_fsync = durable_fsync;
    let cas = CasStore::open(cas_cfg, fetcher).expect("open CAS");
    let prehydrator = Prehydrator::start(Arc::clone(&cas), 2);

    if let Some(parent) = Path::new(&sock_path).parent() {
        let _ = fs::create_dir_all(parent);
    }
    if sock_path.exists() {
        let _ = fs::remove_file(&sock_path);
    }
    let listener = UnixListener::bind(&sock_path).expect("bind control socket");
    fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600))
        .expect("chmod 0600 control socket");
    listener.set_nonblocking(true).expect("set nonblocking");

    let state = Arc::new(DaemonState {
        cas,
        remote: remote_client,
        index_cache: TrigramIndexCache::new(),
        default_transport,
        prehydrator,
        scratch_root: scratch_dir,
        mounts: Mutex::new(HashMap::new()),
        next_mount_seq: AtomicU64::new(1),
    });

    eprintln!("merklefsd listening on {}", sock_path.display());

    while !STOP_FLAG.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let st = Arc::clone(&state);
                thread::spawn(move || handle_client(stream, st));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => {
                eprintln!("accept error: {e}");
                break;
            }
        }
    }

    if let Some(ref rpc) = state.remote {
        rpc.cancel_all();
    }
    let active: Vec<(String, Arc<FuseMountHandle>)> = state.mounts.lock().drain().collect();
    for (id, handle) in active {
        eprintln!("merklefsd unmounting {id}...");
        drop(handle);
    }
    let _ = fs::remove_file(&sock_path);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_temp_dir(tag: &str) -> PathBuf {
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!(
            "merklefsd-test-{tag}-{}-{ns}",
            std::process::id()
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn daemon_mount_inner_rejects_traversal_and_option_injection_mount_ids() {
        let base = test_temp_dir("mount-id");
        let cas_dir = base.join("cas");
        let scratch_dir = base.join("scratch");
        let escape_dir = base.join("escape");
        let mnt_dir = base.join("should-not-be-created");
        fs::create_dir_all(&scratch_dir).unwrap();
        fs::create_dir_all(&escape_dir).unwrap();
        fs::write(scratch_dir.join("live.txt"), b"keep").unwrap();
        fs::write(escape_dir.join("outside.txt"), b"outside").unwrap();

        let cas = CasStore::open(CasConfig::new(&cas_dir), Arc::new(NoopFetcher)).unwrap();
        let prehydrator = Prehydrator::start(Arc::clone(&cas), 1);
        let state = DaemonState {
            cas,
            remote: None,
            index_cache: TrigramIndexCache::new(),
            default_transport: FuseTransportMode::IoUring,
            prehydrator,
            scratch_root: scratch_dir.clone(),
            mounts: Mutex::new(HashMap::new()),
            next_mount_seq: AtomicU64::new(1),
        };

        let zero_hex = Hash256::ZERO.to_hex();
        let mnt_str = mnt_dir.to_string_lossy().into_owned();
        for bad in [
            "",
            ".",
            "..",
            "../escape",
            "/tmp/evil",
            "x,allow_other",
            "bad/id",
            "bad\\id",
            "bad id",
        ] {
            let err = state
                .mount_inner(&zero_hex, &mnt_str, Some(bad.to_string()), false, false)
                .unwrap_err();
            assert!(
                err.contains("invalid mount_id"),
                "expected invalid mount_id error for {bad:?}, got: {err}"
            );
        }

        assert!(!mnt_dir.exists(), "invalid mount_id must not create mountpoint");
        assert_eq!(fs::read(scratch_dir.join("live.txt")).unwrap(), b"keep");
        assert_eq!(fs::read(escape_dir.join("outside.txt")).unwrap(), b"outside");
        let _ = fs::remove_dir_all(&base);
    }
}
