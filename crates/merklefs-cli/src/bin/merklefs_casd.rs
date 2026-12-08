//! `merklefs-casd`: Trusted host / regional content-addressed CAS RPC server.
//!
//! Exposes strictly content-addressed immutable object RPCs (`GET_META`, `GET_BLOB`,
//! `HAS_OBJECTS`, `PUT_META`, `PUT_BLOB`, `PIN_ROOT`, `GET_ROOT`) over Unix sockets,
//! TCP, or Linux `AF_VSOCK` (`virtio-vsock`) — never parsing guest paths or symlinks.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use merklefs_cas::{CasConfig, CasStore, NoopFetcher};
use merklefs_cas_rpc::{CasRpcServer, RpcEndpoint, ServerConfig};

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_sig: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

fn usage(prog: &str) {
    eprintln!(
        "Usage: {prog} --cas <dir> --listen <unix://...|tcp://...|vsock://cid:port> [options]\n\
         \n\
         Options:\n\
           --cas <dir>                            Shared NVMe CAS directory\n\
           --listen <uri>                         Bind endpoint (unix://, tcp://, vsock://)\n\
           --auth-token <token>                   Bearer token (or set MERKLEFS_AUTH_TOKEN)\n\
           --auth-token-file <path>               Read bearer token from file\n\
           --token-principal <principal>=<token>  Map bearer token to explicit principal (repeatable)\n\
           --allow-unauthenticated-tcp-loopback   Explicitly allow unauthenticated loopback TCP\n\
           --allow-vsock-cid <cid>                Allow guest CID on vsock (repeatable)\n\
           --read-only                            Reject all PUT_* and PIN_ROOT RPCs\n\
           --no-fsync                             Disable fsync (benchmarking only)\n"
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
    let mut listen_uri: Option<String> = None;
    let mut auth_token: Option<String> = None;
    let mut token_principals: HashMap<String, String> = HashMap::new();
    let mut allow_unauthenticated_tcp_loopback = false;
    let mut allowed_cids: Vec<u32> = Vec::new();
    let mut read_only = false;
    let mut durable_fsync = true;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--cas" if i + 1 < args.len() => {
                cas_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--listen" if i + 1 < args.len() => {
                listen_uri = Some(args[i + 1].clone());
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
            "--token-principal" if i + 1 < args.len() => {
                let Some((principal, tok)) = args[i + 1].split_once('=') else {
                    eprintln!("Invalid --token-principal (expected <principal>=<token>)");
                    std::process::exit(2);
                };
                token_principals.insert(tok.to_string(), principal.to_string());
                i += 2;
            }
            "--allow-unauthenticated-tcp-loopback" => {
                allow_unauthenticated_tcp_loopback = true;
                i += 1;
            }
            "--allow-vsock-cid" if i + 1 < args.len() => {
                allowed_cids.push(args[i + 1].parse().expect("invalid vsock cid"));
                i += 2;
            }
            "--read-only" => {
                read_only = true;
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

    if auth_token.is_none() && token_principals.is_empty() {
        if let Ok(env_tok) = std::env::var("MERKLEFS_AUTH_TOKEN") {
            if !env_tok.is_empty() {
                auth_token = Some(env_tok);
            }
        }
    }

    let (Some(cas_dir), Some(listen_uri)) = (cas_dir, listen_uri) else {
        usage(&args[0]);
        std::process::exit(2);
    };
    let endpoint = RpcEndpoint::parse(&listen_uri).unwrap_or_else(|e| {
        eprintln!("Invalid --listen URI: {e}");
        std::process::exit(2);
    });

    unsafe {
        libc::signal(libc::SIGINT, handle_signal as *const () as usize);
        libc::signal(libc::SIGTERM, handle_signal as *const () as usize);
    }

    let mut cas_cfg = CasConfig::new(&cas_dir);
    cas_cfg.durable_fsync = durable_fsync;
    let cas = CasStore::open(cas_cfg, Arc::new(NoopFetcher)).expect("open host CAS");

    let mut srv_cfg = ServerConfig::new(endpoint);
    srv_cfg.read_only = read_only;
    srv_cfg.auth_token = auth_token;
    srv_cfg.token_principals = token_principals;
    srv_cfg.allow_unauthenticated_tcp_loopback = allow_unauthenticated_tcp_loopback;
    srv_cfg.allowed_vsock_cids = allowed_cids;

    let handle = CasRpcServer::start(srv_cfg, cas).expect("start merklefs-casd");
    eprintln!("merklefs-casd listening on {listen_uri} (read_only={read_only})");

    while !STOP.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(50));
    }
    drop(handle);
}
