//! `merklefs`: Control CLI for `merklefsd`.

use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;

use merklefs_cli::rpc::{
    recv_response, send_request, RpcRequest, RpcResponse, DEFAULT_SOCK_PATH,
};

fn usage(prog: &str) {
    eprintln!(
        "Usage: {prog} [--sock <path>] <command> [args...]\n\
         \n\
         Commands:\n\
           ingest-dir <src_dir>\n\
           mount <root_shard_id> <mnt> [--ro] [--strict-posix] [--name <id>]\n\
           unmount <mount_id>\n\
           snapshot <mount_id> [--pin <name>]\n\
           clone <root_shard_id> <mnt> [--ro] [--name <id>]\n\
           swap-subtree <mount_id> <rel_path> <new_shard_id>\n\
           prehydrate <shard_id> [--depth <n>]\n\
           stats [mount_id]\n\
           shutdown\n"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut sock = PathBuf::from(DEFAULT_SOCK_PATH);
    let mut idx = 1usize;

    if idx + 1 < args.len() && args[idx] == "--sock" {
        sock = PathBuf::from(&args[idx + 1]);
        idx += 2;
    }

    if idx >= args.len() || args[idx] == "-h" || args[idx] == "--help" {
        usage(&args[0]);
        return;
    }

    let cmd = args[idx].as_str();
    let rest = &args[idx + 1..];

    let mut fds = Vec::new();
    let mut _owned_dir = None;

    let req = match cmd {
        "ingest-dir" => {
            if rest.len() != 1 {
                eprintln!("Usage: merklefs ingest-dir <src_dir>");
                std::process::exit(2);
            }
            let dir_file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY)
                .open(&rest[0])
                .unwrap_or_else(|e| {
                    eprintln!("failed to open {}: {e}", rest[0]);
                    std::process::exit(1);
                });
            fds.push(dir_file.as_raw_fd());
            _owned_dir = Some(dir_file);
            RpcRequest::IngestDir
        }
        "mount" => {
            if rest.len() < 2 {
                eprintln!("Usage: merklefs mount <root_shard_id> <mnt> [--ro] [--strict-posix] [--name <id>]");
                std::process::exit(2);
            }
            let root_shard_id = rest[0].clone();
            let mountpoint = rest[1].clone();
            let mut read_only = false;
            let mut strict_posix = false;
            let mut mount_id = None;
            let mut i = 2;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--ro" => {
                        read_only = true;
                        i += 1;
                    }
                    "--strict-posix" => {
                        strict_posix = true;
                        i += 1;
                    }
                    "--name" if i + 1 < rest.len() => {
                        mount_id = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    other => {
                        eprintln!("Unknown option: {other}");
                        std::process::exit(2);
                    }
                }
            }
            RpcRequest::Mount {
                root_shard_id,
                mountpoint,
                mount_id,
                read_only,
                strict_posix,
            }
        }
        "clone" => {
            if rest.len() < 2 {
                eprintln!("Usage: merklefs clone <root_shard_id> <mnt> [--ro] [--name <id>]");
                std::process::exit(2);
            }
            let root_shard_id = rest[0].clone();
            let mountpoint = rest[1].clone();
            let mut read_only = false;
            let mut mount_id = None;
            let mut i = 2;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--ro" => {
                        read_only = true;
                        i += 1;
                    }
                    "--name" if i + 1 < rest.len() => {
                        mount_id = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    other => {
                        eprintln!("Unknown option: {other}");
                        std::process::exit(2);
                    }
                }
            }
            RpcRequest::Clone {
                root_shard_id,
                mountpoint,
                mount_id,
                read_only,
            }
        }
        "unmount" => {
            if rest.len() != 1 {
                eprintln!("Usage: merklefs unmount <mount_id>");
                std::process::exit(2);
            }
            RpcRequest::Unmount {
                mount_id: rest[0].clone(),
            }
        }
        "snapshot" => {
            if rest.is_empty() {
                eprintln!("Usage: merklefs snapshot <mount_id> [--pin <name>] [--push]");
                std::process::exit(2);
            }
            let mount_id = rest[0].clone();
            let mut pin_name = None;
            let mut push = false;
            let mut i = 1;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--pin" if i + 1 < rest.len() => {
                        pin_name = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    "--push" => {
                        push = true;
                        i += 1;
                    }
                    other => {
                        eprintln!("Unknown snapshot option: {other}");
                        std::process::exit(2);
                    }
                }
            }
            RpcRequest::Snapshot {
                mount_id,
                pin_name,
                push,
            }
        }
        "swap-subtree" => {
            if rest.len() != 3 {
                eprintln!("Usage: merklefs swap-subtree <mount_id> <rel_path> <new_shard_id>");
                std::process::exit(2);
            }
            RpcRequest::SwapSubtree {
                mount_id: rest[0].clone(),
                rel_path: rest[1].clone(),
                new_shard_id: rest[2].clone(),
            }
        }
        "prehydrate" => {
            if rest.is_empty() {
                eprintln!("Usage: merklefs prehydrate <shard_id> [--depth <n>]");
                std::process::exit(2);
            }
            let shard_id = rest[0].clone();
            let mut depth = 8usize;
            if rest.len() == 3 && rest[1] == "--depth" {
                depth = rest[2].parse().expect("invalid depth");
            }
            RpcRequest::Prehydrate { shard_id, depth }
        }
        "stats" => RpcRequest::Stats {
            mount_id: rest.first().cloned(),
        },
        "shutdown" => RpcRequest::Shutdown,
        other => {
            eprintln!("Unknown command: {other}");
            usage(&args[0]);
            std::process::exit(2);
        }
    };

    let mut stream = UnixStream::connect(&sock).unwrap_or_else(|e| {
        eprintln!("failed to connect to {}: {e}", sock.display());
        std::process::exit(1);
    });
    send_request(&mut stream, &req, &fds).unwrap_or_else(|e| {
        eprintln!("RPC send failed: {e}");
        std::process::exit(1);
    });
    match recv_response(&mut stream) {
        Ok(RpcResponse::Ok { data }) => {
            println!("{}", serde_json::to_string_pretty(&data).unwrap());
        }
        Ok(RpcResponse::Err { message }) => {
            eprintln!("ERROR: {message}");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("RPC receive failed: {e}");
            std::process::exit(1);
        }
    }
}
