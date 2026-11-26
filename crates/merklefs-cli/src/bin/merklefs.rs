//! `merklefs`: Control CLI for `merklefsd` (plus offline trusted CAS indexing).

use std::fs::OpenOptions;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;

use base64::Engine as _;
use merklefs_cas::{CasConfig, CasStore, NoopFetcher};
use merklefs_cli::rpc::{
    recv_response, send_request, RpcRequest, RpcResponse, DEFAULT_SOCK_PATH,
};
use merklefs_format::Hash256;
use merklefs_index::{
    build_trigram_index, CandidatesResult, GrepResult, DEFAULT_MAX_INDEXED_FILE_BYTES,
};

fn usage(prog: &str) {
    eprintln!(
        "Usage: {prog} [--sock <path>] <command> [args...]\n\
         \n\
         Commands:\n\
           ingest-dir <src_dir> [--index]\n\
           index [--cas <dir>] <root_shard_id> | index --mount <mount_id>\n\
           candidates <mount_id> <pattern> [-F] [-i] [--binary] [--prefix <dir>] [--null|-0] [--max-candidates N] [--require-index] [--json]\n\
           grep <mount_id> <pattern> [-F] [-i] [--binary] [--prefix <dir>] [--max-matches N] [--max-hydrate-bytes N] [-l] [--require-index] [--json]\n\
           mount <root_shard_id> <mnt> [--ro] [--strict-posix] [--name <id>]\n\
           unmount <mount_id>\n\
           snapshot <mount_id> [--pin <name>] [--push]\n\
           clone <root_shard_id> <mnt> [--ro] [--name <id>]\n\
           swap-subtree <mount_id> <rel_path> <new_shard_id>\n\
           prehydrate <shard_id> [--depth <n>]\n\
           stats [mount_id]\n\
           shutdown\n"
    );
}

#[derive(Clone, Copy)]
enum OutputFormat {
    Json,
    CandidatesLines,
    CandidatesNull,
    GrepText,
    GrepFilesOnly,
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
    let mut out_fmt = OutputFormat::Json;

    let req = match cmd {
        "ingest-dir" => {
            if rest.is_empty() || rest.len() > 2 {
                eprintln!("Usage: merklefs ingest-dir <src_dir> [--index]");
                std::process::exit(2);
            }
            let mut build_index = false;
            if rest.len() == 2 {
                if rest[1] == "--index" {
                    build_index = true;
                } else {
                    eprintln!("Unknown ingest-dir option: {}", rest[1]);
                    std::process::exit(2);
                }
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
            RpcRequest::IngestDir { build_index }
        }
        "index" => {
            let mut cas_dir: Option<PathBuf> = None;
            let mut mount_id: Option<String> = None;
            let mut root_hex: Option<String> = None;
            let mut max_bytes: Option<u32> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--cas" if i + 1 < rest.len() => {
                        cas_dir = Some(PathBuf::from(&rest[i + 1]));
                        i += 2;
                    }
                    "--mount" if i + 1 < rest.len() => {
                        mount_id = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    "--max-file-bytes" if i + 1 < rest.len() => {
                        max_bytes = Some(rest[i + 1].parse().expect("invalid --max-file-bytes"));
                        i += 2;
                    }
                    arg if !arg.starts_with('-') && root_hex.is_none() => {
                        root_hex = Some(arg.to_string());
                        i += 1;
                    }
                    other => {
                        eprintln!("Unknown index argument: {other}");
                        std::process::exit(2);
                    }
                }
            }

            if let Some(cas_path) = cas_dir {
                let hex = root_hex.unwrap_or_else(|| {
                    eprintln!("Usage: merklefs index --cas <dir> <root_shard_id>");
                    std::process::exit(2);
                });
                let root_id = Hash256::from_hex(&hex).unwrap_or_else(|e| {
                    eprintln!("invalid root_shard_id: {e}");
                    std::process::exit(2);
                });
                let cas = CasStore::open(CasConfig::new(cas_path), Arc::new(NoopFetcher))
                    .unwrap_or_else(|e| {
                        eprintln!("open CAS failed: {e}");
                        std::process::exit(1);
                    });
                let (_idx, stats) = build_trigram_index(
                    &cas,
                    root_id,
                    max_bytes.unwrap_or(DEFAULT_MAX_INDEXED_FILE_BYTES),
                )
                .unwrap_or_else(|e| {
                    eprintln!("index build failed: {e}");
                    std::process::exit(1);
                });
                println!("{}", serde_json::to_string_pretty(&stats).unwrap());
                return;
            }

            RpcRequest::IndexBuild {
                root_shard_id: root_hex,
                mount_id,
                max_indexed_file_bytes: max_bytes,
            }
        }
        "candidates" => {
            let mut fixed_strings = false;
            let mut ignore_case = false;
            let mut include_binary = false;
            let mut path_prefix = None;
            let mut max_candidates = None;
            let mut require_index = false;
            let mut pos = Vec::new();
            out_fmt = OutputFormat::CandidatesLines;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "-F" | "--fixed-strings" => {
                        fixed_strings = true;
                        i += 1;
                    }
                    "-i" | "--ignore-case" => {
                        ignore_case = true;
                        i += 1;
                    }
                    "--binary" => {
                        include_binary = true;
                        i += 1;
                    }
                    "--prefix" if i + 1 < rest.len() => {
                        path_prefix = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    "--max-candidates" if i + 1 < rest.len() => {
                        max_candidates = Some(rest[i + 1].parse().expect("invalid --max-candidates"));
                        i += 2;
                    }
                    "--require-index" => {
                        require_index = true;
                        i += 1;
                    }
                    "-0" | "--null" => {
                        out_fmt = OutputFormat::CandidatesNull;
                        i += 1;
                    }
                    "--json" => {
                        out_fmt = OutputFormat::Json;
                        i += 1;
                    }
                    "--" => {
                        pos.extend(rest[i + 1..].iter().cloned());
                        break;
                    }
                    arg if !arg.starts_with('-') => {
                        pos.push(arg.to_string());
                        i += 1;
                    }
                    other => {
                        eprintln!("Unknown candidates option: {other}");
                        std::process::exit(2);
                    }
                }
            }
            if pos.len() != 2 {
                eprintln!("Usage: merklefs candidates [flags] <mount_id> <pattern>");
                std::process::exit(2);
            }
            RpcRequest::Candidates {
                mount_id: pos[0].clone(),
                pattern: pos[1].clone(),
                fixed_strings,
                ignore_case,
                include_binary,
                path_prefix,
                max_candidates,
                require_index,
            }
        }
        "grep" => {
            let mut fixed_strings = false;
            let mut ignore_case = false;
            let mut include_binary = false;
            let mut path_prefix = None;
            let mut max_matches = None;
            let mut max_hydrate_bytes = None;
            let mut require_index = false;
            let mut pos = Vec::new();
            out_fmt = OutputFormat::GrepText;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "-F" | "--fixed-strings" => {
                        fixed_strings = true;
                        i += 1;
                    }
                    "-i" | "--ignore-case" => {
                        ignore_case = true;
                        i += 1;
                    }
                    "--binary" => {
                        include_binary = true;
                        i += 1;
                    }
                    "--prefix" if i + 1 < rest.len() => {
                        path_prefix = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    "--max-matches" if i + 1 < rest.len() => {
                        max_matches = Some(rest[i + 1].parse().expect("invalid --max-matches"));
                        i += 2;
                    }
                    "--max-hydrate-bytes" if i + 1 < rest.len() => {
                        max_hydrate_bytes =
                            Some(rest[i + 1].parse().expect("invalid --max-hydrate-bytes"));
                        i += 2;
                    }
                    "-l" | "--files-with-matches" => {
                        out_fmt = OutputFormat::GrepFilesOnly;
                        i += 1;
                    }
                    "--require-index" => {
                        require_index = true;
                        i += 1;
                    }
                    "--json" => {
                        out_fmt = OutputFormat::Json;
                        i += 1;
                    }
                    "--" => {
                        pos.extend(rest[i + 1..].iter().cloned());
                        break;
                    }
                    arg if !arg.starts_with('-') => {
                        pos.push(arg.to_string());
                        i += 1;
                    }
                    other => {
                        eprintln!("Unknown grep option: {other}");
                        std::process::exit(2);
                    }
                }
            }
            if pos.len() != 2 {
                eprintln!("Usage: merklefs grep [flags] <mount_id> <pattern>");
                std::process::exit(2);
            }
            RpcRequest::Grep {
                mount_id: pos[0].clone(),
                pattern: pos[1].clone(),
                fixed_strings,
                ignore_case,
                include_binary,
                path_prefix,
                max_matches,
                max_hydrate_bytes,
                require_index,
            }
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
        Ok(RpcResponse::Ok { data }) => match out_fmt {
            OutputFormat::Json => {
                println!("{}", serde_json::to_string_pretty(&data).unwrap());
            }
            OutputFormat::CandidatesLines | OutputFormat::CandidatesNull => {
                let res: CandidatesResult = serde_json::from_value(data).unwrap();
                let mut stdout = std::io::stdout().lock();
                for c in res.candidates {
                    let bytes = match c.path_b64 {
                        Some(b64) => base64::engine::general_purpose::STANDARD
                            .decode(b64)
                            .unwrap_or_else(|_| c.path.into_bytes()),
                        None => c.path.into_bytes(),
                    };
                    let _ = stdout.write_all(&bytes);
                    match out_fmt {
                        OutputFormat::CandidatesNull => {
                            let _ = stdout.write_all(&[0u8]);
                        }
                        _ => {
                            let _ = stdout.write_all(b"\n");
                        }
                    }
                }
            }
            OutputFormat::GrepText => {
                let res: GrepResult = serde_json::from_value(data).unwrap();
                for m in res.matches {
                    println!("{}:{}:{}", m.path, m.line_number, m.line);
                }
            }
            OutputFormat::GrepFilesOnly => {
                let res: GrepResult = serde_json::from_value(data).unwrap();
                let mut prev = String::new();
                for m in res.matches {
                    if m.path != prev {
                        println!("{}", m.path);
                        prev = m.path;
                    }
                }
            }
        },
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
