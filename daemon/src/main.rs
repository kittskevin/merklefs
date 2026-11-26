//! Mini-USRBIO daemon:
//! - Mounts `<source>` read-only at `<mount>` over FUSE for POSIX metadata (`lookup`/`getattr`/`readdir`/`open`)
//! - Serves zero-copy shared-memory (`Ior`/`Iov`) bulk reads via `io_uring` over `--sock <path>`

mod fuse_meta;
mod usrbio_server;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use fuser::MountOption;

static GLOBAL_STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_sig: libc::c_int) {
    GLOBAL_STOP.store(true, Ordering::SeqCst);
}

fn usage(prog: &str) {
    eprintln!(
        "Usage: {prog} --source <dir> --sock <unix_socket> [--mount <fuse_mnt>]\n\
         \n\
         Options:\n\
           --source <dir>    Backing directory to expose\n\
           --mount <dir>     Optional FUSE mountpoint for read-only metadata\n\
           --sock <path>     Unix domain socket path for USRBIO handshake\n"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut source: Option<PathBuf> = None;
    let mut mount: Option<PathBuf> = None;
    let mut sock: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--source" if i + 1 < args.len() => {
                source = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--mount" if i + 1 < args.len() => {
                mount = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--sock" if i + 1 < args.len() => {
                sock = Some(PathBuf::from(&args[i + 1]));
                i += 2;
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

    let (Some(source), Some(sock)) = (source, sock) else {
        usage(&args[0]);
        std::process::exit(2);
    };

    unsafe {
        libc::signal(libc::SIGINT, handle_signal as *const () as usize);
        libc::signal(libc::SIGTERM, handle_signal as *const () as usize);
    }

    let _fuse_session = mount.map(|mnt| {
        let fs = fuse_meta::ReadOnlyMetaFs::new(source.clone());
        let opts = vec![
            MountOption::RO,
            MountOption::FSName("mini-usrbio".to_string()),
            MountOption::DefaultPermissions,
        ];
        fuser::spawn_mount2(fs, &mnt, &opts).unwrap_or_else(|e| {
            eprintln!("Failed to mount FUSE metadata at {}: {e}", mnt.display());
            std::process::exit(1);
        })
    });

    let stop = Arc::new(AtomicBool::new(false));
    let stop_watcher = Arc::clone(&stop);
    std::thread::spawn(move || {
        while !GLOBAL_STOP.load(Ordering::Relaxed) {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        stop_watcher.store(true, Ordering::Release);
    });

    let server = usrbio_server::UsrbioServer::new(source, sock, stop);
    if let Err(e) = server.serve() {
        eprintln!("usrbio-daemon error: {e}");
        std::process::exit(1);
    }
}
