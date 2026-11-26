//! Mini-USRBIO Benchmark Client
//!
//! Replicates the Phase 0 benchmark workloads using one lock-free `Ior`/`Iov` ring per
//! thread (matching DeepSeek 3FS's recommended per-thread ring model):
//! - W1: 4 KiB random reads (`direct=1`, `iodepth=32`, `threads=1,4,8,16`)
//! - W2: 1 MiB sequential reads (`direct=1` or `buffered`, `iodepth=16`, `threads=4`)
//!
//! Emits JSON compatible with `bench/parse_results.py`.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use usrbio_client::UsrbioRingClient;
use usrbio_proto::ring::{Cqe, Sqe};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Workload {
    W1RandRead,
    W2SeqRead,
}

struct Config {
    sock: PathBuf,
    fuse_file: Option<PathBuf>,
    rel_path: String,
    workload: Workload,
    threads: usize,
    iodepth: usize,
    block_size: usize,
    direct: bool,
    runtime_sec: u64,
    ramp_sec: u64,
}

struct ThreadResult {
    ops: u64,
    bytes: u64,
    lat_ns: Vec<u64>,
    checksum: u8,
}

#[inline]
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn rusage_cpu_ms() -> (f64, f64) {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe {
        libc::getrusage(libc::RUSAGE_SELF, &mut ru);
    }
    let user_ms = (ru.ru_utime.tv_sec as f64) * 1000.0 + (ru.ru_utime.tv_usec as f64) / 1000.0;
    let sys_ms = (ru.ru_stime.tv_sec as f64) * 1000.0 + (ru.ru_stime.tv_usec as f64) / 1000.0;
    (user_ms, sys_ms)
}

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((pct / 100.0) * ((sorted_ns.len() - 1) as f64)) as usize;
    (sorted_ns[idx.min(sorted_ns.len() - 1)] as f64) / 1000.0
}

fn run_worker(
    tid: usize,
    cfg: &Config,
    barrier: &Barrier,
    measure_active: &AtomicBool,
    stop: &AtomicBool,
) -> ThreadResult {
    // Open via FUSE mount first when supplied, replicating real FUSE-metadata + USRBIO-data flow.
    let _fuse_handle = cfg.fuse_file.as_ref().map(|p| {
        File::open(p).unwrap_or_else(|e| panic!("failed to open FUSE file {}: {e}", p.display()))
    });

    let ring_cap = (cfg.iodepth * 2).next_power_of_two().max(64) as u32;
    let slot_stride = ((cfg.block_size + 4095) & !4095).max(4096);
    let iov_size = slot_stride * cfg.iodepth;

    let mut client = UsrbioRingClient::connect(&cfg.sock, ring_cap, iov_size)
        .unwrap_or_else(|e| panic!("thread {tid} failed to connect to USRBIO daemon: {e}"));
    let (file_id, file_size) = client
        .register_file(&cfg.rel_path, cfg.direct)
        .unwrap_or_else(|e| panic!("thread {tid} failed to register {}: {e}", cfg.rel_path));

    let num_blocks = (file_size as usize) / cfg.block_size;
    assert!(
        num_blocks > 0,
        "backing file ({file_size} B) smaller than block size ({} B)",
        cfg.block_size
    );

    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15 ^ ((tid as u64 + 1) * 0xbf58_476d_1ce4_e5b9);
    let mut seq_block: usize = (tid * (num_blocks / cfg.threads.max(1))) % num_blocks;

    let mut slot_start: Vec<Instant> = vec![Instant::now(); cfg.iodepth];
    let mut slot_measured: Vec<bool> = vec![false; cfg.iodepth];
    let mut free_slots: Vec<usize> = (0..cfg.iodepth).collect();
    let mut sqe_batch: Vec<Sqe> = Vec::with_capacity(cfg.iodepth);
    let mut cqe_buf = [Cqe::default(); 64];

    // Keep latency sampling bounded (~100k samples/thread max) so post-run sort stays fast.
    let mut lat_ns: Vec<u64> = Vec::with_capacity(65_536);
    let mut ops: u64 = 0;
    let mut bytes: u64 = 0;
    let mut checksum: u8 = 0;
    let mut in_flight: usize = 0;
    let mut sample_stride: u64 = 1;
    let mut empty_polls: u32 = 0;

    barrier.wait();

    while !stop.load(Ordering::Relaxed) || in_flight > 0 {
        // Refill free slots up to iodepth while benchmark is running.
        if !stop.load(Ordering::Relaxed) && !free_slots.is_empty() {
            let measuring = measure_active.load(Ordering::Relaxed);
            let now = Instant::now();
            sqe_batch.clear();

            for &slot in &free_slots {
                let blk = match cfg.workload {
                    Workload::W1RandRead => (xorshift64(&mut rng) as usize) % num_blocks,
                    Workload::W2SeqRead => {
                        let b = seq_block;
                        seq_block += 1;
                        if seq_block >= num_blocks {
                            seq_block = 0;
                        }
                        b
                    }
                };
                slot_start[slot] = now;
                slot_measured[slot] = measuring;
                sqe_batch.push(Sqe {
                    user_data: slot as u64,
                    file_offset: (blk * cfg.block_size) as u64,
                    iov_offset: (slot * slot_stride) as u32,
                    len: cfg.block_size as u32,
                    file_id,
                    flags: 0,
                });
            }

            let pushed = client.push_sqes(&sqe_batch);
            if pushed > 0 {
                free_slots.drain(0..pushed);
                in_flight += pushed;
                empty_polls = 0;
            }
        }

        // Reap completions from Ior CQ with adaptive backoff so client threads don't starve
        // daemon io_uring workers when thread count approaches/exceeds physical cores.
        let n = client.pop_cqes(&mut cqe_buf);
        if n == 0 {
            empty_polls = empty_polls.saturating_add(1);
            if empty_polls < 128 {
                std::hint::spin_loop();
            } else if empty_polls < 512 {
                thread::yield_now();
            } else {
                thread::sleep(Duration::from_micros(20));
            }
            continue;
        }
        empty_polls = 0;
        let done_ts = Instant::now();
        for cqe in &cqe_buf[..n] {
            let slot = cqe.user_data as usize;
            in_flight -= 1;
            if cqe.res < 0 {
                panic!("USRBIO read failed with errno {}", -cqe.res);
            }
            let got = cqe.res as usize;
            let data = client.iov_slice(slot * slot_stride, got);
            if !data.is_empty() {
                checksum ^= data[0] ^ data[data.len() - 1];
            }
            if slot_measured[slot] && measure_active.load(Ordering::Relaxed) {
                ops += 1;
                bytes += got as u64;
                if ops % sample_stride == 0 {
                    lat_ns.push(done_ts.duration_since(slot_start[slot]).as_nanos() as u64);
                    if lat_ns.len() >= 131_072 {
                        // Downsample by 2x to keep memory/sort overhead negligible on high IOPS.
                        let mut write = 0;
                        for idx in (0..lat_ns.len()).step_by(2) {
                            lat_ns[write] = lat_ns[idx];
                            write += 1;
                        }
                        lat_ns.truncate(write);
                        sample_stride *= 2;
                    }
                }
            }
            free_slots.push(slot);
        }
    }

    ThreadResult {
        ops,
        bytes,
        lat_ns,
        checksum,
    }
}

fn usage(prog: &str) {
    eprintln!(
        "Usage: {prog} --sock <path> --rel-path <file> [options]\n\
         \n\
         Options:\n\
           --workload <w1|w2>     Workload type (default: w1)\n\
           --fuse-file <path>     Optional FUSE-mounted path to open for metadata\n\
           --threads <n>          Concurrent client threads / rings (default: 1)\n\
           --iodepth <n>          Per-thread queue depth (default: 32 for w1, 16 for w2)\n\
           --bs <bytes>           Block size in bytes (default: 4096 for w1, 1048576 for w2)\n\
           --direct               Open backing file with O_DIRECT (default)\n\
           --buffered             Open backing file buffered\n\
           --runtime <sec>        Measurement duration in seconds (default: 8)\n\
           --ramp-time <sec>      Warmup duration in seconds (default: 2)\n"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut sock: Option<PathBuf> = None;
    let mut fuse_file: Option<PathBuf> = None;
    let mut rel_path: Option<String> = None;
    let mut workload = Workload::W1RandRead;
    let mut threads: usize = 1;
    let mut iodepth: Option<usize> = None;
    let mut block_size: Option<usize> = None;
    let mut direct = true;
    let mut runtime_sec: u64 = 8;
    let mut ramp_sec: u64 = 2;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--sock" if i + 1 < args.len() => {
                sock = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--fuse-file" if i + 1 < args.len() => {
                fuse_file = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--rel-path" if i + 1 < args.len() => {
                rel_path = Some(args[i + 1].clone());
                i += 2;
            }
            "--workload" if i + 1 < args.len() => {
                workload = match args[i + 1].as_str() {
                    "w1" => Workload::W1RandRead,
                    "w2" => Workload::W2SeqRead,
                    other => {
                        eprintln!("Invalid workload: {other}");
                        std::process::exit(2);
                    }
                };
                i += 2;
            }
            "--threads" if i + 1 < args.len() => {
                threads = args[i + 1].parse().expect("invalid --threads");
                i += 2;
            }
            "--iodepth" if i + 1 < args.len() => {
                iodepth = Some(args[i + 1].parse().expect("invalid --iodepth"));
                i += 2;
            }
            "--bs" if i + 1 < args.len() => {
                block_size = Some(args[i + 1].parse().expect("invalid --bs"));
                i += 2;
            }
            "--direct" => {
                direct = true;
                i += 1;
            }
            "--buffered" => {
                direct = false;
                i += 1;
            }
            "--runtime" if i + 1 < args.len() => {
                runtime_sec = args[i + 1].parse().expect("invalid --runtime");
                i += 2;
            }
            "--ramp-time" if i + 1 < args.len() => {
                ramp_sec = args[i + 1].parse().expect("invalid --ramp-time");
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

    let Some(sock) = sock else {
        usage(&args[0]);
        std::process::exit(2);
    };
    let rel_path = rel_path.unwrap_or_else(|| {
        fuse_file
            .as_ref()
            .and_then(|p| Path::new(p).file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "bench_data.bin".to_string())
    });

    let default_bs = match workload {
        Workload::W1RandRead => 4096,
        Workload::W2SeqRead => 1024 * 1024,
    };
    let default_qd = match workload {
        Workload::W1RandRead => 32,
        Workload::W2SeqRead => 16,
    };

    let cfg = Arc::new(Config {
        sock,
        fuse_file,
        rel_path,
        workload,
        threads: threads.max(1),
        iodepth: iodepth.unwrap_or(default_qd).max(1),
        block_size: block_size.unwrap_or(default_bs),
        direct,
        runtime_sec: runtime_sec.max(1),
        ramp_sec,
    });

    let barrier = Arc::new(Barrier::new(cfg.threads + 1));
    let measure_active = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));

    let mut handles = Vec::with_capacity(cfg.threads);
    for tid in 0..cfg.threads {
        let c = Arc::clone(&cfg);
        let b = Arc::clone(&barrier);
        let m = Arc::clone(&measure_active);
        let s = Arc::clone(&stop);
        handles.push(thread::spawn(move || run_worker(tid, &c, &b, &m, &s)));
    }

    barrier.wait();
    if cfg.ramp_sec > 0 {
        thread::sleep(Duration::from_secs(cfg.ramp_sec));
    }

    let (u0, s0) = rusage_cpu_ms();
    let t_start = Instant::now();
    measure_active.store(true, Ordering::Release);
    thread::sleep(Duration::from_secs(cfg.runtime_sec));
    measure_active.store(false, Ordering::Release);
    let elapsed_sec = t_start.elapsed().as_secs_f64();
    let (u1, s1) = rusage_cpu_ms();
    stop.store(true, Ordering::Release);

    let mut total_ops = 0u64;
    let mut total_bytes = 0u64;
    let mut all_lat: Vec<u64> = Vec::new();
    let mut checksum = 0u8;
    for h in handles {
        let r = h.join().expect("worker thread panicked");
        total_ops += r.ops;
        total_bytes += r.bytes;
        checksum ^= r.checksum;
        all_lat.extend_from_slice(&r.lat_ns);
    }
    all_lat.sort_unstable();

    let iops = (total_ops as f64) / elapsed_sec;
    let bw_mib_s = ((total_bytes as f64) / (1024.0 * 1024.0)) / elapsed_sec;
    let usr_ms = (u1 - u0).max(0.0);
    let sys_ms = (s1 - s0).max(0.0);
    let total_cpu_ms = usr_ms + sys_ms;
    let wl_name = match cfg.workload {
        Workload::W1RandRead => "w1_randread_4k",
        Workload::W2SeqRead => "w2_seqread_1m",
    };
    let variant = match cfg.workload {
        Workload::W1RandRead => format!("j{}", cfg.threads),
        Workload::W2SeqRead => {
            if cfg.direct {
                "direct".to_string()
            } else {
                "buffered".to_string()
            }
        }
    };

    println!(
        "{{\n\
         \x20\x20\"workload\": \"{wl_name}\",\n\
         \x20\x20\"variant\": \"{variant}\",\n\
         \x20\x20\"threads\": {},\n\
         \x20\x20\"iodepth\": {},\n\
         \x20\x20\"block_size\": {},\n\
         \x20\x20\"direct\": {},\n\
         \x20\x20\"total_ops\": {total_ops},\n\
         \x20\x20\"total_bytes\": {total_bytes},\n\
         \x20\x20\"elapsed_sec\": {elapsed_sec:.6},\n\
         \x20\x20\"iops\": {iops:.2},\n\
         \x20\x20\"bw_mib_s\": {bw_mib_s:.2},\n\
         \x20\x20\"checksum\": {checksum},\n\
         \x20\x20\"lat_us\": {{\n\
         \x20\x20\x20\x20\"p50\": {:.2},\n\
         \x20\x20\x20\x20\"p95\": {:.2},\n\
         \x20\x20\x20\x20\"p99\": {:.2},\n\
         \x20\x20\x20\x20\"p999\": {:.2}\n\
         \x20\x20}},\n\
         \x20\x20\"cpu_ms\": {{\n\
         \x20\x20\x20\x20\"user\": {usr_ms:.3},\n\
         \x20\x20\x20\x20\"sys\": {sys_ms:.3},\n\
         \x20\x20\x20\x20\"total\": {total_cpu_ms:.3}\n\
         \x20\x20}}\n\
         }}",
        cfg.threads,
        cfg.iodepth,
        cfg.block_size,
        cfg.direct,
        percentile_us(&all_lat, 50.0),
        percentile_us(&all_lat, 95.0),
        percentile_us(&all_lat, 99.0),
        percentile_us(&all_lat, 99.9),
    );
}
