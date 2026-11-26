#!/usr/bin/env bash
set -euo pipefail

# Phase 1 Hardened End-to-End Benchmark Suite for `merklefsd` + `merklefs` CLI
#
# Tier A (RAM-backed XFS with reflink=1 -> real O(1) FICLONE, zero disk variance):
#   A1. Apples-to-apples 16 MiB Native XFS vs. merklefsd (--ro FUSE_PASSTHROUGH): W1 j1/j4/j8 + W2 direct/buffered
#   A2. Chunked 64 MiB file (16 x 4 MiB ExtentShard over FUSE-over-io_uring): W1 j1/j4, W2 direct/buffered, + 1-chunk CoW SNAPSHOT
#   A3. W3 (10K x 8 KiB CAS & 10K x 2 KiB inline): Native XFS vs. merklefsd --ro vs. merklefsd --rw (with daemon CPU accounting!)
#   A4. Writable --rw CoW throughput: 4K randwrite + 1M seqwrite on FICLONE'd 16 MiB file
#   A5. SNAPSHOT latency on 100,000-file tree (10 tiny inline edits AND 10 x 64 KiB blob edits with XFS FICLONE)
#   A6. 50-sandbox simultaneous O(1) CLONE test + merklefsd VmRSS memory delta
#
# Tier B (Durable NVMe ext4 with full fdatasync + dir fsync enabled):
#   B1. Durable SNAPSHOT on 100,000-file tree (10 tiny inline edits AND 10 x 64 KiB blob edits)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-/tmp/merklefs-build}"
BIN_DIR="${BUILD_DIR}/cargo-target/release"
MERKLEFSD="${BIN_DIR}/merklefsd"
MERKLEFS="${BIN_DIR}/merklefs"
W3_BIN="${BUILD_DIR}/w3_smallfile"
WORK_ROOT="/tmp/merklefs-p1-bench"
OUT_DIR="${1:-${REPO_ROOT}/results/phase1-wsl2-ram}"

mkdir -p "${OUT_DIR}"
echo 1 > /sys/module/fuse/parameters/enable_uring 2>/dev/null || true

CLK_TCK="$(getconf CLK_TCK)"
DAEMON_PID=""
RAM_TMPFS="${WORK_ROOT}/tmpfs"
RAM_FS="${WORK_ROOT}/xfs"
NVME_WORK="${WORK_ROOT}/nvme-durable"
SOCK="${WORK_ROOT}/merklefs.sock"

stop_daemon() {
    if [[ -S "${SOCK}" ]]; then
        "${MERKLEFS}" --sock "${SOCK}" shutdown >/dev/null 2>&1 || true
        sleep 0.3
    fi
    if [[ -n "${DAEMON_PID}" ]]; then
        kill "${DAEMON_PID}" 2>/dev/null || true
        wait "${DAEMON_PID}" 2>/dev/null || true
        DAEMON_PID=""
    fi
    rm -f "${SOCK}"
}

cleanup() {
    stop_daemon
    for m in "${WORK_ROOT}"/mnt* "${WORK_ROOT}"/clones/c*; do
        if mountpoint -q "${m}" 2>/dev/null; then
            umount -l "${m}" 2>/dev/null || true
        fi
    done
    while mountpoint -q "${RAM_FS}" 2>/dev/null; do umount "${RAM_FS}"; done
    while mountpoint -q "${RAM_TMPFS}" 2>/dev/null; do umount "${RAM_TMPFS}"; done
    rm -rf "${WORK_ROOT}"
}
trap cleanup EXIT INT TERM

read_proc_ticks() {
    local pid="$1"
    if [[ -z "${pid}" || ! -r "/proc/${pid}/stat" ]]; then
        echo "0 0"
        return
    fi
    awk '{ sub(/^[^)]*\) /, ""); print $12, $13 }' "/proc/${pid}/stat" 2>/dev/null || echo "0 0"
}

read_vm_rss_kb() {
    local pid="$1"
    awk '/^VmRSS:/ { print $2 }' "/proc/${pid}/status" 2>/dev/null || echo "0"
}

write_daemon_cpu_json() {
    local out_json="$1" u0="$2" s0="$3" u1="$4" s1="$5"
    local du=$(( u1 - u0 ))
    local ds=$(( s1 - s0 ))
    python3 - "${out_json}" "${du}" "${ds}" "${CLK_TCK}" <<'PY'
import json, sys
out, du, ds, clk = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4])
u_ms = (du / clk) * 1000.0
s_ms = (ds / clk) * 1000.0
with open(out, "w") as f:
    json.dump({"user_ms": round(u_ms, 3), "sys_ms": round(s_ms, 3), "total_ms": round(u_ms + s_ms, 3)}, f, indent=2)
PY
}

start_daemon() {
    local cas_dir="$1"
    local scratch_dir="$2"
    local log_file="$3"
    shift 3
    LD_LIBRARY_PATH="${BUILD_DIR}/libfuse/build/lib:${BUILD_DIR}/liburing-install/lib:${LD_LIBRARY_PATH:-}" \
        "${MERKLEFSD}" --cas "${cas_dir}" --scratch "${scratch_dir}" --sock "${SOCK}" "$@" \
        > "${log_file}" 2>&1 &
    DAEMON_PID=$!
    for _ in $(seq 1 50); do
        [[ -S "${SOCK}" ]] && return 0
        if ! kill -0 "${DAEMON_PID}" 2>/dev/null; then
            echo "ERROR: merklefsd exited prematurely:" >&2
            cat "${log_file}" >&2
            return 1
        fi
        sleep 0.1
    done
    echo "ERROR: timed out waiting for merklefsd socket" >&2
    return 1
}

drop_caches() {
    sync
    echo 3 > /proc/sys/vm/drop_caches
}

run_fio_with_cpu() {
    local out_json="$1"
    local cpu_json="$2"
    shift 2
    read -r u0 s0 <<< "$(read_proc_ticks "${DAEMON_PID}")"
    "$@" --output-format=json --output="${out_json}"
    read -r u1 s1 <<< "$(read_proc_ticks "${DAEMON_PID}")"
    write_daemon_cpu_json "${cpu_json}" "${u0}" "${s0}" "${u1}" "${s1}"
}

echo "=== Tier A: Setting up RAM-backed XFS (2.0 GiB, reflink=1 for O(1) FICLONE) ==="
mkdir -p "${RAM_TMPFS}" "${RAM_FS}"
mount -t tmpfs -o size=2304m tmpfs "${RAM_TMPFS}"
truncate -s 2048M "${RAM_TMPFS}/xfs.img"
mkfs.xfs -q -f -m reflink=1,crc=1 "${RAM_TMPFS}/xfs.img"
mount -o loop,noatime "${RAM_TMPFS}/xfs.img" "${RAM_FS}"

CAS_DIR="${RAM_FS}/cas"
SCRATCH_DIR="${RAM_FS}/scratch"
NATIVE_DIR="${RAM_FS}/native_bench"
mkdir -p "${CAS_DIR}" "${SCRATCH_DIR}" "${NATIVE_DIR}"

# ---------- A1: Apples-to-apples 16 MiB Native XFS vs. merklefsd ----------
echo "=== A1. Apples-to-apples 16 MiB Native XFS vs. merklefsd (--ro passthrough) ==="
fio --name=prep16 --filename="${NATIVE_DIR}/bench_16m.bin" --size=16m \
    --rw=write --bs=1m --direct=1 --ioengine=psync --output=/dev/null

for nj in 1 4 8; do
    echo "  [A1] native-xfs / W1 16m j${nj}"
    BENCH_FILE="${NATIVE_DIR}/bench_16m.bin" FILE_SIZE=16m \
    NUMJOBS="${nj}" IODEPTH=32 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
        run_fio_with_cpu "${OUT_DIR}/a1_native_w1_j${nj}.fio.json" "${OUT_DIR}/a1_native_w1_j${nj}.daemon_cpu.json" \
        fio "${SCRIPT_DIR}/fio/w1_randread_4k.fio"
done
echo "  [A1] native-xfs / W2 16m direct & buffered"
BENCH_FILE="${NATIVE_DIR}/bench_16m.bin" FILE_SIZE=16m \
DIRECT=1 NUMJOBS=4 IODEPTH=16 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
    run_fio_with_cpu "${OUT_DIR}/a1_native_w2_direct.fio.json" "${OUT_DIR}/a1_native_w2_direct.daemon_cpu.json" \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio"
drop_caches
BENCH_FILE="${NATIVE_DIR}/bench_16m.bin" FILE_SIZE=16m \
DIRECT=0 NUMJOBS=4 IODEPTH=1 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=psync \
    run_fio_with_cpu "${OUT_DIR}/a1_native_w2_buffered.fio.json" "${OUT_DIR}/a1_native_w2_buffered.daemon_cpu.json" \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio"

start_daemon "${CAS_DIR}" "${SCRATCH_DIR}" "${OUT_DIR}/merklefsd_ram.log" --no-fsync

ROOT_16M="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${NATIVE_DIR}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${NATIVE_DIR}"

MNT_16M="${WORK_ROOT}/mnt_16m"
"${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_16M}" "${MNT_16M}" --name big16 --ro >/dev/null
sleep 0.1

for nj in 1 4 8; do
    echo "  [A1] merklefsd / W1 16m j${nj}"
    BENCH_FILE="${MNT_16M}/bench_16m.bin" FILE_SIZE=16m \
    NUMJOBS="${nj}" IODEPTH=32 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
        run_fio_with_cpu "${OUT_DIR}/a1_merklefs_w1_j${nj}.fio.json" "${OUT_DIR}/a1_merklefs_w1_j${nj}.daemon_cpu.json" \
        fio "${SCRIPT_DIR}/fio/w1_randread_4k.fio"
done
echo "  [A1] merklefsd / W2 16m direct & buffered"
BENCH_FILE="${MNT_16M}/bench_16m.bin" FILE_SIZE=16m \
DIRECT=1 NUMJOBS=4 IODEPTH=16 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
    run_fio_with_cpu "${OUT_DIR}/a1_merklefs_w2_direct.fio.json" "${OUT_DIR}/a1_merklefs_w2_direct.daemon_cpu.json" \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio"
drop_caches
BENCH_FILE="${MNT_16M}/bench_16m.bin" FILE_SIZE=16m \
DIRECT=0 NUMJOBS=4 IODEPTH=1 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=psync \
    run_fio_with_cpu "${OUT_DIR}/a1_merklefs_w2_buffered.fio.json" "${OUT_DIR}/a1_merklefs_w2_buffered.daemon_cpu.json" \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio"
"${MERKLEFS}" --sock "${SOCK}" stats big16 > "${OUT_DIR}/a1_stats.json"
"${MERKLEFS}" --sock "${SOCK}" unmount big16 >/dev/null

# ---------- A2: Chunked 64 MiB File (16 x 4 MiB chunks via ExtentShard) ----------
echo "=== A2. Chunked 64 MiB file (16 x 4 MiB chunks over FUSE-over-io_uring) ==="
SRC_64M="${RAM_FS}/src_64m"
mkdir -p "${SRC_64M}"
fio --name=prep64 --filename="${SRC_64M}/chunked_64m.bin" --size=64m \
    --rw=write --bs=1m --direct=1 --ioengine=psync --output=/dev/null
ROOT_64M="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_64M}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_64M}"

MNT_64M="${WORK_ROOT}/mnt_64m"
"${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_64M}" "${MNT_64M}" --name chunked64 >/dev/null
sleep 0.1

for nj in 1 4; do
    echo "  [A2] merklefsd chunked-64m / W1 4k j${nj}"
    BENCH_FILE="${MNT_64M}/chunked_64m.bin" FILE_SIZE=64m \
    NUMJOBS="${nj}" IODEPTH=32 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
        run_fio_with_cpu "${OUT_DIR}/a2_chunked_w1_j${nj}.fio.json" "${OUT_DIR}/a2_chunked_w1_j${nj}.daemon_cpu.json" \
        fio "${SCRIPT_DIR}/fio/w1_randread_4k.fio"
done
echo "  [A2] merklefsd chunked-64m / W2 1m direct & buffered"
BENCH_FILE="${MNT_64M}/chunked_64m.bin" FILE_SIZE=64m \
DIRECT=1 NUMJOBS=4 IODEPTH=16 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
    run_fio_with_cpu "${OUT_DIR}/a2_chunked_w2_direct.fio.json" "${OUT_DIR}/a2_chunked_w2_direct.daemon_cpu.json" \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio"
drop_caches
BENCH_FILE="${MNT_64M}/chunked_64m.bin" FILE_SIZE=64m \
DIRECT=0 NUMJOBS=4 IODEPTH=1 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=psync \
    run_fio_with_cpu "${OUT_DIR}/a2_chunked_w2_buffered.fio.json" "${OUT_DIR}/a2_chunked_w2_buffered.daemon_cpu.json" \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio"

# 1-chunk partial CoW write inside 64 MiB chunked file + SNAPSHOT (proves O(dirty chunks)!)
dd if=/dev/urandom of="${MNT_64M}/chunked_64m.bin" bs=4096 count=1 seek=2048 conv=notrunc status=none
"${MERKLEFS}" --sock "${SOCK}" snapshot chunked64 > "${OUT_DIR}/a2_chunked_snapshot.json"
"${MERKLEFS}" --sock "${SOCK}" stats chunked64 > "${OUT_DIR}/a2_chunked_stats.json"
"${MERKLEFS}" --sock "${SOCK}" unmount chunked64 >/dev/null

# ---------- A3: W3 Small-File Storm (Native XFS vs --ro vs --rw, 8K CAS & 2K inline) ----------
echo "=== A3. W3 Small-File Storm (Native XFS vs merklefsd --ro vs --rw, with daemon CPU) ==="
SRC_8K="${RAM_FS}/src_w3_8k"
SRC_2K="${RAM_FS}/src_w3_2k"
"${W3_BIN}" --create --dir "${SRC_8K}" --files 10000 --size 8192
"${W3_BIN}" --create --dir "${SRC_2K}" --files 10000 --size 2048

drop_caches
"${W3_BIN}" --run --dir "${SRC_8K}" --files 10000 --size 8192 --threads 8 --rounds 3 > "${OUT_DIR}/a3_native_w3_8k.json"
drop_caches
"${W3_BIN}" --run --dir "${SRC_2K}" --files 10000 --size 2048 --threads 8 --rounds 3 > "${OUT_DIR}/a3_native_w3_2k.json"

ROOT_8K="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_8K}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
ROOT_2K="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_2K}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_8K}" "${SRC_2K}"

for mode in ro rw; do
    extra_flag=""
    [[ "${mode}" == "ro" ]] && extra_flag="--ro"

    M8="${WORK_ROOT}/mnt_w3_8k_${mode}"
    "${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_8K}" "${M8}" --name "w3_8k_${mode}" ${extra_flag} >/dev/null
    sleep 0.1
    drop_caches
    read -r u0 s0 <<< "$(read_proc_ticks "${DAEMON_PID}")"
    "${W3_BIN}" --run --dir "${M8}" --files 10000 --size 8192 --threads 8 --rounds 3 > "${OUT_DIR}/a3_merklefs_${mode}_w3_8k.json"
    read -r u1 s1 <<< "$(read_proc_ticks "${DAEMON_PID}")"
    write_daemon_cpu_json "${OUT_DIR}/a3_merklefs_${mode}_w3_8k.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
    "${MERKLEFS}" --sock "${SOCK}" unmount "w3_8k_${mode}" >/dev/null

    M2="${WORK_ROOT}/mnt_w3_2k_${mode}"
    "${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_2K}" "${M2}" --name "w3_2k_${mode}" ${extra_flag} >/dev/null
    sleep 0.1
    drop_caches
    read -r u0 s0 <<< "$(read_proc_ticks "${DAEMON_PID}")"
    "${W3_BIN}" --run --dir "${M2}" --files 10000 --size 2048 --threads 8 --rounds 3 > "${OUT_DIR}/a3_merklefs_${mode}_w3_2k.json"
    read -r u1 s1 <<< "$(read_proc_ticks "${DAEMON_PID}")"
    write_daemon_cpu_json "${OUT_DIR}/a3_merklefs_${mode}_w3_2k.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
    "${MERKLEFS}" --sock "${SOCK}" unmount "w3_2k_${mode}" >/dev/null
done

# ---------- A4: Writable --rw CoW Throughput (XFS FICLONE + daemon FOPEN_DIRECT_IO) ----------
echo "=== A4. Writable --rw CoW throughput (XFS FICLONE + daemon FUSE-over-io_uring) ==="
MNT_RW="${WORK_ROOT}/mnt_rw"
"${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_16M}" "${MNT_RW}" --name rw_cow >/dev/null
sleep 0.1
run_fio_with_cpu "${OUT_DIR}/a4_rw_4k_randwrite_j4.fio.json" "${OUT_DIR}/a4_rw_4k_randwrite_j4.daemon_cpu.json" \
    fio --name=cow_4k --filename="${MNT_RW}/bench_16m.bin" --size=16m \
        --rw=randwrite --bs=4k --direct=1 --ioengine=io_uring --iodepth=32 --iodepth_batch_submit=16 \
        --numjobs=4 --thread=1 --group_reporting=1 --time_based=1 --runtime=5 --ramp_time=1 \
        --lat_percentiles=1 --percentile_list=50:95:99:99.9
run_fio_with_cpu "${OUT_DIR}/a4_rw_1m_seqwrite_j4.fio.json" "${OUT_DIR}/a4_rw_1m_seqwrite_j4.daemon_cpu.json" \
    fio --name=cow_1m --filename="${MNT_RW}/bench_16m.bin" --size=16m \
        --rw=write --bs=1m --direct=1 --ioengine=io_uring --iodepth=16 \
        --numjobs=4 --thread=1 --group_reporting=1 --time_based=1 --runtime=5 --ramp_time=1 \
        --lat_percentiles=1 --percentile_list=50:95:99:99.9
"${MERKLEFS}" --sock "${SOCK}" stats rw_cow > "${OUT_DIR}/a4_rw_stats.json"
"${MERKLEFS}" --sock "${SOCK}" unmount rw_cow >/dev/null

# ---------- A5 & A6: 100K-File SNAPSHOT (Inline & 64K Blobs via XFS FICLONE) + 50x CLONE + VmRSS ----------
echo "=== A5. SNAPSHOT on 100,000-file tree (RAM XFS reflink=1, --no-fsync) ==="
SRC_100K="${RAM_FS}/src_100k"
"${W3_BIN}" --create --dir "${SRC_100K}" --files 100000 --size 256 --subdirs 100
ROOT_100K="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_100K}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_100K}"

MNT_100K="${WORK_ROOT}/mnt_100k"
"${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_100K}" "${MNT_100K}" --name snap100k >/dev/null
sleep 0.1
for i in $(seq 0 9); do
    printf "agent-edit-inline-%d\n" "${i}" > "${MNT_100K}/d00${i}/f00000${i}.bin"
done
"${MERKLEFS}" --sock "${SOCK}" snapshot snap100k > "${OUT_DIR}/a5_snap_100k_10inline.json"

# Now write 10 x 64 KiB blob files (forces CAS blob promotion + XFS FICLONE seal!)
for i in $(seq 0 9); do
    dd if=/dev/urandom of="${MNT_100K}/d01${i}/blob64k_${i}.bin" bs=65536 count=1 status=none
done
"${MERKLEFS}" --sock "${SOCK}" snapshot snap100k > "${OUT_DIR}/a5_snap_100k_10x64k_xfs.json"
"${MERKLEFS}" --sock "${SOCK}" stats snap100k > "${OUT_DIR}/a5_snap_stats.json"
SNAP_ROOT="$(python3 -c "import json; print(json.load(open('${OUT_DIR}/a5_snap_100k_10x64k_xfs.json'))['new_root_shard_id'])")"
"${MERKLEFS}" --sock "${SOCK}" unmount snap100k >/dev/null

echo "=== A6. 50-sandbox simultaneous O(1) CLONE + VmRSS delta ==="
RSS_BEFORE_KB="$(read_vm_rss_kb "${DAEMON_PID}")"
mkdir -p "${WORK_ROOT}/clones"
T0_NS="$(date +%s%N)"
for c in $(seq 1 50); do
    "${MERKLEFS}" --sock "${SOCK}" clone "${SNAP_ROOT}" "${WORK_ROOT}/clones/c${c}" --name "clone-${c}" --ro >/dev/null
done
T1_NS="$(date +%s%N)"
CLONE_MS="$(( (T1_NS - T0_NS) / 1000000 ))"
for c in $(seq 1 50); do
    cat "${WORK_ROOT}/clones/c${c}/d000/f000000.bin" >/dev/null
done
RSS_AFTER_KB="$(read_vm_rss_kb "${DAEMON_PID}")"
"${MERKLEFS}" --sock "${SOCK}" stats > "${OUT_DIR}/a6_stats_50clones.json"
echo "{\"clones\": 50, \"total_mount_ms\": ${CLONE_MS}, \"rss_before_kb\": ${RSS_BEFORE_KB}, \"rss_after_kb\": ${RSS_AFTER_KB}, \"rss_delta_kb\": $(( RSS_AFTER_KB - RSS_BEFORE_KB ))}" > "${OUT_DIR}/a6_clone_50.json"
for c in $(seq 1 50); do
    "${MERKLEFS}" --sock "${SOCK}" unmount "clone-${c}" >/dev/null
done

stop_daemon

# ---------- Tier B: Durable NVMe ext4 (FULL fdatasync + dir fsync enabled!) ----------
echo "=== Tier B: Durable NVMe ext4 SNAPSHOT (FULL fdatasync + dir fsync) ==="
mkdir -p "${NVME_WORK}/cas" "${NVME_WORK}/scratch" "${NVME_WORK}/src_100k"
"${W3_BIN}" --create --dir "${NVME_WORK}/src_100k" --files 100000 --size 256 --subdirs 100
start_daemon "${NVME_WORK}/cas" "${NVME_WORK}/scratch" "${OUT_DIR}/merklefsd_nvme.log"
NVME_ROOT_100K="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${NVME_WORK}/src_100k" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${NVME_WORK}/src_100k"

MNT_NVME="${WORK_ROOT}/mnt_nvme_100k"
"${MERKLEFS}" --sock "${SOCK}" mount "${NVME_ROOT_100K}" "${MNT_NVME}" --name nvme100k >/dev/null
sleep 0.1

for i in $(seq 0 9); do
    printf "durable-edit-inline-%d\n" "${i}" > "${MNT_NVME}/d00${i}/f00000${i}.bin"
done
"${MERKLEFS}" --sock "${SOCK}" snapshot nvme100k --pin durable-t1 > "${OUT_DIR}/b1_nvme_durable_snap_10inline.json"

for i in $(seq 0 9); do
    dd if=/dev/urandom of="${MNT_NVME}/d01${i}/blob64k_${i}.bin" bs=65536 count=1 status=none
done
"${MERKLEFS}" --sock "${SOCK}" snapshot nvme100k --pin durable-t2 > "${OUT_DIR}/b1_nvme_durable_snap_10x64k.json"
"${MERKLEFS}" --sock "${SOCK}" unmount nvme100k >/dev/null
stop_daemon

python3 - "${OUT_DIR}" <<'PY'
import json, sys
from pathlib import Path

d = Path(sys.argv[1])

def fio_summary(prefix, is_write=False):
    j = json.loads((d / f"{prefix}.fio.json").read_text())["jobs"][0]
    st = j["write"] if is_write else j["read"]
    cpu_d = json.loads((d / f"{prefix}.daemon_cpu.json").read_text())["total_ms"]
    app_ms = ((j["usr_cpu"] + j["sys_cpu"]) / 100.0) * j["job_runtime"]
    gib = st["io_bytes"] / (1024**3)
    cpu_per_gib = (app_ms + cpu_d) / gib if gib > 0 else 0.0
    p99 = st["lat_ns"]["percentile"]["99.000000"] / 1000.0
    return st["iops"], st["bw_bytes"] / 1048576.0, p99, cpu_per_gib, app_ms, cpu_d

def w3_summary(name, has_daemon=True):
    w = json.loads((d / f"{name}.json").read_text())
    cpu_d = json.loads((d / f"{name}.daemon_cpu.json").read_text())["total_ms"] if has_daemon else 0.0
    app_ms = w["cpu_ms"]["total"]
    gib = w["total_bytes"] / (1024**3)
    cpu_per_gib = (app_ms + cpu_d) / gib if gib > 0 else 0.0
    return w["ops_per_sec"], w["lat_us"]["p50"], w["lat_us"]["p99"], cpu_per_gib

print("\n================ A1. APPLES-TO-APPLES 16 MiB (Native XFS vs merklefsd --ro) ================")
for nj in (1, 4, 8):
    ni, nb, np99, nc, _, _ = fio_summary(f"a1_native_w1_j{nj}")
    mi, mb, mp99, mc, _, _ = fio_summary(f"a1_merklefs_w1_j{nj}")
    print(f"W1 4K j{nj}: Native={ni:9,.1f} IOPS (p99 {np99:6.1f}us, {nc:6.1f} ms/GiB) | merklefsd={mi:9,.1f} IOPS ({mi/ni*100:5.1f}%, p99 {mp99:6.1f}us, {mc:6.1f} ms/GiB)")
for v in ("direct", "buffered"):
    _, nb, _, nc, _, _ = fio_summary(f"a1_native_w2_{v}")
    _, mb, _, mc, _, _ = fio_summary(f"a1_merklefs_w2_{v}")
    print(f"W2 1M {v:8s}: Native={nb:9,.1f} MiB/s ({nc:5.1f} ms/GiB) | merklefsd={mb:9,.1f} MiB/s ({mb/nb*100:5.1f}%, {mc:5.1f} ms/GiB)")

print("\n================ A2. CHUNKED 64 MiB (16 x 4 MiB ExtentShard over io_uring) ================")
for nj in (1, 4):
    iops, bw, p99, cpu, _, _ = fio_summary(f"a2_chunked_w1_j{nj}")
    print(f"Chunked W1 4K j{nj}: {iops:9,.1f} IOPS | {bw:7.1f} MiB/s | p99 {p99:6.1f}us | {cpu:7.1f} ms/GiB")
for v in ("direct", "buffered"):
    _, bw, p99, cpu, _, _ = fio_summary(f"a2_chunked_w2_{v}")
    print(f"Chunked W2 1M {v:8s}: {bw:9,.1f} MiB/s | p99 {p99:7.1f}us | {cpu:6.1f} ms/GiB")
cs = json.loads((d / "a2_chunked_snapshot.json").read_text())
cst = json.loads((d / "a2_chunked_stats.json").read_text())["mounts"][0]
print(f"Chunked 1-chunk CoW SNAPSHOT: seal={cs['seal_us']/1000:.2f}ms mat={cs['materialize_us']/1000:.2f}ms adv={cs['advance_us']/1000:.2f}ms | reflinks={cst['cow_reflinks']} copies={cst['cow_copies']}")

print("\n================ A3. W3 SMALL-FILE STORM (Native XFS vs --ro vs --rw, app+daemon CPU) ================")
for sz in ("8k", "2k"):
    no, np50, np99, nc = w3_summary(f"a3_native_w3_{sz}", has_daemon=False)
    ro, rp50, rp99, rc = w3_summary(f"a3_merklefs_ro_w3_{sz}", has_daemon=True)
    wo, wp50, wp99, wc = w3_summary(f"a3_merklefs_rw_w3_{sz}", has_daemon=True)
    print(f"W3 10Kx{sz.upper()}: Native={no:9,.1f} f/s (p50 {np50:4.1f}us, {nc:6.1f} ms/GiB)")
    print(f"         --ro  ={ro:9,.1f} f/s ({ro/no*100:4.1f}%, p50 {rp50:4.1f}us, {rc:7.1f} ms/GiB)")
    print(f"         --rw  ={wo:9,.1f} f/s ({wo/no*100:4.1f}%, p50 {wp50:4.1f}us, {wc:7.1f} ms/GiB)")

print("\n================ A4. WRITABLE --rw CoW THROUGHPUT (XFS FICLONE + daemon io_uring) ================")
i4, b4, p4, c4, _, _ = fio_summary("a4_rw_4k_randwrite_j4", is_write=True)
i1, b1, p1, c1, _, _ = fio_summary("a4_rw_1m_seqwrite_j4", is_write=True)
rwst = json.loads((d / "a4_rw_stats.json").read_text())["mounts"][0]
print(f"RW 4K randwrite j4: {i4:9,.1f} IOPS | {b4:7.1f} MiB/s | p99 {p4:6.1f}us | {c4:7.1f} ms/GiB")
print(f"RW 1M seqwrite  j4: {b1:9,.1f} MiB/s | p99 {p1:7.1f}us | {c1:6.1f} ms/GiB | cow_reflinks={rwst['cow_reflinks']} cow_copies={rwst['cow_copies']}")

print("\n================ A5 & B1. SNAPSHOT 100K-FILE TREE (RAM XFS vs DURABLE NVMe fsync) ================")
for fname, label in (
    ("a5_snap_100k_10inline", "RAM XFS (--no-fsync) 10x inline "),
    ("a5_snap_100k_10x64k_xfs", "RAM XFS (--no-fsync) 10x 64K    "),
    ("b1_nvme_durable_snap_10inline", "NVMe ext4 (DURABLE)  10x inline "),
    ("b1_nvme_durable_snap_10x64k", "NVMe ext4 (DURABLE)  10x 64K    "),
):
    s = json.loads((d / f"{fname}.json").read_text())
    tot = (s["seal_us"] + s["materialize_us"] + s["advance_us"]) / 1000.0
    print(f"{label}: seal={s['seal_us']/1000:5.2f}ms | mat={s['materialize_us']/1000:6.2f}ms | adv={s['advance_us']/1000:4.2f}ms | total={tot:6.2f}ms")
a5st = json.loads((d / "a5_snap_stats.json").read_text())["mounts"][0]
print(f"XFS SNAPSHOT reflink proof: cow_reflinks={a5st['cow_reflinks']} cow_copies={a5st['cow_copies']}")

print("\n================ A6. 50x O(1) CLONE + VmRSS DELTA ================")
cl = json.loads((d / "a6_clone_50.json").read_text())
cas_st = json.loads((d / "a6_stats_50clones.json").read_text())["cas"]
print(f"50 clones: total={cl['total_mount_ms']}ms ({cl['total_mount_ms']/50:.1f}ms/mnt) | VmRSS {cl['rss_before_kb']/1024:.1f} -> {cl['rss_after_kb']/1024:.1f} MiB (delta {cl['rss_delta_kb']/1024:+.1f} MiB) | shared shards={cas_st['shard_cache_entries']} ({cas_st['shard_cache_bytes']/1024:.1f} KiB)")
PY
