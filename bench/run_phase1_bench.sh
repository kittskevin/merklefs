#!/usr/bin/env bash
set -euo pipefail

# Phase 1 End-to-End Benchmark for `merklefsd` + `merklefs` CLI on Linux 6.14+
# Measures:
#   1. W1 (4K randread j1/j4/j8) & W2 (1M direct/buffered) on hydrated CAS file (FUSE_PASSTHROUGH)
#   2. W3 (10K x 8K small CAS files) & W3-inline (10K x 2K inline DirShard files)
#   3. SNAPSHOT latency (10 modified files inside a 100,000-file tree)
#   4. 50-sandbox simultaneous O(1) CLONE mount time & shared shard cache stats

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

DAEMON_PID=""
RAM_TMPFS="${WORK_ROOT}/tmpfs"
RAM_EXT4="${WORK_ROOT}/ext4"
SOCK="${WORK_ROOT}/merklefs.sock"

cleanup() {
    if [[ -S "${SOCK}" ]]; then
        "${MERKLEFS}" --sock "${SOCK}" shutdown >/dev/null 2>&1 || true
        sleep 0.3
    fi
    if [[ -n "${DAEMON_PID}" ]]; then
        kill "${DAEMON_PID}" 2>/dev/null || true
        wait "${DAEMON_PID}" 2>/dev/null || true
    fi
    for m in "${WORK_ROOT}"/mnt* "${WORK_ROOT}"/clones/c*; do
        if mountpoint -q "${m}" 2>/dev/null; then
            umount -l "${m}" 2>/dev/null || true
        fi
    done
    while mountpoint -q "${RAM_EXT4}" 2>/dev/null; do umount "${RAM_EXT4}"; done
    while mountpoint -q "${RAM_TMPFS}" 2>/dev/null; do umount "${RAM_TMPFS}"; done
    rm -rf "${WORK_ROOT}"
}
trap cleanup EXIT INT TERM

echo "=== 1. Setting up RAM-backed ext4 (1.5 GiB, lazy_itable_init=0) ==="
mkdir -p "${RAM_TMPFS}" "${RAM_EXT4}"
mount -t tmpfs -o size=1792m tmpfs "${RAM_TMPFS}"
truncate -s 1536M "${RAM_TMPFS}/ext4.img"
mkfs.ext4 -q -F -O ^has_journal -E lazy_itable_init=0 -N 250000 "${RAM_TMPFS}/ext4.img"
mount -o loop,noatime "${RAM_TMPFS}/ext4.img" "${RAM_EXT4}"

CAS_DIR="${RAM_EXT4}/cas"
SCRATCH_DIR="${RAM_EXT4}/scratch"
SRC_BIG="${RAM_EXT4}/src_big"
SRC_W3_8K="${RAM_EXT4}/src_w3_8k"
SRC_W3_2K="${RAM_EXT4}/src_w3_2k"
mkdir -p "${CAS_DIR}" "${SCRATCH_DIR}" "${SRC_BIG}" "${SRC_W3_8K}" "${SRC_W3_2K}"

echo "=== 2. Starting merklefsd ==="
LD_LIBRARY_PATH="${BUILD_DIR}/libfuse/build/lib:${BUILD_DIR}/liburing-install/lib:${LD_LIBRARY_PATH:-}" \
    "${MERKLEFSD}" --cas "${CAS_DIR}" --scratch "${SCRATCH_DIR}" --sock "${SOCK}" --no-fsync \
    > "${OUT_DIR}/merklefsd.log" 2>&1 &
DAEMON_PID=$!
for _ in $(seq 1 50); do
    [[ -S "${SOCK}" ]] && break
    if ! kill -0 "${DAEMON_PID}" 2>/dev/null; then
        echo "ERROR: merklefsd exited prematurely:" >&2
        cat "${OUT_DIR}/merklefsd.log" >&2
        exit 1
    fi
    sleep 0.1
done

echo "=== 3. W1 & W2 on hydrated 16 MiB CAS file (FUSE_PASSTHROUGH + io_uring) ==="
fio --name=prep --filename="${SRC_BIG}/bench_data.bin" --size=16m \
    --rw=write --bs=1m --direct=1 --ioengine=psync --output=/dev/null
BIG_ROOT="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_BIG}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_BIG}"

MNT_BIG="${WORK_ROOT}/mnt_big"
"${MERKLEFS}" --sock "${SOCK}" mount "${BIG_ROOT}" "${MNT_BIG}" --name big --ro >/dev/null
sleep 0.1

for nj in 1 4 8; do
    echo "  [W1] merklefs / numjobs=${nj} (4k randread direct=1 iodepth=32)"
    BENCH_FILE="${MNT_BIG}/bench_data.bin" FILE_SIZE=16m \
    NUMJOBS="${nj}" IODEPTH=32 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
        fio "${SCRIPT_DIR}/fio/w1_randread_4k.fio" \
        --output-format=json --output="${OUT_DIR}/w1_j${nj}.fio.json"
done

echo "  [W2] merklefs / 1m direct=1"
BENCH_FILE="${MNT_BIG}/bench_data.bin" FILE_SIZE=16m \
DIRECT=1 NUMJOBS=4 IODEPTH=16 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=io_uring \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio" \
    --output-format=json --output="${OUT_DIR}/w2_direct.fio.json"

echo "  [W2] merklefs / 1m buffered"
BENCH_FILE="${MNT_BIG}/bench_data.bin" FILE_SIZE=16m \
DIRECT=0 NUMJOBS=4 IODEPTH=1 RUNTIME=5 RAMP_TIME=1 FIO_IOENGINE=psync \
    fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio" \
    --output-format=json --output="${OUT_DIR}/w2_buffered.fio.json"

"${MERKLEFS}" --sock "${SOCK}" stats big > "${OUT_DIR}/stats_big.json"
"${MERKLEFS}" --sock "${SOCK}" unmount big >/dev/null

echo "=== 4. W3 (10K x 8K CAS) & W3-inline (10K x 2K inline DirShard) ==="
"${W3_BIN}" --create --dir "${SRC_W3_8K}" --files 10000 --size 8192
W3_8K_ROOT="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_W3_8K}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_W3_8K}"

MNT_W3_8K="${WORK_ROOT}/mnt_w3_8k"
"${MERKLEFS}" --sock "${SOCK}" mount "${W3_8K_ROOT}" "${MNT_W3_8K}" --name w3_8k --ro >/dev/null
sleep 0.1
sync; echo 3 > /proc/sys/vm/drop_caches
"${W3_BIN}" --run --dir "${MNT_W3_8K}" --files 10000 --size 8192 --threads 8 --rounds 3 \
    > "${OUT_DIR}/w3_8k.json"
"${MERKLEFS}" --sock "${SOCK}" unmount w3_8k >/dev/null

"${W3_BIN}" --create --dir "${SRC_W3_2K}" --files 10000 --size 2048
W3_2K_ROOT="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_W3_2K}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_W3_2K}"

MNT_W3_2K="${WORK_ROOT}/mnt_w3_2k"
"${MERKLEFS}" --sock "${SOCK}" mount "${W3_2K_ROOT}" "${MNT_W3_2K}" --name w3_2k --ro >/dev/null
sleep 0.1
sync; echo 3 > /proc/sys/vm/drop_caches
"${W3_BIN}" --run --dir "${MNT_W3_2K}" --files 10000 --size 2048 --threads 8 --rounds 3 \
    > "${OUT_DIR}/w3_2k_inline.json"
"${MERKLEFS}" --sock "${SOCK}" unmount w3_2k >/dev/null

echo "=== 5. SNAPSHOT latency on 100,000-file tree (10 modified files) ==="
SRC_100K="${RAM_EXT4}/src_100k"
"${W3_BIN}" --create --dir "${SRC_100K}" --files 100000 --size 256 --subdirs 100
ROOT_100K="$("${MERKLEFS}" --sock "${SOCK}" ingest-dir "${SRC_100K}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["root_shard_id"])')"
rm -rf "${SRC_100K}"

MNT_100K="${WORK_ROOT}/mnt_100k"
"${MERKLEFS}" --sock "${SOCK}" mount "${ROOT_100K}" "${MNT_100K}" --name snap100k >/dev/null
sleep 0.1
for i in $(seq 0 9); do
    printf "agent-edit-turn-1-file-%d\n" "${i}" > "${MNT_100K}/d00${i}/f00000${i}.bin"
done
"${MERKLEFS}" --sock "${SOCK}" snapshot snap100k --pin turn1 > "${OUT_DIR}/snapshot_100k.json"
SNAP_ROOT="$(python3 -c "import json; print(json.load(open('${OUT_DIR}/snapshot_100k.json'))['new_root_shard_id'])")"
"${MERKLEFS}" --sock "${SOCK}" unmount snap100k >/dev/null

echo "=== 6. 50-sandbox simultaneous O(1) CLONE test on 100,000-file snapshot ==="
mkdir -p "${WORK_ROOT}/clones"
T0_NS="$(date +%s%N)"
for c in $(seq 1 50); do
    "${MERKLEFS}" --sock "${SOCK}" clone "${SNAP_ROOT}" "${WORK_ROOT}/clones/c${c}" --name "clone-${c}" --ro >/dev/null
done
T1_NS="$(date +%s%N)"
CLONE_TOTAL_MS="$(( (T1_NS - T0_NS) / 1000000 ))"
# Touch 1 file in each of the 50 clones to prove live shared serving!
for c in $(seq 1 50); do
    cat "${WORK_ROOT}/clones/c${c}/d000/f000000.bin" >/dev/null
done
"${MERKLEFS}" --sock "${SOCK}" stats > "${OUT_DIR}/stats_50clones.json"
echo "{\"clones\": 50, \"total_mount_ms\": ${CLONE_TOTAL_MS}, \"per_mount_ms\": $(( CLONE_TOTAL_MS / 50 ))}" > "${OUT_DIR}/clone_50.json"

for c in $(seq 1 50); do
    "${MERKLEFS}" --sock "${SOCK}" unmount "clone-${c}" >/dev/null
done

python3 - "${OUT_DIR}" <<'PY'
import json, sys
from pathlib import Path

d = Path(sys.argv[1])
print("\n================ PHASE 1 LIVE BENCHMARK SUMMARY ================")
for nj in (1, 4, 8):
    j = json.loads((d / f"w1_j{nj}.fio.json").read_text())["jobs"][0]["read"]
    p99 = j["lat_ns"]["percentile"]["99.000000"] / 1000.0
    print(f"W1 4K randread j{nj}:   {j['iops']:10,.1f} IOPS | {j['bw_bytes']/1048576:7.1f} MiB/s | p99 {p99:6.1f} us")
for name in ("w2_direct", "w2_buffered"):
    j = json.loads((d / f"{name}.fio.json").read_text())["jobs"][0]["read"]
    print(f"W2 1M {name:12s}: {j['bw_bytes']/1048576:10,.1f} MiB/s")
for name, label in (("w3_8k", "W3 10K x 8K CAS   "), ("w3_2k_inline", "W3 10K x 2K INLINE")):
    w = json.loads((d / f"{name}.json").read_text())
    print(f"{label}: {w['ops_per_sec']:10,.1f} files/s | p50 {w['lat_us']['p50']:5.1f} us | p99 {w['lat_us']['p99']:6.1f} us")
sn = json.loads((d / "snapshot_100k.json").read_text())
print(f"SNAPSHOT 100K tree (10 dirty): seal={sn['seal_us']/1000:.2f} ms | materialize={sn['materialize_us']/1000:.2f} ms | advance={sn['advance_us']/1000:.2f} ms | total={(sn['seal_us']+sn['materialize_us']+sn['advance_us'])/1000:.2f} ms")
cl = json.loads((d / "clone_50.json").read_text())
st = json.loads((d / "stats_50clones.json").read_text())["cas"]
print(f"50x O(1) CLONE (100K tree): total={cl['total_mount_ms']} ms ({cl['total_mount_ms']/50:.1f} ms/mount) | shared shard_cache_entries={st['shard_cache_entries']} ({st['shard_cache_bytes']/1024:.1f} KiB)")
PY
