#!/usr/bin/env bash
set -euo pipefail

# Phase 0 FUSE Fast-Path Benchmark Orchestrator
# Compares: native, fuse-classic, fuse-uring, fuse-passthrough
# Across:   W1 (4K randread scaling), W2 (1M seqread direct+buffered), W3 (10K x 8K small-file storm)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${SCRIPT_DIR}/.build}"
PASSTHROUGH_HP="${PASSTHROUGH_HP:-${BUILD_DIR}/libfuse/build/example/passthrough_hp}"
LIBFUSE_LIB_DIR="${LIBFUSE_LIB_DIR:-${BUILD_DIR}/libfuse/build/lib}"
LIBURING_LIB_DIR="${LIBURING_LIB_DIR:-${BUILD_DIR}/liburing-install/lib}"
W3_BIN="${W3_BIN:-${BUILD_DIR}/w3_smallfile}"
USRBIO_DAEMON="${USRBIO_DAEMON:-${BUILD_DIR}/cargo-target/release/usrbio-daemon}"
USRBIO_CLIENT="${USRBIO_CLIENT:-${BUILD_DIR}/cargo-target/release/usrbio-client}"
SUDO="sudo"
if [[ "${EUID}" -eq 0 ]]; then
    SUDO=""
fi

TIER="ram"
MODES="native,fuse-classic,fuse-uring,fuse-passthrough"
WORKLOADS="w1,w2,w3"
OUT_DIR=""
NVME_DIR="/tmp/merklefs-bench/backing-nvme"
WORK_ROOT="/tmp/merklefs-bench"
FILE_SIZE="512m"
RAM_IMG_SIZE_MB=1024
RUNTIME="${RUNTIME:-15}"
RAMP_TIME="${RAMP_TIME:-3}"
W1_JOBS="${W1_JOBS:-1,4,8,16}"
W1_IODEPTH=32
W2_JOBS=4
W2_IODEPTH=16
W3_FILES=10000
W3_FILE_SIZE=8192
W3_THREADS=8
W3_ROUNDS=3
IO_URING_Q_DEPTH=64
FIO_IOENGINE="io_uring"
ENABLE_PERF=0
DROP_CACHES=1

usage() {
    cat <<EOF
Usage: $0 [options]

Options:
  --tier <ram|nvme|both>          Backing storage tier (default: ${TIER})
  --modes <csv>                   Modes: native,fuse-classic,fuse-uring,fuse-passthrough
  --workloads <csv>               Workloads: w1,w2,w3 (default: ${WORKLOADS})
  --out <dir>                     Output directory (default: results/<timestamp>)
  --nvme-dir <path>               Backing directory for nvme tier (default: ${NVME_DIR})
  --quick                         Short smoke-test settings (runtime=5s, ramp=1s, w3 files=2000)
  --perf                          Capture perf record/report on W1 (numjobs=8) & W2 (direct=1)
  --no-drop-caches                Do not drop page/dentry caches before each mode
  --io-uring-q-depth <n>          FUSE io_uring queue depth (default: ${IO_URING_Q_DEPTH})
  --fio-ioengine <engine>         fio ioengine for direct I/O (default: ${FIO_IOENGINE})
  -h, --help                      Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --tier) TIER="$2"; shift 2 ;;
        --modes) MODES="$2"; shift 2 ;;
        --workloads) WORKLOADS="$2"; shift 2 ;;
        --out) OUT_DIR="$2"; shift 2 ;;
        --nvme-dir) NVME_DIR="$2"; shift 2 ;;
        --quick)
            RUNTIME=5
            RAMP_TIME=1
            W1_JOBS="1,4,8"
            W3_FILES=2000
            W3_ROUNDS=2
            shift ;;
        --runtime) RUNTIME="$2"; shift 2 ;;
        --ramp-time) RAMP_TIME="$2"; shift 2 ;;
        --perf) ENABLE_PERF=1; shift ;;
        --no-drop-caches) DROP_CACHES=0; shift ;;
        --io-uring-q-depth) IO_URING_Q_DEPTH="$2"; shift 2 ;;
        --fio-ioengine) FIO_IOENGINE="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage; exit 2 ;;
    esac
done

if [[ -z "${OUT_DIR}" ]]; then
    OUT_DIR="${REPO_ROOT}/results/$(date +%Y%m%d-%H%M%S)"
fi
mkdir -p "${OUT_DIR}/raw" "${OUT_DIR}/perf" "${OUT_DIR}/charts"

# Track active mounts/daemons for reliable cleanup
ACTIVE_FUSE_MNT=""
ACTIVE_DAEMON_PID=""
RAM_LOOP_MNT=""
RAM_TMPFS_MNT=""

cleanup_fuse() {
    if [[ -n "${ACTIVE_FUSE_MNT}" ]]; then
        ${SUDO} umount "${ACTIVE_FUSE_MNT}" 2>/dev/null || \
            fusermount3 -u "${ACTIVE_FUSE_MNT}" 2>/dev/null || \
            ${SUDO} umount -l "${ACTIVE_FUSE_MNT}" 2>/dev/null || true
        ACTIVE_FUSE_MNT=""
    fi
    if [[ -n "${ACTIVE_DAEMON_PID}" ]]; then
        ${SUDO} kill "${ACTIVE_DAEMON_PID}" 2>/dev/null || true
        wait "${ACTIVE_DAEMON_PID}" 2>/dev/null || true
        ACTIVE_DAEMON_PID=""
    fi
}

cleanup_all() {
    cleanup_fuse
    if [[ -n "${RAM_LOOP_MNT}" ]]; then
        ${SUDO} umount "${RAM_LOOP_MNT}" 2>/dev/null || true
        RAM_LOOP_MNT=""
    fi
    if [[ -n "${RAM_TMPFS_MNT}" ]]; then
        ${SUDO} umount "${RAM_TMPFS_MNT}" 2>/dev/null || true
        RAM_TMPFS_MNT=""
    fi
}
trap cleanup_all EXIT INT TERM

need_cmd() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "ERROR: required command '$1' not found. Run bench/setup_env.sh first." >&2
        exit 1
    fi
}

need_cmd fio
need_cmd python3

if [[ "${WORKLOADS}" == *w3* && ! -x "${W3_BIN}" ]]; then
    echo "ERROR: W3 binary not found at ${W3_BIN}. Run bench/setup_env.sh first." >&2
    exit 1
fi

if [[ "${MODES}" == *fuse-* && ! -x "${PASSTHROUGH_HP}" ]]; then
    echo "ERROR: passthrough_hp not found at ${PASSTHROUGH_HP}. Run bench/setup_env.sh first." >&2
    exit 1
fi

if [[ "${MODES}" == *usrbio* && ( ! -x "${USRBIO_DAEMON}" || ! -x "${USRBIO_CLIENT}" ) ]]; then
    echo "ERROR: usrbio binaries not found at ${USRBIO_DAEMON} / ${USRBIO_CLIENT}. Build workspace first." >&2
    exit 1
fi

# Verify fio supports requested ioengine; fall back to psync if not.
if ! fio --enghelp 2>/dev/null | grep -qw "${FIO_IOENGINE}"; then
    echo "WARN: fio ioengine '${FIO_IOENGINE}' unavailable; falling back to psync." >&2
    FIO_IOENGINE="psync"
fi

CLK_TCK="$(getconf CLK_TCK)"
NPROC="$(nproc)"

# Collect reproducible system metadata
{
    echo "timestamp=$(date -Is)"
    echo "kernel=$(uname -r)"
    echo "uname=$(uname -a)"
    echo "cpus=${NPROC}"
    echo "fio=$(fio --version)"
    echo "fio_ioengine=${FIO_IOENGINE}"
    echo "io_uring_q_depth=${IO_URING_Q_DEPTH}"
    echo "tier=${TIER}"
    echo "modes=${MODES}"
    echo "workloads=${WORKLOADS}"
    echo "runtime=${RUNTIME}"
    echo "ramp_time=${RAMP_TIME}"
    if [[ -r /proc/cpuinfo ]]; then
        grep -m1 'model name' /proc/cpuinfo || true
    fi
    free -h || true
} > "${OUT_DIR}/sysinfo.txt"

drop_caches_if_enabled() {
    if (( DROP_CACHES )); then
        sync
        echo 3 | ${SUDO} tee /proc/sys/vm/drop_caches >/dev/null 2>&1 || true
    fi
}

# Read process CPU ticks (utime stime) from /proc/<pid>/stat
read_proc_ticks() {
    local pid="$1"
    if [[ -z "${pid}" || ! -r "/proc/${pid}/stat" ]]; then
        echo "0 0"
        return
    fi
    # Strip comm field in parentheses (which may contain spaces) before splitting.
    awk '{
        sub(/^[^)]*\) /, "");
        print $12, $13
    }' "/proc/${pid}/stat" 2>/dev/null || echo "0 0"
}

write_daemon_cpu_json() {
    local out_json="$1"
    local u0="$2" s0="$3" u1="$4" s1="$5"
    local du=$(( u1 - u0 ))
    local ds=$(( s1 - s0 ))
    python3 - "${out_json}" "${du}" "${ds}" "${CLK_TCK}" <<'PY'
import json, sys
out_path, du, ds, clk = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4])
u_ms = (du / clk) * 1000.0
s_ms = (ds / clk) * 1000.0
with open(out_path, "w") as f:
    json.dump({"user_ms": round(u_ms, 3), "sys_ms": round(s_ms, 3), "total_ms": round(u_ms + s_ms, 3)}, f, indent=2)
PY
}

setup_ram_tier() {
    # Use an ext4 loop image inside tmpfs so O_DIRECT works identically across
    # Native, FUSE, and FUSE_PASSTHROUGH while eliminating physical disk variance.
    # Run in the current shell (not a subshell) so trap cleanup_all unmounts reliably.
    RAM_TMPFS_MNT="${WORK_ROOT}/ram-tmpfs"
    RAM_LOOP_MNT="${WORK_ROOT}/backing-ram"
    mkdir -p "${RAM_TMPFS_MNT}" "${RAM_LOOP_MNT}"
    while mountpoint -q "${RAM_LOOP_MNT}" 2>/dev/null; do
        ${SUDO} umount "${RAM_LOOP_MNT}"
    done
    while mountpoint -q "${RAM_TMPFS_MNT}" 2>/dev/null; do
        ${SUDO} umount "${RAM_TMPFS_MNT}"
    done
    ${SUDO} mount -t tmpfs -o "size=$((RAM_IMG_SIZE_MB + 256))m" tmpfs "${RAM_TMPFS_MNT}"
    truncate -s "${RAM_IMG_SIZE_MB}M" "${RAM_TMPFS_MNT}/ext4.img"
    mkfs.ext4 -q -F -O ^has_journal -E lazy_itable_init=0 "${RAM_TMPFS_MNT}/ext4.img"
    ${SUDO} mount -o loop,noatime "${RAM_TMPFS_MNT}/ext4.img" "${RAM_LOOP_MNT}"
    ${SUDO} chmod 0777 "${RAM_LOOP_MNT}"
    TIER_BACKING_DIR="${RAM_LOOP_MNT}"
}

prepare_dataset() {
    local backing_dir="$1"
    local big_file="${backing_dir}/bench_data.bin"
    local w3_dir="${backing_dir}/w3_smallfiles"

    if [[ "${WORKLOADS}" == *w1* || "${WORKLOADS}" == *w2* ]]; then
        if [[ ! -f "${big_file}" ]]; then
            echo "  Creating ${FILE_SIZE} backing file at ${big_file}..."
            fio --name=prep --filename="${big_file}" --size="${FILE_SIZE}" \
                --rw=write --bs=1m --direct=1 --ioengine=psync --output=/dev/null
        fi
    fi
    if [[ "${WORKLOADS}" == *w3* ]]; then
        if [[ ! -d "${w3_dir}/d000" ]]; then
            echo "  Creating W3 dataset (${W3_FILES} x ${W3_FILE_SIZE}B) in ${w3_dir}..."
            "${W3_BIN}" --create --dir "${w3_dir}" --files "${W3_FILES}" --size "${W3_FILE_SIZE}"
        fi
    fi
}

mount_fuse_mode() {
    local mode="$1"
    local src_dir="$2"
    local mnt_dir="$3"
    local log_file="$4"

    mkdir -p "${mnt_dir}"
    local args=(--foreground --num-threads "${NPROC}")

    case "${mode}" in
        fuse-classic)
            if [[ -w /sys/module/fuse/parameters/enable_uring ]] || [[ -e /sys/module/fuse/parameters/enable_uring ]]; then
                echo 0 | ${SUDO} tee /sys/module/fuse/parameters/enable_uring >/dev/null 2>&1 || true
            fi
            args+=(--nopassthrough)
            ;;
        fuse-uring)
            if [[ ! -e /sys/module/fuse/parameters/enable_uring ]]; then
                echo "WARN: /sys/module/fuse/parameters/enable_uring missing; skipping fuse-uring." >&2
                return 1
            fi
            echo 1 | ${SUDO} tee /sys/module/fuse/parameters/enable_uring >/dev/null
            args+=(--nopassthrough -o "io_uring,io_uring_q_depth=${IO_URING_Q_DEPTH}")
            ;;
        fuse-passthrough)
            if [[ -e /sys/module/fuse/parameters/enable_uring ]]; then
                echo 0 | ${SUDO} tee /sys/module/fuse/parameters/enable_uring >/dev/null 2>&1 || true
            fi
            # passthrough_hp enables FUSE_PASSTHROUGH by default (requires CAP_SYS_ADMIN).
            ;;
        fuse-uring-passthrough)
            if [[ ! -e /sys/module/fuse/parameters/enable_uring ]]; then
                echo "WARN: /sys/module/fuse/parameters/enable_uring missing; skipping fuse-uring-passthrough." >&2
                return 1
            fi
            echo 1 | ${SUDO} tee /sys/module/fuse/parameters/enable_uring >/dev/null
            args+=(-o "io_uring,io_uring_q_depth=${IO_URING_Q_DEPTH}")
            ;;
        *)
            echo "ERROR: unknown FUSE mode '${mode}'" >&2
            return 1
            ;;
    esac

    local ld_path="${LIBFUSE_LIB_DIR}"
    if [[ -d "${LIBURING_LIB_DIR}" ]]; then
        ld_path="${ld_path}:${LIBURING_LIB_DIR}"
    fi
    ${SUDO} env LD_LIBRARY_PATH="${ld_path}" \
        "${PASSTHROUGH_HP}" "${args[@]}" "${src_dir}" "${mnt_dir}" >"${log_file}" 2>&1 &
    ACTIVE_DAEMON_PID=$!
    ACTIVE_FUSE_MNT="${mnt_dir}"

    # Wait until mountpoint appears in /proc/mounts (up to 5s).
    local waited=0
    while ! mountpoint -q "${mnt_dir}" 2>/dev/null; do
        if ! kill -0 "${ACTIVE_DAEMON_PID}" 2>/dev/null; then
            echo "ERROR: passthrough_hp exited prematurely for ${mode}. Log:" >&2
            cat "${log_file}" >&2 || true
            ACTIVE_DAEMON_PID=""
            ACTIVE_FUSE_MNT=""
            return 1
        fi
        sleep 0.1
        waited=$(( waited + 1 ))
        if (( waited >= 50 )); then
            echo "ERROR: timed out waiting for ${mnt_dir} mount (${mode})." >&2
            cleanup_fuse
            return 1
        fi
    done

    # Resolve real passthrough_hp PID (child of sudo when non-root) for accurate /proc CPU accounting.
    local child_pid
    child_pid="$(pgrep -P "${ACTIVE_DAEMON_PID}" -f passthrough_hp 2>/dev/null | head -n1 || true)"
    if [[ -n "${child_pid}" ]]; then
        ACTIVE_DAEMON_PID="${child_pid}"
    fi
    return 0
}

resolve_perf_bin() {
    if [[ -n "${PERF_BIN:-}" && -x "${PERF_BIN}" ]]; then
        echo "${PERF_BIN}"
        return 0
    fi
    if command -v perf >/dev/null 2>&1 && perf --version >/dev/null 2>&1; then
        command -v perf
        return 0
    fi
    local candidate
    candidate="$(ls -1 /usr/lib/linux-tools*/perf 2>/dev/null | tail -n1 || true)"
    if [[ -n "${candidate}" && -x "${candidate}" ]]; then
        echo "${candidate}"
        return 0
    fi
    return 1
}

PERF_BIN="$(resolve_perf_bin || true)"

PERF_EVENT=""
if [[ -n "${PERF_BIN}" ]]; then
    if "${PERF_BIN}" stat -e cycles true 2>&1 | grep -qE "not supported|not counted|Permission"; then
        PERF_EVENT="cpu-clock"
    else
        PERF_EVENT="cycles"
    fi
fi

run_fio_maybe_perf() {
    local capture_perf="$1"
    local perf_tmp="$2"
    local report_txt="$3"
    shift 3
    if (( capture_perf && ENABLE_PERF )) && [[ -n "${PERF_BIN}" && -n "${PERF_EVENT}" ]]; then
        ${SUDO} "${PERF_BIN}" record -F 99 -e "${PERF_EVENT}" -a -g -o "${perf_tmp}" -- "$@"
        if [[ -f "${perf_tmp}" ]]; then
            ${SUDO} "${PERF_BIN}" report -f --stdio --no-children --no-call-graph --percent-limit 0.5 -i "${perf_tmp}" \
                > "${report_txt}" 2>&1 || true
            ${SUDO} rm -f "${perf_tmp}"
        fi
    else
        "$@"
    fi
}

run_workloads_for_mode() {
    local tier="$1"
    local mode="$2"
    local target_dir="$3"
    local big_file="${target_dir}/bench_data.bin"
    local w3_dir="${target_dir}/w3_smallfiles"

    # W1: 4 KiB random read scaling across numjobs
    if [[ "${WORKLOADS}" == *w1* ]]; then
        IFS=',' read -ra jobs_arr <<< "${W1_JOBS}"
        for nj in "${jobs_arr[@]}"; do
            local tag="${tier}__${mode}__w1_4k_j${nj}"
            echo "  [W1] ${tier} / ${mode} / numjobs=${nj} (bs=4k, direct=1, iodepth=${W1_IODEPTH})"
            local cap=0
            [[ "${nj}" == "8" ]] && cap=1
            local perf_tmp="${WORK_ROOT}/${tag}.perf.data"
            read -r u0 s0 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            BENCH_FILE="${big_file}" FILE_SIZE="${FILE_SIZE}" \
            NUMJOBS="${nj}" IODEPTH="${W1_IODEPTH}" \
            RUNTIME="${RUNTIME}" RAMP_TIME="${RAMP_TIME}" \
            FIO_IOENGINE="${FIO_IOENGINE}" \
                run_fio_maybe_perf "${cap}" "${perf_tmp}" "${OUT_DIR}/perf/${tag}.perf.txt" \
                fio "${SCRIPT_DIR}/fio/w1_randread_4k.fio" \
                --output-format=json \
                --output="${OUT_DIR}/raw/${tag}.fio.json"
            read -r u1 s1 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            write_daemon_cpu_json "${OUT_DIR}/raw/${tag}.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
        done
    fi

    # W2: 1 MiB sequential reads (direct=1 and direct=0)
    if [[ "${WORKLOADS}" == *w2* ]]; then
        for direct in 1 0; do
            local dlabel="direct"
            local eng="${FIO_IOENGINE}"
            local qd="${W2_IODEPTH}"
            if [[ "${direct}" == "0" ]]; then
                dlabel="buffered"
                eng="psync"
                qd=1
                drop_caches_if_enabled
            fi
            local tag="${tier}__${mode}__w2_1m_${dlabel}"
            echo "  [W2] ${tier} / ${mode} / ${dlabel} (bs=1m, numjobs=${W2_JOBS})"
            local cap=0
            [[ "${direct}" == "1" ]] && cap=1
            local perf_tmp="${WORK_ROOT}/${tag}.perf.data"
            read -r u0 s0 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            BENCH_FILE="${big_file}" FILE_SIZE="${FILE_SIZE}" \
            DIRECT="${direct}" NUMJOBS="${W2_JOBS}" IODEPTH="${qd}" \
            RUNTIME="${RUNTIME}" RAMP_TIME="${RAMP_TIME}" \
            FIO_IOENGINE="${eng}" \
                run_fio_maybe_perf "${cap}" "${perf_tmp}" "${OUT_DIR}/perf/${tag}.perf.txt" \
                fio "${SCRIPT_DIR}/fio/w2_seqread_1m.fio" \
                --output-format=json \
                --output="${OUT_DIR}/raw/${tag}.fio.json"
            read -r u1 s1 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            write_daemon_cpu_json "${OUT_DIR}/raw/${tag}.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
        done
    fi

    # W3: 10K x 8 KiB small-file open+read storm
    if [[ "${WORKLOADS}" == *w3* ]]; then
        drop_caches_if_enabled
        local tag="${tier}__${mode}__w3_smallfile"
        echo "  [W3] ${tier} / ${mode} / ${W3_FILES} x ${W3_FILE_SIZE}B, ${W3_THREADS} threads x ${W3_ROUNDS} rounds"
        read -r u0 s0 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
        "${W3_BIN}" --run --dir "${w3_dir}" \
            --files "${W3_FILES}" --size "${W3_FILE_SIZE}" \
            --threads "${W3_THREADS}" --rounds "${W3_ROUNDS}" \
            > "${OUT_DIR}/raw/${tag}.w3.json"
        read -r u1 s1 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
        write_daemon_cpu_json "${OUT_DIR}/raw/${tag}.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
    fi
}

run_usrbio_workloads() {
    local tier="$1"
    local backing_dir="$2"
    local mnt="${WORK_ROOT}/mnt-${tier}-usrbio"
    local sock="${WORK_ROOT}/usrbio-${tier}.sock"
    local log="${OUT_DIR}/raw/${tier}__usrbio.daemon.log"

    mkdir -p "${mnt}"
    rm -f "${sock}"
    echo "--- Starting Mini-USRBIO daemon (FUSE=${mnt}, sock=${sock}) ---"
    "${USRBIO_DAEMON}" --source "${backing_dir}" --mount "${mnt}" --sock "${sock}" >"${log}" 2>&1 &
    ACTIVE_DAEMON_PID=$!
    ACTIVE_FUSE_MNT="${mnt}"

    local waited=0
    while [[ ! -S "${sock}" ]] || ! mountpoint -q "${mnt}" 2>/dev/null; do
        if ! kill -0 "${ACTIVE_DAEMON_PID}" 2>/dev/null; then
            echo "ERROR: usrbio-daemon exited prematurely. Log:" >&2
            cat "${log}" >&2 || true
            ACTIVE_DAEMON_PID=""
            ACTIVE_FUSE_MNT=""
            return 1
        fi
        sleep 0.1
        waited=$(( waited + 1 ))
        if (( waited >= 50 )); then
            echo "ERROR: timed out waiting for usrbio-daemon socket/mount." >&2
            cleanup_fuse
            return 1
        fi
    done

    # W1: 4 KiB random read scaling (1 ring per thread)
    if [[ "${WORKLOADS}" == *w1* ]]; then
        IFS=',' read -ra jobs_arr <<< "${W1_JOBS}"
        for nj in "${jobs_arr[@]}"; do
            local tag="${tier}__usrbio__w1_4k_j${nj}"
            echo "  [W1] ${tier} / usrbio / threads=${nj} (bs=4k, direct=1, iodepth=${W1_IODEPTH})"
            local cap=0
            [[ "${nj}" == "8" ]] && cap=1
            local perf_tmp="${WORK_ROOT}/${tag}.perf.data"
            read -r u0 s0 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            run_fio_maybe_perf "${cap}" "${perf_tmp}" "${OUT_DIR}/perf/${tag}.perf.txt" \
                "${USRBIO_CLIENT}" \
                --sock "${sock}" \
                --fuse-file "${mnt}/bench_data.bin" \
                --rel-path "bench_data.bin" \
                --workload w1 \
                --threads "${nj}" \
                --iodepth "${W1_IODEPTH}" \
                --bs 4096 \
                --direct \
                --runtime "${RUNTIME}" \
                --ramp-time "${RAMP_TIME}" \
                > "${OUT_DIR}/raw/${tag}.usrbio.json"
            read -r u1 s1 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            write_daemon_cpu_json "${OUT_DIR}/raw/${tag}.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
        done
    fi

    # W2: 1 MiB sequential reads (direct=1 and buffered)
    if [[ "${WORKLOADS}" == *w2* ]]; then
        for direct_flag in --direct --buffered; do
            local dlabel="direct"
            local qd="${W2_IODEPTH}"
            if [[ "${direct_flag}" == "--buffered" ]]; then
                dlabel="buffered"
                qd=4
                drop_caches_if_enabled
            fi
            local tag="${tier}__usrbio__w2_1m_${dlabel}"
            echo "  [W2] ${tier} / usrbio / ${dlabel} (bs=1m, threads=${W2_JOBS})"
            local cap=0
            [[ "${dlabel}" == "direct" ]] && cap=1
            local perf_tmp="${WORK_ROOT}/${tag}.perf.data"
            read -r u0 s0 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            run_fio_maybe_perf "${cap}" "${perf_tmp}" "${OUT_DIR}/perf/${tag}.perf.txt" \
                "${USRBIO_CLIENT}" \
                --sock "${sock}" \
                --fuse-file "${mnt}/bench_data.bin" \
                --rel-path "bench_data.bin" \
                --workload w2 \
                --threads "${W2_JOBS}" \
                --iodepth "${qd}" \
                --bs 1048576 \
                "${direct_flag}" \
                --runtime "${RUNTIME}" \
                --ramp-time "${RAMP_TIME}" \
                > "${OUT_DIR}/raw/${tag}.usrbio.json"
            read -r u1 s1 <<< "$(read_proc_ticks "${ACTIVE_DAEMON_PID}")"
            write_daemon_cpu_json "${OUT_DIR}/raw/${tag}.daemon_cpu.json" "${u0}" "${s0}" "${u1}" "${s1}"
        done
    fi

    cleanup_fuse
    rm -f "${sock}"
}

run_tier() {
    local tier="$1"
    TIER_BACKING_DIR=""
    if [[ "${tier}" == "ram" ]]; then
        setup_ram_tier
    else
        mkdir -p "${NVME_DIR}"
        TIER_BACKING_DIR="${NVME_DIR}"
    fi
    local backing_dir="${TIER_BACKING_DIR}"

    echo "=== Tier: ${tier} (backing=${backing_dir}) ==="
    prepare_dataset "${backing_dir}"

    IFS=',' read -ra mode_arr <<< "${MODES}"
    for mode in "${mode_arr[@]}"; do
        drop_caches_if_enabled
        if [[ "${mode}" == "native" ]]; then
            ACTIVE_DAEMON_PID=""
            ACTIVE_FUSE_MNT=""
            run_workloads_for_mode "${tier}" "${mode}" "${backing_dir}"
        elif [[ "${mode}" == "usrbio" ]]; then
            run_usrbio_workloads "${tier}" "${backing_dir}" || \
                echo "WARN: skipping ${tier}/usrbio due to daemon error." >&2
        else
            local mnt="${WORK_ROOT}/mnt-${tier}-${mode}"
            local log="${OUT_DIR}/raw/${tier}__${mode}.daemon.log"
            echo "--- Mounting ${mode} at ${mnt} ---"
            if mount_fuse_mode "${mode}" "${backing_dir}" "${mnt}" "${log}"; then
                run_workloads_for_mode "${tier}" "${mode}" "${mnt}"
                cleanup_fuse
            else
                echo "WARN: skipping ${tier}/${mode} due to mount failure." >&2
            fi
        fi
    done
}

case "${TIER}" in
    ram)  run_tier ram ;;
    nvme) run_tier nvme ;;
    both) run_tier ram; run_tier nvme ;;
    *) echo "ERROR: invalid --tier '${TIER}' (expected ram, nvme, or both)" >&2; exit 2 ;;
esac

echo "=== Parsing results & generating charts ==="
python3 "${SCRIPT_DIR}/parse_results.py" "${OUT_DIR}"
python3 "${SCRIPT_DIR}/plot.py" "${OUT_DIR}" || true
echo "Done. Results saved in: ${OUT_DIR}"
