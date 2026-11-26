#!/usr/bin/env bash
set -euo pipefail

# Day 0 environment setup and readiness verification for Phase 0 FUSE benchmarks.
# Builds libfuse 3.17+ (for passthrough_hp with --nopassthrough and -o io_uring)
# and compiles the W3 small-file open+read storm driver.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${BUILD_DIR:-${SCRIPT_DIR}/.build}"
LIBFUSE_DIR="${BUILD_DIR}/libfuse"
LIBFUSE_REF="${LIBFUSE_REF:-fuse-3.18.3}"
LIBURING_DIR="${BUILD_DIR}/liburing"
LIBURING_PREFIX="${BUILD_DIR}/liburing-install"
LIBURING_REF="${LIBURING_REF:-liburing-2.9}"
INSTALL_DEPS=0
SKIP_LIBFUSE=0
SUDO="sudo"
if [[ "${EUID}" -eq 0 ]]; then
    SUDO=""
fi

usage() {
    cat <<EOF
Usage: $0 [--install-deps] [--skip-libfuse] [--libfuse-ref <tag|branch>]

Options:
  --install-deps           Install system packages via apt-get or dnf (requires sudo)
  --skip-libfuse           Skip cloning/building libfuse from source
  --libfuse-ref <ref>      Git tag/branch of libfuse to build (default: ${LIBFUSE_REF})
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --install-deps) INSTALL_DEPS=1; shift ;;
        --skip-libfuse) SKIP_LIBFUSE=1; shift ;;
        --libfuse-ref) LIBFUSE_REF="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Unknown argument: $1" >&2; usage; exit 2 ;;
    esac
done

echo "=== 1. Kernel & FUSE feature check ==="
KREL="$(uname -r)"
echo "Kernel: ${KREL}"
KMAJOR="$(echo "${KREL}" | cut -d. -f1)"
KMINOR="$(echo "${KREL}" | cut -d. -f2 | sed 's/[^0-9].*//')"
if (( KMAJOR < 6 || (KMAJOR == 6 && KMINOR < 14) )); then
    echo "WARN: Kernel ${KREL} is < 6.14; CONFIG_FUSE_IO_URING requires Linux 6.14+." >&2
else
    echo "OK: Kernel >= 6.14"
fi

check_kconfig() {
    local sym="$1"
    if [[ -r /proc/config.gz ]]; then
        zgrep -E "^${sym}=" /proc/config.gz || echo "${sym}: NOT SET"
    elif [[ -r "/boot/config-${KREL}" ]]; then
        grep -E "^${sym}=" "/boot/config-${KREL}" || echo "${sym}: NOT SET"
    else
        echo "${sym}: unable to inspect kernel config (no /proc/config.gz or /boot/config-${KREL})"
    fi
}

check_kconfig CONFIG_FUSE_FS
check_kconfig CONFIG_FUSE_PASSTHROUGH
check_kconfig CONFIG_FUSE_IO_URING
check_kconfig CONFIG_IO_URING
check_kconfig CONFIG_PERF_EVENTS

if [[ -e /sys/module/fuse/parameters/enable_uring ]]; then
    echo "sysfs enable_uring = $(cat /sys/module/fuse/parameters/enable_uring)"
else
    echo "WARN: /sys/module/fuse/parameters/enable_uring not present (FUSE-over-io_uring unavailable)"
fi

if (( INSTALL_DEPS )); then
    echo "=== 2. Installing system dependencies ==="
    if command -v apt-get >/dev/null 2>&1; then
        ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get update
        ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install -y \
            build-essential git pkg-config meson ninja-build \
            liburing-dev libnuma-dev fio python3 python3-matplotlib \
            e2fsprogs util-linux procps
        # Best-effort perf package (WSL2 kernels may need linux-tools-generic)
        ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install -y "linux-tools-${KREL}" 2>/dev/null || \
            ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install -y linux-tools-generic 2>/dev/null || true
    elif command -v dnf >/dev/null 2>&1; then
        ${SUDO} dnf install -y \
            gcc gcc-c++ git pkgconf-pkg-config meson ninja-build \
            liburing-devel numactl-devel fio python3 python3-matplotlib \
            e2fsprogs util-linux procps-ng perf
    else
        echo "ERROR: Unsupported package manager (expected apt-get or dnf)." >&2
        exit 1
    fi
fi

mkdir -p "${BUILD_DIR}"

echo "=== 3. Building W3 small-file benchmark driver ==="
cc -O2 -Wall -Wextra -std=c11 -pthread "${SCRIPT_DIR}/w3_smallfile.c" -o "${BUILD_DIR}/w3_smallfile"
echo "OK: Built ${BUILD_DIR}/w3_smallfile"

if (( ! SKIP_LIBFUSE )); then
    # libfuse's FUSE-over-io_uring support requires liburing with SQE128 + IORING_URING_CMD_FIXED (>= 2.7).
    if ! pkg-config --atleast-version=2.7 liburing 2>/dev/null; then
        echo "=== 4a. Building ${LIBURING_REF} (system liburing < 2.7) ==="
        if [[ ! -d "${LIBURING_DIR}/.git" ]]; then
            git clone --depth 1 --branch "${LIBURING_REF}" https://github.com/axboe/liburing.git "${LIBURING_DIR}"
        fi
        (
            cd "${LIBURING_DIR}"
            ./configure --prefix="${LIBURING_PREFIX}"
            make -j"$(nproc)" -C src
            make -C src install
            make install-pkgconfig 2>/dev/null || {
                mkdir -p "${LIBURING_PREFIX}/lib/pkgconfig"
                sed "s|@prefix@|${LIBURING_PREFIX}|g; s|@libdir@|\${prefix}/lib|g; s|@includedir@|\${prefix}/include|g; s|@VERSION@|2.9|g" \
                    liburing.pc.in > "${LIBURING_PREFIX}/lib/pkgconfig/liburing.pc"
            }
        )
        export PKG_CONFIG_PATH="${LIBURING_PREFIX}/lib/pkgconfig:${PKG_CONFIG_PATH:-}"
        export LD_LIBRARY_PATH="${LIBURING_PREFIX}/lib:${LD_LIBRARY_PATH:-}"
        echo "OK: Built liburing $(pkg-config --modversion liburing) into ${LIBURING_PREFIX}"
    fi

    echo "=== 4b. Building libfuse (${LIBFUSE_REF}) with passthrough_hp ==="
    if [[ ! -d "${LIBFUSE_DIR}/.git" ]]; then
        git clone --depth 1 --branch "${LIBFUSE_REF}" https://github.com/libfuse/libfuse.git "${LIBFUSE_DIR}"
    fi
    if [[ ! -d "${LIBFUSE_DIR}/build" ]]; then
        meson setup "${LIBFUSE_DIR}/build" "${LIBFUSE_DIR}" \
            -Dexamples=true -Dtests=false -Dutils=false -Dbuildtype=release
    elif ! grep -qE '^#define HAVE_URING' "${LIBFUSE_DIR}/build/fuse_config.h" 2>/dev/null; then
        rm -rf "${LIBFUSE_DIR}/build"
        meson setup "${LIBFUSE_DIR}/build" "${LIBFUSE_DIR}" \
            -Dexamples=true -Dtests=false -Dutils=false -Dbuildtype=release
    fi
    ninja -C "${LIBFUSE_DIR}/build" example/passthrough_hp
    if grep -qE '^#define HAVE_URING' "${LIBFUSE_DIR}/build/fuse_config.h"; then
        echo "OK: Built ${LIBFUSE_DIR}/build/example/passthrough_hp (HAVE_URING enabled)"
    else
        echo "WARN: passthrough_hp built WITHOUT HAVE_URING (check liburing/libnuma in meson log)" >&2
    fi
fi

if command -v cargo >/dev/null 2>&1 || [[ -x "${HOME}/.cargo/bin/cargo" ]]; then
    echo "=== 4c. Building Rust Mini-USRBIO workspace (release) ==="
    CARGO_BIN="$(command -v cargo 2>/dev/null || echo "${HOME}/.cargo/bin/cargo")"
    CARGO_TARGET_DIR="${BUILD_DIR}/cargo-target" "${CARGO_BIN}" build --release \
        --manifest-path "${SCRIPT_DIR}/../Cargo.toml" --workspace
    echo "OK: Built usrbio-daemon and usrbio-client in ${BUILD_DIR}/cargo-target/release"
else
    echo "INFO: cargo not found; skipping Rust Mini-USRBIO build."
fi

resolve_perf_bin() {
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

echo "=== 5. Toolchain & perf readiness summary ==="
for cmd in fio python3 mkfs.ext4 fusermount3; do
    printf "  %-14s %s\n" "${cmd}:" "$(command -v "${cmd}" 2>/dev/null || echo 'MISSING')"
done
PERF_BIN="$(resolve_perf_bin || true)"
printf "  %-14s %s\n" "perf:" "${PERF_BIN:-MISSING}"
python3 -c "import matplotlib; print('  matplotlib:    ', matplotlib.__version__)" 2>/dev/null || \
    echo "  matplotlib:     MISSING (plot.py will skip PNG generation)"

if [[ -n "${PERF_BIN}" ]]; then
    if "${PERF_BIN}" stat -e cycles true 2>&1 | grep -vq "not supported" && "${PERF_BIN}" stat -e cycles true >/dev/null 2>&1; then
        echo "  perf PMU:       hardware cycles available"
    elif "${PERF_BIN}" stat -e cpu-clock true >/dev/null 2>&1; then
        echo "  perf PMU:       software cpu-clock only (typical in WSL2 without vPMU)"
    else
        echo "  perf PMU:       blocked (check perf_event_paranoid)"
    fi
fi
