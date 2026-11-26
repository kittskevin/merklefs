#!/usr/bin/env python3
"""Parse raw Phase 0 fio / W3 / daemon-CPU JSON outputs into summary.csv and Markdown."""

from __future__ import annotations

import csv
import json
import re
import sys
from pathlib import Path
from typing import Any

CSV_COLUMNS = [
    "tier",
    "mode",
    "workload",
    "variant",
    "threads",
    "iops",
    "bw_mib_s",
    "lat_p50_us",
    "lat_p95_us",
    "lat_p99_us",
    "lat_p999_us",
    "app_cpu_ms",
    "daemon_cpu_ms",
    "total_cpu_ms_per_gib",
    "io_bytes",
    "elapsed_sec",
]

FIO_TAG_RE = re.compile(r"^(?P<tier>[^_]+)__(?P<mode>[^_]+)__(?P<wl>.+)\.fio\.json$")
W3_TAG_RE = re.compile(r"^(?P<tier>[^_]+)__(?P<mode>[^_]+)__(?P<wl>.+)\.w3\.json$")
USRBIO_TAG_RE = re.compile(r"^(?P<tier>[^_]+)__(?P<mode>[^_]+)__(?P<wl>.+)\.usrbio\.json$")


def _load_daemon_cpu_ms(raw_dir: Path, stem_prefix: str) -> float:
    sidecar = raw_dir / f"{stem_prefix}.daemon_cpu.json"
    if not sidecar.exists():
        return 0.0
    data = json.loads(sidecar.read_text(encoding="utf-8"))
    return float(data.get("total_ms", 0.0))


def _extract_fio_percentiles_us(read_stats: dict[str, Any]) -> tuple[float, float, float, float]:
    # fio emits clat_ns (completion latency) and lat_ns (total latency) in nanoseconds.
    lat_block = read_stats.get("lat_ns") or read_stats.get("clat_ns") or {}
    pct = lat_block.get("percentile") or {}

    def get_pct(key: str) -> float:
        for candidate in (key, f"{float(key):.6f}"):
            if candidate in pct:
                return float(pct[candidate]) / 1000.0
        return 0.0

    return (
        get_pct("50.000000"),
        get_pct("95.000000"),
        get_pct("99.000000"),
        get_pct("99.900000"),
    )


def parse_fio_file(path: Path, tier: str, mode: str, wl_tag: str) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    jobs = data.get("jobs", [])
    if not jobs:
        raise ValueError(f"No jobs found in fio JSON: {path}")

    job = jobs[0]
    read_stats = job.get("read", {})
    io_bytes = int(read_stats.get("io_bytes", 0))
    runtime_ms = float(read_stats.get("runtime", 0.0))
    elapsed_sec = runtime_ms / 1000.0 if runtime_ms > 0 else 0.0
    iops = float(read_stats.get("iops", 0.0))
    bw_bytes = float(read_stats.get("bw_bytes", 0.0))
    bw_mib_s = bw_bytes / (1024.0 * 1024.0) if bw_bytes > 0 else float(read_stats.get("bw", 0.0)) / 1024.0
    p50, p95, p99, p999 = _extract_fio_percentiles_us(read_stats)

    # fio reports usr_cpu and sys_cpu as percentage of one CPU over job_runtime (ms),
    # summed across threads in group_reporting mode: cpu_ms = ((usr + sys) / 100) * runtime_ms.
    usr_pct = float(job.get("usr_cpu", 0.0))
    sys_pct = float(job.get("sys_cpu", 0.0))
    job_rt_ms = float(job.get("job_runtime", runtime_ms))
    app_cpu_ms = ((usr_pct + sys_pct) / 100.0) * job_rt_ms

    stem_prefix = path.name[: -len(".fio.json")]
    daemon_cpu_ms = _load_daemon_cpu_ms(path.parent, stem_prefix)
    gib = io_bytes / (1024.0**3) if io_bytes > 0 else 0.0
    total_cpu_ms_per_gib = (app_cpu_ms + daemon_cpu_ms) / gib if gib > 0 else 0.0

    # Derive canonical workload, variant, and thread count from tag / job options.
    gopts = data.get("global options", {})
    threads = int(gopts.get("numjobs", 1))
    m_w1 = re.match(r"^w1_4k_j(\d+)$", wl_tag)
    if m_w1:
        workload = "w1_randread_4k"
        variant = f"j{m_w1.group(1)}"
        threads = int(m_w1.group(1))
    elif wl_tag.startswith("w2_1m_"):
        workload = "w2_seqread_1m"
        variant = wl_tag[len("w2_1m_") :]
    else:
        workload = wl_tag
        variant = "default"

    return {
        "tier": tier,
        "mode": mode,
        "workload": workload,
        "variant": variant,
        "threads": threads,
        "iops": round(iops, 2),
        "bw_mib_s": round(bw_mib_s, 2),
        "lat_p50_us": round(p50, 2),
        "lat_p95_us": round(p95, 2),
        "lat_p99_us": round(p99, 2),
        "lat_p999_us": round(p999, 2),
        "app_cpu_ms": round(app_cpu_ms, 2),
        "daemon_cpu_ms": round(daemon_cpu_ms, 2),
        "total_cpu_ms_per_gib": round(total_cpu_ms_per_gib, 2),
        "io_bytes": io_bytes,
        "elapsed_sec": round(elapsed_sec, 4),
    }


def parse_w3_file(path: Path, tier: str, mode: str) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    io_bytes = int(data.get("total_bytes", 0))
    app_cpu_ms = float(data.get("cpu_ms", {}).get("total", 0.0))
    stem_prefix = path.name[: -len(".w3.json")]
    daemon_cpu_ms = _load_daemon_cpu_ms(path.parent, stem_prefix)
    gib = io_bytes / (1024.0**3) if io_bytes > 0 else 0.0
    total_cpu_ms_per_gib = (app_cpu_ms + daemon_cpu_ms) / gib if gib > 0 else 0.0
    lat = data.get("lat_us", {})

    return {
        "tier": tier,
        "mode": mode,
        "workload": "w3_smallfile",
        "variant": f"{data.get('files', 0)}x{data.get('file_size_bytes', 0)}B",
        "threads": int(data.get("threads", 1)),
        "iops": round(float(data.get("ops_per_sec", 0.0)), 2),
        "bw_mib_s": round(float(data.get("bw_mib_s", 0.0)), 2),
        "lat_p50_us": round(float(lat.get("p50", 0.0)), 2),
        "lat_p95_us": round(float(lat.get("p95", 0.0)), 2),
        "lat_p99_us": round(float(lat.get("p99", 0.0)), 2),
        "lat_p999_us": round(float(lat.get("p999", 0.0)), 2),
        "app_cpu_ms": round(app_cpu_ms, 2),
        "daemon_cpu_ms": round(daemon_cpu_ms, 2),
        "total_cpu_ms_per_gib": round(total_cpu_ms_per_gib, 2),
        "io_bytes": io_bytes,
        "elapsed_sec": round(float(data.get("elapsed_sec", 0.0)), 4),
    }


def parse_usrbio_file(path: Path, tier: str, mode: str) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    io_bytes = int(data.get("total_bytes", 0))
    app_cpu_ms = float(data.get("cpu_ms", {}).get("total", 0.0))
    stem_prefix = path.name[: -len(".usrbio.json")]
    daemon_cpu_ms = _load_daemon_cpu_ms(path.parent, stem_prefix)
    gib = io_bytes / (1024.0**3) if io_bytes > 0 else 0.0
    total_cpu_ms_per_gib = (app_cpu_ms + daemon_cpu_ms) / gib if gib > 0 else 0.0
    lat = data.get("lat_us", {})

    return {
        "tier": tier,
        "mode": mode,
        "workload": str(data.get("workload", "unknown")),
        "variant": str(data.get("variant", "default")),
        "threads": int(data.get("threads", 1)),
        "iops": round(float(data.get("iops", 0.0)), 2),
        "bw_mib_s": round(float(data.get("bw_mib_s", 0.0)), 2),
        "lat_p50_us": round(float(lat.get("p50", 0.0)), 2),
        "lat_p95_us": round(float(lat.get("p95", 0.0)), 2),
        "lat_p99_us": round(float(lat.get("p99", 0.0)), 2),
        "lat_p999_us": round(float(lat.get("p999", 0.0)), 2),
        "app_cpu_ms": round(app_cpu_ms, 2),
        "daemon_cpu_ms": round(daemon_cpu_ms, 2),
        "total_cpu_ms_per_gib": round(total_cpu_ms_per_gib, 2),
        "io_bytes": io_bytes,
        "elapsed_sec": round(float(data.get("elapsed_sec", 0.0)), 4),
    }


def collect_rows(results_dir: Path) -> list[dict[str, Any]]:
    raw_dir = results_dir / "raw"
    rows: list[dict[str, Any]] = []
    if not raw_dir.exists():
        return rows

    for path in sorted(raw_dir.iterdir()):
        if not path.is_file():
            continue
        m_fio = FIO_TAG_RE.match(path.name)
        if m_fio:
            rows.append(parse_fio_file(path, m_fio.group("tier"), m_fio.group("mode"), m_fio.group("wl")))
            continue
        m_w3 = W3_TAG_RE.match(path.name)
        if m_w3:
            rows.append(parse_w3_file(path, m_w3.group("tier"), m_w3.group("mode")))
            continue
        m_usr = USRBIO_TAG_RE.match(path.name)
        if m_usr:
            rows.append(parse_usrbio_file(path, m_usr.group("tier"), m_usr.group("mode")))

    mode_order = {
        "native": 0,
        "fuse-classic": 1,
        "fuse-uring": 2,
        "fuse-passthrough": 3,
        "fuse-uring-passthrough": 4,
        "usrbio": 5,
    }
    rows.sort(
        key=lambda r: (
            r["tier"],
            r["workload"],
            r["threads"],
            r["variant"],
            mode_order.get(r["mode"], 99),
        )
    )
    return rows


def format_markdown_table(rows: list[dict[str, Any]]) -> str:
    headers = [
        "Tier",
        "Workload",
        "Variant",
        "Threads",
        "Mode",
        "IOPS / Files/s",
        "BW (MiB/s)",
        "p50 (µs)",
        "p99 (µs)",
        "CPU-ms/GiB",
    ]
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * 5 + ["---:"] * 5) + " |",
    ]
    for r in rows:
        lines.append(
            f"| {r['tier']} | {r['workload']} | {r['variant']} | {r['threads']} | {r['mode']} "
            f"| {r['iops']:,.1f} | {r['bw_mib_s']:,.1f} | {r['lat_p50_us']:,.1f} "
            f"| {r['lat_p99_us']:,.1f} | {r['total_cpu_ms_per_gib']:,.1f} |"
        )
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(f"Usage: {argv[0]} <results_dir>", file=sys.stderr)
        return 2

    results_dir = Path(argv[1])
    rows = collect_rows(results_dir)
    csv_path = results_dir / "summary.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    md = format_markdown_table(rows)
    (results_dir / "summary.md").write_text(md, encoding="utf-8")
    print(f"Wrote {len(rows)} rows to {csv_path}")
    if rows:
        print()
        print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
