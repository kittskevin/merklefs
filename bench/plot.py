#!/usr/bin/env python3
"""Generate Phase 0 benchmark comparison PNG charts from summary.csv."""

from __future__ import annotations

import csv
import sys
from collections import defaultdict
from pathlib import Path

MODE_META = {
    "native": ("Native", "#1f77b4", "o"),
    "fuse-classic": ("Classic /dev/fuse", "#d62728", "s"),
    "fuse-uring": ("FUSE-over-io_uring", "#ff7f0e", "^"),
    "fuse-passthrough": ("FUSE Passthrough", "#2ca02c", "D"),
    "fuse-uring-passthrough": ("FUSE io_uring+Passthrough", "#17becf", "v"),
    "usrbio": ("Mini-USRBIO", "#9467bd", "P"),
}
MODE_ORDER = list(MODE_META.keys())


def load_rows(csv_path: Path) -> list[dict[str, str]]:
    with csv_path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _ordered_modes(present: set[str]) -> list[str]:
    known = [m for m in MODE_ORDER if m in present]
    extras = sorted(present - set(known))
    return known + extras


def plot_w1_scaling(rows: list[dict[str, str]], tier: str, out_path: Path, plt) -> bool:
    w1 = [r for r in rows if r["tier"] == tier and r["workload"] == "w1_randread_4k"]
    if not w1:
        return False

    by_mode: dict[str, list[tuple[int, float]]] = defaultdict(list)
    for r in w1:
        by_mode[r["mode"]].append((int(r["threads"]), float(r["iops"]) / 1000.0))

    fig, ax = plt.subplots(figsize=(8.5, 5.0), dpi=150)
    for mode in _ordered_modes(set(by_mode.keys())):
        pts = sorted(by_mode[mode])
        xs = [p[0] for p in pts]
        ys = [p[1] for p in pts]
        label, color, marker = MODE_META.get(mode, (mode, "#555555", "o"))
        ax.plot(xs, ys, label=label, color=color, marker=marker, linewidth=2.2, markersize=7)

    ax.set_title(f"W1: 4 KiB Random Read IOPS Scaling ({tier.upper()} backing)")
    ax.set_xlabel("Concurrent Threads (numjobs, iodepth=32, direct=1)")
    ax.set_ylabel("Throughput (kIOPS)")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(frameon=True)
    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)
    return True


def plot_latency_and_cpu(rows: list[dict[str, str]], tier: str, out_path: Path, plt) -> bool:
    w1_j8 = [r for r in rows if r["tier"] == tier and r["workload"] == "w1_randread_4k" and int(r["threads"]) == 8]
    w2_dir = [r for r in rows if r["tier"] == tier and r["workload"] == "w2_seqread_1m" and r["variant"] == "direct"]
    if not w1_j8 and not w2_dir:
        return False

    modes = _ordered_modes({r["mode"] for r in w1_j8 + w2_dir})
    fig, axes = plt.subplots(1, 2, figsize=(11.0, 4.6), dpi=150)

    # Left panel: W1 (numjobs=8) p99 latency (µs)
    ax0 = axes[0]
    w1_map = {r["mode"]: float(r["lat_p99_us"]) for r in w1_j8}
    labels = [MODE_META.get(m, (m, "#555", "o"))[0] for m in modes]
    colors = [MODE_META.get(m, (m, "#555", "o"))[1] for m in modes]
    vals0 = [w1_map.get(m, 0.0) for m in modes]
    bars0 = ax0.bar(labels, vals0, color=colors, alpha=0.9)
    ax0.set_title(f"W1 (4 KiB, 8 threads) p99 Latency ({tier.upper()})")
    ax0.set_ylabel("p99 Latency (µs, lower is better)")
    ax0.tick_params(axis="x", rotation=18)
    ax0.grid(True, axis="y", linestyle="--", alpha=0.35)
    for b, v in zip(bars0, vals0):
        if v > 0:
            ax0.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}", ha="center", va="bottom", fontsize=8)

    # Right panel: W2 (1 MiB direct) CPU-ms/GiB
    ax1 = axes[1]
    w2_map = {r["mode"]: float(r["total_cpu_ms_per_gib"]) for r in w2_dir}
    vals1 = [w2_map.get(m, 0.0) for m in modes]
    bars1 = ax1.bar(labels, vals1, color=colors, alpha=0.9)
    ax1.set_title(f"W2 (1 MiB Seq Direct) CPU Cost ({tier.upper()})")
    ax1.set_ylabel("App + Daemon CPU-ms / GiB (lower is better)")
    ax1.tick_params(axis="x", rotation=18)
    ax1.grid(True, axis="y", linestyle="--", alpha=0.35)
    for b, v in zip(bars1, vals1):
        if v > 0:
            ax1.text(b.get_x() + b.get_width() / 2, v, f"{v:.1f}", ha="center", va="bottom", fontsize=8)

    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)
    return True


def plot_w3_smallfile(rows: list[dict[str, str]], tier: str, out_path: Path, plt) -> bool:
    w3 = [r for r in rows if r["tier"] == tier and r["workload"] == "w3_smallfile"]
    if not w3:
        return False

    modes = _ordered_modes({r["mode"] for r in w3})
    w3_map = {r["mode"]: r for r in w3}
    labels = [MODE_META.get(m, (m, "#555", "o"))[0] for m in modes]
    colors = [MODE_META.get(m, (m, "#555", "o"))[1] for m in modes]

    fig, axes = plt.subplots(1, 2, figsize=(11.0, 4.6), dpi=150)

    ops = [float(w3_map[m]["iops"]) / 1000.0 for m in modes]
    bars0 = axes[0].bar(labels, ops, color=colors, alpha=0.9)
    axes[0].set_title(f"W3: Small-File Open+Read Storm Throughput ({tier.upper()})")
    axes[0].set_ylabel("Throughput (k files/s, higher is better)")
    axes[0].tick_params(axis="x", rotation=18)
    axes[0].grid(True, axis="y", linestyle="--", alpha=0.35)
    for b, v in zip(bars0, ops):
        axes[0].text(b.get_x() + b.get_width() / 2, v, f"{v:.1f}k", ha="center", va="bottom", fontsize=8)

    p99s = [float(w3_map[m]["lat_p99_us"]) for m in modes]
    bars1 = axes[1].bar(labels, p99s, color=colors, alpha=0.9)
    axes[1].set_title(f"W3: Small-File Open+Read p99 Latency ({tier.upper()})")
    axes[1].set_ylabel("p99 Latency (µs, lower is better)")
    axes[1].tick_params(axis="x", rotation=18)
    axes[1].grid(True, axis="y", linestyle="--", alpha=0.35)
    for b, v in zip(bars1, p99s):
        axes[1].text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}", ha="center", va="bottom", fontsize=8)

    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)
    return True


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(f"Usage: {argv[0]} <results_dir>", file=sys.stderr)
        return 2

    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("WARN: matplotlib not installed; skipping PNG chart generation.", file=sys.stderr)
        return 0

    results_dir = Path(argv[1])
    csv_path = results_dir / "summary.csv"
    if not csv_path.exists():
        print(f"ERROR: {csv_path} not found. Run parse_results.py first.", file=sys.stderr)
        return 1

    rows = load_rows(csv_path)
    if not rows:
        print("No rows in summary.csv; skipping charts.")
        return 0

    charts_dir = results_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)
    tiers = sorted({r["tier"] for r in rows})
    generated: list[Path] = []
    for tier in tiers:
        p1 = charts_dir / f"{tier}_w1_4k_iops_scaling.png"
        if plot_w1_scaling(rows, tier, p1, plt):
            generated.append(p1)
        p2 = charts_dir / f"{tier}_w1_w2_latency_cpu.png"
        if plot_latency_and_cpu(rows, tier, p2, plt):
            generated.append(p2)
        p3 = charts_dir / f"{tier}_w3_smallfile_storm.png"
        if plot_w3_smallfile(rows, tier, p3, plt):
            generated.append(p3)

    for p in generated:
        print(f"Generated chart: {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
