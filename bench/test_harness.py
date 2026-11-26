#!/usr/bin/env python3
"""Unit tests for the Phase 0 benchmark result parser and summary generator."""

from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

import parse_results


class ParseResultsTests(unittest.TestCase):
    def test_parses_fio_w3_and_daemon_cpu_sidecars(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = root / "raw"
            raw.mkdir()

            # Synthetic W1 fio JSON (1 GiB read over 2s, 100k IOPS)
            fio_w1 = {
                "global options": {"numjobs": "8"},
                "jobs": [
                    {
                        "job_runtime": 2000,
                        "usr_cpu": 50.0,
                        "sys_cpu": 150.0,
                        "read": {
                            "io_bytes": 1024**3,
                            "bw_bytes": 512 * 1024 * 1024,
                            "iops": 131072.0,
                            "runtime": 2000,
                            "lat_ns": {
                                "percentile": {
                                    "50.000000": 120000,
                                    "95.000000": 240000,
                                    "99.000000": 450000,
                                    "99.900000": 900000,
                                }
                            },
                        },
                    }
                ],
            }
            (raw / "ram__fuse-uring__w1_4k_j8.fio.json").write_text(json.dumps(fio_w1), encoding="utf-8")
            (raw / "ram__fuse-uring__w1_4k_j8.daemon_cpu.json").write_text(
                json.dumps({"user_ms": 300.0, "sys_ms": 700.0, "total_ms": 1000.0}),
                encoding="utf-8",
            )

            # Synthetic W3 JSON (10k x 8 KiB, 2 rounds = 160 MiB)
            w3_bytes = 20000 * 8192
            w3 = {
                "workload": "w3_smallfile",
                "files": 10000,
                "file_size_bytes": 8192,
                "threads": 8,
                "rounds": 2,
                "total_ops": 20000,
                "total_bytes": w3_bytes,
                "elapsed_sec": 0.5,
                "ops_per_sec": 40000.0,
                "bw_mib_s": 312.5,
                "lat_us": {"mean": 140.0, "p50": 110.5, "p95": 220.0, "p99": 380.2, "p999": 710.0},
                "cpu_ms": {"user": 100.0, "sys": 400.0, "total": 500.0},
            }
            (raw / "ram__fuse-passthrough__w3_smallfile.w3.json").write_text(json.dumps(w3), encoding="utf-8")
            (raw / "ram__fuse-passthrough__w3_smallfile.daemon_cpu.json").write_text(
                json.dumps({"user_ms": 50.0, "sys_ms": 200.0, "total_ms": 250.0}),
                encoding="utf-8",
            )

            # Synthetic Mini-USRBIO JSON
            usrbio_w1 = {
                "workload": "w1_randread_4k",
                "variant": "j8",
                "threads": 8,
                "iodepth": 32,
                "block_size": 4096,
                "direct": True,
                "total_ops": 524288,
                "total_bytes": 2 * (1024**3),
                "elapsed_sec": 2.0,
                "iops": 262144.0,
                "bw_mib_s": 1024.0,
                "lat_us": {"p50": 80.0, "p95": 140.0, "p99": 210.0, "p999": 350.0},
                "cpu_ms": {"user": 600.0, "sys": 400.0, "total": 1000.0},
            }
            (raw / "ram__usrbio__w1_4k_j8.usrbio.json").write_text(json.dumps(usrbio_w1), encoding="utf-8")
            (raw / "ram__usrbio__w1_4k_j8.daemon_cpu.json").write_text(
                json.dumps({"user_ms": 400.0, "sys_ms": 600.0, "total_ms": 1000.0}),
                encoding="utf-8",
            )

            rc = parse_results.main(["parse_results.py", str(root)])
            self.assertEqual(rc, 0)

            with (root / "summary.csv").open("r", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 3)

            r_w1 = next(r for r in rows if r["mode"] == "fuse-uring")
            self.assertEqual(r_w1["mode"], "fuse-uring")
            self.assertEqual(r_w1["threads"], "8")
            self.assertEqual(float(r_w1["bw_mib_s"]), 512.0)
            self.assertEqual(float(r_w1["lat_p99_us"]), 450.0)
            # app_cpu_ms = (200% * 2000ms) = 4000ms; daemon_cpu_ms = 1000ms; total / 1 GiB = 5000 ms/GiB
            self.assertEqual(float(r_w1["app_cpu_ms"]), 4000.0)
            self.assertEqual(float(r_w1["daemon_cpu_ms"]), 1000.0)
            self.assertEqual(float(r_w1["total_cpu_ms_per_gib"]), 5000.0)

            r_w3 = next(r for r in rows if r["workload"] == "w3_smallfile")
            self.assertEqual(r_w3["mode"], "fuse-passthrough")
            self.assertEqual(float(r_w3["iops"]), 40000.0)
            self.assertEqual(float(r_w3["lat_p99_us"]), 380.2)
            self.assertAlmostEqual(
                float(r_w3["total_cpu_ms_per_gib"]),
                750.0 / (w3_bytes / (1024.0**3)),
                places=1,
            )

            r_usr = next(r for r in rows if r["mode"] == "usrbio")
            self.assertEqual(float(r_usr["iops"]), 262144.0)
            self.assertEqual(float(r_usr["lat_p99_us"]), 210.0)
            self.assertEqual(float(r_usr["total_cpu_ms_per_gib"]), 1000.0)

            md = (root / "summary.md").read_text(encoding="utf-8")
            self.assertIn("fuse-uring", md)
            self.assertIn("fuse-passthrough", md)
            self.assertIn("usrbio", md)


if __name__ == "__main__":
    unittest.main()
