#!/usr/bin/env python3
"""Generate 60 golden 128x64 RGB888 fixtures (12 node sets x 5 layouts).

Pinned pixoticker reference commit:
    7dca062da807bb26c5f3e7f80ae1b11d4dabb602

Usage (requires Pillow in the generator environment, e.g. ~/.cache/claude/venv/bin/python):
    /Users/samuelreed/.cache/claude/venv/bin/python tests/fixtures/display/make_golden.py \
        --pixoticker-dir /tmp/mlx-router-refs/pixoticker
"""
from __future__ import annotations

import argparse
import os
import sys

PINNED_COMMIT = "7dca062da807bb26c5f3e7f80ae1b11d4dabb602"
LAYOUT_NAMES = ("rows", "cols", "quad", "spark", "focus")


def _hist(n, dec_base=20.0, gpu_base=30.0, pre_every=6):
    out = []
    for i in range(n):
        dec = dec_base + (i * 7) % 90
        gpu = min(100.0, gpu_base + (i * 5) % 65)
        pre = 800.0 if (pre_every and i % pre_every == 0) else 0.0
        out.append((dec, gpu, pre))
    return out


# 12 diverse node sets specified as pure dicts so runtime tests need zero Pillow.
CASES = [
    (
        "01_all_live",
        [
            {
                "name": "studio1", "state": "live", "gpu": 78.4, "mem": 64.2,
                "dec": 82.6, "pre": 1450.0, "temp": 65.0, "watts": 245.0, "cpu": 41.0,
                "dec_peak": 120.0, "pre_peak": 2500.0, "hist": _hist(36, 40.0, 45.0, 5),
            },
            {
                "name": "studio2", "state": "live", "gpu": 95.2, "mem": 92.1,
                "dec": 8.4, "pre": 420.0, "temp": 74.0, "watts": 310.0, "cpu": 18.0,
                "hist": _hist(36, 10.0, 70.0, 9),
            },
            {
                "name": "studio3", "state": "live", "gpu": 45.0, "mem": 50.0,
                "dec": 1250.0, "pre": 12400.0, "temp": 87.0, "watts": 190.0, "cpu": 88.0,
                "hist": _hist(36, 95.0, 30.0, 4),
            },
            {
                "name": "studio4", "state": "live", "gpu": 12.3, "mem": 31.8,
                "dec": 14.9, "pre": 0.0, "temp": 52.0, "watts": 85.0, "cpu": 9.0,
                "hist": _hist(36, 15.0, 10.0, 0),
            },
        ],
    ),
    (
        "02_all_absent",
        [
            {"name": "studio1", "state": "absent"},
            {"name": "studio2", "state": "absent"},
            {"name": "studio3", "state": "absent"},
            {"name": "studio4", "state": "absent"},
        ],
    ),
    (
        "03_mixed_states",
        [
            {
                "name": "studio1", "state": "live", "gpu": 62.0, "mem": 75.0,
                "dec": 48.2, "pre": 980.0, "temp": 69.5, "watts": 210.0, "cpu": 33.0,
                "hist": _hist(20, 30.0, 50.0, 7),
            },
            {
                "name": "studio2", "state": "idle", "gpu": 4.0, "mem": 42.0,
                "dec": 0.0, "pre": 0.0, "dec_last": 55.3, "pre_last": 1820.0,
                "temp": 44.0, "watts": 48.0, "cpu": 6.0,
                "hist": _hist(12, 0.0, 5.0, 0),
            },
            {"name": "studio3", "state": "stale", "age": 15},
            {"name": "studio4", "state": "stale", "age": 120},
        ],
    ),
    (
        "04_two_nodes",
        [
            {
                "name": "studio1", "state": "live", "gpu": 88.0, "mem": 81.0,
                "dec": 112.0, "pre": 2200.0, "temp": 71.0, "watts": 275.0, "cpu": 55.0,
                "hist": _hist(36, 80.0, 60.0, 3),
            },
            {
                "name": "studio2", "state": "idle", "gpu": 2.0, "mem": 55.0,
                "dec": 0.0, "pre": 0.0, "dec_last": 96.4, "pre_last": None,
                "temp": 41.0, "watts": 42.0, "cpu": 4.0,
                "hist": _hist(36, 0.0, 2.0, 0),
            },
        ],
    ),
    (
        "05_one_node",
        [
            {
                "name": "studio1", "state": "live", "gpu": 99.0, "mem": 89.0,
                "dec": 1_500_000.0, "pre": 2_000_000.0, "temp": 85.0, "watts": 1200.0, "cpu": 99.0,
                "hist": _hist(36, 140.0, 90.0, 2),
            },
        ],
    ),
    (
        "06_tp_workers",
        [
            {
                "name": "studio1", "state": "live", "gpu": 85.0, "mem": 72.0,
                "dec": 44.5, "pre": 640.0, "temp": 68.0, "watts": 320.0, "cpu": 40.0,
                "hist": _hist(36, 44.5, 85.0, 6),
            },
            {
                "name": "studio2", "state": "live", "gpu": 83.0, "mem": 71.0,
                "dec": 44.5, "pre": 640.0, "tp": "studio1", "temp": 66.0, "watts": 310.0, "cpu": 35.0,
                "hist": _hist(36, 44.5, 83.0, 6),
            },
            {
                "name": "studio3", "state": "live", "gpu": 84.0, "mem": 70.0,
                "dec": 44.5, "pre": 640.0, "tp": "studio1", "temp": 67.0, "watts": 305.0, "cpu": 34.0,
                "hist": _hist(36, 44.5, 84.0, 6),
            },
            {
                "name": "studio4", "state": "live", "gpu": 82.0, "mem": 73.0,
                "dec": 44.5, "pre": 640.0, "tp": "studio1", "temp": 65.0, "watts": 295.0, "cpu": 32.0,
                "hist": _hist(36, 44.5, 82.0, 6),
            },
        ],
    ),
    (
        "07_idle_last_avg",
        [
            {
                "name": "studio1", "state": "idle", "gpu": 1.0, "mem": 30.0,
                "dec": 0.0, "pre": 0.0, "dec_last": 42.1, "pre_last": 1150.0,
            },
            {
                "name": "studio2", "state": "idle", "gpu": 0.0, "mem": 25.0,
                "dec": 0.0, "pre": 0.0, "dec_last": 0.0, "pre_last": 0.0,
            },
            {
                "name": "studio3", "state": "idle", "gpu": 3.0, "mem": 15.0,
                "dec": None, "pre": None,
            },
            {
                "name": "studio4", "state": "absent",
            },
        ],
    ),
    (
        "08_none_fields",
        [
            {"name": "studio1", "state": "live", "gpu": None, "mem": None, "dec": 23.4, "pre": None},
            {"name": "studio2", "state": "live", "gpu": 50.0, "mem": None, "dec": None, "pre": 512.0},
            {"name": "studio3", "state": "live", "gpu": None, "mem": 40.0, "dec": 0.0, "pre": 0.0},
            {"name": "studio4", "state": "idle", "gpu": None, "mem": None, "dec": None, "pre": None},
        ],
    ),
    (
        "09_non_numeric_names",
        [
            {
                "name": "alpha", "state": "live", "gpu": 55.0, "mem": 48.0,
                "dec": 31.2, "pre": 770.0, "temp": 58.0, "watts": 140.0, "cpu": 22.0,
                "hist": _hist(24, 30.0, 50.0, 4),
            },
            {
                "name": "beta", "state": "live", "gpu": 77.0, "mem": 82.0,
                "dec": 64.0, "pre": 0.0, "temp": 70.0, "watts": 220.0, "cpu": 61.0,
                "hist": _hist(24, 60.0, 70.0, 0),
            },
            {"name": "gamma", "state": "stale", "age": 99},
            {"name": "delta", "state": "absent"},
        ],
    ),
    (
        "10_extreme_peaks",
        [
            {
                "name": "studio1", "state": "live", "gpu": 91.0, "mem": 90.4,
                "dec": 180.0, "pre": 4500.0, "dec_peak": 200.0, "pre_peak": 5000.0,
                "temp": 84.9, "watts": 450.0, "cpu": 75.0,
                "hist": _hist(36, 160.0, 80.0, 3),
            },
            {
                "name": "studio2", "state": "live", "gpu": 89.0, "mem": 90.6,
                "dec": 95.0, "pre": 1500.0, "dec_peak": 120.0, "pre_peak": 2000.0,
                "temp": 85.0, "watts": 400.0, "cpu": 65.0,
                "hist": _hist(36, 90.0, 75.0, 5),
            },
            {
                "name": "studio3", "state": "live", "gpu": 40.0, "mem": 90.0,
                "dec": 999.4, "pre": 9999.0, "temp": 70.0, "watts": 250.0, "cpu": 50.0,
                "hist": _hist(36, 200.0, 40.0, 2),
            },
            {
                "name": "studio4", "state": "live", "gpu": 10.0, "mem": 10.0,
                "dec": 9.96, "pre": 9.94, "temp": 69.9, "watts": 100.0, "cpu": 10.0,
                "hist": _hist(36, 10.0, 10.0, 10),
            },
        ],
    ),
    (
        "11_zero_and_100",
        [
            {
                "name": "studio1", "state": "live", "gpu": 0.0, "mem": 0.0,
                "dec": 0.0, "pre": 0.0, "temp": 15.0, "watts": 1.0, "cpu": 0.0,
                "hist": [(0.0, 0.0, 0.0)] * 36,
            },
            {
                "name": "studio2", "state": "live", "gpu": 100.0, "mem": 100.0,
                "dec": 500.0, "pre": 50000.0, "temp": 120.0, "watts": 5000.0, "cpu": 100.0,
                "hist": [(500.0, 100.0, 50000.0)] * 36,
            },
            {
                "name": "studio3", "state": "live", "gpu": 50.0, "mem": 50.0,
                "dec": 50.0, "pre": 500.0, "watts": 5000.0, "cpu": 50.0,
            },
            {
                "name": "studio4", "state": "live", "gpu": 25.0, "mem": 25.0,
                "dec": 25.0, "pre": 250.0, "watts": 5000.0, "cpu": 25.0,
            },
        ],
    ),
    (
        "12_spark_partial_hist",
        [
            {
                "name": "studio1", "state": "live", "gpu": 60.0, "mem": 55.0,
                "dec": 45.0, "pre": 800.0, "temp": 60.0, "watts": 150.0, "cpu": 28.0,
                "hist": _hist(5, 35.0, 55.0, 2),
            },
            {
                "name": "studio2", "state": "live", "gpu": 30.0, "mem": 40.0,
                "dec": 22.0, "pre": 0.0, "temp": 55.0, "watts": 110.0, "cpu": 14.0,
                "hist": [(22.0, 30.0, 0.0)],
            },
            {
                "name": "studio3", "state": "live", "gpu": 10.0, "mem": 20.0,
                "dec": 5.5, "pre": 120.0, "hist": [],
            },
            {
                "name": "studio4", "state": "idle", "gpu": 2.0, "mem": 15.0,
                "dec": 0.0, "pre": 0.0, "dec_last": 18.0, "pre_last": 300.0,
                "hist": _hist(10, 12.0, 8.0, 5),
            },
        ],
    ),
]


def build_nodes(node_cls, specs):
    return [node_cls(**spec) for spec in specs]


def generate(pixoticker_dir: str, out_dir: str) -> int:
    board_dir = os.path.join(pixoticker_dir, "board")
    sys.path.insert(0, board_dir)
    try:
        import layouts as pxt_layouts  # type: ignore
    finally:
        sys.path.pop(0)

    os.makedirs(out_dir, exist_ok=True)
    count = 0
    for case_name, specs in CASES:
        nodes = build_nodes(pxt_layouts.Node, specs)
        for layout_name in LAYOUT_NAMES:
            img = pxt_layouts.render(layout_name, nodes)
            raw = img.tobytes()
            assert len(raw) == 128 * 64 * 3
            dest = os.path.join(out_dir, f"{case_name}_{layout_name}.rgb")
            with open(dest, "wb") as f:
                f.write(raw)
            count += 1
    return count


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--pixoticker-dir",
        default="/tmp/mlx-router-refs/pixoticker",
        help="Path to pixoticker checkout (pinned commit " + PINNED_COMMIT + ")",
    )
    ap.add_argument(
        "--out-dir",
        default=os.path.dirname(os.path.abspath(__file__)),
        help="Output directory for .rgb fixtures",
    )
    args = ap.parse_args()
    n = generate(args.pixoticker_dir, args.out_dir)
    print(f"Generated {n} golden RGB888 fixtures in {args.out_dir}")


if __name__ == "__main__":
    main()
