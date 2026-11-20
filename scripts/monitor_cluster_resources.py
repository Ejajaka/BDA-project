"""Monitor CPU/RAM of the Kafka + Flink Docker containers.

Run this in a second terminal while the distributed demo is running:

    python scripts/monitor_cluster_resources.py --duration 90

It samples ``docker stats`` and writes a CSV plus a per-container summary.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sketchstream.metrics.resources import (
    docker_available,
    docker_containers,
    docker_stats,
    format_bytes,
    parse_docker_mem_usage,
    parse_docker_percent,
    parse_docker_size,
)


def _sample_rows(containers: Sequence[str]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    now = datetime.now(timezone.utc).isoformat()
    for item in docker_stats(list(containers)):
        name = str(item.get("Name", "")).lstrip("/")
        rows.append(
            {
                "timestamp": now,
                "container": name,
                "cpu_percent": parse_docker_percent(item.get("CPUPerc")),
                "mem_bytes": parse_docker_mem_usage(item.get("MemUsage")),
                "mem_limit_bytes": parse_docker_size(
                    str(item.get("MemUsage", "")).split("/")[-1]
                ),
                "mem_percent": parse_docker_percent(item.get("MemPerc")),
                "net_io": item.get("NetIO", ""),
                "block_io": item.get("BlockIO", ""),
                "pids": item.get("PIDs", ""),
            }
        )
    return rows


def _summarise(rows: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, float]]:
    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[row["container"]].append(row)
    summary: Dict[str, Dict[str, float]] = {}
    for name, items in grouped.items():
        cpu = [float(item["cpu_percent"]) for item in items]
        mem = [int(item["mem_bytes"]) for item in items]
        summary[name] = {
            "samples": len(items),
            "avg_cpu_percent": sum(cpu) / len(cpu),
            "peak_cpu_percent": max(cpu),
            "avg_mem_bytes": sum(mem) / len(mem),
            "peak_mem_bytes": max(mem),
        }
    return summary


def _print_summary(summary: Dict[str, Dict[str, float]]) -> None:
    header = (
        f"{'container':<28} {'samples':>8} {'avg CPU%':>9} "
        f"{'peak CPU%':>10} {'avg RAM':>10} {'peak RAM':>10}"
    )
    print(header)
    print("-" * len(header))
    for name, item in sorted(summary.items()):
        print(
            f"{name:<28} {int(item['samples']):>8} "
            f"{item['avg_cpu_percent']:>9.2f} {item['peak_cpu_percent']:>10.2f} "
            f"{format_bytes(item['avg_mem_bytes']):>10} "
            f"{format_bytes(item['peak_mem_bytes']):>10}"
        )


def _write_csv(rows: Sequence[Dict[str, Any]], path: str) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    fieldnames = [
        "timestamp",
        "container",
        "cpu_percent",
        "mem_bytes",
        "mem_limit_bytes",
        "mem_percent",
        "net_io",
        "block_io",
        "pids",
    ]
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nwrote {path}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--containers",
        nargs="+",
        default=None,
        help="container names (default: discover containers containing 'sketchstream')",
    )
    parser.add_argument("--duration", type=float, default=60.0)
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--out", default="results/cluster_resource_usage.csv")
    parser.add_argument("--summary-json", default="results/cluster_resource_summary.json")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if not docker_available():
        print("docker is not available on PATH", file=sys.stderr)
        return 1

    containers = args.containers or docker_containers("sketchstream")
    if not containers:
        print(
            "no running sketchstream containers found. Start the cluster with:\n"
            "  docker compose -f deploy/docker-compose.yml up -d --scale taskmanager=2",
            file=sys.stderr,
        )
        return 1

    print("monitoring:", ", ".join(containers))
    print(f"duration={args.duration}s interval={max(1.0, args.interval)}s")

    rows: List[Dict[str, Any]] = []
    deadline = time.time() + max(0.0, args.duration)
    interval = max(1.0, args.interval)
    while time.time() < deadline:
        started = time.time()
        sample = _sample_rows(containers)
        if not sample:
            print("docker stats returned no rows", file=sys.stderr)
            return 1
        rows.extend(sample)
        for item in sample:
            print(
                f"  {item['container']:<28} "
                f"CPU={item['cpu_percent']:>6.2f}% "
                f"RAM={format_bytes(item['mem_bytes']):>10}",
                flush=True,
            )
        elapsed = time.time() - started
        time.sleep(max(0.0, interval - elapsed))

    if not rows:
        print("no samples collected", file=sys.stderr)
        return 1

    summary = _summarise(rows)
    _print_summary(summary)
    _write_csv(rows, args.out)
    os.makedirs(os.path.dirname(args.summary_json) or ".", exist_ok=True)
    with open(args.summary_json, "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    print(f"wrote {args.summary_json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
