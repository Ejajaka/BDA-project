"""Benchmark CPU and RAM for exact counting, sketches, and the full pipeline.

Each configuration runs in a fresh Python process so peak RSS values are not
contaminated by previous configurations. Results are written to CSV and, when
matplotlib is available, a PNG summary is generated.

Examples
--------
    python scripts/benchmark_resources.py --events 200000
    python scripts/benchmark_resources.py --source cicids --events 100000
    python scripts/benchmark_resources.py --configs exact,sketches
"""
from __future__ import annotations

import argparse
import csv
import gc
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sketchstream.counting import ExactCounter
from sketchstream.detector import AdaptiveDetector
from sketchstream.events import NetworkEvent
from sketchstream.generator import SyntheticConfig, generate
from sketchstream.io import load_cicids_events
from sketchstream.metrics.resources import ResourceMonitor, format_bytes
from sketchstream.pipeline import run_local_pipeline
from sketchstream.sketches import CountMinSketch, HyperLogLog, SpaceSaving

CONFIGS = ["exact", "sketches", "sketch_pipeline", "full_pipeline"]


def load_events(args: argparse.Namespace) -> List[NetworkEvent]:
    if args.source == "cicids":
        events = load_cicids_events(args.cicids, limit=args.events)
    else:
        duration = max(1.0, float(args.events) / max(1.0, float(args.base_rate)))
        config = SyntheticConfig(
            duration=duration,
            base_rate=args.base_rate,
            n_sources=args.n_sources,
            seed=args.seed,
        )
        events, _ = generate(config)
        events = events[: args.events]
    return list(events)


def run_config(config: str, events: Sequence[NetworkEvent], args: argparse.Namespace) -> Dict[str, Any]:
    gc.collect()
    monitor = ResourceMonitor(interval=args.sample_interval)
    monitor.start()
    started = time.perf_counter()
    extra: Dict[str, Any] = {}

    if config == "exact":
        counter = ExactCounter()
        for event in events:
            counter.add(event.src_ip)
        extra = {
            "unique": counter.unique(),
            "exact_bytes": counter.n_bytes,
            "top_k": counter.top_k(5),
        }
    elif config == "sketches":
        cms = CountMinSketch(args.cms_width, args.cms_depth, args.seed)
        hll = HyperLogLog(args.hll_precision, args.seed)
        hh = SpaceSaving(args.hh_capacity)
        for event in events:
            key = event.src_ip
            cms.add(key)
            hll.add(key)
            hh.add(key)
        extra = {
            "cms_bytes": cms.n_bytes,
            "hll_bytes": hll.n_bytes,
            "sketch_bytes": cms.n_bytes + hll.n_bytes + args.hh_capacity * 64,
            "unique_est": hll.estimate(),
            "top_k": hh.top_k(5),
        }
    elif config in ("sketch_pipeline", "full_pipeline"):
        result = run_local_pipeline(
            events,
            detector=AdaptiveDetector(warmup=10, z_threshold=4.0),
            window_size=args.window_size,
            mode=args.mode,
            num_buckets=args.num_buckets,
            cms_width=args.cms_width,
            cms_depth=args.cms_depth,
            hll_precision=args.hll_precision,
            hh_capacity=args.hh_capacity,
            top_k=10,
            seed=args.seed,
            track_exact=(config == "full_pipeline"),
        )
        extra = {
            "windows": len(result.summaries),
            "alerts": len(result.alerts),
            "sketch_bytes": result.sketch_memory_bytes,
            "exact_bytes": result.exact_memory_bytes,
            "pipeline_seconds": result.processing_seconds,
            "throughput_eps": result.throughput,
        }
    else:
        raise ValueError(f"unknown config: {config}")

    elapsed = time.perf_counter() - started
    usage = monitor.stop()
    result = {
        "config": config,
        "events": len(events),
        "elapsed_seconds": elapsed,
        "usage": usage.to_dict(),
        **extra,
    }
    return result


def _worker_command(args: argparse.Namespace, config: str) -> List[str]:
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--worker",
        "--config",
        config,
        "--source",
        args.source,
        "--events",
        str(args.events),
        "--base-rate",
        str(args.base_rate),
        "--n-sources",
        str(args.n_sources),
        "--seed",
        str(args.seed),
        "--window-size",
        str(args.window_size),
        "--mode",
        args.mode,
        "--num-buckets",
        str(args.num_buckets),
        "--cms-width",
        str(args.cms_width),
        "--cms-depth",
        str(args.cms_depth),
        "--hll-precision",
        str(args.hll_precision),
        "--hh-capacity",
        str(args.hh_capacity),
        "--sample-interval",
        str(args.sample_interval),
    ]
    if args.source == "cicids":
        command.extend(["--cicids", args.cicids])
    return command


def _run_worker(args: argparse.Namespace) -> int:
    events = load_events(args)
    result = run_config(args.config, events, args)
    print(json.dumps(result))
    return 0


def _print_table(results: Sequence[Dict[str, Any]]) -> None:
    header = (
        f"{'configuration':<18} {'events':>8} {'wall(s)':>9} "
        f"{'CPU(s)':>9} {'CPU%':>7} {'peak RAM':>10} "
        f"{'structure':>11} {'k events/s':>11}"
    )
    print(header)
    print("-" * len(header))
    for item in results:
        usage = item["usage"]
        wall = max(usage["wall_seconds"], 1e-9)
        throughput = item["events"] / wall / 1000.0
        structure_bytes = item.get("sketch_bytes") or item.get("exact_bytes") or 0
        print(
            f"{item['config']:<18} {item['events']:>8} "
            f"{usage['wall_seconds']:>9.3f} {usage['cpu_seconds']:>9.3f} "
            f"{usage['cpu_percent']:>7.1f} "
            f"{format_bytes(usage['peak_rss_bytes']):>10} "
            f"{format_bytes(structure_bytes):>11} "
            f"{throughput:>11.1f}"
        )


def _write_csv(results: Sequence[Dict[str, Any]], path: str) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rows = []
    for item in results:
        usage = item["usage"]
        rows.append(
            {
                "configuration": item["config"],
                "events": item["events"],
                "wall_seconds": round(usage["wall_seconds"], 6),
                "cpu_seconds": round(usage["cpu_seconds"], 6),
                "cpu_percent": round(usage["cpu_percent"], 3),
                "peak_rss_bytes": usage["peak_rss_bytes"],
                "peak_rss_mb": round(usage["peak_rss_bytes"] / (1024 * 1024), 3),
                "start_rss_mb": round(usage["start_rss_bytes"] / (1024 * 1024), 3),
                "end_rss_mb": round(usage["end_rss_bytes"] / (1024 * 1024), 3),
                "throughput_events_per_second": round(
                    item["events"] / max(usage["wall_seconds"], 1e-9), 1
                ),
                "windows": item.get("windows"),
                "alerts": item.get("alerts"),
                "sketch_bytes": item.get("sketch_bytes"),
                "exact_bytes": item.get("exact_bytes"),
            }
        )
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nwrote {path}")


def _save_figure(results: Sequence[Dict[str, Any]], path: str) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception:
        return
    names = [item["config"] for item in results]
    peak_mb = [item["usage"]["peak_rss_bytes"] / (1024 * 1024) for item in results]
    cpu_s = [item["usage"]["cpu_seconds"] for item in results]
    throughput = [
        item["events"] / max(item["usage"]["wall_seconds"], 1e-9) / 1000.0
        for item in results
    ]
    structure_mb = [
        (item.get("sketch_bytes") or item.get("exact_bytes") or 0) / (1024 * 1024)
        for item in results
    ]
    fig, axes = plt.subplots(2, 2, figsize=(13, 8))
    axes = axes.ravel()
    axes[0].bar(names, peak_mb, color="#4C78A8")
    axes[0].set_title("Peak process RSS (MB)")
    axes[1].bar(names, cpu_s, color="#F58518")
    axes[1].set_title("CPU time (s)")
    axes[2].bar(names, throughput, color="#54A24B")
    axes[2].set_title("Throughput (k events/s)")
    axes[3].bar(names, structure_mb, color="#B279A2")
    axes[3].set_title("Exact / sketch structure RAM (MB)")
    for ax in axes:
        ax.tick_params(axis="x", rotation=20)
        ax.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"wrote {path}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--config", choices=CONFIGS, help=argparse.SUPPRESS)
    parser.add_argument("--source", choices=["synthetic", "cicids"], default="synthetic")
    parser.add_argument("--cicids", default="data/cicids", help="CIC CSV file or folder")
    parser.add_argument("--events", type=int, default=200_000)
    parser.add_argument("--base-rate", type=float, default=5000.0)
    parser.add_argument("--n-sources", type=int, default=20000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--window-size", type=float, default=1.0)
    parser.add_argument("--mode", choices=["tumbling", "sliding"], default="tumbling")
    parser.add_argument("--num-buckets", type=int, default=3)
    parser.add_argument("--cms-width", type=int, default=2000)
    parser.add_argument("--cms-depth", type=int, default=5)
    parser.add_argument("--hll-precision", type=int, default=12)
    parser.add_argument("--hh-capacity", type=int, default=200)
    parser.add_argument("--sample-interval", type=float, default=0.01)
    parser.add_argument("--configs", default=",".join(CONFIGS))
    parser.add_argument("--out", default="results/resource_usage.csv")
    parser.add_argument("--fig", default="figures/resource_usage.png")
    parser.add_argument("--no-figure", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.worker:
        if not args.config:
            print("--config is required with --worker", file=sys.stderr)
            return 2
        return _run_worker(args)

    configs = [c.strip() for c in args.configs.split(",") if c.strip()]
    invalid = [c for c in configs if c not in CONFIGS]
    if invalid:
        print(f"unknown configs: {invalid}; choose from {CONFIGS}", file=sys.stderr)
        return 2

    results: List[Dict[str, Any]] = []
    for config in configs:
        print(f"[resource] running {config} ...", flush=True)
        completed = subprocess.run(
            _worker_command(args, config),
            capture_output=True,
            text=True,
        )
        if completed.returncode != 0:
            print(completed.stdout)
            print(completed.stderr, file=sys.stderr)
            return completed.returncode
        lines = [line for line in completed.stdout.splitlines() if line.strip()]
        if not lines:
            print(f"no output from worker for {config}", file=sys.stderr)
            return 1
        results.append(json.loads(lines[-1]))

    _print_table(results)
    _write_csv(results, args.out)
    if not args.no_figure:
        _save_figure(results, args.fig)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
