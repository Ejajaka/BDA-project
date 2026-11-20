"""Plot the exact-dictionary vs sketch structure-memory comparison.

Reads ``results/resource_usage.csv`` and writes
``figures/memory_comparison.png``.
"""
from __future__ import annotations

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main() -> int:
    source = Path("results/resource_usage.csv")
    if not source.exists():
        raise SystemExit(
            "results/resource_usage.csv not found. Run "
            "scripts/benchmark_resources.py first."
        )

    rows = {row["configuration"]: row for row in csv.DictReader(source.open())}
    exact = int(rows["exact"]["exact_bytes"])
    sketch = int(rows["sketches"]["sketch_bytes"])

    exact_kb = exact / 1024.0
    sketch_kb = sketch / 1024.0
    ratio = exact / sketch if sketch else 0.0

    fig, ax = plt.subplots(figsize=(7.2, 4.6))
    bars = ax.bar(
        ["Exact dictionary", "Sketches"],
        [exact_kb, sketch_kb],
        color=["#4C78A8", "#54A24B"],
        width=0.55,
    )
    ax.set_ylabel("Memory (KB)")
    ax.set_title(
        "Memory footprint: exact dictionary vs probabilistic sketches",
        fontweight="bold",
    )
    ax.set_ylim(0, exact_kb * 1.22)
    ax.grid(axis="y", alpha=0.25)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    labels = [f"{exact/1e6:.2f} MB", f"{sketch/1e3:.1f} KB"]
    for bar, label in zip(bars, labels):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + exact_kb * 0.02,
            label,
            ha="center",
            va="bottom",
            fontweight="bold",
        )

    ax.text(
        0.98,
        0.95,
        f"~{ratio:.1f}× smaller",
        transform=ax.transAxes,
        ha="right",
        va="top",
        fontsize=12,
        fontweight="bold",
        color="#2E7D32",
        bbox=dict(boxstyle="round,pad=0.35", facecolor="#E8F5E9", edgecolor="#A5D6A7"),
    )

    fig.text(
        0.5,
        0.01,
        "Structure size only (exact dictionary vs CMS + HLL + Space-Saving); "
        "excludes Python/NumPy process overhead.",
        ha="center",
        fontsize=8,
        color="#555555",
    )
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    out = Path("figures/memory_comparison.png")
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=200)
    plt.close(fig)
    print(f"wrote {out}")
    print(f"exact={exact} bytes ({exact/1e6:.2f} MB), sketch={sketch} bytes ({sketch/1e3:.1f} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
