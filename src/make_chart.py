#!/usr/bin/env python3
"""Merge baseline_results.csv and cluster_results.csv into results.csv and draw the chart
(black and white, so it prints cleanly).

    python src/make_chart.py
"""
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parent.parent / "results"
FIELDS = ["system", "clients", "duration_s", "ops", "errors",
          "throughput_ops_s", "avg_latency_ms", "p95_latency_ms"]


def main():
    rows = []
    for system in ("baseline", "cluster"):
        path = RESULTS / f"{system}_results.csv"
        if path.exists():
            with open(path) as f:
                rows += list(csv.DictReader(f))
        else:
            print(f"missing {path}, skipping")
    if not rows:
        raise SystemExit("no results found")
    with open(RESULTS / "results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, FIELDS)
        w.writeheader()
        w.writerows(rows)

    style = {"baseline": dict(color="black", linestyle="-", marker="o", label="Single node baseline"),
             "cluster": dict(color="black", linestyle="--", marker="s", markerfacecolor="white",
                             label="Sharded cluster (3 shards x 3 members)")}
    panels = [("throughput_ops_s", "Throughput (operations per second)"),
              ("avg_latency_ms", "Average latency (ms)"),
              ("p95_latency_ms", "95th percentile latency (ms)")]
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.8))
    for ax, (col, title) in zip(axes, panels):
        for system, st in style.items():
            pts = sorted((int(r["clients"]), float(r[col])) for r in rows if r["system"] == system)
            if pts:
                ax.plot([p[0] for p in pts], [p[1] for p in pts], **st)
        ax.set_title(title, fontsize=10)
        ax.set_xlabel("Concurrent clients")
        ax.set_xticks([1, 4, 8, 16])
        ax.grid(True, color="0.85")
        ax.set_ylim(bottom=0)
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", ncol=2, fontsize=9, frameon=False)
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.savefig(RESULTS / "benchmark_chart.png", dpi=200)
    print("wrote results/results.csv and results/benchmark_chart.png")


if __name__ == "__main__":
    main()
