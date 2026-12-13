#!/usr/bin/env python3
"""Combine repeated paired benchmark rounds into one official result per system.

Each round is one full benchmark of the single node baseline and one of the cluster, run back to back:

    docker compose run --rm loadgen python src/bench.py --target baseline --label base_r1
    docker compose run --rm loadgen python src/bench.py --target cluster  --label clus_r1

This script reads base_r*_results.csv and clus_r*_results.csv (and the matching per_op files) and writes
the MEDIAN of the rounds for every client count into baseline_results.csv, cluster_results.csv,
baseline_per_op.csv and cluster_per_op.csv, which is what make_chart.py reads. It also writes
repeat_runs_summary.csv with every round, the minimum and the maximum, so the spread stays visible.
The earlier single run files are first copied to first_run_*.csv and are never overwritten.

    python src/summarize_repeats.py
"""
import csv
import os
import shutil
import statistics
from pathlib import Path

RESULTS = Path(os.environ.get("RESULTS_DIR") or Path(__file__).resolve().parent.parent / "results")
SYSTEMS = (("baseline", "base"), ("cluster", "clus"))
SUMM_FIELDS = ["system", "clients", "duration_s", "ops", "errors",
               "throughput_ops_s", "avg_latency_ms", "p95_latency_ms"]
OP_FIELDS = ["system", "clients", "operation", "count", "avg_latency_ms", "p95_latency_ms"]


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def med(values, nd):
    return round(statistics.median(values), nd)


def main():
    spread = []
    print(f"{'system':<9}{'clients':>8}{'rounds':>7}   ops/s per round (median in brackets)       avg ms   p95 ms")
    for system, prefix in SYSTEMS:
        rounds = sorted(RESULTS.glob(f"{prefix}_r*_results.csv"))
        if not rounds:
            raise SystemExit(f"no {prefix}_r*_results.csv files in {RESULTS}")
        for kind in ("results", "per_op"):
            old = RESULTS / f"{system}_{kind}.csv"
            keep = RESULTS / f"first_run_{system}_{kind}.csv"
            if old.exists() and not keep.exists():
                shutil.copy(old, keep)

        by_level = {}
        for p in rounds:
            for r in read(p):
                by_level.setdefault(int(r["clients"]), []).append(r)
        out = []
        for n in sorted(by_level):
            rows = by_level[n]
            tps = [float(r["throughput_ops_s"]) for r in rows]
            avg = [float(r["avg_latency_ms"]) for r in rows]
            p95 = [float(r["p95_latency_ms"]) for r in rows]
            out.append({"system": system, "clients": n, "duration_s": rows[0]["duration_s"],
                        "ops": int(statistics.median([int(r["ops"]) for r in rows])),
                        "errors": sum(int(r["errors"]) for r in rows),
                        "throughput_ops_s": med(tps, 1), "avg_latency_ms": med(avg, 3),
                        "p95_latency_ms": med(p95, 3)})
            spread.append({"system": system, "clients": n, "rounds": len(rows),
                           "throughput_each_round": " ".join(f"{x:.1f}" for x in tps),
                           "throughput_min": min(tps), "throughput_median": med(tps, 1),
                           "throughput_max": max(tps),
                           "avg_latency_median_ms": med(avg, 3), "p95_latency_median_ms": med(p95, 3)})
            print(f"{system:<9}{n:>8}{len(rows):>7}   {' / '.join(f'{x:.1f}' for x in tps):<40}[{med(tps, 1):>7}]  "
                  f"{med(avg, 2):>7}  {med(p95, 2):>7}")
        with open(RESULTS / f"{system}_results.csv", "w", newline="") as f:
            w = csv.DictWriter(f, SUMM_FIELDS)
            w.writeheader()
            w.writerows(out)

        ops = {}
        for p in sorted(RESULTS.glob(f"{prefix}_r*_per_op.csv")):
            for r in read(p):
                ops.setdefault((int(r["clients"]), r["operation"]), []).append(r)
        with open(RESULTS / f"{system}_per_op.csv", "w", newline="") as f:
            w = csv.DictWriter(f, OP_FIELDS)
            w.writeheader()
            for (n, op) in sorted(ops):
                rows = ops[(n, op)]
                w.writerow({"system": system, "clients": n, "operation": op,
                            "count": int(statistics.median([int(r["count"]) for r in rows])),
                            "avg_latency_ms": med([float(r["avg_latency_ms"]) for r in rows], 3),
                            "p95_latency_ms": med([float(r["p95_latency_ms"]) for r in rows], 3)})

    with open(RESULTS / "repeat_runs_summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, list(spread[0]))
        w.writeheader()
        w.writerows(spread)
    print("\nwrote baseline_results.csv, cluster_results.csv, the two per_op files and repeat_runs_summary.csv")
    print("next: python src/make_chart.py")


if __name__ == "__main__":
    main()
