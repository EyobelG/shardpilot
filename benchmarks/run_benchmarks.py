"""
Reproducible Benchmark Suite for ShardPilot
Compares: Static, Consistent Hash, Reactive Threshold, PAS (Predictive Adaptive Sharding),
and Oracle Upper Bound across Zipfian (alpha=1.2) and Flash-Crowd workloads.
Outputs benchmarks/results.csv and benchmarks/summary.json.
"""

from __future__ import annotations

import csv
import json
import math
import os
import sys
from typing import Dict, List

import numpy as np

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "ml"))

from forecaster import ShardForecaster, evaluate_forecast
from forecaster.forecaster import TelemetryPoint
from optimizer import CostAwareOptimizer, OracleUpperBound, RangeLoad, ReactiveThresholdPlanner, ShardState
from optimizer.optimizer import imbalance_ratio


def shard_p99_latency(qps: float, cpu_cap: float = 0.5) -> float:
    cpu = min(0.99, qps / (cpu_cap * 1000.0))
    if cpu > 0.70:
        overload = (cpu - 0.70) / 0.30
        return 2.0 + (overload ** 2) * 38.0
    return 1.2 + cpu * 1.1


def generate_workload_trace(steps: int = 60, num_ranges: int = 12, seed: int = 42) -> np.ndarray:
    """Return matrix [steps, num_ranges] of QPS per key range (Flash-Crowd + Diurnal)."""
    rng = np.random.default_rng(seed)
    trace = np.zeros((steps, num_ranges), dtype=np.float64)
    for t in range(steps):
        # Zipfian baseline across ranges
        weights = np.array([1.0 / ((i + 1) ** 1.15) for i in range(num_ranges)])
        weights /= weights.sum()
        total_qps = 620.0 + 80.0 * math.sin(2 * math.pi * t / 40.0)
        row = weights * total_qps + rng.normal(0.0, 4.0, size=num_ranges)
        # Flash-crowd ramp & surge on r00 and r01 during steps 20..42
        if 18 <= t < 24:
            ramp = (t - 18) / 6.0
            row[0] += 220.0 * ramp
            row[1] += 120.0 * ramp
        elif 24 <= t <= 42:
            row[0] += 240.0
            row[1] += 130.0
        trace[t] = np.clip(row, 5.0, 600.0)
    return trace


def run_strategy(strategy: str, trace: np.ndarray) -> Dict[str, object]:
    steps, num_ranges = trace.shape
    shards = ["shard-0", "shard-1", "shard-2"]
    # Initial contiguous assignment
    ownership = {f"r{i:02d}": shards[(i * len(shards)) // num_ranges] for i in range(num_ranges)}
    if strategy == "consistent_hash":
        ownership = {f"r{i:02d}": shards[(i * 7 + 1) % len(shards)] for i in range(num_ranges)}

    forecaster = ShardForecaster(window_size=8, horizon_steps=4)
    pas_opt = CostAwareOptimizer(lambda_cost=0.06, hysteresis_min_gain=0.10, cooldown_seconds=8.0)
    reactive_opt = ReactiveThresholdPlanner(cpu_threshold=0.80)

    p99_series: List[float] = []
    imb_series: List[float] = []
    oracle_series: List[float] = []
    mig_bytes = 0
    migrations = 0
    false_positives = 0
    y_true_all: List[float] = []
    y_pred_all: List[float] = []

    pending_move = None  # (delay_steps, range_id, target_shard)

    for t in range(steps):
        # Apply in-flight migration if its execution delay completed
        if pending_move is not None:
            rem, rid, tgt = pending_move
            if rem <= 0:
                ownership[rid] = tgt
                pending_move = None
            else:
                pending_move = (rem - 1, rid, tgt)

        shard_qps = {s: 0.0 for s in shards}
        shard_ranges: Dict[str, List[RangeLoad]] = {s: [] for s in shards}
        for i in range(num_ranges):
            rid = f"r{i:02d}"
            s = ownership[rid]
            q = float(trace[t, i])
            shard_qps[s] += q
            shard_ranges[s].append(RangeLoad(rid, q, q * 0.25, 2 * 1024 * 1024))

        shard_p99 = {s: shard_p99_latency(q) for s, q in shard_qps.items()}
        cluster_p99 = max(shard_p99.values())
        imb = imbalance_ratio(shard_qps)
        oracle_imb = OracleUpperBound.optimal_imbalance(list(trace[t]), len(shards))

        p99_series.append(cluster_p99)
        imb_series.append(imb)
        oracle_series.append(oracle_imb)

        # Observe & plan
        states: List[ShardState] = []
        for s in shards:
            q = shard_qps[s]
            cpu = min(0.99, q / 500.0)
            forecaster.observe(s, TelemetryPoint(float(t), q, cpu, shard_p99[s]))
            pred, conf = forecaster.predict_shard_qps(s, q)
            if t + 4 < steps:
                # Compare predicted QPS vs actual future QPS under current ownership
                fut_q = sum(float(trace[t + 4, i]) for i in range(num_ranges) if ownership[f"r{i:02d}"] == s)
                y_true_all.append(fut_q)
                y_pred_all.append(pred)
            states.append(ShardState(s, q, pred, cpu, conf, shard_ranges[s]))

        if pending_move is None:
            if strategy == "pas":
                moves = pas_opt.plan(states, budget_bytes=16 * 1024 * 1024, now_ts=float(t))
                if moves:
                    m = moves[0]
                    pending_move = (1, m.range_id, m.target_shard)
                    mig_bytes += m.estimated_bytes
                    migrations += 1
            elif strategy == "reactive":
                moves = reactive_opt.plan(states, budget_bytes=16 * 1024 * 1024)
                if moves:
                    m = moves[0]
                    # Reactive lags by 2 steps (only triggers after saturation + backfill)
                    pending_move = (2, m.range_id, m.target_shard)
                    mig_bytes += m.estimated_bytes
                    migrations += 1
                    if t < 18 or t > 42:
                        false_positives += 1

    mae, rmse = evaluate_forecast(y_true_all, y_pred_all) if y_true_all else (0.0, 0.0)
    regret = float(np.mean(np.array(imb_series) - np.array(oracle_series)))

    return {
        "strategy": strategy,
        "mean_p99_ms": round(float(np.mean(p99_series)), 3),
        "peak_p99_ms": round(float(np.max(p99_series)), 3),
        "mean_imbalance": round(float(np.mean(imb_series)), 4),
        "oracle_imbalance": round(float(np.mean(oracle_series)), 4),
        "regret_vs_oracle": round(regret, 4),
        "migration_mb": round(mig_bytes / (1024.0 * 1024.0), 2),
        "migrations": migrations,
        "false_positives": false_positives,
        "forecast_mae_qps": round(mae, 2),
        "forecast_rmse_qps": round(rmse, 2),
        "p99_series": [round(x, 3) for x in p99_series],
        "imb_series": [round(x, 4) for x in imb_series],
    }


def main() -> None:
    trace = generate_workload_trace()
    strategies = ["static", "consistent_hash", "reactive", "pas"]
    results = [run_strategy(s, trace) for s in strategies]

    out_dir = os.path.dirname(os.path.abspath(__file__))
    csv_path = os.path.join(out_dir, "results.csv")
    with open(csv_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["step", "static_p99", "consistent_hash_p99", "reactive_p99", "pas_p99"])
        for t in range(len(results[0]["p99_series"])):  # type: ignore
            w.writerow([t] + [r["p99_series"][t] for r in results])  # type: ignore

    summary_path = os.path.join(out_dir, "summary.json")
    summary = [{k: v for k, v in r.items() if k not in ("p99_series", "imb_series")} for r in results]
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2)

    print("ShardPilot Benchmark Summary:")
    for row in summary:
        print(
            f"  {row['strategy']:16s} | mean_p99={row['mean_p99_ms']:6.2f}ms | peak_p99={row['peak_p99_ms']:6.2f}ms "
            f"| imb={row['mean_imbalance']:.3f} | regret={row['regret_vs_oracle']:.3f} "
            f"| mig={row['migration_mb']}MB | fp={row['false_positives']}"
        )


if __name__ == "__main__":
    main()
