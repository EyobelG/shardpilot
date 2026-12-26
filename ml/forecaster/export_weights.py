"""
Export a lightweight linear surrogate model from ShardForecaster to JSON
for sub-millisecond in-process inference inside the Go router/coordinator.
"""

from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.linear_model import Ridge

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from forecaster.forecaster import ShardForecaster, TelemetryPoint, extract_features


def export_weights(out_path: str) -> None:
    fc = ShardForecaster(window_size=12, horizon_steps=5)
    rng = np.random.default_rng(42)
    X_list, y_list = [], []
    for _ in range(200):
        base = rng.uniform(80.0, 450.0)
        slope = rng.uniform(-15.0, 25.0)
        pts = [
            TelemetryPoint(
                timestamp=float(i),
                qps=max(10.0, base + slope * i + rng.normal(0, 8)),
                cpu_utilization=min(0.99, max(0.05, (base + slope * i) / 500.0)),
                p99_latency_ms=2.0,
            )
            for i in range(12)
        ]
        feat = extract_features(pts)
        pred = float(fc.model.predict(feat.reshape(1, -1))[0])
        X_list.append(feat)
        y_list.append(pred)

    ridge = Ridge(alpha=1.0).fit(np.vstack(X_list), np.asarray(y_list))
    payload = {
        "feature_names": [
            "cur_qps", "lag_1", "lag_2", "lag_3",
            "roll_mean", "roll_std", "slope",
            "cur_cpu", "cpu_slope", "cur_lat",
        ],
        "weights": [float(w) for w in ridge.coef_],
        "bias": float(ridge.intercept_),
    }
    with open(out_path, "w") as f:
        json.dump(payload, f, indent=2)
    print(f"Exported local PAS weights to {out_path}")


if __name__ == "__main__":
    out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "model_weights.json")
    export_weights(out)
