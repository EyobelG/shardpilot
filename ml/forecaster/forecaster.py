"""
ShardPilot Predictive Forecaster (PAS)
Consumes sliding windows of per-shard QPS, CPU utilization, lock wait time,
and key-range heat to forecast load t+5m to t+15m ahead.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Dict, List, Sequence, Tuple
import math

import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor

try:
    import lightgbm as lgb  # type: ignore
    HAS_LIGHTGBM = True
except ImportError:
    HAS_LIGHTGBM = False


@dataclass
class TelemetryPoint:
    timestamp: float
    qps: float
    cpu_utilization: float
    p99_latency_ms: float
    lock_wait_ms: float = 0.0


def extract_features(window: Sequence[TelemetryPoint]) -> np.ndarray:
    """Build lag, rolling-mean, rolling-std, and slope features from a sliding window."""
    qps_vals = np.array([p.qps for p in window], dtype=np.float64)
    cpu_vals = np.array([p.cpu_utilization for p in window], dtype=np.float64)
    lat_vals = np.array([p.p99_latency_ms for p in window], dtype=np.float64)

    cur_qps = qps_vals[-1]
    lag_1 = qps_vals[-2] if len(qps_vals) >= 2 else cur_qps
    lag_2 = qps_vals[-3] if len(qps_vals) >= 3 else lag_1
    lag_3 = qps_vals[-4] if len(qps_vals) >= 4 else lag_2

    roll_mean = float(np.mean(qps_vals[-6:]))
    roll_std = float(np.std(qps_vals[-6:])) if len(qps_vals) >= 2 else 0.0
    slope = (cur_qps - qps_vals[0]) / max(1, len(qps_vals) - 1)

    cur_cpu = cpu_vals[-1]
    cpu_slope = (cur_cpu - cpu_vals[0]) / max(1, len(cpu_vals) - 1)
    cur_lat = lat_vals[-1]

    return np.array(
        [cur_qps, lag_1, lag_2, lag_3, roll_mean, roll_std, slope, cur_cpu, cpu_slope, cur_lat],
        dtype=np.float64,
    )


def evaluate_forecast(y_true: Sequence[float], y_pred: Sequence[float]) -> Tuple[float, float]:
    """Return (MAE, RMSE) for forecast evaluation."""
    yt = np.asarray(y_true, dtype=np.float64)
    yp = np.asarray(y_pred, dtype=np.float64)
    mae = float(np.mean(np.abs(yt - yp)))
    rmse = float(math.sqrt(np.mean((yt - yp) ** 2)))
    return mae, rmse


class ShardForecaster:
    """
    Gradient-boosted time-series forecaster (LightGBM when available,
    HistGradientBoostingRegressor fallback) for t+horizon load prediction.
    """

    def __init__(self, window_size: int = 12, horizon_steps: int = 5, seed: int = 42) -> None:
        self.window_size = window_size
        self.horizon_steps = horizon_steps
        self.seed = seed
        self.history: Dict[str, deque[TelemetryPoint]] = {}

        if HAS_LIGHTGBM:
            self.model = lgb.LGBMRegressor(
                n_estimators=80,
                learning_rate=0.08,
                max_depth=5,
                random_state=seed,
                verbose=-1,
            )
        else:
            self.model = HistGradientBoostingRegressor(
                max_iter=80,
                learning_rate=0.08,
                max_depth=5,
                random_state=seed,
            )
        self._is_fitted = False
        self._fit_bootstrap_traces()

    def _fit_bootstrap_traces(self) -> None:
        """Train on synthetic diurnal + flash-crowd + noisy-spike traces so cold-start works immediately."""
        rng = np.random.default_rng(self.seed)
        X_list: List[np.ndarray] = []
        y_list: List[float] = []

        for trace_idx in range(12):
            t = np.arange(0, 120, dtype=np.float64)
            base = 180.0 + 40.0 * (trace_idx % 3)
            # Diurnal wave + occasional ramp
            signal = base + 140.0 * np.sin(2.0 * np.pi * t / 60.0 + trace_idx * 0.5)
            if trace_idx % 2 == 0:
                # Ramp-up leading into a flash crowd
                signal[40:70] += np.linspace(0, 260.0, 30)
                signal[70:85] += 260.0
            noise = rng.normal(0.0, 12.0, size=len(t))
            qps_series = np.clip(signal + noise, 20.0, 1000.0)
            cpu_series = np.clip(qps_series / 500.0, 0.05, 0.99)
            lat_series = np.where(cpu_series > 0.7, 2.0 + ((cpu_series - 0.7) / 0.3) ** 2 * 25.0, 1.2)

            pts = [
                TelemetryPoint(
                    timestamp=float(i),
                    qps=float(qps_series[i]),
                    cpu_utilization=float(cpu_series[i]),
                    p99_latency_ms=float(lat_series[i]),
                )
                for i in range(len(t))
            ]
            for i in range(self.window_size, len(pts) - self.horizon_steps):
                feat = extract_features(pts[i - self.window_size : i])
                target = float(qps_series[i + self.horizon_steps])
                X_list.append(feat)
                y_list.append(target)

        X = np.vstack(X_list)
        y = np.asarray(y_list, dtype=np.float64)
        self.model.fit(X, y)
        self._is_fitted = True

    def fit(self, X: np.ndarray, y: np.ndarray) -> None:
        self.model.fit(X, y)
        self._is_fitted = True

    def observe(self, shard_id: str, point: TelemetryPoint) -> None:
        if shard_id not in self.history:
            self.history[shard_id] = deque(maxlen=self.window_size)
        self.history[shard_id].append(point)

    def predict_shard_qps(self, shard_id: str, fallback_qps: float) -> Tuple[float, float]:
        """
        Predict future QPS for shard_id and return (predicted_qps, confidence_score).
        """
        win = self.history.get(shard_id)
        if not win or len(win) < 3 or not self._is_fitted:
            return fallback_qps, 0.50

        feat = extract_features(list(win)).reshape(1, -1)
        pred = float(self.model.predict(feat)[0])
        pred = max(0.0, pred)

        # Confidence scales with window fullness and inversely with recent volatility
        qps_vals = [p.qps for p in win]
        mean_qps = max(1.0, float(np.mean(qps_vals)))
        cv = float(np.std(qps_vals)) / mean_qps
        fullness = min(1.0, len(win) / max(4.0, self.window_size / 2.0))
        confidence = max(0.35, min(0.98, fullness * (1.0 - 0.5 * min(1.0, cv))))
        return pred, confidence
