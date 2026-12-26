"""Unit tests for ShardPilot PAS Forecaster, Optimizer, and gRPC handler."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "proto"))

import shardpilot_pb2 as pb  # type: ignore
from forecaster import ShardForecaster, evaluate_forecast
from forecaster.forecaster import TelemetryPoint
from optimizer import CostAwareOptimizer, OracleUpperBound, RangeLoad, ReactiveThresholdPlanner, ShardState
from server import PredictorServiceImpl


class TestPAS(unittest.TestCase):
    def test_forecaster_predicts_trend(self) -> None:
        fc = ShardForecaster(window_size=8, horizon_steps=3)
        # Feed an increasing ramp on shard-0
        for i in range(10):
            fc.observe(
                "shard-0",
                TelemetryPoint(
                    timestamp=float(i),
                    qps=200.0 + i * 35.0,
                    cpu_utilization=min(0.95, (200.0 + i * 35.0) / 500.0),
                    p99_latency_ms=2.0 + i * 0.5,
                ),
            )
        pred, conf = fc.predict_shard_qps("shard-0", 515.0)
        self.assertGreater(pred, 200.0)
        self.assertGreaterEqual(conf, 0.5)

        mae, rmse = evaluate_forecast([100.0, 200.0, 300.0], [105.0, 195.0, 310.0])
        self.assertAlmostEqual(mae, 20.0 / 3.0, places=3)
        self.assertGreater(rmse, 0.0)

    def test_optimizer_hysteresis_and_cooldown(self) -> None:
        opt = CostAwareOptimizer(lambda_cost=0.08, hysteresis_min_gain=0.12, cooldown_seconds=30.0)
        shards = [
            ShardState(
                shard_id="shard-0",
                current_qps=480.0,
                predicted_qps=500.0,
                cpu_utilization=0.92,
                confidence=0.90,
                hot_ranges=[
                    RangeLoad(range_id="r00", qps=220.0, write_qps=40.0, estimated_bytes=2 * 1024 * 1024),
                ],
            ),
            ShardState(shard_id="shard-1", current_qps=110.0, predicted_qps=110.0, cpu_utilization=0.22, confidence=0.90),
            ShardState(shard_id="shard-2", current_qps=120.0, predicted_qps=120.0, cpu_utilization=0.24, confidence=0.90),
        ]
        moves = opt.plan(shards, budget_bytes=64 * 1024 * 1024, now_ts=1000.0)
        self.assertEqual(len(moves), 1)
        self.assertEqual(moves[0].range_id, "r00")
        self.assertEqual(moves[0].target_shard, "shard-1")

        # Calling again within cooldown window must suppress thrashing
        moves_again = opt.plan(shards, budget_bytes=64 * 1024 * 1024, now_ts=1010.0)
        self.assertEqual(len(moves_again), 0)

    def test_grpc_service_recommend_plan(self) -> None:
        svc = PredictorServiceImpl()
        saw_action = False
        for t in range(6):
            req = pb.ClusterTelemetry(
                timestamp_unix=1000 + t,
                migration_budget_bytes=64 * 1024 * 1024,
                strategy="pas",
                shards=[
                    pb.ShardMetrics(
                        shard_id="shard-0",
                        qps=350.0 + t * 30.0,
                        p99_latency_ms=14.0 + t * 2.0,
                        cpu_utilization=0.70 + t * 0.04,
                        hot_ranges=[pb.KeyRangeHeat(range_id="r00", qps=240.0, write_qps=30.0, estimated_bytes=1024 * 1024)],
                    ),
                    pb.ShardMetrics(shard_id="shard-1", qps=100.0, p99_latency_ms=1.5, cpu_utilization=0.20),
                    pb.ShardMetrics(shard_id="shard-2", qps=110.0, p99_latency_ms=1.6, cpu_utilization=0.22),
                ],
            )
            plan = svc.RecommendPlan(req, None)  # type: ignore
            if len(plan.actions) >= 1:
                saw_action = True
        self.assertTrue(plan.plan_id.startswith("pas-"))
        self.assertTrue(saw_action)

    def test_oracle_and_reactive(self) -> None:
        imb = OracleUpperBound.optimal_imbalance([100.0, 100.0, 100.0], 3)
        self.assertAlmostEqual(imb, 1.0, places=4)
        reactive = ReactiveThresholdPlanner(cpu_threshold=0.80)
        moves = reactive.plan(
            [
                ShardState("shard-0", 450.0, 450.0, 0.88, 1.0, [RangeLoad("r00", 200.0, 20.0, 1024)]),
                ShardState("shard-1", 100.0, 100.0, 0.20, 1.0),
            ],
            budget_bytes=1024 * 1024,
        )
        self.assertEqual(len(moves), 1)


if __name__ == "__main__":
    unittest.main()
