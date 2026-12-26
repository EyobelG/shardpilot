"""
ShardPilot Python PAS gRPC Inference Server
Implements shardpilot.v1.PredictorService/RecommendPlan.
"""

from __future__ import annotations

from concurrent import futures
import argparse
import logging
import os
import sys
import time

import grpc

# Ensure ml/proto is importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "proto"))
import shardpilot_pb2 as pb  # type: ignore

from forecaster import ShardForecaster
from forecaster.forecaster import TelemetryPoint
from optimizer import CostAwareOptimizer, RangeLoad, ShardState
from optimizer.optimizer import imbalance_ratio


class PredictorServiceImpl:
    def __init__(self) -> None:
        self.forecaster = ShardForecaster(window_size=12, horizon_steps=5)
        self.optimizer = CostAwareOptimizer()
        self._plan_seq = 0

    def RecommendPlan(self, request: pb.ClusterTelemetry, context: grpc.ServicerContext) -> pb.MigrationPlan:
        self._plan_seq += 1
        ts = float(request.timestamp_unix or time.time())

        shard_states = []
        pred_qps_map = {}

        for sm in request.shards:
            self.forecaster.observe(
                sm.shard_id,
                TelemetryPoint(
                    timestamp=ts,
                    qps=sm.qps,
                    cpu_utilization=sm.cpu_utilization,
                    p99_latency_ms=sm.p99_latency_ms,
                    lock_wait_ms=sm.lock_wait_ms,
                ),
            )
            pred_qps, conf = self.forecaster.predict_shard_qps(sm.shard_id, sm.qps)
            pred_qps_map[sm.shard_id] = pred_qps

            hot_ranges = [
                RangeLoad(
                    range_id=r.range_id,
                    qps=r.qps,
                    write_qps=r.write_qps,
                    estimated_bytes=r.estimated_bytes,
                )
                for r in sm.hot_ranges
            ]
            shard_states.append(
                ShardState(
                    shard_id=sm.shard_id,
                    current_qps=sm.qps,
                    predicted_qps=pred_qps,
                    cpu_utilization=sm.cpu_utilization,
                    confidence=conf,
                    hot_ranges=hot_ranges,
                )
            )

        moves = self.optimizer.plan(
            shard_states,
            budget_bytes=request.migration_budget_bytes or (64 * 1024 * 1024),
            now_ts=ts,
        )

        actions = [
            pb.MigrationAction(
                range_id=m.range_id,
                source_shard=m.source_shard,
                target_shard=m.target_shard,
                predicted_imbalance_reduction=m.predicted_imbalance_reduction,
                confidence_score=m.confidence_score,
                estimated_bytes=m.estimated_bytes,
            )
            for m in moves
        ]

        rationale = "; ".join(m.rationale for m in moves) if moves else "Cluster balanced within hysteresis bounds"
        pred_max = max(pred_qps_map.values()) if pred_qps_map else 0.0
        pred_imb = imbalance_ratio(pred_qps_map)

        return pb.MigrationPlan(
            plan_id=f"pas-{self._plan_seq:05d}",
            actions=actions,
            rationale=rationale,
            predicted_max_qps=pred_max,
            predicted_imbalance_ratio=pred_imb,
        )


def serve(port: int = 50051) -> None:
    impl = PredictorServiceImpl()
    handler = grpc.method_handlers_generic_handler(
        "shardpilot.v1.PredictorService",
        {
            "RecommendPlan": grpc.unary_unary_rpc_method_handler(
                impl.RecommendPlan,
                request_deserializer=pb.ClusterTelemetry.FromString,
                response_serializer=pb.MigrationPlan.SerializeToString,
            )
        },
    )
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    server.add_generic_rpc_handlers((handler,))
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    logging.info("ShardPilot PAS gRPC server listening on :%d", port)
    server.wait_for_termination()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=50051)
    args = parser.parse_args()
    serve(args.port)
