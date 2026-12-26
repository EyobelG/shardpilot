"""
ShardPilot Cost-Aware Placement Optimizer & Baselines
Minimizes: Objective = LoadImbalance(predicted) + lambda * MigrationCost(bytes, write_rate)
Enforces hysteresis and per-range cooldown windows to prevent thrashing.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional
import time


@dataclass
class RangeLoad:
    range_id: str
    qps: float
    write_qps: float
    estimated_bytes: int


@dataclass
class ShardState:
    shard_id: str
    current_qps: float
    predicted_qps: float
    cpu_utilization: float
    confidence: float
    hot_ranges: List[RangeLoad] = field(default_factory=list)


@dataclass
class PlannedMove:
    range_id: str
    source_shard: str
    target_shard: str
    predicted_imbalance_reduction: float
    confidence_score: float
    estimated_bytes: int
    rationale: str


def imbalance_ratio(qps_by_shard: Dict[str, float]) -> float:
    if not qps_by_shard:
        return 1.0
    vals = list(qps_by_shard.values())
    mean_v = sum(vals) / len(vals)
    if mean_v <= 1e-6:
        return 1.0
    return max(vals) / mean_v


class CostAwareOptimizer:
    """
    PAS Optimizer with cost penalty, hysteresis threshold, and cooldown windows.
    """

    def __init__(
        self,
        lambda_cost: float = 0.08,
        hysteresis_min_gain: float = 0.12,
        cooldown_seconds: float = 20.0,
        min_confidence: float = 0.55,
    ) -> None:
        self.lambda_cost = lambda_cost
        self.hysteresis_min_gain = hysteresis_min_gain
        self.cooldown_seconds = cooldown_seconds
        self.min_confidence = min_confidence
        self.cooldowns: Dict[str, float] = {}

    def plan(
        self,
        shards: List[ShardState],
        budget_bytes: int,
        now_ts: Optional[float] = None,
    ) -> List[PlannedMove]:
        if len(shards) < 2:
            return []
        now = now_ts if now_ts is not None else time.time()

        # Projected QPS per shard after planned moves
        proj_qps: Dict[str, float] = {s.shard_id: s.predicted_qps for s in shards}
        cur_imbalance = imbalance_ratio(proj_qps)

        # Sort shards by predicted QPS descending
        sorted_shards = sorted(shards, key=lambda s: s.predicted_qps, reverse=True)
        hottest = sorted_shards[0]
        coolest = sorted_shards[-1]

        if hottest.confidence < self.min_confidence:
            return []

        remaining_budget = budget_bytes if budget_bytes > 0 else 64 * 1024 * 1024
        moves: List[PlannedMove] = []

        # Consider hot ranges on the hottest shard
        candidate_ranges = sorted(hottest.hot_ranges, key=lambda r: r.qps, reverse=True)
        for rng in candidate_ranges:
            if rng.qps <= 1.0:
                continue
            if rng.estimated_bytes > remaining_budget:
                continue
            if self.cooldowns.get(rng.range_id, 0.0) > now:
                continue

            # Simulate moving rng from hottest -> coolest
            sim_qps = dict(proj_qps)
            sim_qps[hottest.shard_id] = max(0.0, sim_qps[hottest.shard_id] - rng.qps)
            sim_qps[coolest.shard_id] += rng.qps
            new_imbalance = imbalance_ratio(sim_qps)

            imbalance_reduction = cur_imbalance - new_imbalance
            # Migration cost combines byte footprint and write-amplification during dual-write
            mb = rng.estimated_bytes / (1024.0 * 1024.0)
            mig_cost = self.lambda_cost * (mb * 0.25 + rng.write_qps * 0.005)
            net_gain = imbalance_reduction - mig_cost

            if net_gain >= self.hysteresis_min_gain:
                moves.append(
                    PlannedMove(
                        range_id=rng.range_id,
                        source_shard=hottest.shard_id,
                        target_shard=coolest.shard_id,
                        predicted_imbalance_reduction=imbalance_reduction,
                        confidence_score=hottest.confidence,
                        estimated_bytes=rng.estimated_bytes,
                        rationale=(
                            f"Predicted imbalance {cur_imbalance:.2f}->{new_imbalance:.2f} "
                            f"(net_gain={net_gain:.3f} >= hysteresis={self.hysteresis_min_gain})"
                        ),
                    )
                )
                proj_qps = sim_qps
                cur_imbalance = new_imbalance
                remaining_budget -= rng.estimated_bytes
                self.cooldowns[rng.range_id] = now + self.cooldown_seconds
                # Re-identify coolest shard for next iteration
                coolest = min(shards, key=lambda s: proj_qps[s.shard_id])
                if len(moves) >= 2:
                    break

        return moves


class ReactiveThresholdPlanner:
    """
    Baseline: triggers only AFTER a shard crosses cpu_threshold (default 0.80).
    No forecasting or hysteresis, which causes lag on spikes and higher thrashing.
    """

    def __init__(self, cpu_threshold: float = 0.80) -> None:
        self.cpu_threshold = cpu_threshold

    def plan(self, shards: List[ShardState], budget_bytes: int) -> List[PlannedMove]:
        if len(shards) < 2:
            return []
        overloaded = [s for s in shards if s.cpu_utilization >= self.cpu_threshold]
        if not overloaded:
            return []

        hottest = max(overloaded, key=lambda s: s.cpu_utilization)
        coolest = min(shards, key=lambda s: s.current_qps)
        if hottest.shard_id == coolest.shard_id or not hottest.hot_ranges:
            return []

        top_range = max(hottest.hot_ranges, key=lambda r: r.qps)
        if budget_bytes > 0 and top_range.estimated_bytes > budget_bytes:
            return []

        return [
            PlannedMove(
                range_id=top_range.range_id,
                source_shard=hottest.shard_id,
                target_shard=coolest.shard_id,
                predicted_imbalance_reduction=0.1,
                confidence_score=1.0,
                estimated_bytes=top_range.estimated_bytes,
                rationale=f"Reactive CPU threshold breached ({hottest.cpu_utilization:.2f} >= {self.cpu_threshold})",
            )
        ]


class OracleUpperBound:
    """
    Hindsight-optimal placement knowing future per-range QPS (greedy LPT / makespan minimization)
    used to compute Regret vs. Oracle.
    """

    @staticmethod
    def optimal_imbalance(range_qps: List[float], num_shards: int) -> float:
        if num_shards <= 0 or not range_qps:
            return 1.0
        loads = [0.0] * num_shards
        for q in sorted(range_qps, reverse=True):
            idx = min(range(num_shards), key=lambda i: loads[i])
            loads[idx] += q
        mean_l = sum(loads) / num_shards
        if mean_l <= 1e-6:
            return 1.0
        return max(loads) / mean_l
