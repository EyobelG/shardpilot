"""
ShardPilot Gated Read-Only Ops Copilot
Provides structured tool-calling over cluster health, migration explanations,
Prometheus range queries, and what-if placement simulations.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Tuple


@dataclass
class ToolCall:
    name: str
    args: Dict[str, Any]
    result: Dict[str, Any]


class OpsCopilot:
    """Read-only gated Ops Copilot with deterministic tool dispatch."""

    ALLOWED_TOOLS = {
        "get_cluster_health",
        "explain_migration",
        "query_prometheus_range",
        "simulate_what_if",
    }

    def __init__(self, cluster_state: Dict[str, Any] | None = None) -> None:
        self.state = cluster_state or {
            "strategy": "pas",
            "health_pct": 98.7,
            "qps": 665.0,
            "p99_ms": 4.1,
            "imbalance_ratio": 1.09,
            "shards": {
                "shard-0": {"qps": 242.0, "cpu": 0.48, "p99_ms": 4.1},
                "shard-1": {"qps": 218.0, "cpu": 0.44, "p99_ms": 3.6},
                "shard-2": {"qps": 205.0, "cpu": 0.41, "p99_ms": 3.4},
            },
            "migrations": {
                "mig-0012": {
                    "range_id": "r00",
                    "source": "shard-0",
                    "target": "shard-1",
                    "state": "DONE",
                    "fencing_token": 42,
                    "rationale": "Predicted imbalance 1.78->1.12 (net_gain=0.54 >= hysteresis=0.12)",
                }
            },
        }
        self.tools: Dict[str, Callable[..., Dict[str, Any]]] = {
            "get_cluster_health": self.get_cluster_health,
            "explain_migration": self.explain_migration,
            "query_prometheus_range": self.query_prometheus_range,
            "simulate_what_if": self.simulate_what_if,
        }

    def get_cluster_health(self) -> Dict[str, Any]:
        return {
            "strategy": self.state["strategy"],
            "health_pct": self.state["health_pct"],
            "qps": self.state["qps"],
            "p99_ms": self.state["p99_ms"],
            "imbalance_ratio": self.state["imbalance_ratio"],
            "shards": self.state["shards"],
        }

    def explain_migration(self, migration_id: str = "mig-0012") -> Dict[str, Any]:
        mig = self.state["migrations"].get(migration_id)
        if not mig:
            return {"error": f"migration {migration_id} not found"}
        return {"migration_id": migration_id, **mig}

    def query_prometheus_range(self, metric: str = "shardpilot_latency_ms", window: str = "5m") -> Dict[str, Any]:
        return {
            "metric": metric,
            "window": window,
            "latest": self.state["p99_ms"] if "latency" in metric else self.state["qps"],
        }

    def simulate_what_if(self, range_id: str = "r00", target_shard: str = "shard-1", range_qps: float = 120.0) -> Dict[str, Any]:
        shards = dict(self.state["shards"])
        if target_shard not in shards:
            return {"error": f"unknown target_shard {target_shard}"}
        new_qps = {k: v["qps"] for k, v in shards.items()}
        hottest = max(new_qps, key=lambda k: new_qps[k])
        new_qps[hottest] = max(0.0, new_qps[hottest] - range_qps)
        new_qps[target_shard] += range_qps
        mean_q = sum(new_qps.values()) / len(new_qps)
        new_imb = max(new_qps.values()) / max(1.0, mean_q)
        return {
            "range_id": range_id,
            "from": hottest,
            "to": target_shard,
            "projected_imbalance": round(new_imb, 3),
        }

    def route_query(self, prompt: str) -> Tuple[str, List[ToolCall]]:
        """Select read-only tool(s), execute them, and return a grounded answer."""
        q = prompt.lower()
        calls: List[ToolCall] = []

        if "simulate" in q or "what if" in q or "what-if" in q or "move" in q:
            target = "shard-2" if "shard-2" in q else "shard-1"
            res = self.simulate_what_if(range_id="r00", target_shard=target)
            calls.append(ToolCall("simulate_what_if", {"range_id": "r00", "target_shard": target}, res))
            ans = f"What-if simulation: moving r00 from {res.get('from')} to {target} has projected imbalance {res.get('projected_imbalance')}x."
            return ans, calls

        if "migration" in q or "mig-" in q or "cutover" in q or "fencing" in q:
            res = self.explain_migration("mig-0012")
            calls.append(ToolCall("explain_migration", {"migration_id": "mig-0012"}, res))
            ans = f"Migration mig-0012 ({res.get('range_id')}: {res.get('source')} -> {res.get('target')}) is {res.get('state')} with fencing token #{res.get('fencing_token')}."
            return ans, calls

        if "prometheus" in q or "metric" in q or "p99" in q or "latency" in q or "trend" in q:
            metric = "shardpilot_latency_ms" if ("latency" in q or "p99" in q) else "shardpilot_qps"
            res = self.query_prometheus_range(metric=metric, window="5m")
            calls.append(ToolCall("query_prometheus_range", {"metric": metric, "window": "5m"}, res))
            ans = f"Prometheus {metric} (5m): latest value is {res['latest']}."
            return ans, calls

        # Default: cluster health
        res = self.get_cluster_health()
        calls.append(ToolCall("get_cluster_health", {}, res))
        ans = f"Cluster health is {res['health_pct']}% ({res['strategy']}), QPS={res['qps']}, p99={res['p99_ms']}ms, imbalance={res['imbalance_ratio']}x."
        return ans, calls
