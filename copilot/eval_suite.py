"""
Automated Evaluation Suite for the ShardPilot Gated Ops Copilot.
Measures tool-call accuracy and faithfulness across 16 golden incident scenarios.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from agent import OpsCopilot


SCENARIOS = [
    ("What is the current cluster health?", "get_cluster_health", "98.7%"),
    ("Is any shard currently overloaded?", "get_cluster_health", "imbalance="),
    ("Which routing strategy is active right now?", "get_cluster_health", "pas"),
    ("Show overall QPS and health percentage.", "get_cluster_health", "QPS="),
    ("Why did migration mig-0012 happen?", "explain_migration", "mig-0012"),
    ("What fencing token was used for the cutover?", "explain_migration", "#42"),
    ("Did mig-0012 complete successfully?", "explain_migration", "DONE"),
    ("Which shards were involved in mig-0012?", "explain_migration", "shard-0 -> shard-1"),
    ("Query Prometheus for p99 latency over the last 5m.", "query_prometheus_range", "shardpilot_latency_ms"),
    ("Check the Prometheus latency trend.", "query_prometheus_range", "4.1"),
    ("What is the Prometheus QPS metric?", "query_prometheus_range", "shardpilot_qps"),
    ("Inspect p99 tail latency from Prometheus.", "query_prometheus_range", "4.1"),
    ("Simulate moving r00 to shard-1.", "simulate_what_if", "shard-1"),
    ("What if we move r00 to shard-2?", "simulate_what_if", "shard-2"),
    ("Run a what-if placement check on shard-1.", "simulate_what_if", "projected"),
    ("Simulate offloading hot range r00 to shard-2.", "simulate_what_if", "shard-2"),
]


def main() -> None:
    copilot = OpsCopilot()
    tool_hits = 0
    faithful_hits = 0

    for prompt, expected_tool, expected_substr in SCENARIOS:
        ans, calls = copilot.route_query(prompt)
        called_tool = calls[0].name if calls else ""
        if called_tool == expected_tool:
            tool_hits += 1
        if expected_substr in ans:
            faithful_hits += 1

    n = len(SCENARIOS)
    tool_acc = tool_hits / n * 100.0
    faith_acc = faithful_hits / n * 100.0
    print(f"Ops Copilot Eval ({n} scenarios): tool_accuracy={tool_acc:.1f}% ({tool_hits}/{n}), faithfulness={faith_acc:.1f}% ({faithful_hits}/{n})")
    assert tool_hits == n and faithful_hits == n, "Copilot evaluation did not pass 100%"


if __name__ == "__main__":
    main()
