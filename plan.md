# ShardPilot — Predictive Database Infrastructure

**Tagline:** Intelligent. Distributed. Adaptive.  
**Category:** Distributed Systems, Cloud Infrastructure, & ML Systems Research  
**Target Roles:** Software Engineering (Backend/Infra), Cloud Engineering, ML Infrastructure, AI Engineering

---

## 1. Executive Summary & Architecture Type

**Is ShardPilot a web app?**  
No—and yes. ShardPilot is a **distributed database infrastructure platform** (a Go control/data plane + Python ML forecasting engine + containerized PostgreSQL shards) that includes a **Next.js web-based observability & control console** (similar to AWS RDS Performance Insights, CockroachDB DB Console, or Datadog).

* **Core Engine (80% of engineering value):** Go query router, live shard migration coordinator, real PostgreSQL shard containers with cgroup resource limits, and a Python/gRPC predictive forecasting & optimization service.
* **Web Console (20% of engineering value):** A Next.js + TypeScript dashboard that connects to the Go control plane and Prometheus to visualize shard topology, live heatmaps, p99 latency during migrations, and strategy comparisons.

---

## 2. System Architecture

```text
                       [ Workload Generator (YCSB / Zipfian / Flash-Crowd) ]
                                                |
                                                v
                       +---------------------------------------------------+
                       |      Go Query Router & Proxy (OpenTelemetry)      |
                       +---------------------------------------------------+
                         /                      |                        \
                        v                       v                         v
            +--------------------+   +--------------------+   +--------------------+
            | Postgres Shard 0   |   | Postgres Shard 1   |   | Postgres Shard 2   |
            | (Docker: 0.5 CPU)  |   | (Docker: 0.5 CPU)  |   | (Docker: 0.5 CPU)  |
            +--------------------+   +--------------------+   +--------------------+
                        \                       |                        /
                         v                      v                       v
                       +---------------------------------------------------+
                       |        Prometheus + OpenTelemetry Collector       |
                       +---------------------------------------------------+
                                                |
                        +-----------------------+-----------------------+
                        |                                               |
                        v                                               v
         +-----------------------------+                 +-----------------------------+
         |  Python PAS Engine (gRPC)   | <-------------> | Go Rebalancing Coordinator  |
         |  1. Forecaster (LightGBM)   |   Protobuf      | - Fencing Tokens / Leases   |
         |  2. Cost-Aware Optimizer    |                 | - Dual-Write State Machine  |
         +-----------------------------+                 +-----------------------------+
                                                                        |
                                                                        v
                                                         +-----------------------------+
                                                         | Next.js Control Console UI  |
                                                         | (Topology, Heatmaps, Diffs) |
                                                         +-----------------------------+
```

---

## 3. Core Engineering Modules

### 3.1 Real Containerized Data Plane
* Run 3-6 **PostgreSQL 16** containers via Docker Compose with strict `cpus` (e.g., `0.5`) and `mem_limit` (e.g., `512m`) constraints.
* **Why:** Real resource contention guarantees that skewed workloads produce authentic CPU saturation and p99 tail-latency cliffs—not synthetic numbers.

### 3.2 Workload Simulator (Go)
* Generates realistic, reproducible traffic with deterministic random seeds:
  * **Uniform:** Baseline sanity check.
  * **Zipfian (alpha = 0.99, 1.2):** Classic hot-key skew.
  * **Diurnal Wave:** Predictable sinusoidal load shifts across key ranges.
  * **Flash Crowd / Celebrity Spike:** Sudden 10x surge on a narrow key range.
* Exports per-request latency (p50, p95, p99), throughput (QPS), and error rates.

### 3.3 Live Migration Coordinator (Go)
* Implements a zero-downtime migration state machine:
  1. **PLANNED:** Optimizer proposes range/key move; coordinator verifies migration budget & cooldown.
  2. **BACKFILL:** Stream historical rows from source shard to target shard in bounded batches (rate-limited to protect p99).
  3. **DUAL_WRITE:** Router writes mutations to both source and target shards.
  4. **VERIFY:** Row-count + checksum verification between source and target.
  5. **CUTOVER:** Atomic routing table update with **fencing tokens / Postgres advisory leases** to prevent split-brain.
  6. **CLEANUP / ROLLBACK:** Delete old range on success, or abort cleanly on failure with zero lost writes.

### 3.4 Predictive Adaptive Sharding (PAS) — Python / gRPC
Split into two cleanly decoupled components:
1. **Forecaster (`ml/forecaster/`):**
   * Consumes sliding windows of per-shard QPS, CPU utilization, lock wait time, and key-range heat.
   * Trains a **LightGBM** (or temporal Ridge/XGBoost) model on lag and rolling-window features to predict load t+5m to t+15m ahead.
   * *Bonus ML Infra option:* Export trained model to **ONNX** for sub-millisecond inference directly inside Go.
2. **Cost-Aware Optimizer (`ml/optimizer/`):**
   * Minimizes: `Objective = LoadImbalance(predicted) + lambda * MigrationCost(bytes, write_rate)`
   * Enforces **hysteresis** and **per-shard cooldown windows** to prevent oscillation/thrashing on noisy spikes.

### 3.5 Baselines for Research Evaluation
Every claim about PAS must be benchmarked against:
1. **Static Range/Hash Partitioning** (no rebalancing).
2. **Consistent Hashing with Virtual Nodes** (reduces movement on topology change, but blind to hot keys).
3. **Reactive Threshold Rebalancing** (triggers only *after* a shard crosses 80% CPU/QPS—lags behind spikes).
4. **Oracle Upper Bound** (hindsight-optimal placement knowing future traffic) to measure **regret**.

### 3.6 Observability & Chaos Testing
* **Prometheus:** Scrapes Go router, coordinator, and Postgres exporter (`qps`, `p50/p95/p99`, `shard_cpu`, `migration_bytes_sec`, `false_positive_migrations`).
* **OpenTelemetry:** Distributed traces across `Router -> Shard` and `Coordinator -> Python gRPC`.
* **Chaos Suite:** Automated tests that:
  * Kill a target shard container mid-backfill.
  * Inject 200ms network latency via Toxiproxy during dual-write.
  * Restart the coordinator mid-cutover and verify lease recovery + zero lost writes.

### 3.7 Optional AI Engineer Extension: Gated Ops Copilot
* Read-only LLM agent with structured tool-calling (`get_cluster_health`, `explain_migration`, `query_prometheus_range`, `simulate_what_if`).
* Includes a lightweight **automated evaluation suite** (15-20 golden incident scenarios) measuring tool-call accuracy and faithfulness.

---

## 4. Go <-> Python gRPC Contract (`proto/shardpilot.proto`)

```protobuf
syntax = "proto3";
package shardpilot.v1;

service PredictorService {
  rpc RecommendPlan (ClusterTelemetry) returns (MigrationPlan);
}

message ShardMetrics {
  string shard_id = 1;
  double qps = 2;
  double p99_latency_ms = 3;
  double cpu_utilization = 4;
  repeated KeyRangeHeat hot_ranges = 5;
}

message KeyRangeHeat {
  string range_id = 1;
  double qps = 2;
  int64 estimated_bytes = 3;
}

message ClusterTelemetry {
  int64 timestamp_unix = 1;
  repeated ShardMetrics shards = 2;
  int64 migration_budget_bytes = 3;
}

message MigrationAction {
  string range_id = 1;
  string source_shard = 2;
  string target_shard = 3;
  double predicted_imbalance_reduction = 4;
  double confidence_score = 5;
}

message MigrationPlan {
  string plan_id = 1;
  repeated MigrationAction actions = 2;
  string rationale = 3;
}
```

---

## 5. Repository Structure

```text
shardpilot/
├── cmd/
│   ├── router/          # Go query proxy & routing table
│   ├── coordinator/     # Go rebalancing state machine & leases
│   └── loadgen/         # Reproducible Zipfian/diurnal/flash-crowd simulator
├── internal/
│   ├── routing/         # Static, consistent hash, range map
│   ├── migration/       # Backfill, dual-write, verify, cutover, rollback
│   ├── telemetry/       # Prometheus + OpenTelemetry instrumentation
│   └── store/           # Postgres metadata & shard connection pools
├── proto/               # Protobuf definitions + generated Go/Python stubs
├── ml/
│   ├── forecaster/      # LightGBM training, feature engineering, ONNX export
│   ├── optimizer/       # Cost-aware placement + hysteresis
│   └── server.py        # gRPC inference server
├── web/                 # Next.js + TypeScript + Tailwind Control Console
├── benchmarks/          # Reproducible experiment scripts + matplotlib plots
├── chaos/               # Failure injection tests (Toxiproxy / container kill)
├── deploy/              # docker-compose.yml, Prometheus, Grafana configs
└── docs/                # Architecture ADRs + Technical Research Report
```

---

## 6. Phased Build Roadmap (Build Incrementally)

| Phase | Focus | Exit Criteria (Definition of Done) |
| :--- | :--- | :--- |
| **Phase 1** | **Contracts & Data Plane** | `docker-compose` spins up 3 resource-capped Postgres shards + metadata DB; Go router proxies reads/writes with Prometheus metrics. |
| **Phase 2** | **Workload & Baselines** | `loadgen` reproduces Zipfian, diurnal, and flash-crowd traffic; Static & Consistent Hashing baselines produce p99 latency CSVs. |
| **Phase 3** | **Live Migration Engine** | Go coordinator executes Backfill -> Dual-Write -> Verify -> Cutover with fencing tokens; chaos test passes with 0 lost writes. |
| **Phase 4** | **PAS ML Engine (Python)** | gRPC service forecasts load + outputs cost-aware plans; benchmark shows PAS beats Reactive on p99 during spikes with low thrashing. |
| **Phase 5** | **Next.js Control Console** | Dark-navy AWS/Azure-style dashboard displays live topology, shard heatmaps, migration timeline, and strategy comparison charts. |
| **Phase 6** | **Report & Portfolio Polish** | Reproducible benchmark plots in `README.md`, 3-4 Architecture Decision Records (ADRs), and a 2-minute demo video. |

---

## 7. Benchmark Metrics to Publish in README

1. **p99 Latency Over Time (During Active Migration):** Static vs. Consistent Hash vs. Reactive vs. PAS.
2. **Load Imbalance Ratio (max / mean QPS)** across shards under Zipfian alpha = 1.2.
3. **Migration Volume (MB moved) & False-Positive Rate** (proving hysteresis prevents thrashing).
4. **Forecasting Error (MAE/RMSE)** and **Regret vs. Oracle**.
