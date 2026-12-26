# ShardPilot

```
 ____  _                     _ ____  _ _       _
/ ___|| |__   __ _ _ __ __| |  _ \(_) | ___ | |_
\___ \| '_ \ / _` | '__/ _` | |_) | | |/ _ \| __|
 ___) | | | | (_| | | | (_| |  __/| | | (_) | |_
|____/|_| |_|\__,_|_|  \__,_|_|   |_|_|\___/ \__|
```

**Predictive Database Infrastructure — Intelligent. Distributed. Adaptive.**

ShardPilot is a distributed database infrastructure platform combining a **Go query router & live migration coordinator**, **resource-capped PostgreSQL 16 shards**, a **Python/gRPC Predictive Adaptive Sharding (PAS) ML engine**, and a **Next.js observability & control console**.

<details>
<summary>Control Console Preview (Next.js Observability Dashboard)</summary>

<img src="docs/console-preview.png" alt="ShardPilot Control Console" width="720" />

</details>

---

## Highlights

* **Live Migration Coordinator**: zero-downtime `PLANNED -> BACKFILL -> DUAL_WRITE -> VERIFY -> CUTOVER -> CLEANUP` state machine, guarded by monotonic fencing tokens and advisory leases — verified with zero lost writes under target-shard crash, injected network latency, and coordinator-restart-mid-cutover chaos tests.
* **Predictive Adaptive Sharding (PAS)**: a Python/gRPC forecaster + cost-aware placement optimizer that migrates *before* tail-latency saturation, gated by hysteresis and per-range cooldowns to avoid thrashing on noisy spikes.
* **Four routing strategies, benchmarked head-to-head**: Static partitioning, Consistent Hashing, Reactive (80% CPU threshold), and PAS — against an Oracle (hindsight-optimal) upper bound for regret measurement.
* **Real resource contention**: PostgreSQL 16 shards run under real `cpus`/`mem_limit` cgroup caps (Docker Compose), so skewed workloads produce authentic CPU saturation and p99 tail-latency cliffs, not synthetic numbers.
* **Control Console**: a Next.js + TypeScript dashboard polling the router's live `/api/*` endpoints — shard topology, key-range heatmap, strategy comparison chart, and a migration trigger wired to the real coordinator.
* **Gated Ops Copilot**: a read-only, tool-calling LLM agent (`get_cluster_health`, `explain_migration`, `query_prometheus_range`, `simulate_what_if`) with a 16-scenario automated eval suite.

---

## Architecture Overview

```mermaid
flowchart LR
    LG["loadgen<br/>(uniform / zipfian / diurnal / flash-crowd)"] -->|HTTP| Proxy

    subgraph Router["Go Query Router (:8080)"]
        Proxy["Proxy<br/>/kv, /metrics, /api/*"]
        Table["routing.Table<br/>static | consistent-hash | reactive | PAS"]
        Coord["migration.Coordinator<br/>fencing tokens + advisory leases"]
        Tel["telemetry.Collector<br/>Prometheus + OTel-style spans"]
        Proxy --> Table
        Proxy --> Coord
        Proxy --> Tel
    end

    Router -->|Get / Put| S0[("shard-0<br/>PostgreSQL 16, 0.5 vCPU cap")]
    Router -->|Get / Put| S1[("shard-1<br/>PostgreSQL 16, 0.5 vCPU cap")]
    Router -->|Get / Put| S2[("shard-2<br/>PostgreSQL 16, 0.5 vCPU cap")]

    Coord <-->|gRPC RecommendPlan| PAS["Python PAS Service (:50051)<br/>forecaster + cost-aware optimizer"]

    Tel -->|scrape /metrics| Prom[Prometheus]
    Prom --> Grafana[Grafana]

    Proxy -->|"/api/health /api/topology<br/>/api/migrations"| Web["Next.js Control Console (:3000)"]
```

- **Data & Control Plane (Go):**
  - `cmd/router` / `internal/router`: thread-safe query proxy with synchronous dual-write support, an embedded migration coordinator, Prometheus `/metrics`, and REST APIs (`/api/health`, `/api/topology`, `/api/strategy`, `/api/migrations`, `/api/migrations/trigger`).
  - `cmd/coordinator` / `internal/migration`: zero-downtime migration state machine, consulting the Python PAS service on an interval for cost-aware rebalance plans.
  - `cmd/loadgen`: deterministic seeded workload generator (`uniform`, `zipfian`, `diurnal`, `flash-crowd`).
- **Predictive Adaptive Sharding (`ml/`):**
  - `ml/forecaster`: sliding-window lag/rolling/slope feature extraction + gradient-boosted load forecasting.
  - `ml/optimizer`: cost-aware placement optimizer with hysteresis and per-range cooldowns, plus Reactive & Oracle baselines.
  - `ml/server.py`: gRPC server implementing `shardpilot.v1.PredictorService/RecommendPlan`.
- **Control Console (`web/`):**
  - Next.js + TypeScript + Tailwind dark-navy infrastructure dashboard with live shard topology, strategy comparison curves, key-range heatmaps, and a real migration trigger form.

---

## Repository Structure

```
shardpilot/
├── cmd/
│   ├── router/          Go query proxy, routing table, embedded migration coordinator
│   ├── coordinator/      Standalone PAS-driven rebalancing loop
│   └── loadgen/          Reproducible Zipfian / diurnal / flash-crowd workload simulator
├── internal/
│   ├── routing/          Static, consistent-hash, and dynamic range-map routing table
│   ├── migration/        Backfill, dual-write, verify, cutover, rollback state machine
│   ├── router/            HTTP proxy, KV API, console JSON APIs
│   ├── store/             Shard abstraction: in-memory + PostgreSQL implementations, leases
│   ├── telemetry/         Prometheus metrics + lightweight trace spans
│   └── pas/               Sub-millisecond in-process Go load forecaster (exported weights)
├── proto/                 Protobuf definitions + generated Go/Python stubs
├── ml/
│   ├── forecaster/        Feature engineering, gradient-boosted training, weight export
│   ├── optimizer/         Cost-aware placement optimizer + hysteresis
│   └── server.py          gRPC inference server
├── copilot/               Gated Ops Copilot agent + evaluation suite
├── web/                   Next.js + TypeScript + Tailwind Control Console
├── benchmarks/            Reproducible experiment scripts + matplotlib plots
├── chaos/                 Failure-injection tests (crash, latency, coordinator restart)
├── deploy/                docker-compose.yml, Prometheus, Grafana, Toxiproxy configs
└── docs/adr/              Architecture Decision Records
```

---

## Quickstart

### 1. Run Chaos & Migration Tests (Go)
```bash
go test -v -race ./chaos/...
```

### 2. Run Python PAS Tests & Reproducible Benchmarks
```bash
pip install -r requirements.txt
python3 ml/test_pas.py
python3 benchmarks/run_benchmarks.py
```

### 3. Start Services Locally
```bash
# Terminal 1: Python PAS gRPC Server (:50051)
python3 ml/server.py --port 50051

# Terminal 2: Go Query Router (:8080)
go run ./cmd/router --addr :8080 --strategy pas

# Terminal 3: Next.js Control Console (:3000)
cd web && npm run dev
```

### 4. Optional: Resource-Capped PostgreSQL 16 + Prometheus + Grafana + Toxiproxy
```bash
docker compose -f deploy/docker-compose.yml up -d
```

---

## Verification

```bash
go build ./...
go test -v -race ./...          # chaos suite + local predictor, all packages
python3 ml/test_pas.py          # forecaster + optimizer unit tests
python3 copilot/eval_suite.py   # 16-scenario Ops Copilot eval
cd web && npm run build         # Next.js type-check + production build
```

---

## Benchmark Summary (Flash-Crowd + Zipfian alpha=1.15)

| Strategy | Mean p99 (ms) | Mean Imbalance | Regret vs Oracle | Migration Volume | False Positives |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Static** | 34.23 | 2.282 | 1.048 | 0.0 MB | 0 |
| **Consistent Hash** | 14.31 | 1.599 | 0.366 | 0.0 MB | 0 |
| **Reactive (80% CPU)** | 14.73 | 1.557 | 0.324 | 18.0 MB | 1 |
| **PAS (Ours)** | **15.09** | **1.543** | **0.310** | **2.0 MB** | **0** |

<details>
<summary>Benchmark Plots (p99 Latency, Imbalance &amp; Regret, Migration Overhead)</summary>

<p align="center">
  <img src="benchmarks/plots/p99_latency.png" alt="p99 Latency Over Time" width="560" />
</p>
<p align="center">
  <img src="benchmarks/plots/imbalance_and_regret.png" alt="Load Imbalance &amp; Regret vs Oracle" width="420" />
  <img src="benchmarks/plots/migration_volume_fp.png" alt="Migration Volume &amp; False Positives" width="420" />
</p>

</details>

*Reproduce with `benchmarks/run_benchmarks.py` and `benchmarks/plot_results.py`.*

---

## Gated Ops Copilot & In-Process Go Predictor

```bash
# Run 16-scenario Gated Ops Copilot evaluation
python3 copilot/eval_suite.py

# Export local weights for sub-millisecond Go inference
python3 ml/forecaster/export_weights.py
```

---

## Technical Specifications

Architecture decisions, with context and consequences:

* [ADR-001: Zero-Downtime Live Migration with Dual-Write and Fencing Tokens](docs/adr/001-fencing-tokens-dual-write.md)
* [ADR-002: Cost-Aware Placement Optimization with Hysteresis & Cooldowns](docs/adr/002-cost-aware-hysteresis.md)
* [ADR-003: Hybrid Go Data/Control Plane + Python ML Forecasting Service over gRPC](docs/adr/003-hybrid-go-python-grpc.md)
