# ShardPilot — Predictive Database Infrastructure

**Intelligent. Distributed. Adaptive.**

ShardPilot is a distributed database infrastructure platform combining a **Go query router & live migration coordinator**, **resource-capped PostgreSQL 16 shards**, a **Python/gRPC Predictive Adaptive Sharding (PAS) ML engine**, and a **Next.js observability & control console**.

<details>
<summary>Control Console Preview (Next.js Observability Dashboard)</summary>

<img src="docs/console-preview.png" alt="ShardPilot Control Console" width="720" />

</details>

---

## Architecture

- **Data & Control Plane (Go):**
  - `cmd/router` / `internal/router`: Thread-safe query proxy (`Static`, `Consistent Hash`, `Reactive`, `PAS`) with synchronous dual-write support, Prometheus `/metrics`, and REST APIs (`/api/health`, `/api/topology`, `/api/strategy`).
  - `cmd/coordinator` / `internal/migration`: Zero-downtime migration state machine (`PLANNED -> BACKFILL -> DUAL_WRITE -> VERIFY -> CUTOVER -> CLEANUP`) with monotonic fencing tokens and advisory leases.
  - `cmd/loadgen`: Deterministic seeded workload generator (`uniform`, `zipfian`, `diurnal`, `flash-crowd`).
- **Predictive Adaptive Sharding (`ml/`):**
  - `ml/forecaster`: Sliding-window lag/rolling/slope feature extraction + gradient-boosted load forecasting.
  - `ml/optimizer`: Cost-aware placement optimizer with hysteresis and per-range cooldowns, plus Reactive & Oracle baselines.
  - `ml/server.py`: gRPC server implementing `shardpilot.v1.PredictorService/RecommendPlan`.
- **Control Console (`web/`):**
  - Next.js + TypeScript + Tailwind dark-navy infrastructure dashboard featuring live shard topology, strategy comparison curves, key-range heatmaps, and migration state machine pills.

---

## Quickstart

### 1. Run Chaos & Migration Tests (Go)
```bash
go test -v -race ./chaos/...
```

### 2. Run Python PAS Tests & Reproducible Benchmarks
```bash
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

### 4. Optional: Resource-Capped PostgreSQL 16 + Prometheus + Grafana
```bash
docker compose -f deploy/docker-compose.yml up -d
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

*See `benchmarks/run_benchmarks.py`, `benchmarks/plot_results.py`, and `docs/adr/` for methodology and architecture decisions.*

---

## Gated Ops Copilot & In-Process Go Predictor

```bash
# Run 16-scenario Gated Ops Copilot evaluation
python3 copilot/eval_suite.py

# Export local weights for sub-millisecond Go inference
python3 ml/forecaster/export_weights.py
```
