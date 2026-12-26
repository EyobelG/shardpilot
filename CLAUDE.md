# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

ShardPilot: distributed database infra combining a Go query router + live migration coordinator, resource-capped PostgreSQL 16 shards, a Python/gRPC Predictive Adaptive Sharding (PAS) ML engine, and a Next.js control console.

## Commands

```bash
# Go: build, test, race-test everything
go build ./...
go test -v -race ./...
go test -v -race ./chaos/...                  # chaos/migration tests only
go test -v -race ./internal/pas/...           # single package
go test -v -race -run TestZeroLostWritesDuringLiveMigration ./chaos/...  # single test

# Python ML + Ops Copilot
python3 ml/test_pas.py
python3 copilot/eval_suite.py
python3 benchmarks/run_benchmarks.py
python3 ml/forecaster/export_weights.py       # regenerate ml/forecaster/model_weights.json for Go's local predictor

# Web console (in web/)
npm run dev
npm run build
npm run lint

# Local services (3 terminals)
python3 ml/server.py --port 50051
go run ./cmd/router --addr :8080 --strategy pas
cd web && npm run dev

# Resource-capped Postgres + Prometheus + Grafana
docker compose -f deploy/docker-compose.yml up -d
```

CI (`.github/workflows/ci.yml`) runs these three jobs independently: `go test -v -race ./...`, `python3 ml/test_pas.py && python3 copilot/eval_suite.py` (needs `numpy scikit-learn grpcio protobuf`), and `npm ci && npm run build` in `web/`.

## Architecture

**Go data/control plane is the source of truth; Python ML is advisory and optional** (ADR-003). If `ml/server.py` is down, the router keeps serving traffic — PAS strategy falls back to existing routing state, nothing blocks on the gRPC call.

- `internal/routing` (`Table`): the routing table. `StrategyStatic`/`StrategyConsistentHash` compute shard placement statelessly per-key; `StrategyReactive`/`StrategyPAS` read a mutable `ranges map[string]*RangeInfo` that the migration coordinator mutates. Every mutation (`SetDualWrite`, `Cutover`, `RollbackDualWrite`) is a monotonic fencing-token CAS — callers pass `expectedToken` and get `ErrStaleFencingToken` on mismatch.
- `internal/migration` (`Coordinator.Execute`): drives the 6-state live migration machine `PLANNED -> BACKFILL -> DUAL_WRITE -> VERIFY -> CUTOVER -> CLEANUP -> DONE` (or `ROLLED_BACK` on any failure before CUTOVER, with zero lost writes). Key invariants (ADR-001):
  - An advisory lease (`store.AcquireLease`) is held for the whole run to prevent split-brain from a zombie coordinator.
  - Writes during `DUAL_WRITE` use `writeVer = (fencingToken << 32) | writeSeq` so source/target converge deterministically regardless of arrival order.
  - `VERIFY` compares row count + CRC32 checksum between source/target, retrying a few times for in-flight dual-writes, before `CUTOVER` is allowed.
  - Per-range cooldown (`CooldownWindow`) throttles repeated migrations of the same range.
  - `RequestPASPlan` is the Go->Python bridge: serializes `telemetry.Collector` + `routing.Table` state into `pb.ClusterTelemetry` and calls `PredictorService/RecommendPlan` over gRPC.
- `internal/router` (`Proxy`): HTTP entrypoint. `Get`/`Put` call `Table.Route` to resolve primary (+ optional dual-write target) shard, then dual-write `Put`s go to both shards concurrently with the same `writeVer`. Serves `/kv`, `/metrics` (Prometheus), and console JSON APIs (`/api/health`, `/api/topology`, `/api/strategy`, `/api/migrations`).
- `internal/store`: shard abstraction (`ShardStore` interface) with `MemoryShard` (simulated, has `cpu-cap`-bounded CPU utilization) and `PostgresShard` implementations, plus advisory leases.
- `internal/pas` (`LocalPredictor`): loads `ml/forecaster/model_weights.json` (a linear surrogate exported from the Python model via `export_weights.py`) for sub-millisecond in-process Go inference, avoiding a gRPC round-trip on the hot path.
- `ml/forecaster`: sliding-window lag/rolling/slope feature extraction + gradient-boosted forecasting (Python/sklearn training side; weights get exported for Go).
- `ml/optimizer`: cost-aware placement optimizer (ADR-002) minimizing `LoadImbalance(predicted) + lambda * MigrationCost(bytes, write_rate)`, gated by hysteresis (`hysteresis_min_gain = 0.12`) and per-range cooldown (`cooldown_seconds = 20.0`) to avoid thrashing on noisy spikes. Also implements Reactive and Oracle baselines for comparison.
- `ml/server.py`: gRPC server (`shardpilot.v1.PredictorService/RecommendPlan`, schema in `proto/shardpilot.proto`) wiring forecaster + optimizer together; regenerate Go/Python stubs from the `.proto` if the schema changes.
- `copilot/` (`OpsCopilot`, `agent.py`): a gated ops agent that proposes/evaluates actions; `eval_suite.py` runs a fixed 16-scenario eval harness against it.
- `cmd/router`, `cmd/coordinator`, `cmd/loadgen`: Go binaries. `loadgen` drives deterministic seeded workloads (`uniform`, `zipfian`, `diurnal`, `flash-crowd`) either against a live router over HTTP (`-target`) or an embedded in-process cluster.
- `web/`: Next.js + TypeScript + Tailwind dashboard reading the router's `/api/*` JSON endpoints — `TopologyGraph`/`ShardNode` (live shard state), `StrategyComparisonChart` (benchmark curves), `MigrationPill` (state machine visualization).
- `chaos/chaos_test.go`: the trust boundary for migration correctness — exercises target-shard crash mid-backfill, coordinator restart mid-cutover, and zero-lost-writes guarantees. Changes to `internal/migration` or `internal/routing` fencing logic should be checked against these.
- `docs/adr/`: the three architecture decisions above, in full (fencing/dual-write, cost-aware hysteresis, hybrid Go/Python split) — read before changing routing, migration, or the optimizer's gating thresholds.
- `benchmarks/run_benchmarks.py` + `plot_results.py`: reproduce the Static/ConsistentHash/Reactive/PAS comparison (p99 latency, imbalance, regret vs. oracle, migration volume, false positives) that the README table reports.
