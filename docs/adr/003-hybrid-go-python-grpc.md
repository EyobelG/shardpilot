# ADR-003: Hybrid Go Data/Control Plane + Python ML Forecasting Service over gRPC

## Status
Accepted

## Context
The query router and migration coordinator require low-latency concurrency, predictable memory, and zero GC pauses on the hot data path, while the predictive forecaster leverages Python's ML ecosystem (`scikit-learn` / `LightGBM` / `numpy`).

## Decision
- **Go (`cmd/router`, `cmd/coordinator`, `cmd/loadgen`):** Owns the hot request path, routing table, Prometheus `/metrics`, and migration state machine.
- **Python (`ml/server.py`):** Runs out-of-band as a gRPC service (`shardpilot.v1.PredictorService/RecommendPlan` defined in `proto/shardpilot.proto`).
- If the Python ML service is unavailable, the Go router continues serving traffic uninterrupted.
