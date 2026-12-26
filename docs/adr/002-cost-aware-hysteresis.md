# ADR-002: Cost-Aware Placement Optimization with Hysteresis & Cooldowns

## Status
Accepted

## Context
Reactive threshold-based sharding (e.g., migrating whenever CPU > 80%) suffers from two flaws:
1. **Latency lag:** Migration starts *after* tail-latency saturation has already occurred.
2. **Thrashing / oscillation:** Noisy transient spikes trigger unnecessary multi-megabyte data movement.

## Decision
`ml/optimizer/optimizer.py` minimizes:
`Objective = LoadImbalance(predicted) + lambda * MigrationCost(bytes, write_rate)`
and enforces:
- **Hysteresis (`hysteresis_min_gain = 0.12`):** Only migrate if net predicted imbalance reduction minus migration cost exceeds the threshold.
- **Per-range cooldown (`cooldown_seconds = 20.0`):** Suppresses repeated moves of the same range.

## Consequences
In `benchmarks/run_benchmarks.py`, PAS reduces migration volume by **9x** compared to Reactive (`2.0 MB` vs `18.0 MB`) with **0 false-positive migrations**.
