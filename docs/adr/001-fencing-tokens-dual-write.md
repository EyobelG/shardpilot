# ADR-001: Zero-Downtime Live Migration with Dual-Write and Fencing Tokens

## Status
Accepted

## Context
Moving hot key ranges between PostgreSQL shards under active read/write traffic risks two classic distributed-systems failure modes:
1. **Lost writes** during backfill if mutations occur after a row is scanned.
2. **Split-brain cutover** if a stalled coordinator ("zombie" process) resumes after a lease timeout and mutates the routing table.

## Decision
The Go Rebalancing Coordinator implements a 6-state machine (`PLANNED -> BACKFILL -> DUAL_WRITE -> VERIFY -> CUTOVER -> CLEANUP/DONE`) backed by monotonic **fencing tokens** (`FencingToken` in `internal/routing/routing.go` and advisory leases in `internal/store/store.go`).
- Every write during `DUAL_WRITE` carries a monotonic write version `(token << 32) | writeSeq` so both source and target converge deterministically.
- `CUTOVER` atomically verifies the expected fencing token before updating `PrimaryShard`.
- Any failure before `CUTOVER` rolls back `DualWriteShard` with zero lost writes.

## Consequences
Verified in `chaos/chaos_test.go` (`TestZeroLostWritesDuringLiveMigration`, `TestChaosTargetShardCrashMidBackfill`, `TestChaosCoordinatorRestartMidCutover`).
