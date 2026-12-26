package migration

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/shardpilot/shardpilot/internal/routing"
	"github.com/shardpilot/shardpilot/internal/store"
	"github.com/shardpilot/shardpilot/internal/telemetry"
	pb "github.com/shardpilot/shardpilot/proto"
)

// State represents the lifecycle state of a live shard migration.
type State string

const (
	StatePlanned    State = "PLANNED"
	StateBackfill   State = "BACKFILL"
	StateDualWrite  State = "DUAL_WRITE"
	StateVerify     State = "VERIFY"
	StateCutover    State = "CUTOVER"
	StateCleanup    State = "CLEANUP"
	StateDone       State = "DONE"
	StateRolledBack State = "ROLLED_BACK"
)

// StepEvent records a state transition timestamp.
type StepEvent struct {
	State     State     `json:"state"`
	Timestamp time.Time `json:"timestamp"`
	Detail    string    `json:"detail,omitempty"`
}

// Record captures the full audit trail of a migration.
type Record struct {
	ID           string      `json:"id"`
	RangeID      string      `json:"range_id"`
	SourceShard  string      `json:"source_shard"`
	TargetShard  string      `json:"target_shard"`
	State        State       `json:"state"`
	FencingToken int64       `json:"fencing_token"`
	RowsCopied   int64       `json:"rows_copied"`
	BytesCopied  int64       `json:"bytes_copied"`
	StartedAt    time.Time   `json:"started_at"`
	UpdatedAt    time.Time   `json:"updated_at"`
	CompletedAt  *time.Time  `json:"completed_at,omitempty"`
	Error        string      `json:"error,omitempty"`
	Steps        []StepEvent `json:"steps"`
}

// Coordinator orchestrates zero-downtime live range migrations with fencing tokens.
type Coordinator struct {
	OwnerID        string
	Table          *routing.Table
	Cluster        *store.ClusterStore
	Telemetry      *telemetry.Collector
	BatchSize      int
	BatchInterval  time.Duration
	CooldownWindow time.Duration
	LeaseTTL       time.Duration

	mu        sync.Mutex
	history   []*Record
	cooldowns map[string]time.Time
	seq       int64
}

// NewCoordinator creates a migration coordinator with sensible rate-limiting defaults.
func NewCoordinator(ownerID string, table *routing.Table, cluster *store.ClusterStore, tel *telemetry.Collector) *Coordinator {
	return &Coordinator{
		OwnerID:        ownerID,
		Table:          table,
		Cluster:        cluster,
		Telemetry:      tel,
		BatchSize:      100,
		BatchInterval:  5 * time.Millisecond,
		CooldownWindow: 15 * time.Second,
		LeaseTTL:       30 * time.Second,
		cooldowns:      make(map[string]time.Time),
	}
}

func (c *Coordinator) transition(rec *Record, st State, detail string) {
	rec.State = st
	rec.UpdatedAt = time.Now().UTC()
	rec.Steps = append(rec.Steps, StepEvent{
		State:     st,
		Timestamp: rec.UpdatedAt,
		Detail:    detail,
	})
}

// History returns a copy of all recorded migrations.
func (c *Coordinator) History() []Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Record, len(c.history))
	for i, r := range c.history {
		cp := *r
		cp.Steps = append([]StepEvent(nil), r.Steps...)
		out[i] = cp
	}
	return out
}

// Execute runs the full Backfill -> Dual-Write -> Verify -> Cutover -> Cleanup state machine.
func (c *Coordinator) Execute(ctx context.Context, rangeID, sourceShard, targetShard string) (*Record, error) {
	if sourceShard == targetShard {
		return nil, fmt.Errorf("source and target shard are identical (%s)", sourceShard)
	}

	c.mu.Lock()
	if until, ok := c.cooldowns[rangeID]; ok && time.Now().Before(until) {
		c.mu.Unlock()
		return nil, fmt.Errorf("range %s in cooldown until %s", rangeID, until.Format(time.RFC3339))
	}
	c.seq++
	id := fmt.Sprintf("mig-%04d", c.seq)
	rec := &Record{
		ID:          id,
		RangeID:     rangeID,
		SourceShard: sourceShard,
		TargetShard: targetShard,
		StartedAt:   time.Now().UTC(),
	}
	c.transition(rec, StatePlanned, fmt.Sprintf("planned %s: %s -> %s", rangeID, sourceShard, targetShard))
	c.history = append(c.history, rec)
	c.mu.Unlock()

	// Acquire advisory lease for fencing.
	lease, err := c.Cluster.AcquireLease(rangeID, c.OwnerID, c.LeaseTTL)
	if err != nil {
		c.abort(rec, err)
		return rec, err
	}
	defer c.Cluster.ReleaseLease(rangeID, c.OwnerID)

	rangeInfo, err := c.Table.GetRange(rangeID)
	if err != nil {
		c.abort(rec, err)
		return rec, err
	}
	rec.FencingToken = rangeInfo.FencingToken
	_ = lease

	src, err := c.Cluster.Shard(sourceShard)
	if err != nil {
		c.abort(rec, err)
		return rec, err
	}
	dst, err := c.Cluster.Shard(targetShard)
	if err != nil {
		c.abort(rec, err)
		return rec, err
	}

	// Phase 1: BACKFILL (bounded batches, rate-limited).
	c.transition(rec, StateBackfill, "streaming historical rows in bounded batches")
	if err := c.backfillRange(ctx, rec, src, dst, rangeID, rangeInfo.FencingToken); err != nil {
		c.abort(rec, err)
		return rec, err
	}

	// Phase 2: DUAL_WRITE (router writes mutations to both source and target).
	c.transition(rec, StateDualWrite, "enabling synchronous dual-write on router")
	dwToken, err := c.Table.SetDualWrite(rangeID, targetShard, rangeInfo.FencingToken)
	if err != nil {
		c.abort(rec, err)
		return rec, err
	}
	rec.FencingToken = dwToken

	// Catch-up backfill pass for any rows written between initial scan and SetDualWrite.
	if err := c.backfillRange(ctx, rec, src, dst, rangeID, dwToken); err != nil {
		_ = c.Table.RollbackDualWrite(rangeID, dwToken)
		c.abort(rec, err)
		return rec, err
	}

	// Phase 3: VERIFY (row count + CRC32 checksum verification, with brief retry for in-flight dual-writes).
	c.transition(rec, StateVerify, "verifying row counts and CRC32 checksums")
	var verifyErr error
	for attempt := 0; attempt < 4; attempt++ {
		srcCnt, srcSum, err := src.RangeStats(ctx, rangeID)
		if err != nil {
			verifyErr = err
			break
		}
		dstCnt, dstSum, err := dst.RangeStats(ctx, rangeID)
		if err != nil {
			verifyErr = err
			break
		}
		if srcCnt == dstCnt && srcSum == dstSum {
			verifyErr = nil
			break
		}
		verifyErr = fmt.Errorf("verification mismatch: src=(%d,%x) dst=(%d,%x)", srcCnt, srcSum, dstCnt, dstSum)
		time.Sleep(5 * time.Millisecond)
	}
	if verifyErr != nil {
		_ = c.Table.RollbackDualWrite(rangeID, dwToken)
		c.abort(rec, verifyErr)
		return rec, verifyErr
	}

	// Phase 4: CUTOVER (atomic routing table update with fencing token).
	c.transition(rec, StateCutover, fmt.Sprintf("atomic cutover with fencing token %d", dwToken))
	cutToken, err := c.Table.Cutover(rangeID, targetShard, dwToken)
	if err != nil {
		_ = c.Table.RollbackDualWrite(rangeID, dwToken)
		c.abort(rec, err)
		return rec, err
	}
	rec.FencingToken = cutToken

	// Phase 5: CLEANUP -> DONE.
	c.transition(rec, StateCleanup, "deleting migrated range from source shard")
	_, _ = src.DeleteRange(ctx, rangeID)

	now := time.Now().UTC()
	rec.CompletedAt = &now
	c.transition(rec, StateDone, "migration complete")
	c.Telemetry.CompletedMigrationsTotal.Add(1)

	c.mu.Lock()
	c.cooldowns[rangeID] = time.Now().Add(c.CooldownWindow)
	c.mu.Unlock()

	return rec, nil
}

func (c *Coordinator) backfillRange(ctx context.Context, rec *Record, src, dst store.ShardStore, rangeID string, token int64) error {
	offset := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := src.ScanRange(ctx, rangeID, offset, c.BatchSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		for _, row := range batch {
			ver := row.Version
			if token > ver {
				ver = token
			}
			if err := dst.Put(ctx, row.Key, row.RangeID, row.Value, ver); err != nil {
				return err
			}
			rec.RowsCopied++
			b := int64(len(row.Key) + len(row.Value))
			rec.BytesCopied += b
			c.Telemetry.MigrationBytesTotal.Add(b)
		}
		offset += len(batch)
		if c.BatchInterval > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(c.BatchInterval):
			}
		}
	}
	return nil
}

func (c *Coordinator) abort(rec *Record, err error) {
	rec.Error = err.Error()
	now := time.Now().UTC()
	rec.CompletedAt = &now
	c.transition(rec, StateRolledBack, err.Error())
	c.Telemetry.AbortedMigrationsTotal.Add(1)
}

// RecoverRange cleans up any dangling dual-write state after a coordinator crash/restart,
// advancing the fencing token so stale coordinators cannot commit.
func (c *Coordinator) RecoverRange(ctx context.Context, rangeID string) error {
	lease, err := c.Cluster.AcquireLease(rangeID, c.OwnerID, c.LeaseTTL)
	if err != nil {
		return err
	}
	defer c.Cluster.ReleaseLease(rangeID, c.OwnerID)
	_ = lease

	info, err := c.Table.GetRange(rangeID)
	if err != nil {
		return err
	}
	if info.DualWriteShard != "" {
		return c.Table.RollbackDualWrite(rangeID, info.FencingToken)
	}
	return nil
}

// RequestPASPlan queries the Python PAS gRPC service for a cost-aware migration plan.
func RequestPASPlan(ctx context.Context, grpcAddr string, tel *telemetry.Collector, cluster *store.ClusterStore, table *routing.Table, budgetBytes int64) (*pb.MigrationPlan, error) {
	ctx, span := telemetry.StartSpan(ctx, "coordinator.pas_grpc", map[string]string{"addr": grpcAddr})
	defer span.End()

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := pb.NewPredictorServiceClient(conn)

	_, _, shardSnaps, _ := tel.Snapshot()
	heats := tel.RangeHeats()
	heatMap := make(map[string]telemetry.RangeHeat, len(heats))
	for _, h := range heats {
		heatMap[h.RangeID] = h
	}

	rangesByShard := make(map[string][]*pb.KeyRangeHeat)
	for _, r := range table.Snapshot() {
		h := heatMap[r.RangeID]
		rangesByShard[r.PrimaryShard] = append(rangesByShard[r.PrimaryShard], &pb.KeyRangeHeat{
			RangeId:        r.RangeID,
			Qps:            h.QPS,
			WriteQps:       h.WriteQPS,
			EstimatedBytes: r.EstimatedBytes,
		})
	}

	var pbShards []*pb.ShardMetrics
	for _, s := range shardSnaps {
		st, err := cluster.Shard(s.ShardID)
		var cpu, lockWait float64
		if err == nil {
			stats := st.Stats()
			cpu = stats.CPUUtilization
			lockWait = stats.LockWaitMs
		}
		pbShards = append(pbShards, &pb.ShardMetrics{
			ShardId:        s.ShardID,
			Qps:            s.QPS,
			P99LatencyMs:   s.Latency.P99Ms,
			CpuUtilization: cpu,
			LockWaitMs:     lockWait,
			HotRanges:      rangesByShard[s.ShardID],
		})
	}

	req := &pb.ClusterTelemetry{
		TimestampUnix:        time.Now().Unix(),
		Shards:               pbShards,
		MigrationBudgetBytes: budgetBytes,
		Strategy:             string(table.Strategy()),
	}
	return client.RecommendPlan(ctx, req)
}
