package router

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shardpilot/shardpilot/internal/migration"
	"github.com/shardpilot/shardpilot/internal/routing"
	"github.com/shardpilot/shardpilot/internal/store"
	"github.com/shardpilot/shardpilot/internal/telemetry"
)

// Proxy is the ShardPilot query router and HTTP API server.
type Proxy struct {
	Table     *routing.Table
	Cluster   *store.ClusterStore
	Telemetry *telemetry.Collector

	writeSeq atomic.Int64

	// Optional coordinator sharing this Proxy's Table/Cluster, used to serve
	// /api/migrations history and to run migrations triggered from /api/migrations/trigger.
	Coordinator *migration.Coordinator

	// Optional hook to expose migration history on /api/migrations; takes
	// precedence over Coordinator.History() when set.
	MigrationsProvider func() any
}

func NewProxy(table *routing.Table, cluster *store.ClusterStore, tel *telemetry.Collector) *Proxy {
	return &Proxy{
		Table:     table,
		Cluster:   cluster,
		Telemetry: tel,
	}
}

// Get routes a read request to the owning primary shard.
func (p *Proxy) Get(ctx context.Context, key string) (*store.Record, error) {
	ctx, span := telemetry.StartSpan(ctx, "router.get", map[string]string{"key": key})
	defer span.End()

	primaryID, _, rangeID, _ := p.Table.Route(key)
	shard, err := p.Cluster.Shard(primaryID)
	if err != nil {
		return nil, err
	}

	start := time.Now()
	rec, err := shard.Get(ctx, key)
	isErr := err != nil && !errors.Is(err, store.ErrKeyNotFound)
	p.Telemetry.RecordRequest(primaryID, rangeID, time.Since(start), false, isErr)
	return rec, err
}

// Put routes a write request to the primary shard and, during DUAL_WRITE,
// synchronously replicates the write to the target shard with the fencing token.
func (p *Proxy) Put(ctx context.Context, key string, value []byte) error {
	ctx, span := telemetry.StartSpan(ctx, "router.put", map[string]string{"key": key})
	defer span.End()

	primaryID, dualWriteID, rangeID, token := p.Table.Route(key)
	primaryShard, err := p.Cluster.Shard(primaryID)
	if err != nil {
		return err
	}

	start := time.Now()
	writeVer := (token << 32) | (p.writeSeq.Add(1) & 0xffffffff)
	if dualWriteID == "" {
		err = primaryShard.Put(ctx, key, rangeID, value, writeVer)
		p.Telemetry.RecordRequest(primaryID, rangeID, time.Since(start), true, err != nil)
		return err
	}

	// Dual-write in parallel to both source and target shards using monotonic writeVer.
	targetShard, err := p.Cluster.Shard(dualWriteID)
	if err != nil {
		p.Telemetry.RecordRequest(primaryID, rangeID, time.Since(start), true, true)
		return err
	}

	var wg sync.WaitGroup
	var errPrimary, errTarget error
	wg.Add(2)
	go func() {
		defer wg.Done()
		errPrimary = primaryShard.Put(ctx, key, rangeID, value, writeVer)
	}()
	go func() {
		defer wg.Done()
		errTarget = targetShard.Put(ctx, key, rangeID, value, writeVer)
	}()
	wg.Wait()

	dur := time.Since(start)
	p.Telemetry.RecordRequest(primaryID, rangeID, dur, true, errPrimary != nil)
	if errPrimary != nil {
		return errPrimary
	}
	return errTarget
}

// Handler returns the HTTP mux exposing KV proxy, Prometheus /metrics, and Console JSON APIs.
func (p *Proxy) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", p.Telemetry.PrometheusHandler())
	mux.HandleFunc("/kv", p.handleKV)
	mux.HandleFunc("/api/health", p.handleHealth)
	mux.HandleFunc("/api/topology", p.handleTopology)
	mux.HandleFunc("/api/strategy", p.handleStrategy)
	mux.HandleFunc("/api/migrations", p.handleMigrations)
	mux.HandleFunc("/api/migrations/trigger", p.handleMigrationTrigger)
	mux.HandleFunc("/api/chaos", p.handleChaos)

	return withCORS(mux)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (p *Proxy) handleKV(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	switch r.Method {
	case http.MethodGet:
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		rec, err := p.Get(r.Context(), key)
		if errors.Is(err, store.ErrKeyNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"key":      rec.Key,
			"range_id": rec.RangeID,
			"value":    string(rec.Value),
			"version":  rec.Version,
		})
	case http.MethodPut, http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var payload struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if key == "" {
			if err := json.Unmarshal(body, &payload); err != nil || payload.Key == "" {
				http.Error(w, "missing key", http.StatusBadRequest)
				return
			}
			key = payload.Key
			body = []byte(payload.Value)
		}
		if err := p.Put(r.Context(), key, body); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "key": key})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (p *Proxy) handleHealth(w http.ResponseWriter, r *http.Request) {
	globalQPS, globalLat, perShard, imbalance := p.Telemetry.Snapshot()
	shards := p.Cluster.AllShards()
	healthyCount := 0
	for _, s := range shards {
		if s.Stats().Healthy {
			healthyCount++
		}
	}
	healthPct := 100.0
	if len(shards) > 0 {
		healthPct = float64(healthyCount) / float64(len(shards)) * 100.0
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":             "ok",
		"strategy":           p.Table.Strategy(),
		"health_pct":         healthPct,
		"qps":                globalQPS,
		"latency":            globalLat,
		"imbalance_ratio":    imbalance,
		"shards":             perShard,
		"migration_bytes":    p.Telemetry.MigrationBytesTotal.Load(),
		"migrations_done":    p.Telemetry.CompletedMigrationsTotal.Load(),
		"migrations_aborted": p.Telemetry.AbortedMigrationsTotal.Load(),
		"false_positives":    p.Telemetry.FalsePositiveMigrations.Load(),
	})
}

func (p *Proxy) handleTopology(w http.ResponseWriter, r *http.Request) {
	_, _, perShardTel, _ := p.Telemetry.Snapshot()
	telByID := make(map[string]telemetry.ShardSnapshot, len(perShardTel))
	for _, s := range perShardTel {
		telByID[s.ShardID] = s
	}

	var shardNodes []map[string]any
	for _, s := range p.Cluster.AllShards() {
		st := s.Stats()
		t := telByID[st.ShardID]
		shardNodes = append(shardNodes, map[string]any{
			"shard_id":        st.ShardID,
			"healthy":         st.Healthy,
			"cpu_utilization": st.CPUUtilization,
			"lock_wait_ms":    st.LockWaitMs,
			"total_keys":      st.TotalKeys,
			"estimated_bytes": st.EstimatedBytes,
			"qps":             t.QPS,
			"write_qps":       t.WriteQPS,
			"p99_ms":          t.Latency.P99Ms,
		})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"strategy":    p.Table.Strategy(),
		"shards":      shardNodes,
		"ranges":      p.Table.Snapshot(),
		"range_heats": p.Telemetry.RangeHeats(),
	})
}

func (p *Proxy) handleStrategy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, map[string]any{"strategy": p.Table.Strategy()})
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Strategy routing.Strategy `json:"strategy"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch req.Strategy {
	case routing.StrategyStatic, routing.StrategyConsistentHash, routing.StrategyReactive, routing.StrategyPAS:
		p.Table.SetStrategy(req.Strategy)
		writeJSON(w, http.StatusOK, map[string]any{"strategy": p.Table.Strategy()})
	default:
		http.Error(w, "invalid strategy", http.StatusBadRequest)
	}
}

func (p *Proxy) handleMigrations(w http.ResponseWriter, r *http.Request) {
	switch {
	case p.MigrationsProvider != nil:
		writeJSON(w, http.StatusOK, map[string]any{"migrations": p.MigrationsProvider()})
	case p.Coordinator != nil:
		writeJSON(w, http.StatusOK, map[string]any{"migrations": p.Coordinator.History()})
	default:
		writeJSON(w, http.StatusOK, map[string]any{"migrations": []any{}})
	}
}

// handleMigrationTrigger starts a live migration of a key range to a target shard,
// driven by the Proxy's own Table/Cluster so the console's topology view reflects it.
func (p *Proxy) handleMigrationTrigger(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if p.Coordinator == nil {
		http.Error(w, "migration coordinator not configured", http.StatusServiceUnavailable)
		return
	}
	var req struct {
		RangeID     string `json:"range_id"`
		TargetShard string `json:"target_shard"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RangeID == "" || req.TargetShard == "" {
		http.Error(w, "range_id and target_shard are required", http.StatusBadRequest)
		return
	}
	info, err := p.Table.GetRange(req.RangeID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if info.PrimaryShard == req.TargetShard {
		http.Error(w, "range is already on target shard", http.StatusConflict)
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if _, err := p.Coordinator.Execute(ctx, req.RangeID, info.PrimaryShard, req.TargetShard); err != nil {
			log.Printf("triggered migration %s (%s -> %s) failed: %v", req.RangeID, info.PrimaryShard, req.TargetShard, err)
		}
	}()

	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":       "started",
		"range_id":     req.RangeID,
		"source_shard": info.PrimaryShard,
		"target_shard": req.TargetShard,
	})
}

// handleChaos crashes or revives a live shard in place, the same fault injected by
// chaos/chaos_test.go, so the console can prove zero-lost-writes against the real
// coordinator instead of only in a Go test. Only MemoryShard supports it.
func (p *Proxy) handleChaos(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		ShardID string `json:"shard_id"`
		Action  string `json:"action"` // "kill" | "revive"
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ShardID == "" {
		http.Error(w, "shard_id is required", http.StatusBadRequest)
		return
	}
	shard, err := p.Cluster.Shard(req.ShardID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	mem, ok := shard.(*store.MemoryShard)
	if !ok {
		http.Error(w, "chaos injection only supported on in-memory shards", http.StatusNotImplemented)
		return
	}
	switch req.Action {
	case "kill":
		mem.SetDown(true)
	case "revive":
		mem.SetDown(false)
	default:
		http.Error(w, "action must be \"kill\" or \"revive\"", http.StatusBadRequest)
		return
	}
	log.Printf("chaos: shard %s action=%s", req.ShardID, req.Action)
	writeJSON(w, http.StatusOK, map[string]any{"shard_id": req.ShardID, "action": req.Action})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
