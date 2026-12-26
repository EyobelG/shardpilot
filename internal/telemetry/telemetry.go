package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Span is a lightweight OpenTelemetry-compatible trace span.
type Span struct {
	TraceID   string            `json:"trace_id"`
	SpanID    string            `json:"span_id"`
	Name      string            `json:"name"`
	StartTime time.Time         `json:"start_time"`
	Duration  time.Duration     `json:"duration_ns"`
	Attrs     map[string]string `json:"attrs,omitempty"`
}

type ctxKey struct{}

// StartSpan starts a new trace span and attaches its trace ID to ctx.
func StartSpan(ctx context.Context, name string, attrs map[string]string) (context.Context, *Span) {
	traceID, _ := ctx.Value(ctxKey{}).(string)
	if traceID == "" {
		traceID = randomHex(16)
		ctx = context.WithValue(ctx, ctxKey{}, traceID)
	}
	return ctx, &Span{
		TraceID:   traceID,
		SpanID:    randomHex(8),
		Name:      name,
		StartTime: time.Now(),
		Attrs:     attrs,
	}
}

// End finalizes the span duration.
func (s *Span) End() {
	s.Duration = time.Since(s.StartTime)
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// LatencySummary holds percentile latencies in milliseconds.
type LatencySummary struct {
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	Count int     `json:"count"`
}

type shardWindow struct {
	mu        sync.Mutex
	latencies []float64
	reqCount  int64
	writeCnt  int64
	errCount  int64
	winStart  time.Time
	lastQPS   float64
	lastWQPS  float64
}

func newShardWindow() *shardWindow {
	return &shardWindow{
		latencies: make([]float64, 0, 1024),
		winStart:  time.Now(),
	}
}

func (w *shardWindow) record(latMs float64, isWrite, isErr bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reqCount++
	if isWrite {
		w.writeCnt++
	}
	if isErr {
		w.errCount++
	}
	if len(w.latencies) >= 4096 {
		copy(w.latencies, w.latencies[2048:])
		w.latencies = w.latencies[:2048]
	}
	w.latencies = append(w.latencies, latMs)
}

func (w *shardWindow) snapshotAndRotate() (qps, wqps float64, errs int64, lat LatencySummary) {
	w.mu.Lock()
	defer w.mu.Unlock()
	elapsed := time.Since(w.winStart).Seconds()
	if elapsed >= 0.5 {
		w.lastQPS = float64(w.reqCount) / elapsed
		w.lastWQPS = float64(w.writeCnt) / elapsed
		w.reqCount = 0
		w.writeCnt = 0
		w.winStart = time.Now()
	}
	lat = computePercentiles(w.latencies)
	return w.lastQPS, w.lastWQPS, w.errCount, lat
}

func computePercentiles(samples []float64) LatencySummary {
	n := len(samples)
	if n == 0 {
		return LatencySummary{}
	}
	cp := make([]float64, n)
	copy(cp, samples)
	sort.Float64s(cp)
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return cp[idx]
	}
	return LatencySummary{
		P50Ms: pct(0.50),
		P95Ms: pct(0.95),
		P99Ms: pct(0.99),
		Count: n,
	}
}

type rangeWindow struct {
	mu       sync.Mutex
	reqCount int64
	writeCnt int64
	winStart time.Time
	lastQPS  float64
	lastWQPS float64
}

// Collector aggregates cluster-wide and per-shard/per-range telemetry.
type Collector struct {
	mu     sync.RWMutex
	shards map[string]*shardWindow
	ranges map[string]*rangeWindow
	global *shardWindow

	MigrationBytesTotal      atomic.Int64
	CompletedMigrationsTotal atomic.Int64
	AbortedMigrationsTotal   atomic.Int64
	FalsePositiveMigrations  atomic.Int64
}

func NewCollector(shardIDs []string) *Collector {
	c := &Collector{
		shards: make(map[string]*shardWindow, len(shardIDs)),
		ranges: make(map[string]*rangeWindow),
		global: newShardWindow(),
	}
	for _, id := range shardIDs {
		c.shards[id] = newShardWindow()
	}
	return c
}

// RecordRequest records a single routed request's latency and outcome.
func (c *Collector) RecordRequest(shardID, rangeID string, latency time.Duration, isWrite, isErr bool) {
	ms := float64(latency.Microseconds()) / 1000.0
	c.global.record(ms, isWrite, isErr)

	c.mu.RLock()
	sw, ok := c.shards[shardID]
	rw, rok := c.ranges[rangeID]
	c.mu.RUnlock()

	if !ok {
		c.mu.Lock()
		sw = newShardWindow()
		c.shards[shardID] = sw
		c.mu.Unlock()
	}
	sw.record(ms, isWrite, isErr)

	if !rok {
		c.mu.Lock()
		if rw, rok = c.ranges[rangeID]; !rok {
			rw = &rangeWindow{winStart: time.Now()}
			c.ranges[rangeID] = rw
		}
		c.mu.Unlock()
	}
	rw.mu.Lock()
	rw.reqCount++
	if isWrite {
		rw.writeCnt++
	}
	rw.mu.Unlock()
}

// ShardSnapshot holds live telemetry for one shard.
type ShardSnapshot struct {
	ShardID  string         `json:"shard_id"`
	QPS      float64        `json:"qps"`
	WriteQPS float64        `json:"write_qps"`
	Errors   int64          `json:"errors"`
	Latency  LatencySummary `json:"latency"`
}

// RangeHeat holds live QPS for a key range.
type RangeHeat struct {
	RangeID  string  `json:"range_id"`
	QPS      float64 `json:"qps"`
	WriteQPS float64 `json:"write_qps"`
}

// Snapshot returns cluster-wide QPS, latency, per-shard stats, and imbalance ratio.
func (c *Collector) Snapshot() (globalQPS float64, globalLat LatencySummary, perShard []ShardSnapshot, imbalance float64) {
	globalQPS, _, _, globalLat = c.global.snapshotAndRotate()

	c.mu.RLock()
	ids := make([]string, 0, len(c.shards))
	for id := range c.shards {
		ids = append(ids, id)
	}
	c.mu.RUnlock()
	sort.Strings(ids)

	var maxQPS, sumQPS float64
	for _, id := range ids {
		c.mu.RLock()
		sw := c.shards[id]
		c.mu.RUnlock()
		qps, wqps, errs, lat := sw.snapshotAndRotate()
		perShard = append(perShard, ShardSnapshot{
			ShardID:  id,
			QPS:      qps,
			WriteQPS: wqps,
			Errors:   errs,
			Latency:  lat,
		})
		if qps > maxQPS {
			maxQPS = qps
		}
		sumQPS += qps
	}

	if len(ids) > 0 && sumQPS > 0 {
		meanQPS := sumQPS / float64(len(ids))
		imbalance = maxQPS / meanQPS
	} else {
		imbalance = 1.0
	}
	return globalQPS, globalLat, perShard, imbalance
}

// RangeHeats returns the QPS heat for all observed key ranges.
func (c *Collector) RangeHeats() []RangeHeat {
	c.mu.RLock()
	keys := make([]string, 0, len(c.ranges))
	for k := range c.ranges {
		keys = append(keys, k)
	}
	c.mu.RUnlock()
	sort.Strings(keys)

	out := make([]RangeHeat, 0, len(keys))
	for _, k := range keys {
		c.mu.RLock()
		rw := c.ranges[k]
		c.mu.RUnlock()

		rw.mu.Lock()
		elapsed := time.Since(rw.winStart).Seconds()
		if elapsed >= 0.5 {
			rw.lastQPS = float64(rw.reqCount) / elapsed
			rw.lastWQPS = float64(rw.writeCnt) / elapsed
			rw.reqCount = 0
			rw.writeCnt = 0
			rw.winStart = time.Now()
		}
		q, wq := rw.lastQPS, rw.lastWQPS
		rw.mu.Unlock()

		out = append(out, RangeHeat{
			RangeID:  k,
			QPS:      q,
			WriteQPS: wq,
		})
	}
	return out
}

// PrometheusHandler serves Prometheus-compatible text exposition metrics at /metrics.
func (c *Collector) PrometheusHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		globalQPS, globalLat, perShard, imbalance := c.Snapshot()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

		fmt.Fprintf(w, "# HELP shardpilot_qps Cluster-wide requests per second.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_qps gauge\n")
		fmt.Fprintf(w, "shardpilot_qps %.2f\n", globalQPS)

		fmt.Fprintf(w, "# HELP shardpilot_latency_ms Cluster-wide latency quantiles in ms.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_latency_ms gauge\n")
		fmt.Fprintf(w, "shardpilot_latency_ms{quantile=\"0.5\"} %.3f\n", globalLat.P50Ms)
		fmt.Fprintf(w, "shardpilot_latency_ms{quantile=\"0.95\"} %.3f\n", globalLat.P95Ms)
		fmt.Fprintf(w, "shardpilot_latency_ms{quantile=\"0.99\"} %.3f\n", globalLat.P99Ms)

		fmt.Fprintf(w, "# HELP shardpilot_load_imbalance_ratio Max shard QPS divided by mean shard QPS.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_load_imbalance_ratio gauge\n")
		fmt.Fprintf(w, "shardpilot_load_imbalance_ratio %.4f\n", imbalance)

		fmt.Fprintf(w, "# HELP shardpilot_shard_qps Per-shard requests per second.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_shard_qps gauge\n")
		for _, s := range perShard {
			fmt.Fprintf(w, "shardpilot_shard_qps{shard=\"%s\"} %.2f\n", s.ShardID, s.QPS)
		}

		fmt.Fprintf(w, "# HELP shardpilot_shard_p99_ms Per-shard p99 latency in ms.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_shard_p99_ms gauge\n")
		for _, s := range perShard {
			fmt.Fprintf(w, "shardpilot_shard_p99_ms{shard=\"%s\"} %.3f\n", s.ShardID, s.Latency.P99Ms)
		}

		fmt.Fprintf(w, "# HELP shardpilot_migration_bytes_total Total bytes migrated across shards.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_migration_bytes_total counter\n")
		fmt.Fprintf(w, "shardpilot_migration_bytes_total %d\n", c.MigrationBytesTotal.Load())

		fmt.Fprintf(w, "# HELP shardpilot_migrations_completed_total Total completed migrations.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_migrations_completed_total counter\n")
		fmt.Fprintf(w, "shardpilot_migrations_completed_total %d\n", c.CompletedMigrationsTotal.Load())

		fmt.Fprintf(w, "# HELP shardpilot_false_positive_migrations_total Migrations aborted or rolled back.\n")
		fmt.Fprintf(w, "# TYPE shardpilot_false_positive_migrations_total counter\n")
		fmt.Fprintf(w, "shardpilot_false_positive_migrations_total %d\n", c.FalsePositiveMigrations.Load())
	})
}
