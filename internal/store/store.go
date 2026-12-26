package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/lib/pq"
)

var (
	ErrKeyNotFound = errors.New("key not found")
	ErrShardDown   = errors.New("shard unavailable")
)

// Record represents a key-value row stored on a shard.
type Record struct {
	Key       string    `json:"key"`
	RangeID   string    `json:"range_id"`
	Value     []byte    `json:"value"`
	UpdatedAt time.Time `json:"updated_at"`
	Version   int64     `json:"version"`
}

// ShardStats captures live resource and load metrics for a single shard.
type ShardStats struct {
	ShardID        string  `json:"shard_id"`
	Healthy        bool    `json:"healthy"`
	CPUUtilization float64 `json:"cpu_utilization"`
	LockWaitMs     float64 `json:"lock_wait_ms"`
	TotalKeys      int64   `json:"total_keys"`
	EstimatedBytes int64   `json:"estimated_bytes"`
}

// ShardStore defines the data plane operations supported by both PostgreSQL
// containers and the in-memory simulated shard engine.
type ShardStore interface {
	ID() string
	Get(ctx context.Context, key string) (*Record, error)
	Put(ctx context.Context, key, rangeID string, value []byte, version int64) error
	ScanRange(ctx context.Context, rangeID string, offset, limit int) ([]Record, error)
	DeleteRange(ctx context.Context, rangeID string) (int64, error)
	RangeStats(ctx context.Context, rangeID string) (count int64, checksum uint32, err error)
	Stats() ShardStats
	HealthCheck(ctx context.Context) error
	Close() error
}

// MemoryShard is a thread-safe in-memory shard with realistic CPU-capacity
// contention modeling and chaos fault-injection hooks.
type MemoryShard struct {
	id          string
	cpuCapacity float64 // e.g. 0.5 vCPU
	mu          sync.RWMutex
	data        map[string]Record
	injectedLat time.Duration
	down        atomic.Bool

	// Sliding window request counter for realistic CPU utilization calculation.
	reqCount atomic.Int64
	lastTick atomic.Int64
	lastCPU  atomic.Int64 // stored as fixed-point * 10000
}

// NewMemoryShard creates an in-memory shard with the given vCPU limit.
func NewMemoryShard(id string, cpuCapacity float64) *MemoryShard {
	if cpuCapacity <= 0 {
		cpuCapacity = 0.5
	}
	ms := &MemoryShard{
		id:          id,
		cpuCapacity: cpuCapacity,
		data:        make(map[string]Record),
	}
	ms.lastTick.Store(time.Now().UnixNano())
	return ms
}

func (m *MemoryShard) ID() string { return m.id }

// SetDown simulates a shard container crash or network partition.
func (m *MemoryShard) SetDown(down bool) {
	m.down.Store(down)
}

// InjectLatency simulates network/disk latency (e.g., Toxiproxy 200ms).
func (m *MemoryShard) InjectLatency(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.injectedLat = d
}

func (m *MemoryShard) simulateContention(ctx context.Context) error {
	if m.down.Load() {
		return ErrShardDown
	}
	m.reqCount.Add(1)

	m.mu.RLock()
	inj := m.injectedLat
	m.mu.RUnlock()

	cpu := m.computeCPU()
	// Non-linear tail latency cliff when approaching 0.5 vCPU saturation.
	var delay time.Duration
	if cpu > 0.70 {
		overload := (cpu - 0.70) / 0.30
		delay = time.Duration(math.Pow(overload, 2)*25) * time.Millisecond
	} else {
		delay = 300 * time.Microsecond
	}
	delay += inj

	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return nil
}

func (m *MemoryShard) computeCPU() float64 {
	now := time.Now().UnixNano()
	prev := m.lastTick.Load()
	elapsedSec := float64(now-prev) / float64(time.Second)
	if elapsedSec >= 0.25 {
		if m.lastTick.CompareAndSwap(prev, now) {
			reqs := m.reqCount.Swap(0)
			qps := float64(reqs) / elapsedSec
			// Assume 1.0 vCPU handles ~1000 QPS, so 0.5 vCPU saturates around 500 QPS.
			maxQPS := m.cpuCapacity * 1000.0
			cpu := math.Min(0.99, qps/maxQPS)
			// Smooth with EMA
			oldCPU := float64(m.lastCPU.Load()) / 10000.0
			smoothed := oldCPU*0.4 + cpu*0.6
			m.lastCPU.Store(int64(smoothed * 10000.0))
			return smoothed
		}
	}
	return float64(m.lastCPU.Load()) / 10000.0
}

func (m *MemoryShard) Get(ctx context.Context, key string) (*Record, error) {
	if err := m.simulateContention(ctx); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.data[key]
	if !ok {
		return nil, ErrKeyNotFound
	}
	cp := rec
	cp.Value = append([]byte(nil), rec.Value...)
	return &cp, nil
}

func (m *MemoryShard) Put(ctx context.Context, key, rangeID string, value []byte, version int64) error {
	if err := m.simulateContention(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, ok := m.data[key]
	if ok && version > 0 && existing.Version > version {
		// Idempotent/monotonic version guard
		return nil
	}
	m.data[key] = Record{
		Key:       key,
		RangeID:   rangeID,
		Value:     append([]byte(nil), value...),
		UpdatedAt: time.Now().UTC(),
		Version:   version,
	}
	return nil
}

func (m *MemoryShard) ScanRange(ctx context.Context, rangeID string, offset, limit int) ([]Record, error) {
	if m.down.Load() {
		return nil, ErrShardDown
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	var matched []Record
	for _, rec := range m.data {
		if rec.RangeID == rangeID {
			cp := rec
			cp.Value = append([]byte(nil), rec.Value...)
			matched = append(matched, cp)
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		return matched[i].Key < matched[j].Key
	})
	if offset >= len(matched) {
		return nil, nil
	}
	end := offset + limit
	if limit <= 0 || end > len(matched) {
		end = len(matched)
	}
	return matched[offset:end], nil
}

func (m *MemoryShard) DeleteRange(ctx context.Context, rangeID string) (int64, error) {
	if m.down.Load() {
		return 0, ErrShardDown
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var deleted int64
	for k, rec := range m.data {
		if rec.RangeID == rangeID {
			delete(m.data, k)
			deleted++
		}
	}
	return deleted, nil
}

func (m *MemoryShard) RangeStats(ctx context.Context, rangeID string) (int64, uint32, error) {
	if m.down.Load() {
		return 0, 0, ErrShardDown
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	var keys []string
	for k, rec := range m.data {
		if rec.RangeID == rangeID {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	h := crc32.NewIEEE()
	for _, k := range keys {
		rec := m.data[k]
		_, _ = h.Write([]byte(rec.Key))
		_, _ = h.Write(rec.Value)
	}
	return int64(len(keys)), h.Sum32(), nil
}

func (m *MemoryShard) Stats() ShardStats {
	cpu := m.computeCPU()
	m.mu.RLock()
	totalKeys := int64(len(m.data))
	var totalBytes int64
	for _, r := range m.data {
		totalBytes += int64(len(r.Key) + len(r.Value) + 64)
	}
	m.mu.RUnlock()

	lockWait := 0.0
	if cpu > 0.75 {
		lockWait = (cpu - 0.75) * 20.0
	}
	return ShardStats{
		ShardID:        m.id,
		Healthy:        !m.down.Load(),
		CPUUtilization: cpu,
		LockWaitMs:     lockWait,
		TotalKeys:      totalKeys,
		EstimatedBytes: totalBytes,
	}
}

func (m *MemoryShard) HealthCheck(ctx context.Context) error {
	if m.down.Load() {
		return ErrShardDown
	}
	return nil
}

func (m *MemoryShard) Close() error { return nil }

// PostgresShard connects to a real PostgreSQL 16 container shard.
type PostgresShard struct {
	id string
	db *sql.DB
}

// NewPostgresShard opens a PostgreSQL connection pool and ensures the schema exists.
func NewPostgresShard(ctx context.Context, id, dsn string) (*PostgresShard, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}

	const schema = `
CREATE TABLE IF NOT EXISTS kv_records (
	key TEXT PRIMARY KEY,
	range_id TEXT NOT NULL,
	value BYTEA NOT NULL,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	version BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_kv_records_range_id ON kv_records (range_id);
`
	if _, err := db.ExecContext(ctx, schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &PostgresShard{id: id, db: db}, nil
}

func (p *PostgresShard) ID() string { return p.id }

func (p *PostgresShard) Get(ctx context.Context, key string) (*Record, error) {
	var rec Record
	err := p.db.QueryRowContext(ctx,
		`SELECT key, range_id, value, updated_at, version FROM kv_records WHERE key = $1`, key,
	).Scan(&rec.Key, &rec.RangeID, &rec.Value, &rec.UpdatedAt, &rec.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func (p *PostgresShard) Put(ctx context.Context, key, rangeID string, value []byte, version int64) error {
	_, err := p.db.ExecContext(ctx, `
INSERT INTO kv_records (key, range_id, value, updated_at, version)
VALUES ($1, $2, $3, NOW(), $4)
ON CONFLICT (key) DO UPDATE SET
	range_id = EXCLUDED.range_id,
	value = EXCLUDED.value,
	updated_at = NOW(),
	version = GREATEST(kv_records.version, EXCLUDED.version)
`, key, rangeID, value, version)
	return err
}

func (p *PostgresShard) ScanRange(ctx context.Context, rangeID string, offset, limit int) ([]Record, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := p.db.QueryContext(ctx, `
SELECT key, range_id, value, updated_at, version
FROM kv_records
WHERE range_id = $1
ORDER BY key ASC
OFFSET $2 LIMIT $3
`, rangeID, offset, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Record
	for rows.Next() {
		var rec Record
		if err := rows.Scan(&rec.Key, &rec.RangeID, &rec.Value, &rec.UpdatedAt, &rec.Version); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (p *PostgresShard) DeleteRange(ctx context.Context, rangeID string) (int64, error) {
	res, err := p.db.ExecContext(ctx, `DELETE FROM kv_records WHERE range_id = $1`, rangeID)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (p *PostgresShard) RangeStats(ctx context.Context, rangeID string) (int64, uint32, error) {
	rows, err := p.db.QueryContext(ctx, `
SELECT key, value FROM kv_records WHERE range_id = $1 ORDER BY key ASC
`, rangeID)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()

	h := crc32.NewIEEE()
	var count int64
	for rows.Next() {
		var k string
		var v []byte
		if err := rows.Scan(&k, &v); err != nil {
			return 0, 0, err
		}
		_, _ = h.Write([]byte(k))
		_, _ = h.Write(v)
		count++
	}
	return count, h.Sum32(), rows.Err()
}

func (p *PostgresShard) Stats() ShardStats {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var count int64
	err := p.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM kv_records`).Scan(&count)
	return ShardStats{
		ShardID:        p.id,
		Healthy:        err == nil,
		TotalKeys:      count,
		EstimatedBytes: count * 256,
	}
}

func (p *PostgresShard) HealthCheck(ctx context.Context) error {
	return p.db.PingContext(ctx)
}

func (p *PostgresShard) Close() error {
	return p.db.Close()
}

// ClusterStore aggregates all shards and provides lease/fencing coordination.
type ClusterStore struct {
	mu     sync.RWMutex
	shards map[string]ShardStore
	leases map[string]Lease
}

// Lease represents a coordinator advisory lease for a range migration.
type Lease struct {
	RangeID   string    `json:"range_id"`
	OwnerID   string    `json:"owner_id"`
	Token     int64     `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

func NewClusterStore(shards ...ShardStore) *ClusterStore {
	m := make(map[string]ShardStore, len(shards))
	for _, s := range shards {
		m[s.ID()] = s
	}
	return &ClusterStore{
		shards: m,
		leases: make(map[string]Lease),
	}
}

func (c *ClusterStore) Shard(id string) (ShardStore, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.shards[id]
	if !ok {
		return nil, fmt.Errorf("shard %q not found", id)
	}
	return s, nil
}

func (c *ClusterStore) AllShards() []ShardStore {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ShardStore, 0, len(c.shards))
	for _, s := range c.shards {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID() < out[j].ID()
	})
	return out
}

// AcquireLease grants an advisory lease with a monotonically increasing fencing token.
func (c *ClusterStore) AcquireLease(rangeID, ownerID string, ttl time.Duration) (Lease, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	cur, ok := c.leases[rangeID]
	if ok && cur.ExpiresAt.After(now) && cur.OwnerID != ownerID {
		return Lease{}, fmt.Errorf("range %s lease held by %s until %s", rangeID, cur.OwnerID, cur.ExpiresAt.Format(time.RFC3339))
	}
	nextToken := cur.Token + 1
	l := Lease{
		RangeID:   rangeID,
		OwnerID:   ownerID,
		Token:     nextToken,
		ExpiresAt: now.Add(ttl),
	}
	c.leases[rangeID] = l
	return l, nil
}

// ReleaseLease releases a lease if owned by ownerID.
func (c *ClusterStore) ReleaseLease(rangeID, ownerID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.leases[rangeID]; ok && cur.OwnerID == ownerID {
		delete(c.leases, rangeID)
	}
}
