package routing

import (
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
)

// Strategy defines the active shard routing/rebalancing strategy.
type Strategy string

const (
	StrategyStatic         Strategy = "static"
	StrategyConsistentHash Strategy = "consistent_hash"
	StrategyReactive       Strategy = "reactive"
	StrategyPAS            Strategy = "pas"
)

var (
	ErrStaleFencingToken = errors.New("stale fencing token")
	ErrUnknownRange      = errors.New("unknown key range")
	ErrUnknownShard      = errors.New("unknown shard")
)

// RangeInfo describes the current ownership and migration state of a key range.
type RangeInfo struct {
	RangeID         string `json:"range_id"`
	PrimaryShard    string `json:"primary_shard"`
	DualWriteShard  string `json:"dual_write_shard,omitempty"`
	FencingToken    int64  `json:"fencing_token"`
	EstimatedBytes  int64  `json:"estimated_bytes"`
}

type vnode struct {
	hash    uint32
	shardID string
}

// Table is a thread-safe routing table supporting static, consistent-hash,
// and dynamic range-based routing with atomic dual-write and cutover.
type Table struct {
	mu       sync.RWMutex
	strategy Strategy
	shards   []string
	shardSet map[string]bool
	numRanges int
	ranges   map[string]*RangeInfo
	ring     []vnode
}

// NewTable initializes a routing table with the given shards and number of key ranges.
func NewTable(shards []string, numRanges int, strategy Strategy) *Table {
	if numRanges <= 0 {
		numRanges = 64
	}
	t := &Table{
		strategy:  strategy,
		shards:    append([]string(nil), shards...),
		shardSet:  make(map[string]bool, len(shards)),
		numRanges: numRanges,
		ranges:    make(map[string]*RangeInfo, numRanges),
	}
	for _, s := range shards {
		t.shardSet[s] = true
	}

	// Initialize contiguous range-to-shard assignment.
	for i := 0; i < numRanges; i++ {
		rid := fmt.Sprintf("r%02d", i)
		shardIdx := (i * len(shards)) / numRanges
		t.ranges[rid] = &RangeInfo{
			RangeID:        rid,
			PrimaryShard:   shards[shardIdx],
			FencingToken:   1,
			EstimatedBytes: 1024 * 1024, // 1 MB default baseline estimate
		}
	}

	t.buildConsistentHashRing(150)
	return t
}

func (t *Table) buildConsistentHashRing(vnodesPerShard int) {
	ring := make([]vnode, 0, len(t.shards)*vnodesPerShard)
	for _, s := range t.shards {
		for i := 0; i < vnodesPerShard; i++ {
			h := fnv32a(fmt.Sprintf("%s#vn%d", s, i))
			ring = append(ring, vnode{hash: h, shardID: s})
		}
	}
	sort.Slice(ring, func(i, j int) bool {
		return ring[i].hash < ring[j].hash
	})
	t.ring = ring
}

func fnv32a(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// SetStrategy updates the active routing strategy.
func (t *Table) SetStrategy(s Strategy) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.strategy = s
}

// Strategy returns the active routing strategy.
func (t *Table) Strategy() Strategy {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.strategy
}

// Shards returns a copy of the configured shard IDs.
func (t *Table) Shards() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]string(nil), t.shards...)
}

// KeyToRange maps a logical key to its deterministic range ID.
// If the key is formatted as "key-XXXX" with an integer suffix, it maps
// sequentially into buckets so hot-key Zipfian distributions create realistic range skew.
func (t *Table) KeyToRange(key string) string {
	var idx int
	if n, err := fmt.Sscanf(key, "key-%d", &idx); err == nil && n == 1 && idx >= 0 {
		bucket := (idx / 100) % t.numRanges
		return fmt.Sprintf("r%02d", bucket)
	}
	bucket := int(fnv32a(key) % uint32(t.numRanges))
	return fmt.Sprintf("r%02d", bucket)
}

// Route resolves a key to its primary shard, optional dual-write shard,
// range ID, and current fencing token.
func (t *Table) Route(key string) (primary, dualWrite, rangeID string, token int64) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	rangeID = t.KeyToRange(key)

	switch t.strategy {
	case StrategyStatic:
		idx := int(fnv32a(rangeID)) % len(t.shards)
		return t.shards[idx], "", rangeID, 1
	case StrategyConsistentHash:
		h := fnv32a(key)
		pos := sort.Search(len(t.ring), func(i int) bool {
			return t.ring[i].hash >= h
		})
		if pos == len(t.ring) {
			pos = 0
		}
		return t.ring[pos].shardID, "", rangeID, 1
	default:
		// Reactive and PAS use the dynamic range map.
		info, ok := t.ranges[rangeID]
		if !ok {
			return t.shards[0], "", rangeID, 1
		}
		return info.PrimaryShard, info.DualWriteShard, rangeID, info.FencingToken
	}
}

// GetRange returns a copy of the RangeInfo for rangeID.
func (t *Table) GetRange(rangeID string) (RangeInfo, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	info, ok := t.ranges[rangeID]
	if !ok {
		return RangeInfo{}, ErrUnknownRange
	}
	return *info, nil
}

// SetDualWrite enables dual-writing for rangeID to targetShard if the fencing token matches.
func (t *Table) SetDualWrite(rangeID, targetShard string, expectedToken int64) (int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.shardSet[targetShard] {
		return 0, ErrUnknownShard
	}
	info, ok := t.ranges[rangeID]
	if !ok {
		return 0, ErrUnknownRange
	}
	if expectedToken > 0 && info.FencingToken != expectedToken {
		return 0, fmt.Errorf("%w: got %d want %d", ErrStaleFencingToken, expectedToken, info.FencingToken)
	}
	info.FencingToken++
	info.DualWriteShard = targetShard
	return info.FencingToken, nil
}

// Cutover atomically switches primary ownership of rangeID to targetShard
// and clears the dual-write target, advancing the fencing token.
func (t *Table) Cutover(rangeID, targetShard string, expectedToken int64) (int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.shardSet[targetShard] {
		return 0, ErrUnknownShard
	}
	info, ok := t.ranges[rangeID]
	if !ok {
		return 0, ErrUnknownRange
	}
	if expectedToken > 0 && info.FencingToken != expectedToken {
		return 0, fmt.Errorf("%w: got %d want %d", ErrStaleFencingToken, expectedToken, info.FencingToken)
	}
	info.FencingToken++
	info.PrimaryShard = targetShard
	info.DualWriteShard = ""
	return info.FencingToken, nil
}

// RollbackDualWrite clears DualWriteShard on abort without changing PrimaryShard.
func (t *Table) RollbackDualWrite(rangeID string, expectedToken int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	info, ok := t.ranges[rangeID]
	if !ok {
		return ErrUnknownRange
	}
	if expectedToken > 0 && info.FencingToken != expectedToken {
		return fmt.Errorf("%w: got %d want %d", ErrStaleFencingToken, expectedToken, info.FencingToken)
	}
	info.FencingToken++
	info.DualWriteShard = ""
	return nil
}

// Snapshot returns a sorted copy of all range assignments.
func (t *Table) Snapshot() []RangeInfo {
	t.mu.RLock()
	defer t.mu.RUnlock()

	out := make([]RangeInfo, 0, len(t.ranges))
	for _, info := range t.ranges {
		out = append(out, *info)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].RangeID < out[j].RangeID
	})
	return out
}
