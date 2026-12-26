package chaos

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shardpilot/shardpilot/internal/migration"
	"github.com/shardpilot/shardpilot/internal/router"
	"github.com/shardpilot/shardpilot/internal/routing"
	"github.com/shardpilot/shardpilot/internal/store"
	"github.com/shardpilot/shardpilot/internal/telemetry"
)

func setupCluster() (*routing.Table, *store.ClusterStore, *telemetry.Collector, *router.Proxy, []*store.MemoryShard) {
	s0 := store.NewMemoryShard("shard-0", 0.5)
	s1 := store.NewMemoryShard("shard-1", 0.5)
	s2 := store.NewMemoryShard("shard-2", 0.5)
	shards := []string{"shard-0", "shard-1", "shard-2"}
	cluster := store.NewClusterStore(s0, s1, s2)
	table := routing.NewTable(shards, 64, routing.StrategyPAS)
	tel := telemetry.NewCollector(shards)
	proxy := router.NewProxy(table, cluster, tel)
	return table, cluster, tel, proxy, []*store.MemoryShard{s0, s1, s2}
}

func TestZeroLostWritesDuringLiveMigration(t *testing.T) {
	table, cluster, tel, proxy, _ := setupCluster()
	coord := migration.NewCoordinator("coord-1", table, cluster, tel)
	coord.BatchInterval = 1 * time.Millisecond

	ctx := context.Background()
	// Seed initial keys in range r00 (key-0 .. key-99 map to r00).
	for i := 0; i < 80; i++ {
		k := fmt.Sprintf("key-%d", i)
		if err := proxy.Put(ctx, k, []byte(fmt.Sprintf("init-%d", i))); err != nil {
			t.Fatalf("seed put failed: %v", err)
		}
	}

	// Track all acknowledged writes from concurrent writers during live migration.
	var acked sync.Map
	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			seq := 0
			for !stop.Load() {
				k := fmt.Sprintf("key-%d", (worker*20+seq)%100)
				val := fmt.Sprintf("w%d-seq%d", worker, seq)
				if err := proxy.Put(ctx, k, []byte(val)); err == nil {
					acked.Store(k, val)
				}
				seq++
				time.Sleep(500 * time.Microsecond)
			}
		}(w)
	}

	time.Sleep(15 * time.Millisecond)
	rec, err := coord.Execute(ctx, "r00", "shard-0", "shard-1")
	if err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("migration failed: %v", err)
	}
	if rec.State != migration.StateDone {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("expected DONE, got %s", rec.State)
	}

	stop.Store(true)
	wg.Wait()

	// Verify ownership moved to shard-1 and zero acknowledged writes were lost.
	info, err := table.GetRange("r00")
	if err != nil || info.PrimaryShard != "shard-1" {
		t.Fatalf("expected r00 primary=shard-1, got %+v (err=%v)", info, err)
	}
	acked.Range(func(k, v any) bool {
		key := k.(string)
		rec, err := proxy.Get(ctx, key)
		if err != nil {
			t.Errorf("lost write for key %s: %v", key, err)
			return true
		}
		if len(rec.Value) == 0 {
			t.Errorf("empty value for key %s", key)
		}
		return true
	})
}

func TestChaosTargetShardCrashMidBackfill(t *testing.T) {
	table, cluster, tel, proxy, shards := setupCluster()
	coord := migration.NewCoordinator("coord-1", table, cluster, tel)
	coord.BatchSize = 10
	coord.BatchInterval = 5 * time.Millisecond

	ctx := context.Background()
	for i := 0; i < 60; i++ {
		if err := proxy.Put(ctx, fmt.Sprintf("key-%d", i), []byte("payload")); err != nil {
			t.Fatalf("seed put: %v", err)
		}
	}

	// Kill target shard (shard-1) mid-backfill.
	go func() {
		time.Sleep(10 * time.Millisecond)
		shards[1].SetDown(true)
	}()

	rec, err := coord.Execute(ctx, "r00", "shard-0", "shard-1")
	if err == nil {
		t.Fatalf("expected migration to fail when target shard crashed")
	}
	if rec.State != migration.StateRolledBack {
		t.Fatalf("expected ROLLED_BACK, got %s", rec.State)
	}

	// Verify source shard-0 still owns r00 and all 60 keys are intact.
	info, _ := table.GetRange("r00")
	if info.PrimaryShard != "shard-0" || info.DualWriteShard != "" {
		t.Fatalf("routing table corrupted after rollback: %+v", info)
	}
	for i := 0; i < 60; i++ {
		if _, err := proxy.Get(ctx, fmt.Sprintf("key-%d", i)); err != nil {
			t.Fatalf("lost key-%d after rollback: %v", i, err)
		}
	}
}

func TestChaosInjectedLatencyDuringDualWrite(t *testing.T) {
	table, cluster, tel, proxy, shards := setupCluster()
	coord := migration.NewCoordinator("coord-1", table, cluster, tel)
	coord.BatchInterval = 1 * time.Millisecond

	ctx := context.Background()
	for i := 0; i < 30; i++ {
		if err := proxy.Put(ctx, fmt.Sprintf("key-%d", i), []byte("v1")); err != nil {
			t.Fatalf("seed put: %v", err)
		}
	}

	// Inject 50ms latency on target shard (simulating Toxiproxy network degradation).
	shards[1].InjectLatency(50 * time.Millisecond)

	rec, err := coord.Execute(ctx, "r00", "shard-0", "shard-1")
	if err != nil {
		t.Fatalf("expected migration to tolerate latency and succeed, got %v", err)
	}
	if rec.State != migration.StateDone {
		t.Fatalf("expected DONE, got %s", rec.State)
	}
	shards[1].InjectLatency(0)
}

func TestChaosCoordinatorRestartMidCutover(t *testing.T) {
	table, cluster, tel, _, _ := setupCluster()

	// Coordinator 1 acquires lease and enables dual-write with token 1 -> 2.
	lease1, err := cluster.AcquireLease("r00", "coord-1", 50*time.Millisecond)
	if err != nil {
		t.Fatalf("acquire lease1: %v", err)
	}
	if lease1.Token != 1 {
		t.Fatalf("expected lease token 1, got %d", lease1.Token)
	}
	dwToken, err := table.SetDualWrite("r00", "shard-1", 1)
	if err != nil {
		t.Fatalf("set dual write: %v", err)
	}

	// Simulate coord-1 crash; lease expires, coord-2 starts up and recovers r00.
	time.Sleep(60 * time.Millisecond)
	coord2 := migration.NewCoordinator("coord-2", table, cluster, tel)
	if err := coord2.RecoverRange(context.Background(), "r00"); err != nil {
		t.Fatalf("coord-2 recovery failed: %v", err)
	}

	// If zombie coord-1 wakes up and tries to cutover with stale token, it MUST be rejected!
	_, err = table.Cutover("r00", "shard-1", dwToken)
	if !errors.Is(err, routing.ErrStaleFencingToken) {
		t.Fatalf("expected ErrStaleFencingToken for zombie coordinator, got %v", err)
	}
}
