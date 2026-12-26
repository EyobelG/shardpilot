package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shardpilot/shardpilot/internal/migration"
	"github.com/shardpilot/shardpilot/internal/routing"
	"github.com/shardpilot/shardpilot/internal/store"
	"github.com/shardpilot/shardpilot/internal/telemetry"
)

func main() {
	pasAddr := flag.String("pas-addr", "localhost:50051", "Python PAS gRPC server address")
	interval := flag.Duration("interval", 5*time.Second, "Rebalance evaluation interval")
	budgetMB := flag.Int64("budget-mb", 64, "Per-cycle migration budget in MB")
	flag.Parse()

	shards := []string{"shard-0", "shard-1", "shard-2"}
	cluster := store.NewClusterStore(
		store.NewMemoryShard("shard-0", 0.5),
		store.NewMemoryShard("shard-1", 0.5),
		store.NewMemoryShard("shard-2", 0.5),
	)
	table := routing.NewTable(shards, 64, routing.StrategyPAS)
	tel := telemetry.NewCollector(shards)
	coord := migration.NewCoordinator("coord-1", table, cluster, tel)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	log.Printf("ShardPilot Coordinator started (pas=%s, interval=%s)", *pasAddr, *interval)
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("Coordinator shutting down")
			return
		case <-ticker.C:
			plan, err := migration.RequestPASPlan(ctx, *pasAddr, tel, cluster, table, *budgetMB*1024*1024)
			if err != nil {
				log.Printf("PAS gRPC unavailable (%v); skipping cycle", err)
				continue
			}
			for _, act := range plan.Actions {
				log.Printf("Executing PAS action: range=%s %s -> %s (confidence=%.2f)",
					act.RangeId, act.SourceShard, act.TargetShard, act.ConfidenceScore)
				if _, err := coord.Execute(ctx, act.RangeId, act.SourceShard, act.TargetShard); err != nil {
					log.Printf("Migration failed for %s: %v", act.RangeId, err)
				}
			}
		}
	}
}
