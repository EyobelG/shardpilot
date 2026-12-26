package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/shardpilot/shardpilot/internal/migration"
	"github.com/shardpilot/shardpilot/internal/router"
	"github.com/shardpilot/shardpilot/internal/routing"
	"github.com/shardpilot/shardpilot/internal/store"
	"github.com/shardpilot/shardpilot/internal/telemetry"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	strategy := flag.String("strategy", "pas", "Routing strategy: static|consistent_hash|reactive|pas")
	shardsCSV := flag.String("shards", "shard-0,shard-1,shard-2", "Comma-separated shard IDs")
	pgDSNs := flag.String("pg-dsns", "", "Optional comma-separated PostgreSQL DSNs matching -shards")
	cpuCap := flag.Float64("cpu-cap", 0.5, "Simulated vCPU capacity per memory shard")
	flag.Parse()

	shardIDs := strings.Split(*shardsCSV, ",")
	var shardStores []store.ShardStore

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if *pgDSNs != "" {
		dsns := strings.Split(*pgDSNs, ",")
		if len(dsns) != len(shardIDs) {
			log.Fatalf("pg-dsns count (%d) must match shards count (%d)", len(dsns), len(shardIDs))
		}
		for i, id := range shardIDs {
			pg, err := store.NewPostgresShard(ctx, id, dsns[i])
			if err != nil {
				log.Fatalf("failed to connect to postgres shard %s: %v", id, err)
			}
			shardStores = append(shardStores, pg)
		}
	} else {
		for _, id := range shardIDs {
			shardStores = append(shardStores, store.NewMemoryShard(id, *cpuCap))
		}
	}

	cluster := store.NewClusterStore(shardStores...)
	table := routing.NewTable(shardIDs, 64, routing.Strategy(*strategy))
	tel := telemetry.NewCollector(shardIDs)
	proxy := router.NewProxy(table, cluster, tel)
	proxy.Coordinator = migration.NewCoordinator("router-embedded", table, cluster, tel)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           proxy.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("ShardPilot Router listening on %s (strategy=%s, shards=%v)", *addr, *strategy, shardIDs)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("router error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = srv.Shutdown(shutCtx)
}
