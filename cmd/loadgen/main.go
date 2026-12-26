package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/shardpilot/shardpilot/internal/router"
	"github.com/shardpilot/shardpilot/internal/routing"
	"github.com/shardpilot/shardpilot/internal/store"
	"github.com/shardpilot/shardpilot/internal/telemetry"
)

type WorkloadType string

const (
	WorkloadUniform    WorkloadType = "uniform"
	WorkloadZipfian    WorkloadType = "zipfian"
	WorkloadDiurnal    WorkloadType = "diurnal"
	WorkloadFlashCrowd WorkloadType = "flash-crowd"
)

func main() {
	target := flag.String("target", "", "Router HTTP URL (if empty, runs embedded cluster)")
	workload := flag.String("workload", "zipfian", "uniform|zipfian|diurnal|flash-crowd")
	strategy := flag.String("strategy", "pas", "static|consistent_hash|reactive|pas")
	alpha := flag.Float64("alpha", 1.2, "Zipfian skew alpha (>1.0)")
	qpsTarget := flag.Int("qps", 600, "Target requests per second")
	duration := flag.Duration("duration", 15*time.Second, "Run duration")
	workers := flag.Int("workers", 8, "Concurrent client workers")
	seed := flag.Int64("seed", 42, "Deterministic random seed")
	numKeys := flag.Int("keys", 6400, "Total key space size")
	csvOut := flag.String("csv", "", "Optional path to write per-second metrics CSV")
	flag.Parse()

	var proxy *router.Proxy
	var tel *telemetry.Collector
	if *target == "" {
		shards := []string{"shard-0", "shard-1", "shard-2"}
		cluster := store.NewClusterStore(
			store.NewMemoryShard("shard-0", 0.5),
			store.NewMemoryShard("shard-1", 0.5),
			store.NewMemoryShard("shard-2", 0.5),
		)
		table := routing.NewTable(shards, 64, routing.Strategy(*strategy))
		tel = telemetry.NewCollector(shards)
		proxy = router.NewProxy(table, cluster, tel)

		// Pre-seed keys
		ctx := context.Background()
		for i := 0; i < 640; i++ {
			_ = proxy.Put(ctx, fmt.Sprintf("key-%d", i*10), []byte("seed-value-payload"))
		}
	}

	var csvWriter *csv.Writer
	if *csvOut != "" {
		f, err := os.Create(*csvOut)
		if err != nil {
			log.Fatalf("create csv: %v", err)
		}
		defer f.Close()
		csvWriter = csv.NewWriter(f)
		defer csvWriter.Flush()
		_ = csvWriter.Write([]string{"sec", "strategy", "workload", "qps", "p50_ms", "p95_ms", "p99_ms", "imbalance_ratio"})
	}

	log.Printf("Starting loadgen: workload=%s strategy=%s qps=%d duration=%s seed=%d",
		*workload, *strategy, *qpsTarget, *duration, *seed)

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	start := time.Now()
	var wg sync.WaitGroup
	perWorkerQPS := math.Max(1, float64(*qpsTarget)/float64(*workers))
	interval := time.Duration(float64(time.Second) / perWorkerQPS)

	httpClient := &http.Client{Timeout: 2 * time.Second}

	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(*seed + int64(workerID)*997))
			zipf := rand.NewZipf(rng, *alpha, 1.0, uint64(*numKeys-1))
			ticker := time.NewTicker(interval)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					elapsed := time.Since(start).Seconds()
					keyIdx := pickKey(WorkloadType(*workload), rng, zipf, *numKeys, elapsed, duration.Seconds())
					key := fmt.Sprintf("key-%d", keyIdx)
					isWrite := rng.Float64() < 0.25

					if proxy != nil {
						if isWrite {
							_ = proxy.Put(ctx, key, []byte("payload-data-0123456789"))
						} else {
							_, _ = proxy.Get(ctx, key)
						}
					} else {
						doHTTP(ctx, httpClient, *target, key, isWrite)
					}
				}
			}
		}(w)
	}

	// Telemetry reporter
	repTicker := time.NewTicker(1 * time.Second)
	defer repTicker.Stop()
	sec := 0
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			log.Println("Loadgen finished")
			return
		case <-repTicker.C:
			sec++
			if tel != nil {
				qps, lat, _, imb := tel.Snapshot()
				fmt.Printf("[t=%2ds] qps=%6.1f p50=%5.2fms p95=%5.2fms p99=%6.2fms imbalance=%.2f\n",
					sec, qps, lat.P50Ms, lat.P95Ms, lat.P99Ms, imb)
				if csvWriter != nil {
					_ = csvWriter.Write([]string{
						fmt.Sprintf("%d", sec), *strategy, *workload,
						fmt.Sprintf("%.2f", qps),
						fmt.Sprintf("%.3f", lat.P50Ms),
						fmt.Sprintf("%.3f", lat.P95Ms),
						fmt.Sprintf("%.3f", lat.P99Ms),
						fmt.Sprintf("%.4f", imb),
					})
					csvWriter.Flush()
				}
			}
		}
	}
}

func pickKey(w WorkloadType, rng *rand.Rand, zipf *rand.Zipf, numKeys int, elapsed, total float64) int {
	switch w {
	case WorkloadUniform:
		return rng.Intn(numKeys)
	case WorkloadZipfian:
		return int(zipf.Uint64())
	case WorkloadDiurnal:
		// Center shifts smoothly across the keyspace as a sine wave.
		phase := (elapsed / math.Max(1, total)) * 2 * math.Pi
		center := int((0.5 + 0.4*math.Sin(phase)) * float64(numKeys))
		offset := int(rng.NormFloat64() * float64(numKeys) * 0.04)
		idx := (center + offset) % numKeys
		if idx < 0 {
			idx += numKeys
		}
		return idx
	case WorkloadFlashCrowd:
		// Middle 40% of run: 85% of traffic hits keys 0..99 (range r00).
		frac := elapsed / math.Max(1, total)
		if frac >= 0.3 && frac <= 0.7 && rng.Float64() < 0.85 {
			return rng.Intn(100)
		}
		return rng.Intn(numKeys)
	default:
		return rng.Intn(numKeys)
	}
}

func doHTTP(ctx context.Context, client *http.Client, baseURL, key string, isWrite bool) {
	if isWrite {
		body, _ := json.Marshal(map[string]string{"key": key, "value": "payload-data"})
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/kv", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/kv?key="+key, nil)
	if err != nil {
		return
	}
	resp, err := client.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}
