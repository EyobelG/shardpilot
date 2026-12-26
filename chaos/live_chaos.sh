#!/usr/bin/env bash
set -euo pipefail

# Live Docker + Toxiproxy Chaos Test Script
echo "[1/3] Injecting 200ms latency on shard-1 via Toxiproxy..."
curl -s -X POST http://localhost:8474/proxies \
  -H "Content-Type: application/json" \
  -d '{"name":"pg-shard-1","listen":"0.0.0.0:15433","upstream":"postgres-shard-1:5432"}' >/dev/null || true

curl -s -X POST http://localhost:8474/proxies/pg-shard-1/toxics \
  -H "Content-Type: application/json" \
  -d '{"name":"latency_200ms","type":"latency","attributes":{"latency":200,"jitter":20}}' >/dev/null

echo "[2/3] Running Go chaos suite..."
go test -v -race ./chaos/...

echo "[3/3] Cleaning up Toxiproxy toxic..."
curl -s -X DELETE http://localhost:8474/proxies/pg-shard-1/toxics/latency_200ms >/dev/null || true
echo "Done."
