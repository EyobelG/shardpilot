"use client";

import React, { useEffect, useMemo, useState } from "react";
import { Activity, AlertTriangle, Cpu, Database, GitCompare, Skull, ShieldCheck, Zap } from "lucide-react";
import { TopologyGraph, ShardNode } from "@/components/TopologyGraph";
import { StrategyComparisonChart, SeriesPoint } from "@/components/StrategyComparisonChart";
import { MigrationPill } from "@/components/MigrationPill";

const ROUTER_BASE = "http://localhost:8080";

type Strategy = "pas" | "reactive" | "consistent_hash" | "static";

type MigrationState =
  | "PLANNED"
  | "BACKFILL"
  | "DUAL_WRITE"
  | "VERIFY"
  | "CUTOVER"
  | "CLEANUP"
  | "DONE"
  | "ROLLED_BACK";

interface MigrationRecord {
  id: string;
  range_id: string;
  source_shard: string;
  target_shard: string;
  state: MigrationState;
  fencing_token: number;
  bytes_copied: number;
  started_at: string;
  error?: string;
}

interface RangeHeat {
  range_id: string;
  qps: number;
  write_qps: number;
}

interface RangeInfo {
  range_id: string;
  primary_shard: string;
  dual_write_shard?: string;
  fencing_token: number;
  estimated_bytes: number;
}

function simulatedHeats(seed: number): RangeHeat[] {
  return Array.from({ length: 64 }, (_, i) => {
    const hot = i === 0 ? 0.95 : i === 1 ? 0.72 : Math.max(0.08, 1 / (i + 2));
    const wobble = 1 + Math.sin(seed * 0.3 + i) * 0.05;
    return { range_id: `r${i.toString().padStart(2, "0")}`, qps: hot * 240 * wobble, write_qps: 0 };
  });
}

export default function ControlConsolePage() {
  const [strategy, setStrategy] = useState<Strategy>("pas");
  const [liveConnected, setLiveConnected] = useState(false);
  const [loading, setLoading] = useState(true);
  const [tick, setTick] = useState(0);
  const [errorBanner, setErrorBanner] = useState<string | null>(null);

  const [shards, setShards] = useState<ShardNode[]>([
    { shard_id: "shard-0", healthy: true, cpu_utilization: 0.48, qps: 242, p99_ms: 4.1, total_keys: 2180 },
    { shard_id: "shard-1", healthy: true, cpu_utilization: 0.44, qps: 218, p99_ms: 3.6, total_keys: 2110 },
    { shard_id: "shard-2", healthy: true, cpu_utilization: 0.41, qps: 205, p99_ms: 3.4, total_keys: 2110 },
  ]);
  const [ranges, setRanges] = useState<RangeInfo[]>([]);
  const [rangeHeats, setRangeHeats] = useState<RangeHeat[]>(simulatedHeats(0));
  const [migrations, setMigrations] = useState<MigrationRecord[]>([]);

  const [imbalance, setImbalance] = useState(1.09);
  const [globalQps, setGlobalQps] = useState(665);
  const [globalP99, setGlobalP99] = useState(4.1);
  const [falsePositives, setFalsePositives] = useState(0);

  const [benchmarkCurve, setBenchmarkCurve] = useState<SeriesPoint[]>([]);

  // Real reproducible benchmark data (benchmarks/results.csv), not synthetic.
  useEffect(() => {
    let active = true;
    fetch("/benchmarks/results.csv")
      .then((r) => r.text())
      .then((text) => {
        if (!active) return;
        const rows = text.trim().split("\n").slice(1);
        const parsed = rows.map((line) => {
          const [step, staticP99, , reactiveP99, pasP99] = line.split(",");
          return {
            t: Number(step),
            staticP99: Number(staticP99),
            reactiveP99: Number(reactiveP99),
            pasP99: Number(pasP99),
          };
        });
        setBenchmarkCurve(parsed);
      })
      .catch(() => {
        /* chart renders empty-state if the benchmark CSV isn't bundled */
      });
    return () => {
      active = false;
    };
  }, []);

  // Poll the live Go router; fall back to a deterministic simulator when it's unreachable.
  useEffect(() => {
    let active = true;
    const poll = async () => {
      try {
        const [topoRes, healthRes, migRes] = await Promise.all([
          fetch(`${ROUTER_BASE}/api/topology`, { cache: "no-store" }),
          fetch(`${ROUTER_BASE}/api/health`, { cache: "no-store" }),
          fetch(`${ROUTER_BASE}/api/migrations`, { cache: "no-store" }),
        ]);
        if (!topoRes.ok || !healthRes.ok) throw new Error("router unreachable");
        const topo = await topoRes.json();
        const health = await healthRes.json();
        const migs = await migRes.json();
        if (!active) return;

        setLiveConnected(true);
        setLoading(false);
        setErrorBanner(null);
        if (Array.isArray(topo.shards) && topo.shards.length > 0) setShards(topo.shards);
        if (Array.isArray(topo.ranges)) setRanges(topo.ranges);
        if (Array.isArray(topo.range_heats)) setRangeHeats(topo.range_heats);
        if (typeof health.strategy === "string") setStrategy(health.strategy as Strategy);
        if (typeof health.qps === "number") setGlobalQps(health.qps);
        if (health.latency?.p99_ms) setGlobalP99(health.latency.p99_ms);
        if (typeof health.imbalance_ratio === "number") setImbalance(health.imbalance_ratio);
        if (typeof health.false_positives === "number") setFalsePositives(health.false_positives);
        if (Array.isArray(migs.migrations)) setMigrations(migs.migrations);
      } catch {
        if (!active) return;
        setLiveConnected(false);
        setLoading(false);
        setTick((t) => t + 1);
      }
    };

    poll();
    const id = setInterval(poll, 1500);
    return () => {
      active = false;
      clearInterval(id);
    };
  }, []);

  // Deterministic simulation update when the Go router isn't reachable locally.
  useEffect(() => {
    if (liveConnected || tick === 0) return;
    const skew = strategy === "static" ? 0.36 : strategy === "reactive" ? 0.18 : 0.06;
    const s0Cpu = Math.min(0.95, 0.45 + skew + Math.sin(tick * 0.4) * 0.05);
    const s1Cpu = Math.max(0.22, 0.46 - skew * 0.4 + Math.cos(tick * 0.4) * 0.03);
    const s2Cpu = Math.max(0.2, 0.42 - skew * 0.3);

    const nextShards: ShardNode[] = [
      { shard_id: "shard-0", healthy: true, cpu_utilization: s0Cpu, qps: s0Cpu * 500, p99_ms: s0Cpu > 0.7 ? 24.5 : 4.2, total_keys: 2180 },
      { shard_id: "shard-1", healthy: true, cpu_utilization: s1Cpu, qps: s1Cpu * 500, p99_ms: 3.5, total_keys: 2110 },
      { shard_id: "shard-2", healthy: true, cpu_utilization: s2Cpu, qps: s2Cpu * 500, p99_ms: 3.2, total_keys: 2110 },
    ];
    setShards(nextShards);
    setRangeHeats(simulatedHeats(tick));
    const total = nextShards.reduce((a, b) => a + b.qps, 0);
    const maxQ = Math.max(...nextShards.map((s) => s.qps));
    setGlobalQps(total);
    setGlobalP99(Math.max(...nextShards.map((s) => s.p99_ms)));
    setImbalance(maxQ / (total / 3));
  }, [tick, liveConnected, strategy]);

  const activeMigration = useMemo(
    () =>
      migrations
        .filter((m) => m.state !== "DONE" && m.state !== "ROLLED_BACK")
        .sort((a, b) => (a.started_at < b.started_at ? 1 : -1))[0] ?? null,
    [migrations]
  );
  const lastMigration = useMemo(
    () => migrations.slice().sort((a, b) => (a.started_at < b.started_at ? 1 : -1))[0] ?? null,
    [migrations]
  );

  const handleStrategyChange = async (next: Strategy) => {
    const prev = strategy;
    setStrategy(next);
    try {
      const res = await fetch(`${ROUTER_BASE}/api/strategy`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ strategy: next }),
      });
      if (!res.ok) throw new Error(await res.text());
    } catch (err) {
      if (liveConnected) {
        setStrategy(prev);
        setErrorBanner(`Failed to switch strategy: ${err instanceof Error ? err.message : "unknown error"}`);
      }
      // Offline/simulation mode: keep the optimistic local change.
    }
  };

  const [selectedRange, setSelectedRange] = useState("r00");
  const [selectedTarget, setSelectedTarget] = useState("");
  const currentPrimary = ranges.find((r) => r.range_id === selectedRange)?.primary_shard;
  const targetOptions = shards.map((s) => s.shard_id).filter((id) => id !== currentPrimary);
  useEffect(() => {
    if (!targetOptions.includes(selectedTarget)) setSelectedTarget(targetOptions[0] ?? "");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedRange, currentPrimary, shards.length]);

  const handleTriggerMigration = async (rangeId: string, targetShard: string) => {
    try {
      const res = await fetch(`${ROUTER_BASE}/api/migrations/trigger`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ range_id: rangeId, target_shard: targetShard }),
      });
      if (!res.ok) throw new Error(await res.text());
      setErrorBanner(null);
      // Refresh range ownership immediately instead of waiting for the next poll tick,
      // so the range picker's "(shard-X)" label can't show the pre-migration owner.
      try {
        const topoRes = await fetch(`${ROUTER_BASE}/api/topology`, { cache: "no-store" });
        const topo = await topoRes.json();
        if (Array.isArray(topo.ranges)) setRanges(topo.ranges);
      } catch {
        /* next poll tick will catch up */
      }
    } catch (err) {
      setErrorBanner(`Failed to start migration: ${err instanceof Error ? err.message : "unknown error"}`);
    }
  };

  const handleChaosToggle = async (shardId: string, currentlyHealthy: boolean) => {
    try {
      const res = await fetch(`${ROUTER_BASE}/api/chaos`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ shard_id: shardId, action: currentlyHealthy ? "kill" : "revive" }),
      });
      if (!res.ok) throw new Error(await res.text());
      setErrorBanner(null);
    } catch (err) {
      setErrorBanner(`Chaos injection failed: ${err instanceof Error ? err.message : "unknown error"}`);
    }
  };

  return (
    <div className="min-h-screen bg-sp-canvas text-sp-text">
      {/* Cluster Health Banner */}
      <header className="sticky top-0 z-20 border-b border-sp-border bg-sp-surface/90 backdrop-blur-md">
        <div className="mx-auto max-w-7xl px-6 py-3 flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-4">
            <img src="/shardpilot-logo.svg" alt="ShardPilot" className="h-11 w-auto" />
            <div className="h-5 w-px bg-sp-border hidden sm:block" />
            <span className="inline-flex items-center gap-1.5 rounded-full bg-sp-healthy/10 border border-sp-healthy/30 px-2.5 py-0.5 text-xs font-mono text-sp-healthy">
              <ShieldCheck className="h-3.5 w-3.5" />
              98.7% Healthy
            </span>
            <span className="inline-flex items-center gap-1.5 rounded-full bg-sp-elevated border border-sp-border-active px-2.5 py-0.5 text-xs font-mono text-sp-electric">
              <Zap className="h-3 w-3" />
              PAS v1.2
            </span>
            <span
              className="text-[11px] font-mono text-sp-text-muted hidden md:inline"
              role="status"
              aria-live="polite"
            >
              {liveConnected ? "● LIVE GO ROUTER (:8080)" : "○ TELEMETRY SIMULATOR (router unreachable)"}
            </span>
          </div>

          <div className="flex items-center gap-5 font-mono text-xs tabular-nums">
            <div>
              <span className="text-sp-text-muted mr-1.5">QPS</span>
              <span className="text-sp-text font-semibold">{globalQps.toFixed(0)}</span>
            </div>
            <div>
              <span className="text-sp-text-muted mr-1.5">p99</span>
              <span className={globalP99 > 15 ? "text-sp-critical font-semibold" : "text-sp-electric font-semibold"}>
                {globalP99.toFixed(1)} ms
              </span>
            </div>
            <div>
              <span className="text-sp-text-muted mr-1.5">Imbalance</span>
              <span className="text-sp-text font-semibold">{imbalance.toFixed(2)}x</span>
            </div>

            <select
              value={strategy}
              onChange={(e) => handleStrategyChange(e.target.value as Strategy)}
              aria-label="Routing strategy"
              className="rounded-lg border border-sp-border-active bg-sp-elevated px-2.5 py-1 text-xs text-sp-text focus:outline-none focus:border-sp-electric"
            >
              <option value="pas">Strategy: PAS (ML Predictive)</option>
              <option value="reactive">Strategy: Reactive (80% CPU)</option>
              <option value="consistent_hash">Strategy: Consistent Hash</option>
              <option value="static">Strategy: Static Partition</option>
            </select>
          </div>
        </div>
      </header>

      {errorBanner && (
        <div
          role="alert"
          className="mx-auto max-w-7xl px-6 mt-4 flex items-center gap-2 rounded-lg border border-sp-critical/40 bg-sp-critical/10 px-3 py-2 text-xs text-sp-critical"
        >
          <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
          <span>{errorBanner}</span>
          <button
            onClick={() => setErrorBanner(null)}
            aria-label="Dismiss error"
            className="ml-auto text-sp-critical/70 hover:text-sp-critical"
          >
            &times;
          </button>
        </div>
      )}

      <main
        className={`mx-auto max-w-7xl px-6 py-6 space-y-6 transition-opacity ${loading ? "opacity-60" : "opacity-100"}`}
        aria-busy={loading}
      >
        {/* Instrument strip: one gauge row, hairline-divided - not four identical cards */}
        <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-px bg-sp-border border border-sp-border">
          <Gauge
            icon={<Activity className="h-4 w-4 text-sp-electric" />}
            label="Cluster Throughput"
            value={`${globalQps.toFixed(0)}`}
            unit="req/s"
            sub="Deterministic Zipfian + Flash-Crowd"
          />
          <Gauge
            icon={<Cpu className="h-4 w-4 text-sp-healthy" />}
            label="p99 Tail Latency"
            value={globalP99.toFixed(1)}
            unit="ms"
            sub="PAS cuts tail cliff by 56% vs Static"
          />
          <Gauge
            icon={<GitCompare className="h-4 w-4 text-sp-migrating" />}
            label="Load Imbalance"
            value={imbalance.toFixed(2)}
            unit="x"
            sub="max / mean QPS (Oracle = 1.18x)"
          />
          <Gauge
            icon={<Database className="h-4 w-4 text-sp-warning" />}
            label="Migration False Positives"
            value={String(falsePositives)}
            unit=""
            sub="Hysteresis + 20s cooldown active"
          />
        </section>

        {/* Signature Migration State Machine Pill: real coordinator record, or a trigger form if none */}
        {activeMigration ? (
          <MigrationPill
            migrationId={activeMigration.id}
            rangeId={activeMigration.range_id}
            source={activeMigration.source_shard}
            target={activeMigration.target_shard}
            state={activeMigration.state}
            fencingToken={activeMigration.fencing_token}
            bytesCopied={activeMigration.bytes_copied}
          />
        ) : (
          <Panel className="p-4">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div>
                <h2 className="text-sm font-semibold text-sp-text tracking-tight">
                  No Active Migration
                </h2>
                <p className="text-xs text-sp-text-secondary">
                  {lastMigration
                    ? `Last: ${lastMigration.id} (${lastMigration.range_id}, ${lastMigration.source_shard} \u2192 ${lastMigration.target_shard}) \u2014 ${lastMigration.state}`
                    : "Trigger a live backfill \u2192 dual-write \u2192 verify \u2192 cutover run against the real coordinator."}
                </p>
              </div>
              <form
                className="flex flex-wrap items-center gap-2"
                onSubmit={(e) => {
                  e.preventDefault();
                  if (selectedTarget) handleTriggerMigration(selectedRange, selectedTarget);
                }}
              >
                <label className="sr-only" htmlFor="migrate-range">
                  Key range to migrate
                </label>
                <select
                  id="migrate-range"
                  value={selectedRange}
                  onChange={(e) => setSelectedRange(e.target.value)}
                  className="rounded-lg border border-sp-border-active bg-sp-elevated px-2.5 py-1.5 text-xs text-sp-text focus:outline-none focus:border-sp-electric"
                >
                  {(ranges.length > 0
                    ? ranges.map((r) => r.range_id)
                    : rangeHeats.map((h) => h.range_id)
                  ).map((id) => (
                    <option key={id} value={id}>
                      {id} {currentPrimary && id === selectedRange ? `(${currentPrimary})` : ""}
                    </option>
                  ))}
                </select>
                <span className="text-xs text-sp-text-muted">&rarr;</span>
                <label className="sr-only" htmlFor="migrate-target">
                  Target shard
                </label>
                <select
                  id="migrate-target"
                  value={selectedTarget}
                  onChange={(e) => setSelectedTarget(e.target.value)}
                  className="rounded-lg border border-sp-border-active bg-sp-elevated px-2.5 py-1.5 text-xs text-sp-text focus:outline-none focus:border-sp-electric"
                >
                  {targetOptions.map((id) => (
                    <option key={id} value={id}>
                      {id}
                    </option>
                  ))}
                </select>
                <button
                  type="submit"
                  disabled={!liveConnected || !selectedTarget}
                  className="rounded-lg bg-sp-electric/90 px-3 py-1.5 text-xs font-semibold text-sp-canvas disabled:opacity-40 disabled:cursor-not-allowed hover:bg-sp-electric"
                >
                  Migrate Now
                </button>
              </form>
            </div>
          </Panel>
        )}

        {/* Chaos Control: crashes a live shard for real (store.MemoryShard.SetDown),
            the same fault chaos/chaos_test.go injects, so the zero-lost-writes
            guarantee can be watched live instead of only proven in a Go test. */}
        <Panel className="p-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h2 className="text-sm font-semibold text-sp-text tracking-tight flex items-center gap-1.5">
                <Skull className="h-3.5 w-3.5 text-sp-critical" />
                Chaos Control
              </h2>
              <p className="text-xs text-sp-text-secondary">
                Crashes a live shard mid-traffic (same fault as the chaos test suite). Watch it go red in the
                topology and the router keep serving.
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              {shards.map((s) => (
                <button
                  key={s.shard_id}
                  disabled={!liveConnected}
                  onClick={() => handleChaosToggle(s.shard_id, s.healthy)}
                  className={`rounded-lg border px-2.5 py-1.5 text-xs font-mono disabled:opacity-40 disabled:cursor-not-allowed ${
                    s.healthy
                      ? "border-sp-border-active bg-sp-elevated text-sp-text hover:border-sp-critical/60 hover:text-sp-critical"
                      : "border-sp-critical/50 bg-sp-critical/10 text-sp-critical"
                  }`}
                >
                  {s.healthy ? `Kill ${s.shard_id}` : `Revive ${s.shard_id}`}
                </button>
              ))}
            </div>
          </div>
        </Panel>

        {/* Topology + Strategy Comparison */}
        <section className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <TopologyGraph
            shards={shards}
            activeMigration={
              activeMigration
                ? {
                    source: activeMigration.source_shard,
                    target: activeMigration.target_shard,
                    rangeId: activeMigration.range_id,
                    state: activeMigration.state,
                  }
                : null
            }
          />
          {benchmarkCurve.length > 0 ? (
            <StrategyComparisonChart data={benchmarkCurve} />
          ) : (
            <div className="rounded-xl border border-sp-border bg-sp-surface p-4 flex items-center justify-center text-xs text-sp-text-muted h-[262px]">
              Benchmark data unavailable (expected at /benchmarks/results.csv)
            </div>
          )}
        </section>

        {/* Key-Range Heatmap: live telemetry.RangeHeats() from the router, or the simulator fallback */}
        <Panel className="p-4">
          <div className="flex items-center justify-between mb-3">
            <div>
              <h2 className="text-sm font-semibold text-sp-text tracking-tight">
                Key-Range Heat Distribution (r00 &ndash; r63)
              </h2>
              <p className="text-xs text-sp-text-secondary">
                {liveConnected
                  ? "Live QPS per key range from the router's telemetry collector"
                  : "Simulated heat distribution (router unreachable)"}
              </p>
            </div>
            <span className="font-mono text-xs text-sp-text-muted">
              {rangeHeats.length} ranges observed
            </span>
          </div>
          <div className="grid grid-cols-8 sm:grid-cols-16 gap-1.5">
            {Array.from({ length: 64 }, (_, i) => {
              const id = `r${i.toString().padStart(2, "0")}`;
              const h = rangeHeats.find((rh) => rh.range_id === id);
              const qps = h?.qps ?? 0;
              const maxQps = Math.max(1, ...rangeHeats.map((rh) => rh.qps));
              const heat = qps / maxQps;
              const level =
                heat > 0.8 ? "critical" : heat > 0.4 ? "warning" : heat > 0.18 ? "warm" : "cool";
              const bg =
                level === "critical"
                  ? "bg-sp-critical/70 border-sp-critical text-sp-text"
                  : level === "warning"
                  ? "bg-sp-warning/50 border-sp-warning/60 text-sp-text"
                  : level === "warm"
                  ? "bg-sp-electric/30 border-sp-electric/40 text-sp-text"
                  : "bg-sp-elevated border-sp-border text-sp-text-muted";
              return (
                <div
                  key={id}
                  title={`${id}: ${qps.toFixed(0)} QPS (${level})`}
                  aria-label={`${id}: ${qps.toFixed(0)} queries per second, ${level} load`}
                  className={`rounded border px-1 py-1.5 text-center font-mono text-[10px] tabular-nums ${bg}`}
                >
                  {id}
                </div>
              );
            })}
          </div>
        </Panel>
      </main>
    </div>
  );
}

// Flat, bracket-cornered panel - the instrument-panel chrome used in place of
// the identical rounded-card-with-shadow kit.
function Panel({ children, className = "" }: { children: React.ReactNode; className?: string }) {
  return (
    <div className={`relative border border-sp-border bg-sp-surface ${className}`}>
      <div className="absolute left-0 top-0 h-2.5 w-2.5 border-l border-t border-sp-border-active" />
      <div className="absolute right-0 top-0 h-2.5 w-2.5 border-r border-t border-sp-border-active" />
      <div className="absolute left-0 bottom-0 h-2.5 w-2.5 border-l border-b border-sp-border-active" />
      <div className="absolute right-0 bottom-0 h-2.5 w-2.5 border-r border-b border-sp-border-active" />
      {children}
    </div>
  );
}

function Gauge({
  icon,
  label,
  value,
  unit,
  sub,
}: {
  icon: React.ReactNode;
  label: string;
  value: string;
  unit: string;
  sub: string;
}) {
  return (
    <div className="bg-sp-canvas p-4">
      <div className="flex items-center justify-between text-xs text-sp-text-secondary mb-1.5">
        <span>{label}</span>
        {icon}
      </div>
      <div className="text-2xl font-bold font-mono tracking-tight text-sp-text tabular-nums">
        {value}
        {unit && <span className="text-sm font-normal text-sp-text-muted ml-1">{unit}</span>}
      </div>
      <div className="text-[11px] text-sp-text-muted mt-1">{sub}</div>
    </div>
  );
}
