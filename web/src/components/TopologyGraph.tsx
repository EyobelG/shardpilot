"use client";

import React from "react";

export interface ShardNode {
  shard_id: string;
  healthy: boolean;
  cpu_utilization: number;
  qps: number;
  p99_ms: number;
  total_keys: number;
}

interface TopologyGraphProps {
  shards: ShardNode[];
  activeMigration?: {
    source: string;
    target: string;
    rangeId: string;
    state: string;
  } | null;
}

export function TopologyGraph({ shards, activeMigration }: TopologyGraphProps) {
  // Lay shards out evenly across the viewBox width so any shard count renders
  // without overlap, instead of a fixed 3-slot map.
  const margin = 50;
  const innerWidth = 680 - margin * 2;
  const n = Math.max(1, shards.length);
  const spacing = innerWidth / n;
  const scale = Math.min(1, Math.max(0.5, spacing / 200));
  const positions: Record<string, { x: number; y: number }> = {};
  shards.forEach((s, i) => {
    positions[s.shard_id] = { x: margin + spacing * (i + 0.5), y: 245 };
  });

  const routerPos = { x: 340, y: 58 };

  const statusColor = (s: ShardNode) => {
    if (!s.healthy) return "#EF4444";
    if (s.cpu_utilization >= 0.8) return "#EF4444";
    if (s.cpu_utilization >= 0.65) return "#F59E0B";
    return "#10B981";
  };

  return (
    <div className="topology-grid relative rounded-xl border border-sp-border p-4 overflow-hidden">
      <div className="flex items-center justify-between mb-2">
        <div>
          <h2 className="text-sm font-semibold text-sp-text tracking-tight">
            Live Shard Topology
          </h2>
          <p className="text-xs text-sp-text-secondary">
            Go Query Router &rarr; PostgreSQL 16 Shards (0.5 vCPU cgroup cap)
          </p>
        </div>
        {activeMigration ? (
          <span className="inline-flex items-center gap-1.5 rounded-full bg-sp-elevated border border-sp-migrating/40 px-2.5 py-1 text-[11px] font-mono text-sp-migrating">
            <span className="h-1.5 w-1.5 rounded-full bg-sp-migrating animate-pulse" />
            {activeMigration.rangeId}: {activeMigration.source} &rarr; {activeMigration.target} ({activeMigration.state})
          </span>
        ) : (
          <span className="inline-flex items-center gap-1.5 rounded-full bg-sp-elevated border border-sp-border px-2.5 py-1 text-[11px] font-mono text-sp-text-secondary">
            <span className="h-1.5 w-1.5 rounded-full bg-sp-healthy" />
            Balanced Mesh
          </span>
        )}
      </div>

      <svg viewBox="0 0 680 320" className="w-full h-[290px]">
        <defs>
          <radialGradient id="cyanGlow" cx="50%" cy="50%" r="50%">
            <stop offset="0%" stopColor="rgba(56, 189, 248, 0.22)" />
            <stop offset="100%" stopColor="rgba(56, 189, 248, 0)" />
          </radialGradient>
        </defs>

        {/* Router -> Shard edges */}
        {shards.map((s) => {
          const p = positions[s.shard_id] ?? { x: 340, y: 245 };
          const stroke = s.cpu_utilization >= 0.8 ? "#EF4444" : "#38BDF8";
          return (
            <path
              key={`edge-${s.shard_id}`}
              d={`M ${routerPos.x} ${routerPos.y + 26} C ${routerPos.x} 145, ${p.x} 145, ${p.x} ${p.y - 44}`}
              fill="none"
              stroke={stroke}
              strokeWidth={Math.max(1.5, Math.min(4, s.qps / 120))}
              strokeOpacity={0.7}
              className="animate-flow"
            />
          );
        })}

        {/* Active migration arc between source and target */}
        {activeMigration && positions[activeMigration.source] && positions[activeMigration.target] && (
          <path
            d={`M ${positions[activeMigration.source].x} ${positions[activeMigration.source].y + 44} Q 340 315 ${positions[activeMigration.target].x} ${positions[activeMigration.target].y + 44}`}
            fill="none"
            stroke="#818CF8"
            strokeWidth={2.5}
            className="animate-flow"
          />
        )}

        {/* Go Router Node */}
        <g transform={`translate(${routerPos.x - 105}, ${routerPos.y - 26})`}>
          <rect
            width="210"
            height="52"
            rx="10"
            fill="#16213A"
            stroke="#2E4470"
            strokeWidth="1.5"
          />
          <circle cx="20" cy="26" r="5" fill="#38BDF8" />
          <text x="34" y="23" fill="#F1F5F9" fontSize="12" fontWeight="600">
            Go Query Router
          </text>
          <text x="34" y="39" fill="#94A3B8" fontSize="10" fontFamily="var(--font-jetbrains)">
            OTel + Fencing Proxy
          </text>
        </g>

        {/* Postgres Shard Nodes */}
        {shards.map((s) => {
          const p = positions[s.shard_id] ?? { x: 340, y: 245 };
          const col = statusColor(s);
          const cpuPct = Math.round(s.cpu_utilization * 100);
          return (
            <g
              key={s.shard_id}
              transform={`translate(${p.x - 86 * scale}, ${p.y - 44 * scale}) scale(${scale})`}
            >
              <circle cx="86" cy="44" r="76" fill="url(#cyanGlow)" />
              <rect
                width="172"
                height="88"
                rx="10"
                fill="#0E1628"
                stroke={s.cpu_utilization >= 0.8 ? "#EF4444" : "#2E4470"}
                strokeWidth="1.5"
              />
              <circle cx="18" cy="20" r="4.5" fill={col} />
              <text x="30" y="24" fill="#F1F5F9" fontSize="12" fontWeight="600" fontFamily="var(--font-jetbrains)">
                {s.shard_id}
              </text>
              <rect x="118" y="11" width="42" height="16" rx="4" fill="#16213A" />
              <text x="123" y="22" fill="#94A3B8" fontSize="9.5" fontFamily="var(--font-jetbrains)">
                0.5 CPU
              </text>

              <text x="14" y="48" fill="#94A3B8" fontSize="10.5" fontFamily="var(--font-jetbrains)">
                QPS: <tspan fill="#F1F5F9">{s.qps.toFixed(0)}</tspan>
              </text>
              <text x="95" y="48" fill="#94A3B8" fontSize="10.5" fontFamily="var(--font-jetbrains)">
                p99: <tspan fill={col}>{s.p99_ms.toFixed(1)}ms</tspan>
              </text>

              {/* CPU Bar */}
              <rect x="14" y="62" width="144" height="6" rx="3" fill="#16213A" />
              <rect
                x="14"
                y="62"
                width={Math.max(4, (144 * Math.min(100, cpuPct)) / 100)}
                height="6"
                rx="3"
                fill={col}
              />
              <text x="14" y="80" fill="#64748B" fontSize="9.5" fontFamily="var(--font-jetbrains)">
                CPU {cpuPct}% &middot; {s.total_keys} keys
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
