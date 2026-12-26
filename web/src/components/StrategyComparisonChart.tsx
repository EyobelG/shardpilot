"use client";

import React from "react";

export interface SeriesPoint {
  t: number;
  staticP99: number;
  reactiveP99: number;
  pasP99: number;
}

interface StrategyComparisonChartProps {
  data: SeriesPoint[];
}

export function StrategyComparisonChart({ data }: StrategyComparisonChartProps) {
  const width = 620;
  const height = 210;
  const pad = { top: 16, right: 16, bottom: 26, left: 38 };
  const innerW = width - pad.left - pad.right;
  const innerH = height - pad.top - pad.bottom;

  const maxY = Math.max(40, ...data.flatMap((d) => [d.staticP99, d.reactiveP99, d.pasP99]));

  const toPath = (getter: (d: SeriesPoint) => number) => {
    if (data.length === 0) return "";
    return data
      .map((d, i) => {
        const x = pad.left + (i / Math.max(1, data.length - 1)) * innerW;
        const y = pad.top + innerH - (getter(d) / maxY) * innerH;
        return `${i === 0 ? "M" : "L"} ${x.toFixed(1)} ${y.toFixed(1)}`;
      })
      .join(" ");
  };

  return (
    <div className="rounded-xl border border-sp-border bg-sp-surface p-4">
      <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
        <div>
          <h2 className="text-sm font-semibold text-sp-text tracking-tight">
            Strategy Comparison: p99 Tail Latency (ms)
          </h2>
          <p className="text-xs text-sp-text-secondary">
            Flash-Crowd + Zipfian (alpha=1.2) — Static vs. Reactive vs. PAS
          </p>
        </div>
        <div className="flex items-center gap-4 text-xs font-mono">
          <span className="flex items-center gap-1.5 text-sp-text-muted">
            <span className="h-2 w-2 rounded-full bg-sp-text-muted" />
            Static
          </span>
          <span className="flex items-center gap-1.5 text-sp-warning">
            <span className="h-2 w-2 rounded-full bg-sp-warning" />
            Reactive
          </span>
          <span className="flex items-center gap-1.5 text-sp-electric">
            <span className="h-2 w-2 rounded-full bg-sp-electric" />
            PAS (Ours)
          </span>
        </div>
      </div>

      <svg viewBox={`0 0 ${width} ${height}`} className="w-full h-[200px]">
        {[0, 0.25, 0.5, 0.75, 1].map((frac) => {
          const y = pad.top + innerH * (1 - frac);
          const val = (maxY * frac).toFixed(0);
          return (
            <g key={frac}>
              <line
                x1={pad.left}
                y1={y}
                x2={width - pad.right}
                y2={y}
                stroke="#1F2D4A"
                strokeDasharray="3 3"
              />
              <text
                x={pad.left - 6}
                y={y + 3}
                textAnchor="end"
                fill="#64748B"
                fontSize="10"
                fontFamily="var(--font-jetbrains)"
              >
                {val}
              </text>
            </g>
          );
        })}

        <path d={toPath((d) => d.staticP99)} fill="none" stroke="#64748B" strokeWidth="1.75" strokeOpacity="0.8" />
        <path d={toPath((d) => d.reactiveP99)} fill="none" stroke="#F59E0B" strokeWidth="2" />
        <path d={toPath((d) => d.pasP99)} fill="none" stroke="#38BDF8" strokeWidth="2.5" />

        <text
          x={pad.left}
          y={height - 6}
          fill="#64748B"
          fontSize="10"
          fontFamily="var(--font-jetbrains)"
        >
          t=0s
        </text>
        <text
          x={width - pad.right}
          y={height - 6}
          textAnchor="end"
          fill="#64748B"
          fontSize="10"
          fontFamily="var(--font-jetbrains)"
        >
          t={data.length}s (Flash-Crowd Window)
        </text>
      </svg>
    </div>
  );
}
