"use client";

import React from "react";
import { Check, Loader2 } from "lucide-react";

const STEPS = ["BACKFILL", "DUAL_WRITE", "VERIFY", "CUTOVER", "DONE"] as const;

interface MigrationPillProps {
  migrationId: string;
  rangeId: string;
  source: string;
  target: string;
  state: string;
  fencingToken: number;
  bytesCopied: number;
}

export function MigrationPill({
  migrationId,
  rangeId,
  source,
  target,
  state,
  fencingToken,
  bytesCopied,
}: MigrationPillProps) {
  const activeIdx = STEPS.indexOf(state as (typeof STEPS)[number]);

  return (
    <div className="rounded-xl border border-sp-border bg-sp-surface p-4">
      <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
        <div className="flex items-center gap-2">
          <span className="font-mono text-xs px-2 py-0.5 rounded bg-sp-elevated border border-sp-border text-sp-electric">
            {migrationId}
          </span>
          <span className="text-sm font-medium text-sp-text">
            Range <span className="font-mono text-sp-electric">{rangeId}</span>:{" "}
            <span className="font-mono">{source}</span> &rarr;{" "}
            <span className="font-mono">{target}</span>
          </span>
        </div>
        <div className="flex items-center gap-3 text-xs font-mono text-sp-text-secondary tabular-nums">
          <span>
            Lease Token: <strong className="text-sp-text">#{fencingToken}</strong>
          </span>
          <span>
            Moved: <strong className="text-sp-text">{(bytesCopied / (1024 * 1024)).toFixed(2)} MB</strong>
          </span>
        </div>
      </div>

      <div className="grid grid-cols-5 gap-2">
        {STEPS.map((step, idx) => {
          const isDone = state === "DONE" || (activeIdx > idx && activeIdx !== -1);
          const isCurrent = activeIdx === idx && state !== "DONE";
          return (
            <div
              key={step}
              className={`flex items-center justify-center gap-1.5 rounded-lg border px-2 py-2 text-[11px] font-mono transition-colors ${
                isDone
                  ? "border-sp-healthy/40 bg-sp-healthy/10 text-sp-healthy"
                  : isCurrent
                  ? "border-sp-migrating/60 bg-sp-migrating/15 text-sp-migrating"
                  : "border-sp-border bg-sp-canvas/50 text-sp-text-muted"
              }`}
            >
              {isDone ? (
                <Check className="h-3.5 w-3.5 shrink-0" />
              ) : isCurrent ? (
                <Loader2 className="h-3.5 w-3.5 shrink-0 animate-spin" />
              ) : null}
              <span className="truncate">{step.replace("_", "-")}</span>
            </div>
          );
        })}
      </div>
    </div>
  );
}
