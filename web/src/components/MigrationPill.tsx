"use client";

import React from "react";

const STEPS = ["BACKFILL", "DUAL_WRITE", "VERIFY", "CUTOVER", "DONE"] as const;
const STEP_LABEL: Record<(typeof STEPS)[number], string> = {
  BACKFILL: "BKF",
  DUAL_WRITE: "DWR",
  VERIFY: "VER",
  CUTOVER: "CUT",
  DONE: "DONE",
};

interface MigrationPillProps {
  migrationId: string;
  rangeId: string;
  source: string;
  target: string;
  state: string;
  fencingToken: number;
  bytesCopied: number;
}

// A flight strip: the paper slip an air-traffic controller slides along a rack
// as an aircraft clears each stage. The migration's own progress reads the
// same way - one ladder of stage tabs, the current one lit, not a rounded pill.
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
  const isRolledBack = state === "ROLLED_BACK";

  return (
    <div className="relative border border-sp-border bg-sp-surface">
      <div className="absolute left-0 top-0 h-2.5 w-2.5 border-l border-t border-sp-border-active" />
      <div className="absolute right-0 top-0 h-2.5 w-2.5 border-r border-t border-sp-border-active" />
      <div className="absolute left-0 bottom-0 h-2.5 w-2.5 border-l border-b border-sp-border-active" />
      <div className="absolute right-0 bottom-0 h-2.5 w-2.5 border-r border-b border-sp-border-active" />

      <div className="flex flex-wrap items-center justify-between gap-2 px-4 pt-3">
        <div className="flex items-center gap-3">
          <span className="font-mono text-xs text-sp-text-muted">{migrationId}</span>
          <span className="text-sm text-sp-text">
            <span className="font-mono text-sp-electric">{rangeId}</span>{" "}
            <span className="font-mono">{source}</span>
            <span className="text-sp-text-muted mx-1">&rarr;</span>
            <span className="font-mono">{target}</span>
          </span>
        </div>
        <div className="flex items-center gap-3 text-xs font-mono text-sp-text-secondary tabular-nums">
          <span>token #{fencingToken}</span>
          <span>{(bytesCopied / (1024 * 1024)).toFixed(2)} MB moved</span>
        </div>
      </div>

      <div className="flex px-4 py-3 gap-px bg-sp-border mt-2">
        {STEPS.map((step, idx) => {
          const isDone = state === "DONE" || (activeIdx > idx && activeIdx !== -1);
          const isCurrent = activeIdx === idx && state !== "DONE";
          return (
            <div
              key={step}
              className={`flex-1 flex items-center justify-center gap-1.5 bg-sp-canvas px-2 py-2.5 text-[11px] font-mono tracking-wide transition-colors ${
                isRolledBack
                  ? "text-sp-critical"
                  : isDone
                  ? "text-sp-healthy"
                  : isCurrent
                  ? "text-sp-electric"
                  : "text-sp-text-muted"
              }`}
            >
              {isCurrent && !isRolledBack && (
                <span className="h-1.5 w-1.5 rounded-full bg-sp-electric animate-pulse" />
              )}
              {STEP_LABEL[step]}
            </div>
          );
        })}
      </div>
      {isRolledBack && (
        <p className="px-4 pb-3 text-[11px] font-mono text-sp-critical">
          rolled back before cutover &mdash; source of truth never left shard {source}
        </p>
      )}
    </div>
  );
}
