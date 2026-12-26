"""
Generate publication-quality ShardPilot benchmark plots from results.csv and summary.json.
Styled with the ShardPilot Dark Navy / Electric Blue design palette.
"""

from __future__ import annotations

import csv
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.abspath(__file__))
PLOTS_DIR = os.path.join(ROOT, "plots")
os.makedirs(PLOTS_DIR, exist_ok=True)

BG_CANVAS = "#070B14"
BG_SURFACE = "#0E1628"
BORDER = "#1F2D4A"
TEXT_PRIMARY = "#F1F5F9"
TEXT_SECONDARY = "#94A3B8"
ELECTRIC = "#38BDF8"
AMBER = "#F59E0B"
EMERALD = "#10B981"
INDIGO = "#818CF8"
MUTED = "#64748B"
RED = "#EF4444"


def style_ax(ax: plt.Axes) -> None:
    ax.set_facecolor(BG_SURFACE)
    for spine in ax.spines.values():
        spine.set_color(BORDER)
    ax.tick_params(colors=TEXT_SECONDARY, labelsize=9)
    ax.grid(color=BORDER, linestyle="--", linewidth=0.6, alpha=0.7)


def main() -> None:
    with open(os.path.join(ROOT, "summary.json")) as f:
        summary = json.load(f)

    steps, static_p99, ch_p99, reactive_p99, pas_p99 = [], [], [], [], []
    with open(os.path.join(ROOT, "results.csv")) as f:
        reader = csv.DictReader(f)
        for row in reader:
            steps.append(int(row["step"]))
            static_p99.append(float(row["static_p99"]))
            ch_p99.append(float(row["consistent_hash_p99"]))
            reactive_p99.append(float(row["reactive_p99"]))
            pas_p99.append(float(row["pas_p99"]))

    # 1. p99 Latency Over Time
    fig, ax = plt.subplots(figsize=(8.5, 4.2), facecolor=BG_CANVAS)
    style_ax(ax)
    ax.plot(steps, static_p99, label="Static", color=MUTED, linewidth=1.8, linestyle="--")
    ax.plot(steps, ch_p99, label="Consistent Hash", color=INDIGO, linewidth=1.8)
    ax.plot(steps, reactive_p99, label="Reactive (80% CPU)", color=AMBER, linewidth=2.0)
    ax.plot(steps, pas_p99, label="PAS (Ours)", color=ELECTRIC, linewidth=2.5)
    ax.axvspan(18, 42, color=RED, alpha=0.08, label="Flash-Crowd Surge")
    ax.set_title("p99 Tail Latency Over Time (Flash-Crowd + Zipfian)", color=TEXT_PRIMARY, fontsize=12, fontweight="bold")
    ax.set_xlabel("Time Step (s)", color=TEXT_SECONDARY)
    ax.set_ylabel("Cluster p99 Latency (ms)", color=TEXT_SECONDARY)
    ax.legend(facecolor=BG_SURFACE, edgecolor=BORDER, labelcolor=TEXT_PRIMARY, fontsize=8.5)
    fig.tight_layout()
    fig.savefig(os.path.join(PLOTS_DIR, "p99_latency.png"), dpi=160, facecolor=BG_CANVAS)
    plt.close(fig)

    # 2. Load Imbalance & Regret vs Oracle
    strategies = [r["strategy"] for r in summary]
    imbalances = [r["mean_imbalance"] for r in summary]
    regrets = [r["regret_vs_oracle"] for r in summary]
    oracle_val = summary[0]["oracle_imbalance"]

    fig, ax = plt.subplots(figsize=(7.5, 4.0), facecolor=BG_CANVAS)
    style_ax(ax)
    x = range(len(strategies))
    bars = ax.bar([i - 0.18 for i in x], imbalances, width=0.34, label="Mean Imbalance (max/mean)", color=ELECTRIC)
    ax.bar([i + 0.18 for i in x], regrets, width=0.34, label="Regret vs. Oracle", color=INDIGO)
    ax.axhline(oracle_val, color=EMERALD, linestyle="--", linewidth=1.5, label=f"Oracle Upper Bound ({oracle_val:.2f}x)")
    ax.set_xticks(list(x))
    ax.set_xticklabels(strategies, color=TEXT_PRIMARY)
    ax.set_title("Load Imbalance Ratio & Regret vs. Oracle", color=TEXT_PRIMARY, fontsize=12, fontweight="bold")
    ax.set_ylabel("Ratio", color=TEXT_SECONDARY)
    ax.legend(facecolor=BG_SURFACE, edgecolor=BORDER, labelcolor=TEXT_PRIMARY, fontsize=8.5)
    for b in bars:
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.04, f"{b.get_height():.2f}", ha="center", color=TEXT_PRIMARY, fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(PLOTS_DIR, "imbalance_and_regret.png"), dpi=160, facecolor=BG_CANVAS)
    plt.close(fig)

    # 3. Migration Volume & False Positives
    mig_mb = [r["migration_mb"] for r in summary]
    fps = [r["false_positives"] for r in summary]

    fig, ax1 = plt.subplots(figsize=(7.5, 4.0), facecolor=BG_CANVAS)
    style_ax(ax1)
    ax1.bar([i - 0.18 for i in x], mig_mb, width=0.34, label="Migration Volume (MB)", color=AMBER)
    ax1.set_xticks(list(x))
    ax1.set_xticklabels(strategies, color=TEXT_PRIMARY)
    ax1.set_ylabel("Migration Volume (MB)", color=AMBER)
    ax2 = ax1.twinx()
    ax2.bar([i + 0.18 for i in x], fps, width=0.34, label="False-Positive Migrations", color=RED)
    ax2.set_ylabel("False-Positive Count", color=RED)
    ax2.tick_params(colors=RED, labelsize=9)
    ax1.set_title("Migration Overhead & Thrashing (Hysteresis vs. Reactive)", color=TEXT_PRIMARY, fontsize=12, fontweight="bold")
    fig.tight_layout()
    fig.savefig(os.path.join(PLOTS_DIR, "migration_volume_fp.png"), dpi=160, facecolor=BG_CANVAS)
    plt.close(fig)

    print("Generated benchmark plots in", PLOTS_DIR)


if __name__ == "__main__":
    main()
