# ShardPilot — Visual Identity & Design System

**Aesthetic:** Hybrid AWS/Azure Infrastructure Console  
**Vibe:** Precision-engineered, dark navy slate, electric blue telemetry, emerald health signals, zero visual clutter.

---

## 1. Color Palette

### Core Surfaces (Dark Navy Infrastructure)
| Token | Hex | RGB | Usage |
| :--- | :--- | :--- | :--- |
| `--bg-canvas` | `#070B14` | `7, 11, 20` | Primary app background / deep obsidian navy |
| `--bg-surface` | `#0E1628` | `14, 22, 40` | Cards, panels, sidebar, topology canvas |
| `--bg-elevated` | `#16213A` | `22, 33, 58` | Hover states, modals, dropdowns, active tabs |
| `--border-subtle` | `#1F2D4A` | `31, 45, 74` | 1px structural dividers & card borders |
| `--border-active` | `#2E4470` | `46, 68, 112` | Focused inputs, highlighted shard nodes |

### Brand & Telemetry Accents (Electric Blue)
| Token | Hex | RGB | Usage |
| :--- | :--- | :--- | :--- |
| `--accent-primary` | `#2563EB` | `37, 99, 235` | Primary buttons, active navigation, links |
| `--accent-electric` | `#38BDF8` | `56, 189, 248` | Live data streams, PAS prediction curves, node glows |
| `--accent-cyan-glow` | `rgba(56, 189, 248, 0.16)` | — | Subtle radial glow behind active shard nodes |

### Semantic Status & Health Indicators
| Token | Hex | RGB | Usage |
| :--- | :--- | :--- | :--- |
| `--status-healthy` | `#10B981` | `16, 185, 129` | Healthy shard capacity (e.g., `98.7%`), cutover complete |
| `--status-warning` | `#F59E0B` | `245, 158, 11` | Approaching hotspot, dual-write in progress |
| `--status-critical` | `#EF4444` | `239, 68, 68` | Hot shard saturation, p99 breach, failover |
| `--status-migrating` | `#818CF8` | `129, 140, 248` | Active backfill / data movement streams |

### Typography Colors
| Token | Hex | Usage |
| :--- | :--- | :--- |
| `--text-primary` | `#F1F5F9` | Headings, KPI figures, primary labels |
| `--text-secondary` | `#94A3B8` | Subtitles, axis labels, metadata |
| `--text-muted` | `#64748B` | Timestamps, disabled states, placeholders |

---

## 2. Typography

* **UI & Headings:** `Inter` or `Plus Jakarta Sans` (Weights: 500, 600, 700). Tight tracking (`-0.02em`) on large KPI numbers.
* **Telemetry, Metrics, & Code:** `JetBrains Mono` (Weights: 400, 500) with `font-variant-numeric: tabular-nums` so live p99 and QPS numbers never jitter horizontally.

---

## 3. Signature UI Components

1. **Cluster Health Banner:** Compact top bar with `98.7%` emerald indicator, active strategy badge (`PAS v1.2`), and live QPS / p99 counters.
2. **Interactive Shard Topology Graph:** Dark dot-matrix background (`radial-gradient(#1F2D4A 1px, transparent 1px)`), glowing electric-blue edges showing live traffic flow, and animated indigo arcs during backfill/dual-write.
3. **Strategy Comparison Split View:** Side-by-side time-series charts comparing `Static` (muted gray), `Reactive` (amber), and `PAS` (electric blue) on p99 latency.
4. **Migration State Machine Pill:** Explicit 5-step progress indicator (`BACKFILL -> DUAL-WRITE -> VERIFY -> CUTOVER -> DONE`) with fencing token ID.
