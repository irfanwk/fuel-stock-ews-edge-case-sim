# Fuel Stock EWS Edge-Case-Aware Detection Simulation

Reproducible Python simulation and deterministic functional verification suite accompanying the manuscript:

> *Edge-Case-Aware Detection Rules for a Fuel Stock Early Warning System in a National Distribution Network: A Design Case Study on a Low-Code Enterprise Platform* (submitted to IJNMT)

## Purpose & Data Confidentiality Notice

All network topologies, tank capacities, safety/cycle stock parameters, demand trajectories, vessel schedules, latency rates, and injected data-quality anomalies in this repository are **100% synthetic and illustrative**. They were **not** calibrated to confidential operational records of PT Pertamina (Persero), and no internal database schemas, table names, endpoints, facility identifiers, or employee data are included.

## What Is Verified

1. **10 Deterministic Functional Edge-Case Tests (`T1`–`T10`):**
   - Regular terminals (`SS > 0`) triggering `Index 1` (`S < 0.50 * SS`) under both `HIGH RISK` and `LOW RISK` 10-day supply horizons.
   - Unconfigured `SS = 0` terminals exercising the Coverage Days fallback (`CD < 1.5`) via `OUTER APPLY` vs silent elimination under `CROSS APPLY ... WHERE safety_stock > 0`.
   - Transit facilities (`DOT = 0`) with healthy stock (`ZERO_DOT` QC isolation) vs shortfall against scheduled outbound transfers.
   - Regional warehouse partition latency resolved by temporal anchoring (`MAX(date)` / latest snapshot roll-forward).
   - Operational **Delivery Lag H+1** (cargo arriving on day `T` displayed on day `T` and credited to pumpable stock on morning `T+1` after berthing, lab ullage checks, and discharge).
   - Five Quality-Control (QC) anomaly flags: `F1_NEG_VAL`, `F2_ZERO_DOT`, `F3_EXTREME_CD`, `F4_IDX1_HIGH_CD`, and `F5_IDX5_LOW_CD`.

2. **30-Seed Synthetic Ablation (`40 facilities × 120 evaluated days = 4,800 facility-days/run`, `144,000` total):**
   - Explicit 10-day warm-up window (`t = -9..0`), 120-day evaluation window (`t = 1..120`), and 10-day post-horizon lookahead tail (`t = 121..130`).
   - Five cumulative detection configurations:
     - `M0`: Naive fixed-DoC baseline (`CD < 1.0`, naive div-by-zero, unanchored, same-day cargo crediting)
     - `M1`: `+ Dynamic Spreading Index 1–5 & Fallback`
     - `M2`: `+ R1 (Zero-DOT Isolation, 5-Flag QC Gate & Transit Transfer Rule)`
     - `M3`: `+ R2 (Temporal Anchoring)`
     - `M4`: `+ R3 (Operational Delivery Lag H+1)` — Full Proposed Pipeline
   - **SQL Join Audit (`M4`):** Contrasts `OUTER APPLY` (fallback reachable) vs `CROSS APPLY` (`SS > 0` filter silently dropping all 4 unconfigured `SS = 0` terminals).
   - **10-Day Horizon Risk Triage (`M4`):** Evaluates 3-class (`HIGH RISK`, `LOW RISK`, `NO_SIGNAL`) accuracy and `HIGH RISK` precision/recall/F1 across 34 regular terminals (`4,080` horizon evaluations/run).
   - **Sensitivity Sweeps:** Late-data probability `p_late ∈ {0.00, 0.10, 0.25, 0.40}` and Delivery Lag H+1 compliance `p_lag ∈ {0.00, 0.50, 0.75, 1.00}`.

## Quick Start

Requires Python 3.10+ (standard library only; zero external dependencies).

```bash
python3 simulate_ews_paper5.py
```

Running the script regenerates:
- `simulation_results.json` — Complete structured metrics across all experiments
- `ablation_30runs.csv` — Mean ± SD ablation table (`M0`–`M4`)
- `sensitivity_late_data.csv` — `p_late` sensitivity sweep
- `sensitivity_delivery_lag.csv` — `p_lag` sensitivity sweep
- `illustrative_21day_trajectory.csv` — Synthetic 21-day (`H-10..H+10`) trajectory for the Level 3 visualization schematic
