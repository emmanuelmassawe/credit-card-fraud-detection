# Performance & Load Testing Report (`docs/performance.md`)

**Purpose:** Record measured throughput and `p50 / p95 / p99` latency across four standardized load profiles (`baseline`, `ramp`, `spike`, `soak`) against the **`50 ms` `p99` scoring target**.  
**Audience:** Platform, performance, and ML engineering reviewers.

---

## 1. Test Environment & Measurement Caveats

- **Commit SHA:** `423cdb0` (Phase 5 runner `python -m loadgen.run_profiles`)
- **Hardware:** `Linux-6.1.158+-x86_64` (`2` vCPUs, `3.85 GB` RAM, Python `3.11.2`)
- **Software:** FastAPI + Uvicorn (1 worker), Locust `2.47.0`, ONNX Runtime `1.32.0`, XGBoost, `fakeredis` (sandbox does not include Docker or a `redis-server` daemon).
- **Important Boundary Note:**
  - **REST API numbers** were measured end-to-end over real loopback HTTP (`locust --headless` -> `uvicorn app.main:app` -> `ONNXScorer`).
  - **Stream Processor numbers** were measured via `loadgen/kafka_load.py --in-memory` running the real `StreamProcessor` validation, Redis ZSET/Welford feature updates (`fakeredis`), and 38-feature ONNX inference without a live Kafka broker TCP hop (live multi-container Compose TCP RTT adds ~1–4 ms per batch depending on `linger.ms=5`).

---

## 2. Measured Load Test Profiles

### REST Path (`Locust` -> Live FastAPI + ONNX Runtime)

| Profile | Locust Users / Spawn | Requests | Failures | Throughput (RPS) | `p50` (ms) | `p95` (ms) | `p99` (ms) | Target `< 50 ms p99` | Raw Run Folder |
|---|---|---:|---:|---:|---:|---:|---:|---|---|
| **Baseline** | `5` / `5/s` (`6s`) | `752` | `0` | `150.37` | `1.0` | `2.0` | **`8.0`** | Pass | [reports/load/baseline/](../reports/load/baseline/) |
| **Ramp** | `20` / `4/s` (`8s`) | `2,925` | `0` | `417.52` | `2.0` | `6.0` | **`11.0`** | Pass | [reports/load/ramp/](../reports/load/ramp/) |
| **Spike** | `40` / `40/s` (`6s`) | `4,113` | `0` | `817.27` | `14.0` | `23.0` | **`34.0`** | Pass | [reports/load/spike/](../reports/load/spike/) |
| **Soak** | `15` / `5/s` (`12s`) | `4,562` | `0` | `414.34` | `2.0` | `4.0` | **`5.0`** | Pass | [reports/load/soak/](../reports/load/soak/) |

### Stream Processor Path (`StreamProcessor` + Zipf Skew + `ONNXScorer`)

| Profile | Events | Zipf `alpha` | Batch Size | Throughput (events/s) | Per-Event `p50` (ms) | Per-Event `p95` (ms) | Per-Event `p99` (ms) | Raw Run Folder |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| **Baseline** | `300` | `1.0` | `32` | `992.12` | `0.99` | `1.24` | **`1.24`** | [reports/load/baseline/](../reports/load/baseline/) |
| **Ramp** | `600` | `1.2` | `32` | `838.74` | `1.19` | `1.28` | **`1.28`** | [reports/load/ramp/](../reports/load/ramp/) |
| **Spike** | `800` | `1.5` | `32` | `831.95` | `1.19` | `1.35` | **`1.43`** | [reports/load/spike/](../reports/load/spike/) |
| **Soak** | `1,200` | `1.2` | `32` | `861.80` | `1.14` | `1.29` | **`1.35`** | [reports/load/soak/](../reports/load/soak/) |

---

## 3. Reproducing Load Tests

```bash
# Local all-in-one 4-profile runner (stores artifacts under reports/load/)
PYTHONPATH=. python -m loadgen.run_profiles

# Compose stack load profile against live Kafka & API containers
docker compose --profile load up --build --abort-on-container-exit loadgen
```

---

*Each run folder under `reports/load/<profile>/` contains `command.txt`, `locust_stats.csv`, `locust_stats_history.csv`, and `summary.json`.*
