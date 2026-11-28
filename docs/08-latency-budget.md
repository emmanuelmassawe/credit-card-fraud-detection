# Latency Budget & Measurement Boundaries (`docs/08-latency-budget.md`)

**Purpose:** Define the exact measurement boundaries and stage-by-stage latency budget targeting `p99 < 50 ms` on the scoring path.  
**Audience:** Performance, backend, streaming, and MLOps engineers.

---

## 1. Measurement Boundaries

| Path | Clock Starts | Clock Stops | Target |
|---|---|---|---|
| Synchronous REST (`POST /predict`) | Request enters FastAPI scoring handler | HTTP response is returned | **`p99 < 50 ms`** |
| Streaming Scoring (`stream-processor`) | Message batch polled from Kafka | Decision record acknowledged by Kafka producer | **`p99 < 50 ms`** |
| End-to-End Stream Latency | Producer event emission (`event_time` / publish time) | `decision_time` on `transactions.decisions` | Report `p50`, `p95`, `p99` (no hard SLA due to broker queueing) |

---

## 2. Stage-by-Stage 50 ms p99 Scoring Budget (Design Target)

| Stage | Prometheus Label (`fraud_stage_latency_seconds{stage=...}`) | Target Budget (`p99`) | Planned Optimization Technique | Measured `p50 / p95 / p99` |
|---|---|---|---|---|
| 1. Deserialize & Validate | `validate` | `<= 3.0 ms` | Pre-compiled Pydantic v2 models / `orjson` | *Pending Phase 3/5 benchmark* |
| 2. Update Streaming State | `state_update` | `<= 10.0 ms` | Single pooled Redis pipeline (`ZADD` + `ZREMRANGEBYSCORE` + `HSET`) | `0.93 / 1.42 / 1.47 ms` *(Phase 2 in-process `fakeredis`; live TCP Redis pending Phase 3/5)* |
| 3. Read Online Features | `feature_read` | `<= 12.0 ms` | Pipelined `RedisFeatureStore.read_online_features` (`fraud_v1` contract via Feast; [ADR-004](adr/ADR-004-feast-online-store-hot-path.md)) | `0.58 / 1.00 / 1.05 ms` *(Phase 2 `fakeredis`; Feast SDK `0.32 / 0.41 / 0.47 ms`)* |
| 4. ONNX Inference | `inference` | `<= 8.0 ms` | Pre-warmed `onnxruntime.InferenceSession`, `float32` NumPy array, tuned `intra_op_num_threads` | **`0.051 / 0.083 / 0.097 ms`** *(vs `25.34 / 27.81 / 30.24 ms` sklearn+XGBoost)* |
| 5. Build & Produce Decision | `produce_decision` | `<= 15.0 ms` | `confluent-kafka` micro-batching (`linger.ms=5`, `compression.type=lz4`, `acks=all`) | *Pending Phase 3/5 benchmark* |
| **Budget Headroom** | — | **`2.0 ms`** | Scheduling & Python GC margin | — |
| **Total Scoring Path** | `fraud_scoring_latency_seconds` | **`< 50.0 ms`** | — | *Pending Phase 5 end-to-end load tests* |

---

## 3. Feast Hot-Path Benchmark Results (Phase 2 Spike)

Recorded by `scripts/benchmark_hot_path.py` (500 single-event iterations, CPU, `fakeredis` in-process backend; raw JSON in `reports/hot_path_benchmark.json`):

1. **Direct pipelined `RedisFeatureStore` (`fraud_scoring/redis_store.py`):**
   - `read_online_features`: `p50 = 0.5785 ms`, `p95 = 1.0019 ms`, `p99 = 1.0504 ms`
   - `update_and_compute_features`: `p50 = 0.9286 ms`, `p95 = 1.4172 ms`, `p99 = 1.4744 ms`
2. **Feast Python SDK (`FeatureStore.get_online_features("fraud_v1")`):**
   - `p50 = 0.3235 ms`, `p95 = 0.4098 ms`, `p99 = 0.4742 ms` (after registry cache warmup; reads pre-materialized snapshots only)
3. **Feast HTTP Feature Server:** Deferred to Phase 3/5 live Docker stack verification alongside live `redis:7` TCP latency.
4. **ONNX Runtime vs Native sklearn+XGBoost Pipeline (38 features):**
   - ONNX Runtime: `p50 = 0.0513 ms`, `p95 = 0.0825 ms`, `p99 = 0.0965 ms`
   - sklearn + XGBoost: `p50 = 25.3403 ms`, `p95 = 27.8108 ms`, `p99 = 30.2377 ms` (**~494× slower at p50**).

Full decision rationale is recorded in [ADR-004](adr/ADR-004-feast-online-store-hot-path.md).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
