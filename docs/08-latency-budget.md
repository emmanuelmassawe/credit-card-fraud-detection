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
| 2. Update Streaming State | `state_update` | `<= 10.0 ms` | Single pooled Redis pipeline (`ZADD` + `ZREMRANGEBYSCORE` + `HSET`) | *Pending Phase 3/5 benchmark* |
| 3. Read Online Features | `feature_read` | `<= 12.0 ms` | Pipelined Redis read vs Feast SDK vs Feast server (decided via Phase 2 spike in [ADR-004](adr/ADR-004-feast-online-store-hot-path.md)) | *Pending Phase 2/3 spike* |
| 4. ONNX Inference | `inference` | `<= 8.0 ms` | Pre-warmed `onnxruntime.InferenceSession`, `float32` NumPy array, tuned `intra_op_num_threads` | *Pending Phase 2/5 benchmark* |
| 5. Build & Produce Decision | `produce_decision` | `<= 15.0 ms` | `confluent-kafka` micro-batching (`linger.ms=5`, `compression.type=lz4`, `acks=all`) | *Pending Phase 3/5 benchmark* |
| **Budget Headroom** | — | **`2.0 ms`** | Scheduling & Python GC margin | — |
| **Total Scoring Path** | `fraud_scoring_latency_seconds` | **`< 50.0 ms`** | — | *Pending Phase 5 load tests* |

---

## 3. Feast Hot-Path Benchmark Protocol (Phase 2 Spike)

Before finalizing the hot-path reader in `fraud_scoring`, three options will be benchmarked under identical hardware and concurrency:
1. Feast Python SDK (`FeatureStore.get_online_features`)
2. Feast HTTP Feature Server
3. Direct pipelined Redis client (`redis.asyncio` / `redis-py` `pipeline()`) reading keys governed by Feast entity/feature contracts.

Measured results (`p50`, `p95`, `p99`) will be appended here and recorded in [ADR-004](adr/ADR-004-feast-online-store-hot-path.md).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
