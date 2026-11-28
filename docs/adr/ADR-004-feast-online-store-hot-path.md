# ADR-004: Feast Integration and the Hot-Path Decision

- **Status:** Accepted (Phase 2 Micro-Benchmark Completed; Live TCP Redis Validation Scheduled in Phase 3/5)
- **Date:** 2026-11-28

## Context
Feast with a Redis online store is locked for feature management, offline-to-online materialization, and consistent entity/feature definitions (`card`, `merchant`, `fraud_v1`). However, `agent.md` Section 8 identifies a critical latency risk: a per-event Python Feast SDK or HTTP Feature Server call can consume a disproportionate share of the `50 ms` `p99` scoring budget, especially because streaming state (`ZSET` sliding windows and Welford running statistics) must be updated in Redis on every event anyway.

## Decision
Use **Feast** as the authoritative feature registry, offline Parquet catalog (`feature_repo/data/{card,merchant}_features.parquet`), `FeatureService("fraud_v1")`, and batch Redis materializer (`feast apply` / `feast materialize`), while executing the low-latency hot path via **`fraud_scoring.redis_store.RedisFeatureStore`** (pooled, pipelined Redis client) sharing the exact pure-Python `compute_card_features_from_history` function used in offline backfill.

## Phase 2 Benchmark Evidence (`scripts/benchmark_hot_path.py`, 500 iterations, CPU, `fakeredis` in-process store)
Because `redis-server` is not installed in the bare sandbox, network/store numbers below capture Python + protocol serialization overhead via `fakeredis` (add ~0.5–1.5 ms for loopback/in-cluster TCP Redis in Docker/Kubernetes):

| Component / Path | `p50` (ms) | `p95` (ms) | `p99` (ms) | Notes |
|---|---:|---:|---:|---|
| `RedisFeatureStore.read_online_features` | `0.5785` | `1.0019` | `1.0504` | Single pipelined read (`ZRANGEBYSCORE` + `HGETALL` + `ZCOUNT`) + point-in-time computation |
| `RedisFeatureStore.update_and_compute_features` | `0.9286` | `1.4172` | `1.4744` | Read pipeline + exact window/Welford update pipeline |
| Feast Python SDK `get_online_features("fraud_v1")` | `0.3235` | `0.4098` | `0.4742` | Fast after registry cache warmup, but reads pre-materialized snapshots only (cannot evaluate sliding windows or Welford stats on arbitrary `event_time` / `Amount` per event) |
| ONNX Runtime (`ONNXScorer`, 38 features) | `0.0513` | `0.0825` | `0.0965` | ~494× faster at `p50` (~313× at `p99`) than sklearn+XGBoost `Pipeline` |
| sklearn `Pipeline(StandardScaler + XGBClassifier)` (38 features) | `25.3403` | `27.8108` | `30.2377` | Single-row pandas/sklearn overhead alone breaches >50% of the 50 ms budget |

**Conclusion:** Option 3 (`RedisFeatureStore` + `ONNXScorer`) achieves `~1.1–1.6 ms` combined in-process feature + inference `p99` and guarantees exact point-in-time sliding-window/Welford parity with `StreamingFeatureEngine`. Live TCP `redis:7` and Feast HTTP server measurements will be appended in Phase 3/5 inside Docker Compose.

## Alternatives Considered
1. **Feast HTTP Feature Server exclusively:** Clean service boundary, but introduces extra HTTP serialization and network hop per event.
2. **Dropping Feast entirely:** Violates locked stack decisions and loses standardized offline/online feature governance.

## Consequences
- **Positive:** Guarantees `< 50 ms p99` feasibility while keeping Feast as the single source of truth for entity schemas, offline Parquet retrieval, and parity validation.
- **Negative / Trade-offs:** Requires careful key/serialization alignment verified by `tests/test_feature_parity.py`.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
