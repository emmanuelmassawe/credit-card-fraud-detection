# Engineering & Interview Notes (`docs/INTERVIEW_NOTES.md`)

**Purpose:** Plain-language guide explaining why this platform moved from batch/stateless REST scoring to real-time event streaming, where latency actually goes, what trade-offs were made, and honest limitations.  
**Audience:** Project owner, technical interviewers, and architecture reviewers.

---

## 1. Batch / Stateless REST vs Real-Time Streaming

- **What the original repo did:** Accepted 30 pre-computed features (`Time`, `V1`–`V28`, `Amount`) over HTTP `POST /predict`, scaled them with `pandas` + `StandardScaler`, and ran `XGBoost`. Each transaction was scored **in isolation** with zero memory of what that card or merchant did 30 seconds earlier.
- **Why fraud detection needs streaming state:** Real fraud often shows up as **velocity bursts and behavioral anomalies** across short windows—for example, 6 purchases on the same card across 4 new merchants inside 2 minutes, or an amount 4 standard deviations above that card's running baseline.
- **How this system handles it:**
  1. Transactions flow through Kafka (`transactions.raw`) partitioned by `card_id` so every event for a given card arrives in order at one consumer replica.
  2. The Python `stream-processor` updates sliding time windows (`ZSET`s) and Welford running statistics (`Hash`) in Redis, computes 8 stateful features, joins them with the 30 stateless features, scores with ONNX Runtime, and writes the decision to `transactions.decisions`.
  3. The FastAPI service (`POST /predict`) shares the exact same `fraud_scoring` package to perform read-only online feature lookups when `card_id` and `merchant_id` are provided, while keeping 100% backward compatibility for stateless callers.

---

## 2. Where the Latency Goes (Measured Evidence)

Our target is **`p99 < 50 ms`** on the scoring path. Benchmarking immediately exposed two classic Python ML bottlenecks:

1. **Inference Engine Bottleneck (`25.3 ms` -> `0.05 ms`):**
   - Measuring single-event `sklearn.pipeline.Pipeline(StandardScaler + XGBClassifier).predict_proba()` in Python took **`25.34 ms` at `p50` (`30.24 ms` at `p99`)**—blowing more than half of our entire 50 ms budget on framework/pandas overhead before touching Kafka or Redis.
   - Exporting the exact same `Pipeline` to **ONNX Runtime** (`float32` NumPy arrays, session warmed up at startup, zero per-event pandas) dropped inference to **`0.051 ms` at `p50` (`0.097 ms` at `p99`)**—roughly **494× faster at `p50`**—with a verified `<= 1e-5` parity gate (`5.77e-08` to `8.94e-08` measured max probability difference).
2. **Online Feature Store Hot Path ([ADR-004](adr/ADR-004-feast-online-store-hot-path.md)):**
   - Feast governs our offline Parquet feature sources, entities (`card`, `merchant`), and `FeatureService("fraud_v1")`.
   - On the live hot path, `RedisFeatureStore` executes a single pipelined Redis read/write (`~0.58–0.93 ms` p50 in `fakeredis`, plus ~0.5–1.5 ms loopback TCP in Docker/Kubernetes), evaluating exact sliding windows and Welford updates identically to offline training backfill.

---

## 3. Key Trade-Offs We Chose Deliberately

| Choice | What We Gained | What We Traded Away |
|---|---|---|
| **Python `confluent-kafka` consumer instead of Flink/Spark** | Shared `fraud_scoring` package in Python (zero train/serve feature drift in Java/Scala), tiny RAM footprint (~8 GB Compose stack) | Fewer built-in distributed state-backend operators; scaling capped at partition count (`6`) |
| **At-least-once + Redis `dedupe:{event_id}` instead of Kafka EOS** | Simpler recovery, faster commits (`flush()` before `commit()`), works across Redis outage fallback | If Redis fails *during* an outage, dedupe is temporarily bypassed for that window |
| **Automatic degraded mode (`degraded=true`) on Redis failure** | 100% scoring availability during Redis outages using 30 stateless features | Temporary precision/recall drop on velocity-dependent fraud while `degraded=true` |
| **Chronological `70/15/15` split + SMOTE on train only** | Zero future leakage in evaluation metrics | Lower fraud count in the final 15% test slice requires PR-AUC & threshold tuning on validation |

---

## 4. Honest Limitations to State Up Front

1. **Simulated Entities & Timestamps:** The Kaggle European cardholders dataset has no card IDs, merchant IDs, or real wall-clock timestamps. `card_id`, `merchant_id`, and `event_time` are deterministically simulated (`src/stream/simulate_entities.py`) to demonstrate **streaming engineering and train/serve parity**, not a real-world accuracy gain.
2. **Sandbox Measurement Boundaries:** Docker, `redis-server`, and `kind` were not installed in the build sandbox, so REST load tests (`Locust` -> `uvicorn`) ran over real HTTP while Redis/Kafka streaming benchmarks used `fakeredis` and an in-memory transport harness. Full multi-container Compose integration is automated in `.github/workflows/ci-cd.yml`.
3. **Local-Cluster Security Scope:** Local Kafka uses plaintext listeners and single-broker replication (`RF=1`). Production gaps (multi-broker Kafka, TLS/SASL, Redis Cluster, Vault, and real PCI tokenization) are explicitly documented in [`docs/12-security.md`](12-security.md).

---

*Last verified against Phase 6.*
