# System Architecture (`docs/02-architecture.md`)

**Purpose:** Present the High-Level Design (HLD) of the real-time streaming fraud detection platform using C4 diagrams, component responsibilities, technology mappings, and links to Architecture Decision Records (ADRs).  
**Audience:** Architects, ML/MLOps engineers, backend engineers, and reviewers.

---

## 1. Architectural Overview

The platform extends the synchronous batch-trained FastAPI service into a **dual-path architecture** that shares **one feature contract (Feast + Redis)** and **one scoring engine (`fraud_scoring` + ONNX Runtime)**:

1. **Streaming Path (Read + Write State):** `simulator` / clients publish transactions to `transactions.raw` keyed by `card_id`. The Python `stream-processor` validates, deduplicates, updates per-card/per-merchant state in Redis, builds the feature vector, scores via ONNX Runtime, and publishes decisions to `transactions.decisions` (or malformed events to `transactions.dlq`).
2. **Synchronous REST Path (Read-Only State):** FastAPI (`app/main.py`) handles `POST /predict` and `POST /predict/batch`. When `card_id` and `merchant_id` are supplied, it reads online features from Redis without mutating streaming state and scores via the same `fraud_scoring` package.
3. **Training & Registry Plane:** The DVC pipeline simulates entities, generates offline Parquet feature tables using the shared feature logic, trains XGBoost on a time-based split, exports `models/model.onnx`, enforces the ONNX parity gate, and registers models in MLflow Model Registry (`candidate` / `production`).
4. **Observability Plane:** Prometheus scrapes `api` and `stream-processor`; Grafana renders provisioned dashboards; `evidently-job` computes drift and delayed-label performance; Alertmanager routes alerts.

---

## 2. C4 Level 1 — System Context Diagram

```mermaid
C4Context
    title System Context — Real-Time Credit Card Fraud Detection Platform

    Person(analyst, "Fraud Analyst / Reviewer", "Inspects alerts, Grafana dashboards, Evidently reports, and tests transactions via FraudShield UI")
    Person(mleng, "ML / MLOps Engineer", "Runs DVC training pipelines, promotes models in MLflow, monitors drift and latency")

    System(fraud_platform, "FraudShield Real-Time Platform", "Scores credit card transactions in real time (<50ms p99 scoring) via Kafka streaming and FastAPI REST API using shared Feast/Redis features and ONNX Runtime")

    System_Ext(kaggle_data, "Kaggle Credit Card Dataset", "creditcard.csv (284,807 transactions, DVC tracked)")
    System_Ext(dagshub, "DagsHub Remote", "Optional remote DVC object store and MLflow tracking server")
    System_Ext(alert_webhook, "Alert Receiver", "Local webhook / Slack / email receiver for Alertmanager")

    Rel(analyst, fraud_platform, "Submits transactions & views dashboards", "HTTPS / HTTP")
    Rel(mleng, fraud_platform, "Triggers training, promotes models, runs load tests", "CLI / Git / MLflow UI")
    Rel(kaggle_data, fraud_platform, "Supplies raw transaction data", "DVC / CSV")
    Rel(fraud_platform, dagshub, "Optionally syncs DVC cache & MLflow runs", "HTTPS")
    Rel(fraud_platform, alert_webhook, "Dispatches SLO & drift alerts", "HTTP Webhook")
```

---

## 3. C4 Level 2 — Container Diagram

```mermaid
C4Container
    title Container Diagram — FraudShield Real-Time Platform

    Container(frontend, "FraudShield Web UI", "HTML5 / CSS3 / JS", "Interactive transaction testing interface served by FastAPI")
    Container(api, "FastAPI Serving API", "Python 3.10, FastAPI, Uvicorn", "Exposes /, /health, /metrics, /predict, /predict/batch; uses fraud_scoring")
    Container(simulator, "Transaction Simulator", "Python 3.10, confluent-kafka", "Replays creditcard.csv with simulated card_id, merchant_id, event_time and delayed labels")
    Container(kafka, "Apache Kafka (KRaft)", "Kafka 3.x", "Event backbone: transactions.raw, transactions.decisions, transactions.labels, transactions.dlq")
    Container(stream_proc, "Stream Processor", "Python 3.10, confluent-kafka", "Stateful consumer: validates, dedupes, updates Redis state, scores via fraud_scoring, emits decisions/DLQ")
    ContainerDb(redis, "Redis Online Store", "Redis 7", "Stores per-card/per-merchant rolling windows, Feast online features, and event_id dedupe keys")
    Container(feast_init, "Feast Registry & Materializer", "Feast, Parquet", "Applies entity/feature views and materializes offline Parquet features to Redis")
    Container(ml_pipeline, "DVC + MLflow Pipeline", "XGBoost, ONNX, Prefect", "Trains models on time-based splits, verifies ONNX parity, registers artifacts")
    Container(evidently_job, "Evidently Monitoring Job", "Python, Evidently", "Scheduled drift & delayed-label quality evaluation; exports Prometheus metrics")
    Container(prometheus, "Prometheus & Alertmanager", "Prometheus, Alertmanager", "Scrapes metrics and evaluates latency, lag, drift, and degraded-mode alert rules")
    Container(grafana, "Grafana", "Grafana", "Provisioned dashboards for overview, latency budget, Kafka lag, reliability, and drift")

    Rel(frontend, api, "POST /predict", "JSON/HTTP")
    Rel(simulator, kafka, "Produces transactions.raw & transactions.labels", "Kafka Protocol")
    Rel(kafka, stream_proc, "Polls transactions.raw", "Kafka Protocol")
    Rel(stream_proc, kafka, "Produces transactions.decisions & transactions.dlq", "Kafka Protocol")
    Rel(stream_proc, redis, "Updates windows, dedupe, reads features (pipelined)", "RESP")
    Rel(api, redis, "Reads online features (read-only)", "RESP")
    Rel(feast_init, redis, "Materializes initial offline feature state", "RESP")
    Rel(ml_pipeline, feast_init, "Writes offline Parquet & triggers materialization", "Files / CLI")
    Rel(evidently_job, kafka, "Reads recent decisions & labels", "Kafka Protocol")
    Rel(prometheus, api, "Scrapes /metrics", "HTTP")
    Rel(prometheus, stream_proc, "Scrapes /metrics", "HTTP")
    Rel(prometheus, evidently_job, "Scrapes drift metrics", "HTTP")
    Rel(prometheus, alert_webhook, "Sends firing alerts via Alertmanager", "HTTP")
    Rel(grafana, prometheus, "Queries PromQL metrics", "HTTP")
```

---

## 4. C4 Level 3 — Component Diagram (Scoring Core)

```mermaid
flowchart TB
    subgraph Shared["fraud_scoring (Shared Python Package)"]
        FS_CFG["ScoringConfig (threshold, paths, Redis TTLs)"]
        FS_FEAT["FeatureBuilder & StateSchema (shared offline + online definitions)"]
        FS_REDIS["RedisFeatureClient (pooled + pipelined read/write)"]
        FS_ONNX["ONNXScorer (onnxruntime.InferenceSession + warmup)"]
        FS_LEGACY["LegacyStatelessScorer (degraded-mode fallback)"]
        FS_DECIDE["DecisionEngine (thresholding + DecisionRecord)"]
    end

    subgraph Processor["stream-processor"]
        SP_LOOP["KafkaConsumerLoop (batch poll + SIGTERM drain)"]
        SP_VAL["EventValidator (Pydantic v2 TransactionEvent)"]
        SP_DEDUPE["IdempotencyGuard (event_id SET NX in Redis)"]
        SP_DLQ["DLQProducer (transactions.dlq)"]
        SP_PROD["DecisionProducer (acks=all + offset commit)"]
    end

    subgraph API["app/ (FastAPI)"]
        API_ROUTE["FastAPI Routes (/predict, /predict/batch, /health, /metrics)"]
        API_SVC["ModelService (wraps fraud_scoring, read-only online lookup)"]
    end

    SP_LOOP --> SP_VAL
    SP_VAL -- invalid --> SP_DLQ
    SP_VAL -- valid --> SP_DEDUPE
    SP_DEDUPE -- new event --> FS_REDIS
    FS_REDIS --> FS_FEAT --> FS_ONNX --> FS_DECIDE --> SP_PROD
    FS_REDIS -. Redis unavailable .-> FS_LEGACY --> FS_DECIDE

    API_ROUTE --> API_SVC
    API_SVC --> FS_REDIS
    API_SVC --> FS_ONNX
    API_SVC -. Redis unavailable .-> FS_LEGACY
```

---

## 5. Technology Map

| Architectural Layer | Technology Choice | Rationale | ADR |
|---|---|---|---|
| Event Backbone | Apache Kafka (KRaft, `confluent-kafka`) | Partitioned ordering by `card_id`, durable replay, no ZooKeeper overhead | [ADR-002](adr/ADR-002-topic-partition-key-design.md) |
| Stream Processing | Python consumer service | Locked decision; full control over batching, Redis state, and shared code | [ADR-001](adr/ADR-001-python-stream-consumer.md) |
| Message Serialization | JSON + Pydantic v2 + JSON Schema | Matches existing FastAPI contracts; human-inspectable; strict validation | [ADR-003](adr/ADR-003-message-format-schema-evolution.md) |
| Feature Store | Feast + Redis online + Parquet offline | Locked decision; Feast governs contracts while Redis pipelining hits `<50 ms` | [ADR-004](adr/ADR-004-feast-online-store-hot-path.md) |
| Inference Engine | ONNX Runtime (`onnxruntime`) | Fast C++ runtime, zero-pandas NumPy hot path, shared `fraud_scoring` package | [ADR-007](adr/ADR-007-onnx-runtime-shared-scoring-package.md) |
| ML Lifecycle | DVC + MLflow Model Registry + Prefect | Reproducible stages, ONNX parity gate, alias-based promotion/rollback | [ADR-012](adr/ADR-012-model-promotion-rollback.md) |
| Observability | Prometheus + Grafana + Evidently + Alertmanager | Metrics-as-code, provisioned dashboards, drift + delayed-label monitoring | [ADR-010](adr/ADR-010-monitoring-slos-alert-thresholds.md) |
| Packaging & Cluster | Docker Compose + Kustomize (`base` + `kind`) + Strimzi | Single-command local stack and reproducible local Kubernetes deployment | [ADR-011](adr/ADR-011-kubernetes-packaging-scaling.md) |

---

## 6. Architecture Decision Records Index

- [ADR-001: Python Stream Consumer Instead of Flink or Spark](adr/ADR-001-python-stream-consumer.md)
- [ADR-002: Topic, Partition, and Key Design](adr/ADR-002-topic-partition-key-design.md)
- [ADR-003: Message Format and Schema Evolution](adr/ADR-003-message-format-schema-evolution.md)
- [ADR-004: Feast Integration and the Hot-Path Decision](adr/ADR-004-feast-online-store-hot-path.md)
- [ADR-005: Delivery Semantics and Idempotency](adr/ADR-005-delivery-semantics-idempotency.md)
- [ADR-006: Degraded-Mode Policy](adr/ADR-006-degraded-mode-policy.md)
- [ADR-007: ONNX Runtime and the Shared `fraud_scoring` Package](adr/ADR-007-onnx-runtime-shared-scoring-package.md)
- [ADR-008: Simulated Entities and the Leakage Guard](adr/ADR-008-simulated-entities-leakage-guard.md)
- [ADR-009: Time-Based Split and Train/Serve Parity](adr/ADR-009-time-based-split-train-serve-parity.md)
- [ADR-010: Monitoring Stack, SLOs, and Alert Thresholds](adr/ADR-010-monitoring-slos-alert-thresholds.md)
- [ADR-011: Kubernetes Packaging (Strimzi, Prometheus, Scaling)](adr/ADR-011-kubernetes-packaging-scaling.md)
- [ADR-012: Model Promotion and Rollback](adr/ADR-012-model-promotion-rollback.md)

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
