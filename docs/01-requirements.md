# System Requirements (`docs/01-requirements.md`)

**Purpose:** Define the functional requirements, non-functional requirements (latency, throughput, availability, resource budget), constraints, and explicit non-goals for the real-time streaming fraud detection platform.  
**Audience:** Engineering team, architects, SRE/MLOps engineers, and interviewers.

---

## 1. Functional Requirements

| ID | Requirement | Component(s) | Priority |
|---|---|---|---|
| FR-01 | Replay `creditcard.csv` deterministically with simulated `card_id`, `merchant_id`, and `event_time` (`base_ts + Time`) independent of `Class` (no label leakage). | `src/stream/simulate_entities.py`, `simulator` | Must |
| FR-02 | Publish raw transactions to Kafka topic `transactions.raw` keyed by `card_id` and delayed ground-truth labels to `transactions.labels` keyed by `event_id`. | `simulator`, Kafka | Must |
| FR-03 | Consume `transactions.raw` in a Python stream processor, validate JSON payloads against Pydantic v2 schemas, and route malformed messages to `transactions.dlq` without blocking the partition. | `stream-processor` | Must |
| FR-04 | Deduplicate events by `event_id` in Redis to enforce idempotent processing under at-least-once Kafka delivery. | `stream-processor`, Redis | Must |
| FR-05 | Maintain per-card and per-merchant sliding/running state in Redis and compute the starter streaming features (`card_txn_count_1m/_5m/_1h`, `card_amount_sum_1h`, `card_amount_zscore`, `card_secs_since_last_txn`, `card_distinct_merchants_1h`, `merchant_txn_count_1h`) using one shared feature module. | `fraud_scoring` / shared feature module, Redis, Feast | Must |
| FR-06 | Register entities (`card`, `merchant`), offline Parquet sources, push sources, and a named feature service (`fraud_v1`) in Feast. | Feast repo | Must |
| FR-07 | Score transactions with ONNX Runtime via a shared `fraud_scoring` package and publish decision events (`score`, `decision`, `threshold`, `model_version`, `feature_set_version`, `degraded`, timings) to `transactions.decisions`, committing Kafka offsets only after producer acknowledgment. | `fraud_scoring`, `stream-processor` | Must |
| FR-08 | Degrade gracefully when Redis/online store is unavailable: score using the stateless legacy model on `Time`, `Amount`, `V1`–`V28`, set `degraded=true`, increment degraded/store-error metrics, and auto-recover when Redis returns. | `fraud_scoring`, `stream-processor`, `app/` | Must |
| FR-09 | Preserve backward compatibility for `GET /`, `/api`, `/health`, `/metrics`, `POST /predict`, `POST /predict/batch` (max 1,000 items), and the frontend UI. Extend `POST /predict` and `POST /predict/batch` with optional `card_id` and `merchant_id` for read-only online feature enrichment. | `app/` | Must |
| FR-10 | Extend DVC pipeline (`simulate_entities` -> `build_features` -> `data_preprocessing` [time-based split] -> `train` -> `export_onnx` -> `evaluate`) with an ONNX parity gate and MLflow Model Registry aliases (`candidate`, `production`). | `src/`, `dvc.yaml`, MLflow | Must |
| FR-11 | Provide Grafana provisioned dashboards, Alertmanager rules, and scheduled Evidently drift + delayed-label performance reports exported to Prometheus. | Observability stack | Must |
| FR-12 | Start the full local stack with one `docker compose` command and deploy cleanly to a local `kind` Kubernetes cluster via script. | `docker-compose.yml`, `k8s/`, `deploy.sh` | Must |

---

## 2. Non-Functional Requirements

| ID | Category | Requirement | Measurement / Verification |
|---|---|---|---|
| NFR-01 | Latency (REST) | `POST /predict` scoring path `p99 < 50 ms` (measured from FastAPI request receipt to response emission). | Prometheus `fraud_scoring_latency_seconds{path="rest"}` & Locust runs (`docs/performance.md`) |
| NFR-02 | Latency (Streaming) | Stream scoring path `p99 < 50 ms` (measured from Kafka message poll by `stream-processor` to Kafka producer ack on `transactions.decisions`). | Prometheus `fraud_scoring_latency_seconds{path="stream"}` |
| NFR-03 | End-to-End Latency | Report `p50`, `p95`, `p99` end-to-end latency (`decision_time - producer event timestamp`) honestly with load profile and hardware; no hard SLA target due to queueing. | Decision event timestamps & load-test artifacts |
| NFR-04 | Throughput & Scale | Support baseline, ramp, spike, and soak load profiles; stream processor scales horizontally up to topic partition count. | Locust + Kafka load generator (`reports/load/`) |
| NFR-05 | Reliability | Zero lost committed work and zero duplicate decisions on consumer crash/restart; bounded retry + DLQ isolation for poison messages; clean `SIGTERM` drain. | Chaos / kill-and-restart integration tests |
| NFR-06 | Train/Serve Parity | Online streaming features match offline point-in-time Parquet features within `1e-5` floating-point tolerance; ONNX scores match native XGBoost within `1e-5` and identical binary decisions. | `test_feature_parity.py` & ONNX parity gate |
| NFR-07 | Resource Budget | Entire local Docker Compose stack fits within approximately **8 GB RAM** on a developer laptop; real RSS/memory usage measured and documented. | `docker stats` during load tests |
| NFR-08 | Security & Privacy | No committed secrets; `card_id` is a surrogate token; input bounds enforced; non-root containers with dropped capabilities and `NetworkPolicy` in Kubernetes. | Secret scan, schema validation tests, `k8s/` review |

---

## 3. Architectural Constraints (Locked Decisions)

1. **Event Backbone:** Apache Kafka in KRaft mode (no ZooKeeper); `confluent-kafka` Python client.
2. **Stream Processing:** Plain Python consumer service (no Flink, no Spark Streaming).
3. **Feature Store:** Feast with Redis online store and Parquet offline store.
4. **Model & Inference:** XGBoost exported to ONNX, executed via ONNX Runtime (`onnxruntime`), exposed via FastAPI (no BentoML, no Triton).
5. **Runtime & Toolchain:** Python 3.10 in containers; `black`, `flake8`, `pytest`, DVC, MLflow, Prefect.
6. **Documentation Language:** English across all docs, ADRs, comments, and README.

---

## 4. Explicit Non-Goals (Out of Scope)

- Apache Flink, Apache Spark Streaming, BentoML, or NVIDIA Triton.
- Cloud-managed infrastructure deployments (AWS/GCP/Azure) or multi-region replication.
- Real credit card numbers (PANs), real PII, or production PCI-DSS tokenization vaults.
- GPU inference acceleration.
- Live Server-Sent Events (SSE) decision feed in the frontend UI (tracked in `docs/ROADMAP.md`).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
