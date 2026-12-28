# Credit Card Fraud Detection — Real-Time Streaming & Low-Latency Scoring Platform

<img width="1360" height="725" alt="image" src="https://github.com/user-attachments/assets/856381c1-f37b-43f8-aabb-bd3c0cc3e377" />
<img width="1363" height="729" alt="image" src="https://github.com/user-attachments/assets/ea53e284-636e-49ac-8afc-ef7c17a53dfb" />



[![Tests](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/tests.yml/badge.svg)](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/tests.yml)
[![CI/CD](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/ci-cd.yml)
[![Python 3.10 | 3.11](https://img.shields.io/badge/python-3.10%20%7C%203.11-blue.svg)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> **Production-grade local streaming fraud detection platform combining Apache Kafka (KRaft), Feast + Redis online sliding-window features, XGBoost exported to ONNX Runtime (`< 50 ms p99` target), FastAPI with automatic degraded fallback, Prometheus + Grafana + Alertmanager, Evidently drift monitoring, and Kubernetes (`kind`) packaging.**

> **Transparency Note:** Because the public Kaggle European cardholder dataset contains only anonymized PCA features (`V1`–`V28`, `Time`, `Amount`), `card_id`, `merchant_id`, and `event_time` are **deterministically simulated** (`src/stream/simulate_entities.py`) without touching `Class`. The streaming platform demonstrates real-time feature engineering, train/serve parity, and reliability engineering on a local cluster—not a real-world card-network accuracy gain or PCI-DSS production deployment.

---

## Architecture

```mermaid
flowchart LR
    SIM["simulator<br/>(Replay + Demo Burst)"] -->|transactions.raw<br/>key=card_id| KAFKA["Apache Kafka (KRaft)<br/>raw | decisions | labels | dlq"]
    KAFKA --> SP["stream-processor<br/>(Validation, Dedupe, State)"]
    SP <-->|Pipelined ZSET + Welford| REDIS["Redis 7.4<br/>Online Feature & Dedupe Store"]
    FEAST["Feast (fraud_v1)<br/>Registry & Offline Parquet"] -.-> REDIS
    SP -->|38-Feature float32| ONNX["fraud_scoring<br/>(ONNX Runtime + Legacy Fallback)"]
    SP -->|decisions| KAFKA
    SP -->|poison events| KAFKA
    API["FastAPI (api :8000)<br/>/predict, /predict/batch, /health, /ready"] -->|Read-Only Online Lookup| REDIS
    API --> ONNX
    SP -->|feature logs| EV["evidently-job (:9091)<br/>Drift & Delayed-Label F1"]
    KAFKA -->|transactions.labels| EV
    PROM["Prometheus (:9090)"] --> API & SP & EV
    PROM --> AM["Alertmanager (:9093)"] --> API
    GRAF["Grafana (:3000)<br/>5 Provisioned Dashboards"] --> PROM
```

---

## One-Command Quick Start

### 1. Full Streaming & Observability Stack (Docker Compose)

```bash
cp .env.example .env
docker compose up -d --build
# Replay transactions + poison message + delayed labels:
docker compose --profile demo up --build --abort-on-container-exit simulator
```

- **Web UI & Swagger Docs:** `http://localhost:8000` / `http://localhost:8000/docs`
- **Grafana (5 Provisioned Dashboards, `admin`/`admin`):** `http://localhost:3000`
- **Prometheus & Alertmanager:** `http://localhost:9090` & `http://localhost:9093`

### 2. Local Kubernetes (`kind` + Strimzi Kafka)

```bash
./deploy.sh kind-up
./deploy.sh deploy
./deploy.sh smoke-test
```

### 3. Local Python Development & Tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. pytest tests/ -v --cov=app --cov=src --cov=fraud_scoring --cov=services
```

---

## Measured Latency & Performance Highlights

Measured on `2 vCPU`, `3.85 GB RAM`, Linux `x86_64` (`commit 423cdb0`, detailed in [`docs/performance.md`](docs/performance.md) & [`docs/08-latency-budget.md`](docs/08-latency-budget.md)):

- **ONNX Runtime vs native sklearn+XGBoost (`38` features):** `0.051 ms` vs `25.34 ms` single-event `p50` (**~494× faster**), verified under a `<= 1e-5` parity gate (`5.77e-08`–`8.94e-08` max diff).
- **Locust REST Path (live `uvicorn`):** `p99 = 8.0 ms` (baseline, `150 RPS`), `11.0 ms` (ramp, `417 RPS`), `34.0 ms` (40-user spike, `817 RPS`), `5.0 ms` (soak, `414 RPS`) with `0` failures.
- **Stream Processor Path (`StreamProcessor` + `fakeredis` + ONNX):** `p99 = 1.24–1.43 ms` per event (`831–992 events/s`).

---

## Documentation Index

| Document | Contents |
|---|---|
| [`docs/00-baseline.md`](docs/00-baseline.md) | Baseline audit of the starting repository |
| [`docs/01-requirements.md`](docs/01-requirements.md) | Functional & non-functional requirements, locked decisions, non-goals |
| [`docs/02-architecture.md`](docs/02-architecture.md) | C4 context/container/component diagrams & ADR index |
| [`docs/03-system-design.md`](docs/03-system-design.md) | Sequence diagrams, Redis state structures, event-time policy, ~8 GB RAM budget |
| [`docs/04-data-contracts.md`](docs/04-data-contracts.md) | Kafka topics, keys, retention & JSON Schemas (`docs/schemas/`) |
| [`docs/05-feature-catalog.md`](docs/05-feature-catalog.md) | All 30 stateless + 8 stateful streaming features (`fraud_v1`) |
| [`docs/06-ml-lifecycle.md`](docs/06-ml-lifecycle.md) | 6-stage DVC pipeline, temporal split, MLflow registry, ONNX parity gate |
| [`docs/07-serving-api.md`](docs/07-serving-api.md) | FastAPI endpoints, online-feature request format, degraded fallback |
| [`docs/08-latency-budget.md`](docs/08-latency-budget.md) | 50 ms `p99` budget breakdown & Feast hot-path benchmark results |
| [`docs/09-reliability.md`](docs/09-reliability.md) | At-least-once semantics, deduplication, failure-mode matrix & test links |
| [`docs/10-observability.md`](docs/10-observability.md) | Prometheus catalog, 7 alert rules, 5 Grafana dashboards, Evidently drift |
| [`docs/11-deployment.md`](docs/11-deployment.md) | Docker Compose & `kind` guides, full environment variable reference |
| [`docs/12-security.md`](docs/12-security.md) | Surrogate tokenization, hardening, secret hygiene, production gaps |
| [`docs/13-testing.md`](docs/13-testing.md) | Test suite breakdown & verification commands |
| [`docs/14-runbooks/`](docs/14-runbooks/) | Operational runbooks for Redis outage, high p99 latency, lag/DLQ, drift/rollback |
| [`docs/adr/`](docs/adr/) | 12 Architecture Decision Records (`ADR-001`–`ADR-012`) |
| [`docs/performance.md`](docs/performance.md) | Measured load-test profiles linked to raw runs under `reports/load/` |
| [`docs/INTERVIEW_NOTES.md`](docs/INTERVIEW_NOTES.md) | Plain-English design rationale, trade-offs & honest limitations |
| [`docs/GLOSSARY.md`](docs/GLOSSARY.md) & [`docs/ROADMAP.md`](docs/ROADMAP.md) | Shared terminology & completed 6-phase roadmap / future extensions |
| [`CHANGELOG.md`](CHANGELOG.md) | Running changelog across all six phases |

---

## Author

**Emmanuel Massawe** — GitHub: [@emmanuelmassawe](https://github.com/emmanuelmassawe) · License: [MIT](https://opensource.org/licenses/MIT)
