# Testing Strategy & Verification Guide (`docs/13-testing.md`)

**Purpose:** Document every automated test suite, parity gate, reliability test, and command required to verify the platform.  
**Audience:** Developers, QA/SRE engineers, and reviewers.

---

## 1. Test Suite Map

| Test Module | Coverage Scope |
|---|---|
| `tests/test_api.py` | Baseline FastAPI endpoints (`/`, `/api`, `/health`, `/metrics`, `/predict`, `/predict/batch`, input validation) |
| `tests/test_api_online.py` | Phase 3 online-feature `POST /predict`, `/ready`, pattern rejection, automatic `degraded=true` fallback on Redis failure |
| `tests/test_model.py` | Legacy model/scaler artifact loading and `ModelService` contract compatibility |
| `tests/test_preprocessing.py` | Legacy preprocessing, column ordering, imputation, and imbalanced sampling (`SMOTE`, `SMOTETomek`, `ADASYN`, `RandomOverSampler`) |
| `tests/test_pipeline.py` | Data ingestion, F1 threshold tuning, end-to-end training & evaluation with SQLite MLflow |
| `tests/test_entity_simulation.py` | Deterministic entity assignment, zero `Class` leakage, `demo_burst` isolation |
| `tests/test_feature_parity.py` | Point-in-time parity (`<= 1e-4`) between offline `compute_offline_features_batch` and online `RedisFeatureStore`, lateness & dedupe |
| `tests/test_fraud_scoring.py` | `FraudScoringEngine` online path, Redis failure fallback, vectorized batch parity |
| `tests/test_onnx_parity.py` | End-to-end 6-stage streaming pipeline + automated `<= 1e-5` ONNX parity gate enforcement |
| `tests/test_stream_processor.py` | At-least-once flush-before-commit, poison-message DLQ routing, deduplication, crash-recovery redelivery, Redis outage/recovery, `/healthz`/`/readyz`/`/metrics`, entrypoint wiring |
| `tests/test_simulator.py` | Replay event conformance to `transaction_raw.schema.json`, delayed labels, poison injection |
| `tests/test_observability.py` | Prometheus config & 7 alert rules, Alertmanager routing, 5 provisioned Grafana dashboards, `/alerts/webhook` |
| `tests/test_evidently_job.py` | Evidently `DataDriftPreset` clean vs drifted windows, HTML/JSON output, delayed-label precision/recall/F1, Prometheus gauges |
| `tests/test_k8s_and_loadgen.py` | Kustomize YAML validation, pod security hardening, Strimzi topics, CI/CD workflows, `deploy.sh` syntax, load-test summary checks |

---

## 2. Running Verification Checks

```bash
# Full test suite with coverage across all packages
PYTHONPATH=. pytest tests/ -v --cov=app --cov=src --cov=fraud_scoring --cov=services --cov-report=term-missing

# Code formatting & linting
black --check --line-length 120 app/ src/ flows/ fraud_scoring/ feature_repo/ services/ loadgen/ scripts/ tests/
flake8 app/ src/ flows/ fraud_scoring/ feature_repo/ services/ loadgen/ scripts/ tests/

# Hot-path micro-benchmark (ONNX vs sklearn+XGBoost, RedisFeatureStore, Feast SDK)
PYTHONPATH=. python scripts/benchmark_hot_path.py

# Load test all 4 profiles (baseline, ramp, spike, soak)
PYTHONPATH=. python -m loadgen.run_profiles
```

---

*Last verified against Phase 6 (`49` tests passing).*
