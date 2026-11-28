# Baseline Repository Audit (`docs/00-baseline.md`)

**Purpose:** Document the verified factual baseline of the repository prior to implementing the real-time streaming fraud detection platform.  
**Audience:** Project owner, ML/MLOps engineers, software architects, and reviewers.

---

## 1. Audit Scope and Methodology

This audit inspected the repository file tree, source modules, configurations, Docker and Kubernetes manifests, CI/CD workflows, saved model artifacts, `origin/main:agent.md` specification, and executed the formatter, linter, and automated test suite in a clean Python virtual environment.

### Key Inspection Commands Executed

```bash
git status --short
git log origin/main --oneline -n 5
.venv/bin/black --check --line-length 120 app/ src/ flows/ tests/
.venv/bin/flake8 app/ src/ flows/ tests/
.venv/bin/pytest tests/ -v
```

---

## 2. Specification & Branch State Findings

| Item | Expected by `agent.md` | Verified Reality in Workspace | Impact / Action |
|---|---|---|---|
| Specification file (`agent.md`) | Present in repository root | Present on `origin/main` (`f9c78c9`), not yet checked out in local working tree (`a245f34` base + working tree parity with `origin/arena/5e4ac3c9-credit-card-fraud-detection` `59fdb6d`) | Audited directly from `origin/main:agent.md`; sync branch carefully in later implementation phases without losing active branch association |
| Diagram assets (`agent_assets/`) | Referenced in `agent.md` (`agent_assets/media/image1.png`, `image2.png`) | **Not present** anywhere in the working tree or `origin/main` | Documented as missing asset; target architecture and 6-phase roadmap derived directly from `agent.md` prose and recreated in Mermaid |
| Raw dataset (`data/raw/creditcard.csv`) | Kaggle dataset (284,807 rows, 30 features) | Only DVC pointer `data/raw/creditcard.csv.dvc` (`150,828,752` bytes, md5 `e90efcb83d69faf99fcab8b0255024de`) is in Git; raw CSV is absent locally | Phase 2/3 pipeline runs require `dvc pull` or Kaggle download, or synthetic/test fixtures in unit tests |
| Local Python runtime | Python 3.10 (matching `Dockerfile` and CI) | Sandbox runs **Python 3.11.2**; CI matrix tests both `3.10` and `3.11` | Maintain compatibility with Python 3.10+ and pin runtime to `python:3.10-slim` in containers |
| Container & cluster tools | Docker Compose v2 and `kind` / `kubectl` | `docker`, `kubectl`, and `kind` are **not installed** in this sandbox | Compose and `kind` deployment execution/load tests require a Docker-capable host or CI runner |

---

## 3. Component-by-Component Baseline Verification

### 3.1 Data & ML Pipeline (`src/`, `params.yaml`, `dvc.yaml`)
- **`src/data_ingestion.py`**: Validates raw CSV existence, logs shape, columns, memory usage, target distribution, and missing count.
- **`src/feature_engineering.py`**: Implements `EXPECTED_FEATURES` (`Time`, `V1`–`V28`, `Amount`) and `validate_features()`. No stateful or windowed features exist yet.
- **`src/data_preprocessing.py`**: Performs stratified `train_test_split` prior to transformation, applies `SimpleImputer` if missing values exist, scales via `StandardScaler`/`MinMaxScaler`/`RobustScaler`, writes `models/scaler.pkl`, and applies resampling (`SMOTE`, `SMOTETomek`, `ADASYN`, `RandomOverSampler`) on training data only.
- **`src/train.py`**: Trains `XGBClassifier` from `params.yaml`, logs params/model/artifact to MLflow (`MLFLOW_TRACKING_URI` or fallback `sqlite:///mlflow.db`), writes `models/xgboost_model.pkl` (`344,260` bytes) and `models/run_id.txt` (`f20b2cbb5247497fa4f498c16909f192`).
- **`src/evaluate.py`**: Computes `accuracy`, `precision`, `recall`, `f1_score`, `roc_auc`, `pr_auc`, `optimal_f1_threshold`; writes `reports/metrics.json`, `reports/classification_report.txt`, and plots (`confusion_matrix.png`, `roc_curve.png`, `pr_curve.png`).
- **Observed Baseline Metrics (`reports/metrics.json`):**
  - Accuracy: `0.9973` (`99.73%`)
  - Precision: `0.3766` (`37.66%`)
  - Recall: `0.8878` (`88.78%`)
  - F1-Score: `0.5289` (`52.89%`)
  - ROC-AUC: `0.9773` (`97.73%`)
- **Finding:** High recall (`88.78%`) with low precision (`37.66%`) at default `0.5` threshold due to full SMOTE oversampling; `reports/metrics.json` does not yet include `pr_auc` or `optimal_f1_threshold` because it was generated before the `src/evaluate.py` enhancement. Also, `models/scaler.pkl` was pickled with `scikit-learn 1.8.0` and triggers `InconsistentVersionWarning` under `scikit-learn 1.9.1`.

### 3.2 Versioning & Orchestration (`dvc.yaml`, `dvc.lock`, `flows/pipeline_flow.py`)
- `dvc.yaml` defines 3 stages (`data_preprocessing`, `train`, `evaluate`). Small Git-tracked outputs (`models/*`, `reports/*`) use `cache: false`.
- `dvc.lock` still reflects the prior hashes before the `dvc.yaml` / `src/` updates.
- `flows/pipeline_flow.py` implements `fraud_detection_pipeline` in Prefect 3 with retried tasks and optional `dvc_push_task` / `git_push_task`.

### 3.3 Serving API (`app/`) & Frontend (`frontend/`)
- **`app/schemas.py`**: Pydantic v2 models (`TransactionInput`, `PredictionResponse`, `BatchPredictionRequest`, `BatchPredictionResponse`, `HealthResponse`) with `ge=0.0` bounds on `Time`/`Amount`, finite-number checks (`NaN`/`Inf` rejection), and 1,000-item batch cap.
- **`app/model_service.py`**: Loads `models/xgboost_model.pkl` and `models/scaler.pkl`, enforces `FEATURE_NAMES` order, supports `FRAUD_THRESHOLD` env var (default `0.5`), and provides vectorized `batch_predict()`.
- **`app/main.py`**: Exposes `GET /`, `GET /api`, `GET /health`, `GET /metrics` (Prometheus `fraud_predictions_total`, `fraud_prediction_latency_seconds`), `POST /predict`, `POST /predict/batch`, `GET /docs`, `GET /redoc`.
- **`frontend/`**: "FraudShield AI" HTML/CSS/JS UI posting `{ Time, V1..V28, Amount }` to `/predict`.
- **Gap vs Target Architecture:** Inference still relies on `pickle` + `StandardScaler` + `XGBClassifier` (`DataFrame`-based) rather than ONNX Runtime + NumPy arrays, has no `card_id`/`merchant_id` enrichment path, and has no shared `fraud_scoring` package.

### 3.4 Containers, Kubernetes, and CI/CD
- `Dockerfile`: `python:3.10-slim` with `libgomp1`, non-root `appuser`, and `/health` healthcheck.
- `docker-compose.yml`: Single `fraud-detection-app` service; does not yet include Kafka, Redis, Feast, stream processor, simulator, Prometheus, Grafana, Alertmanager, or Evidently.
- `k8s/`: Kustomize manifests (`namespace`, `configmap`, `secret`, `deployment`, `service`, `hpa`) using default overlay only (no `base` + `kind` overlay, no Strimzi, no Redis StatefulSet, no `NetworkPolicy` or `PodDisruptionBudget`).
- `.github/workflows/`: `tests.yml` (Python 3.10 & 3.11), `ci-cd.yml` (tests, `black --check`, `flake8`, Docker build), `docker-publish.yml` (GHCR on tag/release).

---

## 4. Measured Baseline Verification Evidence

Executed in the workspace prior to adding Phase 1 design documentation:

- **Formatting (`black --check --line-length 120 app/ src/ flows/ tests/`):** Passed (`18 files would be left unchanged`).
- **Linting (`flake8 app/ src/ flows/ tests/`):** Passed (`0` errors).
- **Test Suite (`pytest tests/ -v`):** **28 passed, 0 failed** (`94%` combined statement coverage across `app/` and `src/`):
  - `tests/test_api.py`: 10 passed
  - `tests/test_model.py`: 7 passed
  - `tests/test_pipeline.py`: 4 passed
  - `tests/test_preprocessing.py`: 7 passed

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` read from `origin/main` `f9c78c9`).*
