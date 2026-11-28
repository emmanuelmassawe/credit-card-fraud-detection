# ADR-012: Model Promotion and Rollback

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
In production fraud detection, releasing a model with broken ONNX conversion, degraded PR-AUC/Recall, or unversioned thresholds can silently miss fraud or block legitimate cardholders. Both `stream-processor` and FastAPI need traceable model versions and rapid rollback.

## Decision
1. **MLflow Model Registry Aliases:** Register trained models in MLflow under `credit-card-fraud-xgboost-streaming` (and legacy `credit-card-fraud-xgboost`) using aliases `candidate` and `production`.
2. **Automated Promotion Gate:** A `candidate` model promotes to `production` only if:
   - ONNX parity gate passes (`max_abs_diff <= 1e-5` and 100% binary decision agreement vs native XGBoost),
   - Feature parity gate passes (`online == offline` within `1e-5`),
   - Hold-out test PR-AUC and Recall at optimal threshold meet or exceed the minimum configured baseline gate.
3. **Traceability:** Every `DecisionRecord` and REST response emits `model_version`, `feature_set_version`, and `threshold` (defaulting to the optimal F1 threshold stored in model metadata, overridable via `FRAUD_THRESHOLD`).
4. **Rollback:** Roll back a bad release by reassigning the `production` alias in MLflow to the previous verified model version and triggering a rolling restart (or pinning `MODEL_VERSION` env var in deployment manifests), documented step-by-step in `docs/14-runbooks/`.

## Alternatives Considered
1. **Overwriting `models/model.onnx` in Git without registry aliases:** Loses instant alias-based version history and promotion audit trail.

## Consequences
- **Positive:** Full lineage from any Kafka decision back to Git SHA, DVC data hash, MLflow run ID, model version, and feature service version; fast deterministic rollback.
- **Negative / Trade-offs:** Requires SQLite/DB-backed MLflow tracking URI (`sqlite:///mlflow.db` locally or DagsHub remotely) since MLflow 3.x deprecated filesystem-only tracking stores for registry operations.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
