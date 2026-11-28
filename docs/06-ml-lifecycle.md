# ML Lifecycle, DVC Pipeline, ONNX Export & Registry (`docs/06-ml-lifecycle.md`)

**Purpose:** Document the 6-stage DVC pipeline, temporal splitting, MLflow experiment/registry workflow, ONNX export parity gate, threshold tuning, and zero-downtime promotion/rollback.  
**Audience:** ML engineers, data scientists, and MLOps reviewers.

---

## 1. Six-Stage Reproducible Pipeline (`dvc.yaml`)

```mermaid
flowchart LR
    RAW["data/raw/creditcard.csv"] --> S1["1. simulate_entities"]
    S1 --> S2["2. build_features"]
    S2 --> FEAST["Feast Parquet Sources (card / merchant)"]
    S2 --> S3["3. data_preprocessing (--mode streaming, 70/15/15 temporal)"]
    S3 --> S4["4. train (--mode streaming, XGBoost + SMOTE)"]
    S4 --> MLF["MLflow Model Registry (candidate alias)"]
    S4 --> S5["5. export_onnx (Pipeline -> ONNX + <=1e-5 parity gate)"]
    S5 --> S6["6. evaluate (Side-by-side + ONNX benchmark)"]
```

| Stage | Module | Inputs | Outputs |
|---|---|---|---|
| `simulate_entities` | `src/stream/simulate_entities.py` | `data/raw/creditcard.csv` | `data/processed/transactions_with_entities.parquet` |
| `build_features` | `src/stream/build_features.py` | `transactions_with_entities.parquet` | `data/processed/features_full.parquet`, `feature_repo/data/{card,merchant}_features.parquet` |
| `data_preprocessing` | `src/data_preprocessing.py --mode streaming` | `features_full.parquet` | `streaming_{train,val,test}.parquet`, `models/feature_scaler.pkl` |
| `train` | `src/train.py --mode streaming` | `streaming_train.parquet`, `feature_scaler.pkl` | `models/streaming_pipeline.pkl`, `models/streaming_xgboost.pkl`, `models/streaming_run_id.txt` |
| `export_onnx` | `src/export_onnx.py --mode streaming` | `streaming_pipeline.pkl`, `streaming_val.parquet` | `models/model.onnx`, `reports/onnx_parity.json` |
| `evaluate` | `src/evaluate.py --mode streaming` | `model.onnx`, `streaming_{val,test}.parquet` | `reports/model_comparison.json`, `reports/onnx_benchmark.json`, `models/streaming_metadata.json` |

---

## 2. Leakage Guards & Temporal Splitting

- **Entity simulation independence (`src/stream/simulate_entities.py`):** `card_id`, `merchant_id`, `event_time`, and `event_id` are generated strictly from row index and `Time` using a seeded RNG without ever reading `Class`. Any `demo_burst` rows are excluded from `build_features` and `data_preprocessing`.
- **Point-in-time backfill (`fraud_scoring/features.py`):** Features for row $i$ at $t_i$ are computed exclusively from prior events ($t < t_i$).
- **Temporal `70 / 15 / 15` split (`src/data_preprocessing.py`):** Events are sorted chronologically by `event_time`. `StandardScaler` and `SMOTE` are fitted strictly on the `70%` training slice; `streaming_val.parquet` and `streaming_test.parquet` remain unscaled so the exported `Pipeline(StandardScaler + XGBClassifier)` ONNX graph is evaluated end-to-end.

---

## 3. ONNX Export & Automated Parity Gate (`src/export_onnx.py`)

- Converts `sklearn.pipeline.Pipeline([('scaler', StandardScaler()), ('xgb', XGBClassifier())])` via `skl2onnx` + `onnxmltools` (`opset=15`, `ai.onnx.ml=3`, `zipmap=False`).
- **Automated parity gate (`verify_onnx_parity`):** Evaluates up to `500` validation rows on both sklearn `Pipeline.predict_proba` and `onnxruntime.InferenceSession`:
  - Fails the build/pipeline if `max_abs_diff > 1e-5` OR if any binary decision diverges at the threshold.
- Legacy 30-feature artifacts (`models/scaler.pkl` + `models/xgboost_model.pkl`) are also exported to `models/legacy_model.onnx` (`max_abs_diff = 8.009e-08`, `0/200` mismatches).

---

## 4. MLflow Tracking, Thresholds & Promotion/Rollback

- **Tracking URI:** Uses `MLFLOW_TRACKING_URI` if set (e.g., DagsHub), defaulting safely to `sqlite:///mlflow.db` (MLflow 3.x compatible).
- **Optimal F1 threshold:** Computed on the temporal validation slice (`find_best_f1_threshold`) and saved to `models/streaming_metadata.json`.
- **Promotion & rollback:** New runs register under `credit-card-fraud-xgboost-streaming` with alias `candidate`. Promoting to `champion` or rolling back is a single alias reassignment plus rolling pod restart (see [ADR-012](adr/ADR-012-model-promotion-rollback.md) and [drift-and-model-rollback.md](14-runbooks/drift-and-model-rollback.md)).

---

## 5. Commands

```bash
# Run full 6-stage DVC pipeline (requires data/raw/creditcard.csv)
dvc repro

# Run Prefect orchestration flow (legacy or streaming)
python flows/pipeline_flow.py

# Export and verify legacy 30-feature ONNX artifact
python -m src.export_onnx --mode legacy
```

---

*Last verified against Phase 6 (`59fdb6d`..`HEAD`).*
