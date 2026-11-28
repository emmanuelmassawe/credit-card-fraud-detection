"""End-to-end tests for the 6-stage streaming ML pipeline and ONNX parity gate."""

import json
from pathlib import Path
import pickle

import numpy as np
import pandas as pd
import pytest

from fraud_scoring.config import ALL_FEATURES
from src.data_preprocessing import preprocess_streaming_data
from src.evaluate import evaluate_streaming_and_compare
from src.export_onnx import export_streaming_onnx, verify_onnx_parity
from src.feature_engineering import EXPECTED_FEATURES
from src.stream.build_features import build_offline_features
from src.stream.simulate_entities import simulate_entities
from src.train import train_streaming_model


def _create_raw_dataset(path: Path, n_rows: int = 160) -> None:
    rng = np.random.default_rng(99)
    data = {col: rng.normal(size=n_rows) for col in EXPECTED_FEATURES}
    data["Time"] = np.arange(n_rows, dtype=float) * 15.0
    data["Amount"] = np.abs(rng.normal(60, 25, size=n_rows))
    # Place minority positives across train/val/test chronological slices
    labels = np.zeros(n_rows, dtype=int)
    labels[10:25] = 1
    labels[118:124] = 1
    labels[142:148] = 1
    data["Class"] = labels
    pd.DataFrame(data).to_csv(path, index=False)


def test_full_streaming_pipeline_and_onnx_parity_gate(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'mlflow.db'}")

    raw_csv = tmp_path / "creditcard.csv"
    _create_raw_dataset(raw_csv, n_rows=160)

    params = {
        "base": {"random_state": 42, "test_size": 0.2, "target_column": "Class"},
        "data": {
            "raw_data_path": str(raw_csv),
            "entities_path": "data/processed/transactions_with_entities.parquet",
            "features_path": "data/processed/features_full.parquet",
            "streaming_train_path": "data/processed/streaming_train.parquet",
            "streaming_val_path": "data/processed/streaming_val.parquet",
            "streaming_test_path": "data/processed/streaming_test.parquet",
        },
        "entities": {
            "seed": 42,
            "num_cards": 30,
            "num_merchants": 10,
            "card_zipf_alpha": 1.2,
            "base_timestamp_utc": "2026-01-01T00:00:00Z",
            "include_demo_burst": True,
        },
        "features": {
            "feature_set_version": "fraud_v1",
            "feast_service_name": "fraud_v1",
            "allowed_lateness_sec": 300,
            "min_history_for_zscore": 5,
            "card_features_parquet": "feature_repo/data/card_features.parquet",
            "merchant_features_parquet": "feature_repo/data/merchant_features.parquet",
        },
        "split": {"mode": "temporal", "train_ratio": 0.70, "val_ratio": 0.15, "test_ratio": 0.15},
        "preprocessing": {"numerical_imputer": "median", "scaler": "standard"},
        "sampling": {"strategy": "SMOTE", "sampling_strategy": "auto", "k_neighbors": 3},
        "model": {
            "name": "xgboost",
            "n_estimators": 10,
            "max_depth": 3,
            "learning_rate": 0.1,
            "min_child_weight": 1,
            "subsample": 0.8,
            "colsample_bytree": 0.8,
            "scale_pos_weight": 1,
        },
        "onnx": {
            "model_path": "models/model.onnx",
            "opset": 15,
            "parity_atol": 1e-5,
            "parity_sample_size": 50,
        },
        "mlflow": {
            "experiment_name": "test-fraud-streaming",
            "streaming_registry_name": "test-fraud-xgb-streaming",
        },
    }

    simulate_entities(params)
    build_offline_features(params)

    # demo_burst rows (15) must be excluded from features_full.parquet (160 normal rows remain)
    full_df = pd.read_parquet(params["data"]["features_path"])
    assert len(full_df) == 160
    assert (tmp_path / "feature_repo/data/card_features.parquet").exists()
    assert (tmp_path / "feature_repo/data/merchant_features.parquet").exists()

    train_p, val_p, test_p = preprocess_streaming_data(params)
    val_df = pd.read_parquet(val_p)
    test_df = pd.read_parquet(test_p)
    assert len(val_df) == 24  # 15% of 160
    assert len(test_df) == 24  # 15% of 160
    assert list(val_df.columns) == [*ALL_FEATURES, "Class"]

    train_streaming_model(params)
    parity_report = export_streaming_onnx(params)
    assert parity_report["passed"] is True
    assert parity_report["max_abs_diff"] <= 1e-5
    assert (tmp_path / "models/model.onnx").exists()

    # Verify parity gate actually blocks when tolerance is impossible or weights diverge
    with open("models/streaming_pipeline.pkl", "rb") as f:
        pipeline = pickle.load(f)
    sample_X = val_df[ALL_FEATURES].to_numpy(dtype=np.float32)
    with pytest.raises(AssertionError):
        verify_onnx_parity(pipeline, Path("models/model.onnx"), sample_X, atol=1e-12)

    comparison = evaluate_streaming_and_compare(params)
    assert "streaming_onnx_38_features" in comparison
    assert (tmp_path / "reports/model_comparison.json").exists()
    assert (tmp_path / "reports/onnx_benchmark.json").exists()
    meta = json.loads((tmp_path / "models/streaming_metadata.json").read_text())
    assert meta["n_features"] == 38
    assert meta["feature_set_version"] == "fraud_v1"
