"""
End-to-end tests for data ingestion, training, and evaluation modules
"""

import json
import pickle

import numpy as np
import pandas as pd
import pytest

from src.data_ingestion import ingest_data
from src.evaluate import evaluate_model, find_best_f1_threshold
from src.feature_engineering import EXPECTED_FEATURES
from src.train import train_model
from src.utils import load_params


def _create_synthetic_csv(path, n_rows: int = 40):
    rng = np.random.default_rng(7)
    data = {col: rng.normal(size=n_rows) for col in EXPECTED_FEATURES}
    data["Time"] = np.arange(n_rows, dtype=float)
    data["Amount"] = np.abs(rng.normal(25, 10, size=n_rows))
    data["Class"] = [0] * (n_rows // 2) + [1] * (n_rows - n_rows // 2)
    pd.DataFrame(data).to_csv(path, index=False)


def test_load_params():
    params = load_params("params.yaml")
    assert params["base"]["target_column"] == "Class"


def test_ingest_data_success_and_missing(tmp_path):
    raw_csv = tmp_path / "creditcard.csv"
    _create_synthetic_csv(raw_csv)

    params = {
        "base": {"target_column": "Class"},
        "data": {"raw_data_path": str(raw_csv)},
    }
    assert ingest_data(params) == str(raw_csv)

    with pytest.raises(FileNotFoundError):
        ingest_data({"base": {"target_column": "Class"}, "data": {"raw_data_path": str(tmp_path / "missing.csv")}})


def test_find_best_f1_threshold():
    y_true = np.array([0, 0, 1, 1])
    y_prob = np.array([0.1, 0.2, 0.8, 0.9])
    threshold = find_best_f1_threshold(y_true, y_prob)
    assert 0.2 < threshold <= 0.9


def test_train_and_evaluate_end_to_end(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'mlflow.db'}")

    train_csv = tmp_path / "train.csv"
    test_csv = tmp_path / "test.csv"
    _create_synthetic_csv(train_csv, n_rows=40)
    _create_synthetic_csv(test_csv, n_rows=20)

    params = {
        "base": {"random_state": 42, "test_size": 0.2, "target_column": "Class"},
        "data": {"train_path": str(train_csv), "test_path": str(test_csv)},
        "preprocessing": {"scaler": "standard"},
        "sampling": {"strategy": "SMOTE"},
        "model": {
            "n_estimators": 5,
            "max_depth": 3,
            "learning_rate": 0.1,
            "min_child_weight": 1,
            "subsample": 0.8,
            "colsample_bytree": 0.8,
            "scale_pos_weight": 1,
        },
    }

    model_path = train_model(params)
    assert (tmp_path / model_path).exists()
    assert (tmp_path / "models" / "run_id.txt").exists()

    with open(tmp_path / model_path, "rb") as f:
        loaded_model = pickle.load(f)
    assert loaded_model is not None

    metrics = evaluate_model(params)
    assert "roc_auc" in metrics
    assert "pr_auc" in metrics
    assert "optimal_f1_threshold" in metrics
    assert (tmp_path / "reports" / "metrics.json").exists()
    assert (tmp_path / "reports" / "confusion_matrix.png").exists()
    assert (tmp_path / "reports" / "roc_curve.png").exists()
    assert (tmp_path / "reports" / "pr_curve.png").exists()

    saved_metrics = json.loads((tmp_path / "reports" / "metrics.json").read_text())
    assert saved_metrics["roc_auc"] == metrics["roc_auc"]
