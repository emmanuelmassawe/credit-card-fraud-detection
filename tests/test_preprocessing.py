"""
Unit tests for ML preprocessing, feature validation, and sampling
"""

import numpy as np
import pandas as pd
import pytest

from src.data_preprocessing import apply_sampling, build_sampler, preprocess_data
from src.feature_engineering import EXPECTED_FEATURES, validate_features


def _make_sample_df(n_normal: int = 80, n_fraud: int = 20, include_nan: bool = False) -> pd.DataFrame:
    rng = np.random.default_rng(42)
    n_total = n_normal + n_fraud
    data = {col: rng.normal(0, 1, size=n_total) for col in EXPECTED_FEATURES}
    data["Time"] = np.arange(n_total, dtype=float)
    data["Amount"] = np.abs(rng.normal(50, 20, size=n_total))
    data["Class"] = np.array([0] * n_normal + [1] * n_fraud)
    df = pd.DataFrame(data)
    if include_nan:
        df.loc[0, "V1"] = np.nan
    return df


def test_validate_features_orders_columns():
    df = _make_sample_df(10, 5)
    reversed_df = df[list(reversed(df.columns))]
    validated = validate_features(reversed_df)
    assert list(validated.columns) == EXPECTED_FEATURES + ["Class"]


def test_validate_features_missing_column():
    df = _make_sample_df(10, 5).drop(columns=["V14"])
    with pytest.raises(ValueError, match="Missing expected feature columns"):
        validate_features(df)


@pytest.mark.parametrize("strategy", ["SMOTE", "SMOTETomek", "ADASYN", "RandomOverSampler"])
def test_build_sampler_and_apply_sampling(strategy):
    params = {
        "base": {"random_state": 42},
        "sampling": {
            "strategy": strategy,
            "sampling_strategy": "auto",
            "k_neighbors": 3,
        },
    }
    sampler = build_sampler(params)
    assert sampler is not None

    rng = np.random.default_rng(42)
    X = rng.normal(size=(50, 5))
    y = np.array([0] * 40 + [1] * 10)
    X_res, y_res = apply_sampling(X, y, params)
    assert len(X_res) == len(y_res)
    assert (y_res == 1).sum() >= 10


def test_preprocess_data_with_imputation(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    raw_path = tmp_path / "creditcard.csv"
    train_path = tmp_path / "train.csv"
    test_path = tmp_path / "test.csv"

    df = _make_sample_df(80, 20, include_nan=True)
    df.to_csv(raw_path, index=False)

    params = {
        "base": {"random_state": 42, "test_size": 0.2, "target_column": "Class"},
        "data": {
            "raw_data_path": str(raw_path),
            "train_path": str(train_path),
            "test_path": str(test_path),
        },
        "preprocessing": {"numerical_imputer": "median", "scaler": "standard"},
        "sampling": {"strategy": "SMOTE", "sampling_strategy": "auto", "k_neighbors": 3},
    }

    out_train, out_test = preprocess_data(params)
    assert out_train == str(train_path)
    assert out_test == str(test_path)
    assert (tmp_path / "models" / "scaler.pkl").exists()

    train_df = pd.read_csv(train_path)
    test_df = pd.read_csv(test_path)
    assert not train_df.isnull().any().any()
    assert not test_df.isnull().any().any()
    assert train_df["Class"].value_counts()[0] == train_df["Class"].value_counts()[1]
