"""
Model and ModelService Tests for Credit Card Fraud Detection
"""

import os
import pickle
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from app.model_service import FEATURE_NAMES, ModelService


def test_model_exists():
    """Test if model file exists"""
    model_path = Path(os.getenv("MODEL_PATH", "models/xgboost_model.pkl"))
    assert model_path.exists(), f"Model file not found at {model_path}"


def test_scaler_exists():
    """Test if scaler file exists"""
    scaler_path = Path(os.getenv("SCALER_PATH", "models/scaler.pkl"))
    assert scaler_path.exists(), f"Scaler file not found at {scaler_path}"


def test_model_loads():
    """Test if model can be loaded"""
    model_path = os.getenv("MODEL_PATH", "models/xgboost_model.pkl")
    with open(model_path, "rb") as f:
        model = pickle.load(f)
    assert model is not None


def test_scaler_loads():
    """Test if scaler can be loaded"""
    scaler_path = os.getenv("SCALER_PATH", "models/scaler.pkl")
    with open(scaler_path, "rb") as f:
        scaler = pickle.load(f)
    assert scaler is not None


def test_model_prediction():
    """Test if model can make predictions using DataFrame with feature names"""
    model_path = os.getenv("MODEL_PATH", "models/xgboost_model.pkl")
    scaler_path = os.getenv("SCALER_PATH", "models/scaler.pkl")

    with open(model_path, "rb") as f:
        model = pickle.load(f)
    with open(scaler_path, "rb") as f:
        scaler = pickle.load(f)

    sample_df = pd.DataFrame(np.random.randn(1, len(FEATURE_NAMES)), columns=FEATURE_NAMES)
    scaled_data = scaler.transform(sample_df)
    prediction = model.predict(scaled_data)
    probabilities = model.predict_proba(scaled_data)

    assert prediction is not None
    assert probabilities is not None
    assert prediction[0] in [0, 1]
    assert len(probabilities[0]) == 2
    assert 0 <= probabilities[0][0] <= 1
    assert 0 <= probabilities[0][1] <= 1


def test_model_service_predict_and_batch():
    """Test ModelService single and batch prediction"""
    service = ModelService()
    assert service.is_loaded() is True

    tx = {name: 0.0 for name in FEATURE_NAMES}
    pred, prob = service.predict(tx)
    assert pred in [0, 1]
    assert 0.0 <= prob <= 1.0

    detailed = service.predict_detailed(tx)
    assert set(detailed.keys()) == {"prediction", "prediction_label", "fraud_probability", "confidence"}

    batch = service.batch_predict([tx, tx])
    assert len(batch) == 2
    assert service.batch_predict([]) == []


def test_model_service_missing_file():
    """Test ModelService raises FileNotFoundError for missing artifacts"""
    with pytest.raises(FileNotFoundError):
        ModelService(model_path="models/nonexistent.pkl", scaler_path="models/scaler.pkl")
