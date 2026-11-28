"""
Pytest configuration and fixtures
"""

import pickle
from pathlib import Path

import pandas as pd
import pytest
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler

from app.model_service import FEATURE_NAMES, reset_model_service


@pytest.fixture(scope="session", autouse=True)
def ensure_models_exist(tmp_path_factory):
    """Use committed models if present, otherwise create temporary fallback models."""
    model_path = Path("models/xgboost_model.pkl")
    scaler_path = Path("models/scaler.pkl")

    if model_path.exists() and scaler_path.exists():
        yield
        return

    tmp_dir = tmp_path_factory.mktemp("models")
    tmp_model_path = tmp_dir / "xgboost_model.pkl"
    tmp_scaler_path = tmp_dir / "scaler.pkl"

    df_dummy = pd.DataFrame(
        [[float((i + j) % 5) for j in range(len(FEATURE_NAMES))] for i in range(100)],
        columns=FEATURE_NAMES,
    )
    y_dummy = [i % 2 for i in range(100)]

    scaler = StandardScaler()
    x_scaled = scaler.fit_transform(df_dummy)

    model = RandomForestClassifier(n_estimators=10, random_state=42)
    model.fit(x_scaled, y_dummy)

    with open(tmp_model_path, "wb") as f:
        pickle.dump(model, f)
    with open(tmp_scaler_path, "wb") as f:
        pickle.dump(scaler, f)

    mp = pytest.MonkeyPatch()
    mp.setenv("MODEL_PATH", str(tmp_model_path))
    mp.setenv("SCALER_PATH", str(tmp_scaler_path))
    reset_model_service()
    yield
    mp.undo()
    reset_model_service()
