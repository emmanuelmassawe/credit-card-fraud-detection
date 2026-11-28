"""Tests for FastAPI online-feature path, degraded Redis fallback, and readiness endpoints."""

import json
from pathlib import Path

import fakeredis
from fastapi.testclient import TestClient
import numpy as np
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

import app.main as main_mod
from app.model_service import ModelService
from fraud_scoring.config import ALL_FEATURES, ScoringConfig
from fraud_scoring.engine import FraudScoringEngine
from fraud_scoring.onnx_scorer import LegacyStatelessScorer, ONNXScorer
from fraud_scoring.redis_store import OnlineStoreUnavailableError, RedisFeatureStore
from src.export_onnx import convert_pipeline_to_onnx
from tests.test_api import NORMAL_TX


def _make_38f_onnx(path: Path) -> ONNXScorer:
    rng = np.random.default_rng(11)
    X = rng.normal(size=(60, len(ALL_FEATURES))).astype(np.float32)
    y = (X[:, 0] > 0).astype(int)
    pipe = Pipeline(
        [("scaler", StandardScaler()), ("xgb", XGBClassifier(n_estimators=4, max_depth=2, random_state=11))]
    )
    pipe.fit(X, y)
    convert_pipeline_to_onnx(pipe, len(ALL_FEATURES), path, opset=15)
    return ONNXScorer(path, n_features=len(ALL_FEATURES))


def test_predict_online_features_and_redis_degraded_fallback(tmp_path, monkeypatch):
    onnx_scorer = _make_38f_onnx(tmp_path / "model.onnx")
    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    redis_store = RedisFeatureStore(client=fake_redis)

    cfg = ScoringConfig.from_env()
    legacy_scorer = LegacyStatelessScorer(
        legacy_onnx_path=Path("models/legacy_model.onnx"),
        legacy_model_path=Path("models/xgboost_model.pkl"),
        legacy_scaler_path=Path("models/scaler.pkl"),
    )
    engine = FraudScoringEngine(
        config=cfg,
        redis_store=redis_store,
        onnx_scorer=onnx_scorer,
        legacy_scorer=legacy_scorer,
    )
    svc = ModelService(redis_store=redis_store, scoring_engine=engine)

    with TestClient(main_mod.app) as client:
        monkeypatch.setattr(main_mod, "model_service", svc)

        online_payload = {
            **NORMAL_TX,
            "card_id": "card_00042",
            "merchant_id": "merch_0007",
            "event_time": "2026-01-01T00:05:00Z",
        }
        res = client.post("/predict", json=online_payload)
        assert res.status_code == 200
        body = res.json()
        assert body["degraded"] is False
        assert body["feature_set_version"] == "fraud_v1"
        assert body["model_version"] == "streaming-onnx-v1"

        ready_res = client.get("/ready")
        assert ready_res.status_code == 200
        assert ready_res.json()["onnx_loaded"] is True
        assert ready_res.json()["redis_connected"] is True

        # Break Redis -> automatic degraded fallback
        def _fail_read(*args, **kwargs):
            raise OnlineStoreUnavailableError("Redis down")

        monkeypatch.setattr(redis_store, "read_online_features", _fail_read)
        deg_res = client.post("/predict", json=online_payload)
        assert deg_res.status_code == 200
        deg_body = deg_res.json()
        assert deg_body["degraded"] is True
        assert deg_body["feature_set_version"] == "stateless_v1"
        assert deg_body["model_version"] == "stateless-legacy"

        metrics_res = client.get("/metrics")
        assert metrics_res.status_code == 200
        assert "fraud_online_store_errors_total" in metrics_res.text
        assert "fraud_scoring_latency_seconds" in metrics_res.text


def test_predict_rejects_invalid_entity_patterns():
    with TestClient(main_mod.app) as client:
        bad_card = {**NORMAL_TX, "card_id": "raw_pan_4111111111111111", "merchant_id": "merch_0001"}
        res = client.post("/predict", json=bad_card)
        assert res.status_code == 422
        assert json.loads(res.text)["detail"]
