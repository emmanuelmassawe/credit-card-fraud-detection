"""Unit tests for FraudScoringEngine: ONNX inference, legacy fallback, and Redis degradation."""

from datetime import datetime, timezone
from pathlib import Path

import fakeredis
import numpy as np
import pandas as pd
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES, ScoringConfig
from fraud_scoring.engine import FraudScoringEngine
from fraud_scoring.onnx_scorer import LegacyStatelessScorer, ONNXScorer
from fraud_scoring.redis_store import OnlineStoreUnavailableError, RedisFeatureStore
from src.export_onnx import convert_pipeline_to_onnx


def _sample_payload() -> dict:
    payload = {f"V{i}": 0.05 * i for i in range(1, 29)}
    payload["Time"] = 120.0
    payload["Amount"] = 85.0
    return payload


def _build_38f_onnx(path: Path) -> ONNXScorer:
    rng = np.random.default_rng(7)
    X = rng.normal(size=(80, len(ALL_FEATURES))).astype(np.float32)
    y = (X[:, 0] > 0).astype(int)
    pipe = Pipeline([("scaler", StandardScaler()), ("xgb", XGBClassifier(n_estimators=5, max_depth=2, random_state=7))])
    pipe.fit(X, y)
    convert_pipeline_to_onnx(pipe, len(ALL_FEATURES), path, opset=15)
    return ONNXScorer(path, n_features=len(ALL_FEATURES))


def test_engine_online_scoring_and_degraded_fallback(tmp_path):
    onnx_38 = _build_38f_onnx(tmp_path / "model.onnx")
    legacy_scorer = LegacyStatelessScorer(
        legacy_onnx_path=Path("models/legacy_model.onnx"),
        legacy_model_path=Path("models/xgboost_model.pkl"),
        legacy_scaler_path=Path("models/scaler.pkl"),
    )
    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    redis_store = RedisFeatureStore(client=fake_redis)

    cfg = ScoringConfig.from_env()
    engine = FraudScoringEngine(
        config=cfg,
        redis_store=redis_store,
        onnx_scorer=onnx_38,
        legacy_scorer=legacy_scorer,
    )
    assert engine.is_ready()

    ts = datetime(2026, 1, 1, 0, 5, 0, tzinfo=timezone.utc)
    res_online = engine.score_with_online_features(
        payload=_sample_payload(),
        card_id="card_0001",
        merchant_id="merch_0001",
        event_time=ts,
        event_id="evt-1",
        mutate_state=True,
    )
    assert res_online.degraded is False
    assert res_online.feature_set_version == "fraud_v1"
    assert 0.0 <= res_online.score <= 1.0
    assert res_online.decision in (0, 1)

    # Simulate Redis failure -> automatic degraded stateless fallback
    class _BrokenRedis(RedisFeatureStore):
        def read_online_features(self, *args, **kwargs):
            raise OnlineStoreUnavailableError("Redis timeout")

    degraded_engine = FraudScoringEngine(
        config=cfg,
        redis_store=_BrokenRedis(client=fake_redis),
        onnx_scorer=onnx_38,
        legacy_scorer=legacy_scorer,
    )
    res_degraded = degraded_engine.score_with_online_features(
        payload=_sample_payload(),
        card_id="card_0001",
        merchant_id="merch_0001",
        event_time=ts,
        mutate_state=False,
    )
    assert res_degraded.degraded is True
    assert res_degraded.model_version == "stateless-legacy"
    assert res_degraded.feature_set_version == "stateless_v1"

    # Batch stateless scoring matches single stateless scoring
    single = engine.score_stateless(_sample_payload())
    batch = engine.score_stateless_batch([_sample_payload(), _sample_payload()])
    assert len(batch) == 2
    assert abs(batch[0].score - single.score) <= 1e-6
