from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import pickle
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from fraud_scoring.config import ScoringConfig
from fraud_scoring.engine import DecisionResult, FraudScoringEngine
from fraud_scoring.onnx_scorer import LegacyStatelessScorer
from fraud_scoring.redis_store import OnlineStoreUnavailableError, RedisFeatureStore

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent

FEATURE_NAMES: List[str] = [
    "Time",
    *[f"V{i}" for i in range(1, 29)],
    "Amount",
]


def _resolve_path(path_str: str) -> Path:
    """Resolve a path against cwd or project root."""
    candidate = Path(path_str)
    if candidate.is_absolute() or candidate.exists():
        return candidate
    return BASE_DIR / candidate


class ModelService:
    """
    Service for scoring transactions via either:
    - Online 38-feature ONNX path (when card_id & merchant_id are supplied and Redis + ONNX are available)
    - Stateless 30-feature path (legacy callers or degraded fallback when Redis is unavailable)
    """

    def __init__(
        self,
        model_path: Optional[str] = None,
        scaler_path: Optional[str] = None,
        threshold: Optional[float] = None,
        auto_load: bool = True,
        redis_store: Optional[RedisFeatureStore] = None,
        scoring_engine: Optional[FraudScoringEngine] = None,
    ):
        env_model = os.getenv("MODEL_PATH", "models/xgboost_model.pkl")
        env_scaler = os.getenv("SCALER_PATH", "models/scaler.pkl")
        self.model_path = _resolve_path(model_path or env_model)
        self.scaler_path = _resolve_path(scaler_path or env_scaler)
        self._custom_legacy_paths = bool(
            model_path is not None
            or scaler_path is not None
            or env_model != "models/xgboost_model.pkl"
            or env_scaler != "models/scaler.pkl"
        )
        self.threshold = float(threshold if threshold is not None else os.getenv("FRAUD_THRESHOLD", "0.5"))
        self.model = None
        self.scaler = None
        self.feature_names = list(FEATURE_NAMES)
        self.redis_store = redis_store
        self.engine = scoring_engine

        if auto_load:
            self._load_model()

    def _load_model(self) -> None:
        """Load legacy artifacts and initialize shared FraudScoringEngine + RedisFeatureStore."""
        try:
            if not self.model_path.exists():
                raise FileNotFoundError(f"Model not found at {self.model_path}")
            with open(self.model_path, "rb") as f:
                self.model = pickle.load(f)
            logger.info(f"✅ Model loaded from {self.model_path}")

            if not self.scaler_path.exists():
                raise FileNotFoundError(f"Scaler not found at {self.scaler_path}")
            with open(self.scaler_path, "rb") as f:
                self.scaler = pickle.load(f)
            logger.info(f"✅ Scaler loaded from {self.scaler_path}")

            cfg = ScoringConfig.from_env()
            cfg.threshold = self.threshold
            cfg.legacy_model_path = self.model_path
            cfg.legacy_scaler_path = self.scaler_path

            if self.redis_store is None:
                self.redis_store = RedisFeatureStore(
                    host=cfg.redis_host,
                    port=cfg.redis_port,
                    password=cfg.redis_password,
                    db=cfg.redis_db,
                    timeout_ms=cfg.redis_timeout_ms,
                    allowed_lateness_sec=cfg.allowed_lateness_sec,
                    min_history_for_zscore=cfg.min_history_for_zscore,
                    dedupe_ttl_sec=cfg.dedupe_ttl_sec,
                )

            if self.engine is None:
                legacy_onnx = None if self._custom_legacy_paths else cfg.legacy_onnx_path
                legacy_scorer = LegacyStatelessScorer(
                    legacy_onnx_path=legacy_onnx,
                    legacy_model_path=self.model_path,
                    legacy_scaler_path=self.scaler_path,
                    intra_op_threads=cfg.onnx_intra_op_threads,
                    inter_op_threads=cfg.onnx_inter_op_threads,
                )
                self.engine = FraudScoringEngine(
                    config=cfg,
                    redis_store=self.redis_store,
                    legacy_scorer=legacy_scorer,
                )

        except Exception as e:
            logger.error(f"❌ Error loading model artifacts: {e}")
            raise

    def check_redis_connected(self) -> bool:
        if self.redis_store is None:
            return False
        try:
            return self.redis_store.ping()
        except OnlineStoreUnavailableError:
            return False

    def has_onnx_streaming_model(self) -> bool:
        return self.engine is not None and self.engine.onnx_scorer is not None

    def preprocess(self, data: Dict[str, float]) -> np.ndarray:
        """Preprocess a single transaction into a scaled array."""
        return self.preprocess_batch([data])

    def preprocess_batch(self, data_list: List[Dict[str, float]]) -> np.ndarray:
        """Preprocess multiple transactions into a scaled array."""
        if self.scaler is None:
            raise RuntimeError("Scaler is not loaded")
        df = pd.DataFrame(data_list)
        df = df[self.feature_names]
        return self.scaler.transform(df)

    def predict(self, data: Dict[str, float]) -> Tuple[int, float]:
        """Make prediction on a single stateless transaction."""
        if self.engine is not None:
            res = self.engine.score_stateless(data)
            return res.decision, res.score

        if self.model is None:
            raise RuntimeError("Model is not loaded")

        processed_data = self.preprocess(data)
        fraud_prob = float(self.model.predict_proba(processed_data)[0][1])
        prediction = int(fraud_prob >= self.threshold)
        return prediction, fraud_prob

    def score_transaction(self, data: Dict[str, object]) -> DecisionResult:
        """Score a transaction using online features when entity IDs are present, otherwise stateless."""
        card_id = data.get("card_id")
        merchant_id = data.get("merchant_id")

        if self.engine is not None and card_id and merchant_id:
            event_time = data.get("event_time") or datetime.now(timezone.utc)
            return self.engine.score_with_online_features(
                payload=data,  # type: ignore[arg-type]
                card_id=str(card_id),
                merchant_id=str(merchant_id),
                event_time=event_time,
                event_id=str(data["event_id"]) if data.get("event_id") else None,
                mutate_state=False,
            )

        if self.engine is not None:
            return self.engine.score_stateless(data)  # type: ignore[arg-type]

        prediction, fraud_prob = self.predict(data)  # type: ignore[arg-type]
        return DecisionResult(
            score=fraud_prob,
            decision=prediction,
            threshold=self.threshold,
            model_version="stateless-legacy",
            feature_set_version="stateless_v1",
            degraded=False,
            feature_ms=0.0,
            inference_ms=0.0,
        )

    def predict_detailed(self, data: Dict[str, object]) -> Dict[str, object]:
        """Make prediction and return legacy 4-key payload (preserved for ModelService callers)."""
        res = self.score_transaction(data).to_api_dict()
        return {
            "prediction": res["prediction"],
            "prediction_label": res["prediction_label"],
            "fraud_probability": res["fraud_probability"],
            "confidence": res["confidence"],
        }

    def score_batch_detailed(self, data_list: List[Dict[str, object]]) -> List[Dict[str, object]]:
        """Score a batch and return full streaming metadata fields for API responses."""
        if not data_list:
            return []
        has_any_online = any(item.get("card_id") and item.get("merchant_id") for item in data_list)
        if self.engine is not None and not has_any_online:
            return [r.to_api_dict() for r in self.engine.score_stateless_batch(data_list)]  # type: ignore[arg-type]
        return [self.score_transaction(item).to_api_dict() for item in data_list]

    def batch_predict(self, data_list: List[Dict[str, object]]) -> List[Dict[str, object]]:
        """Score a batch of transactions returning legacy 4-key payloads."""
        return [
            {
                "prediction": item["prediction"],
                "prediction_label": item["prediction_label"],
                "fraud_probability": item["fraud_probability"],
                "confidence": item["confidence"],
            }
            for item in self.score_batch_detailed(data_list)
        ]

    def is_loaded(self) -> bool:
        """Check if model and scaler (or engine) are loaded."""
        return self.model is not None and self.scaler is not None


model_service: Optional[ModelService] = None


def get_model_service() -> ModelService:
    """Get or create model service instance."""
    global model_service
    if model_service is None:
        model_service = ModelService()
    return model_service


def reset_model_service() -> None:
    """Reset the cached model service instance (useful in tests or reloads)."""
    global model_service
    model_service = None
