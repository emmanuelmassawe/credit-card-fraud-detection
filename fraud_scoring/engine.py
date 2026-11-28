from dataclasses import dataclass
import logging
import time
from typing import Dict, List, Optional

import numpy as np

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES, STREAMING_FEATURES, ScoringConfig
from fraud_scoring.onnx_scorer import LegacyStatelessScorer, ONNXScorer
from fraud_scoring.redis_store import OnlineStoreUnavailableError, RedisFeatureStore

logger = logging.getLogger(__name__)


@dataclass
class DecisionResult:
    score: float
    decision: int
    threshold: float
    model_version: str
    feature_set_version: str
    degraded: bool
    feature_ms: float
    inference_ms: float
    is_late: bool = False
    features: Optional[Dict[str, float]] = None

    def to_api_dict(self) -> Dict[str, object]:
        confidence = self.score * 100.0 if self.decision == 1 else (1.0 - self.score) * 100.0
        return {
            "prediction": self.decision,
            "prediction_label": "Fraud" if self.decision == 1 else "Normal",
            "fraud_probability": round(self.score, 4),
            "confidence": round(confidence, 2),
            "model_version": self.model_version,
            "feature_set_version": self.feature_set_version,
            "degraded": self.degraded,
            "latency_ms": round(self.feature_ms + self.inference_ms, 3),
        }


class FraudScoringEngine:
    """
    Single shared scoring engine for both Kafka streaming and FastAPI REST paths.
    """

    def __init__(
        self,
        config: Optional[ScoringConfig] = None,
        redis_store: Optional[RedisFeatureStore] = None,
        onnx_scorer: Optional[ONNXScorer] = None,
        legacy_scorer: Optional[LegacyStatelessScorer] = None,
    ):
        self.config = config or ScoringConfig.from_env()
        self.redis_store = redis_store

        if onnx_scorer is not None:
            self.onnx_scorer: Optional[ONNXScorer] = onnx_scorer
        elif self.config.model_onnx_path.exists():
            self.onnx_scorer = ONNXScorer(
                model_path=self.config.model_onnx_path,
                n_features=len(ALL_FEATURES),
                intra_op_threads=self.config.onnx_intra_op_threads,
                inter_op_threads=self.config.onnx_inter_op_threads,
            )
        else:
            self.onnx_scorer = None

        if legacy_scorer is not None:
            self.legacy_scorer: Optional[LegacyStatelessScorer] = legacy_scorer
        else:
            self.legacy_scorer = LegacyStatelessScorer(
                legacy_onnx_path=self.config.legacy_onnx_path,
                legacy_model_path=self.config.legacy_model_path,
                legacy_scaler_path=self.config.legacy_scaler_path,
                intra_op_threads=self.config.onnx_intra_op_threads,
                inter_op_threads=self.config.onnx_inter_op_threads,
            )

    def is_ready(self) -> bool:
        return (self.onnx_scorer is not None) or (self.legacy_scorer is not None and self.legacy_scorer.is_loaded())

    @staticmethod
    def _extract_stateless_row(payload: Dict[str, float]) -> np.ndarray:
        return np.array([float(payload[col]) for col in STATELESS_FEATURES], dtype=np.float32)

    @staticmethod
    def _build_full_row(stateless_row: np.ndarray, streaming_feats: Dict[str, float]) -> np.ndarray:
        stream_vec = np.array([float(streaming_feats[col]) for col in STREAMING_FEATURES], dtype=np.float32)
        return np.concatenate([stateless_row, stream_vec])

    def score_stateless(self, payload: Dict[str, float], degraded: bool = False) -> DecisionResult:
        """Score using only the 30 stateless features (legacy path or degraded fallback)."""
        if self.legacy_scorer is None:
            raise RuntimeError("Legacy stateless scorer is not available")

        row = self._extract_stateless_row(payload).reshape(1, -1)
        t0 = time.perf_counter()
        score = float(self.legacy_scorer.predict_proba(row)[0])
        inference_ms = (time.perf_counter() - t0) * 1000.0
        decision = int(score >= self.config.threshold)

        return DecisionResult(
            score=score,
            decision=decision,
            threshold=self.config.threshold,
            model_version="stateless-legacy",
            feature_set_version="stateless_v1",
            degraded=degraded,
            feature_ms=0.0,
            inference_ms=inference_ms,
        )

    def score_stateless_batch(self, payloads: List[Dict[str, float]], degraded: bool = False) -> List[DecisionResult]:
        """Vectorized batch scoring on 30 stateless features."""
        if not payloads:
            return []
        if self.legacy_scorer is None:
            raise RuntimeError("Legacy stateless scorer is not available")

        matrix = np.array([[float(tx[col]) for col in STATELESS_FEATURES] for tx in payloads], dtype=np.float32)
        t0 = time.perf_counter()
        scores = self.legacy_scorer.predict_proba(matrix)
        total_inf_ms = (time.perf_counter() - t0) * 1000.0
        per_item_ms = total_inf_ms / len(payloads)

        results: List[DecisionResult] = []
        for raw_score in scores:
            score = float(raw_score)
            results.append(
                DecisionResult(
                    score=score,
                    decision=int(score >= self.config.threshold),
                    threshold=self.config.threshold,
                    model_version="stateless-legacy",
                    feature_set_version="stateless_v1",
                    degraded=degraded,
                    feature_ms=0.0,
                    inference_ms=per_item_ms,
                )
            )
        return results

    def score_with_online_features(
        self,
        payload: Dict[str, float],
        card_id: str,
        merchant_id: str,
        event_time: object,
        event_id: Optional[str] = None,
        mutate_state: bool = False,
    ) -> DecisionResult:
        """
        Score using online features from Redis + 38-feature ONNX model.
        Degrades automatically to LegacyStatelessScorer with degraded=True on Redis failure
        or if the 38-feature ONNX model is not loaded.
        """
        if self.redis_store is None or self.onnx_scorer is None:
            return self.score_stateless(payload, degraded=True)

        t_feat = time.perf_counter()
        is_late = False
        try:
            if mutate_state:
                if not event_id:
                    raise ValueError("event_id is required when mutate_state=True")
                streaming_feats, is_late = self.redis_store.update_and_compute_features(
                    event_id=event_id,
                    card_id=card_id,
                    merchant_id=merchant_id,
                    event_time=event_time,
                    amount=float(payload["Amount"]),
                )
            else:
                streaming_feats = self.redis_store.read_online_features(
                    card_id=card_id,
                    merchant_id=merchant_id,
                    event_time=event_time,
                    amount=float(payload["Amount"]),
                )
        except OnlineStoreUnavailableError as exc:
            logger.warning(f"⚠️ Redis unavailable, degrading to stateless scorer: {exc}")
            return self.score_stateless(payload, degraded=True)
        feature_ms = (time.perf_counter() - t_feat) * 1000.0

        stateless_row = self._extract_stateless_row(payload)
        full_row = self._build_full_row(stateless_row, streaming_feats).reshape(1, -1)

        t_inf = time.perf_counter()
        score = float(self.onnx_scorer.predict_proba(full_row)[0])
        inference_ms = (time.perf_counter() - t_inf) * 1000.0

        return DecisionResult(
            score=score,
            decision=int(score >= self.config.threshold),
            threshold=self.config.threshold,
            model_version=self.config.model_version,
            feature_set_version=self.config.feature_set_version,
            degraded=False,
            feature_ms=feature_ms,
            inference_ms=inference_ms,
            is_late=is_late,
            features=streaming_feats,
        )
