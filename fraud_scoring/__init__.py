"""
Shared fraud scoring package used by both the Kafka stream processor and FastAPI service.
"""

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES, STREAMING_FEATURES, ScoringConfig
from fraud_scoring.engine import DecisionResult, FraudScoringEngine
from fraud_scoring.features import StreamingFeatureEngine, compute_offline_features_batch
from fraud_scoring.onnx_scorer import LegacyStatelessScorer, ONNXScorer
from fraud_scoring.redis_store import OnlineStoreUnavailableError, RedisFeatureStore

__all__ = [
    "ALL_FEATURES",
    "DecisionResult",
    "FraudScoringEngine",
    "LegacyStatelessScorer",
    "ONNXScorer",
    "OnlineStoreUnavailableError",
    "RedisFeatureStore",
    "STATELESS_FEATURES",
    "STREAMING_FEATURES",
    "ScoringConfig",
    "StreamingFeatureEngine",
    "compute_offline_features_batch",
]
