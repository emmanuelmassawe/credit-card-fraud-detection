from dataclasses import dataclass
import os
from pathlib import Path
from typing import List

BASE_DIR = Path(__file__).resolve().parent.parent

STATELESS_FEATURES: List[str] = [
    "Time",
    *[f"V{i}" for i in range(1, 29)],
    "Amount",
]

STREAMING_FEATURES: List[str] = [
    "card_txn_count_1m",
    "card_txn_count_5m",
    "card_txn_count_1h",
    "card_amount_sum_1h",
    "card_amount_zscore",
    "card_secs_since_last_txn",
    "card_distinct_merchants_1h",
    "merchant_txn_count_1h",
]

ALL_FEATURES: List[str] = STATELESS_FEATURES + STREAMING_FEATURES


def resolve_project_path(path_str: str) -> Path:
    """Resolve relative paths against cwd or repository root."""
    candidate = Path(path_str)
    if candidate.is_absolute() or candidate.exists():
        return candidate
    return BASE_DIR / candidate


@dataclass
class ScoringConfig:
    """Runtime configuration for fraud scoring engine."""

    model_onnx_path: Path
    legacy_onnx_path: Path
    legacy_model_path: Path
    legacy_scaler_path: Path
    threshold: float
    model_version: str
    feature_set_version: str
    redis_host: str
    redis_port: int
    redis_password: str
    redis_db: int
    redis_timeout_ms: float
    allowed_lateness_sec: int
    min_history_for_zscore: int
    dedupe_ttl_sec: int
    onnx_intra_op_threads: int
    onnx_inter_op_threads: int

    @classmethod
    def from_env(cls) -> "ScoringConfig":
        return cls(
            model_onnx_path=resolve_project_path(os.getenv("MODEL_ONNX_PATH", "models/model.onnx")),
            legacy_onnx_path=resolve_project_path(os.getenv("LEGACY_ONNX_PATH", "models/legacy_model.onnx")),
            legacy_model_path=resolve_project_path(os.getenv("MODEL_PATH", "models/xgboost_model.pkl")),
            legacy_scaler_path=resolve_project_path(os.getenv("SCALER_PATH", "models/scaler.pkl")),
            threshold=float(os.getenv("FRAUD_THRESHOLD", "0.5")),
            model_version=os.getenv("MODEL_VERSION", "streaming-onnx-v1"),
            feature_set_version=os.getenv("FEATURE_SET_VERSION", "fraud_v1"),
            redis_host=os.getenv("REDIS_HOST", "localhost"),
            redis_port=int(os.getenv("REDIS_PORT", "6379")),
            redis_password=os.getenv("REDIS_PASSWORD", ""),
            redis_db=int(os.getenv("REDIS_DB", "0")),
            redis_timeout_ms=float(os.getenv("REDIS_TIMEOUT_MS", "10.0")),
            allowed_lateness_sec=int(os.getenv("ALLOWED_LATENESS_SEC", "300")),
            min_history_for_zscore=int(os.getenv("MIN_HISTORY_FOR_ZSCORE", "5")),
            dedupe_ttl_sec=int(os.getenv("DEDUPE_TTL_SEC", "86400")),
            onnx_intra_op_threads=int(os.getenv("ONNX_INTRA_OP_THREADS", "2")),
            onnx_inter_op_threads=int(os.getenv("ONNX_INTER_OP_THREADS", "1")),
        )
