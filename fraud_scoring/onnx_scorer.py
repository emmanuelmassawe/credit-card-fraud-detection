import logging
from pathlib import Path
import pickle
from typing import Optional

import numpy as np
import onnxruntime as ort
import pandas as pd

from fraud_scoring.config import STATELESS_FEATURES

logger = logging.getLogger(__name__)


class ONNXScorer:
    """High-throughput ONNX Runtime scorer accepting contiguous float32 NumPy arrays."""

    def __init__(
        self,
        model_path: Path,
        n_features: int,
        intra_op_threads: int = 2,
        inter_op_threads: int = 1,
        warmup: bool = True,
    ):
        self.model_path = Path(model_path)
        self.n_features = n_features
        if not self.model_path.exists():
            raise FileNotFoundError(f"ONNX model not found at {self.model_path}")

        opts = ort.SessionOptions()
        opts.intra_op_num_threads = intra_op_threads
        opts.inter_op_num_threads = inter_op_threads
        opts.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL

        self.session = ort.InferenceSession(
            str(self.model_path),
            sess_options=opts,
            providers=["CPUExecutionProvider"],
        )
        self.input_name = self.session.get_inputs()[0].name
        self.output_names = [o.name for o in self.session.get_outputs()]

        if warmup:
            self.warmup()
        logger.info(f"✅ ONNX Runtime session loaded from {self.model_path}")

    def warmup(self) -> None:
        dummy = np.zeros((1, self.n_features), dtype=np.float32)
        self.predict_proba(dummy)

    def predict_proba(self, features: np.ndarray) -> np.ndarray:
        """
        Score a batch of float32 feature vectors.
        Returns 1D NumPy array of fraud probabilities (class 1).
        """
        arr = np.ascontiguousarray(features, dtype=np.float32)
        if arr.ndim == 1:
            arr = arr.reshape(1, -1)
        if arr.shape[1] != self.n_features:
            raise ValueError(f"Expected {self.n_features} features, got {arr.shape[1]}")

        outputs = self.session.run(None, {self.input_name: arr})
        probs_raw = outputs[1] if len(outputs) > 1 else outputs[0]

        if isinstance(probs_raw, list):
            # ZipMap fallback if an external ONNX model uses dict outputs
            return np.array([float(item.get(1, item.get("1", 0.0))) for item in probs_raw], dtype=np.float32)

        probs_arr = np.asarray(probs_raw, dtype=np.float32)
        if probs_arr.ndim == 2 and probs_arr.shape[1] >= 2:
            return probs_arr[:, 1]
        return probs_arr.reshape(-1)


class LegacyStatelessScorer:
    """
    Stateless 30-feature scorer used for backward-compatible stateless requests
    and degraded-mode fallback when Redis is unavailable.
    Prefers ONNX Runtime if legacy_model.onnx exists, otherwise falls back to pickle.
    """

    def __init__(
        self,
        legacy_onnx_path: Optional[Path] = None,
        legacy_model_path: Optional[Path] = None,
        legacy_scaler_path: Optional[Path] = None,
        intra_op_threads: int = 2,
        inter_op_threads: int = 1,
    ):
        self._onnx_scorer: Optional[ONNXScorer] = None
        self.model = None
        self.scaler = None

        if legacy_onnx_path is not None and Path(legacy_onnx_path).exists():
            self._onnx_scorer = ONNXScorer(
                model_path=Path(legacy_onnx_path),
                n_features=len(STATELESS_FEATURES),
                intra_op_threads=intra_op_threads,
                inter_op_threads=inter_op_threads,
            )
            self.backend = "onnx"
        else:
            if legacy_model_path is None or not Path(legacy_model_path).exists():
                raise FileNotFoundError(f"Legacy model not found at {legacy_model_path}")
            if legacy_scaler_path is None or not Path(legacy_scaler_path).exists():
                raise FileNotFoundError(f"Legacy scaler not found at {legacy_scaler_path}")

            with open(legacy_model_path, "rb") as f:
                self.model = pickle.load(f)
            with open(legacy_scaler_path, "rb") as f:
                self.scaler = pickle.load(f)
            self.backend = "pickle"
            logger.info("✅ Legacy stateless pickle model & scaler loaded")

    def is_loaded(self) -> bool:
        return self._onnx_scorer is not None or (self.model is not None and self.scaler is not None)

    def predict_proba(self, stateless_array: np.ndarray) -> np.ndarray:
        arr = np.ascontiguousarray(stateless_array, dtype=np.float32)
        if arr.ndim == 1:
            arr = arr.reshape(1, -1)

        if self._onnx_scorer is not None:
            return self._onnx_scorer.predict_proba(arr)

        df = pd.DataFrame(arr, columns=STATELESS_FEATURES)
        scaled = self.scaler.transform(df)
        return np.asarray(self.model.predict_proba(scaled)[:, 1], dtype=np.float32)
