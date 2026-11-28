import logging
import os
import pickle
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent

FEATURE_NAMES: List[str] = [
    "Time",
    "V1",
    "V2",
    "V3",
    "V4",
    "V5",
    "V6",
    "V7",
    "V8",
    "V9",
    "V10",
    "V11",
    "V12",
    "V13",
    "V14",
    "V15",
    "V16",
    "V17",
    "V18",
    "V19",
    "V20",
    "V21",
    "V22",
    "V23",
    "V24",
    "V25",
    "V26",
    "V27",
    "V28",
    "Amount",
]


def _resolve_path(path_str: str) -> Path:
    """Resolve a path against cwd or project root."""
    candidate = Path(path_str)
    if candidate.is_absolute() or candidate.exists():
        return candidate
    return BASE_DIR / candidate


class ModelService:
    """Service for loading and using the XGBoost fraud detection model"""

    def __init__(
        self,
        model_path: Optional[str] = None,
        scaler_path: Optional[str] = None,
        threshold: Optional[float] = None,
        auto_load: bool = True,
    ):
        self.model_path = _resolve_path(model_path or os.getenv("MODEL_PATH", "models/xgboost_model.pkl"))
        self.scaler_path = _resolve_path(scaler_path or os.getenv("SCALER_PATH", "models/scaler.pkl"))
        self.threshold = float(threshold if threshold is not None else os.getenv("FRAUD_THRESHOLD", "0.5"))
        self.model = None
        self.scaler = None
        self.feature_names = list(FEATURE_NAMES)
        if auto_load:
            self._load_model()

    def _load_model(self) -> None:
        """Load the trained model and scaler"""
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

        except Exception as e:
            logger.error(f"❌ Error loading model artifacts: {e}")
            raise

    def preprocess(self, data: Dict[str, float]) -> np.ndarray:
        """Preprocess a single transaction into a scaled array"""
        return self.preprocess_batch([data])

    def preprocess_batch(self, data_list: List[Dict[str, float]]) -> np.ndarray:
        """Preprocess multiple transactions into a scaled array"""
        if self.scaler is None:
            raise RuntimeError("Scaler is not loaded")
        df = pd.DataFrame(data_list)
        df = df[self.feature_names]
        return self.scaler.transform(df)

    def predict(self, data: Dict[str, float]) -> Tuple[int, float]:
        """
        Make prediction on a single transaction.

        Returns:
            prediction (int): 0 = Normal, 1 = Fraud
            probability (float): Probability of fraud
        """
        if self.model is None:
            raise RuntimeError("Model is not loaded")

        processed_data = self.preprocess(data)
        fraud_prob = float(self.model.predict_proba(processed_data)[0][1])
        prediction = int(fraud_prob >= self.threshold)
        return prediction, fraud_prob

    def predict_detailed(self, data: Dict[str, float]) -> Dict[str, object]:
        """Make prediction and return formatted response payload"""
        prediction, fraud_prob = self.predict(data)
        confidence = fraud_prob * 100.0 if prediction == 1 else (1.0 - fraud_prob) * 100.0
        return {
            "prediction": prediction,
            "prediction_label": "Fraud" if prediction == 1 else "Normal",
            "fraud_probability": round(fraud_prob, 4),
            "confidence": round(confidence, 2),
        }

    def batch_predict(self, data_list: List[Dict[str, float]]) -> List[Dict[str, object]]:
        """Vectorized batch predictions on multiple transactions"""
        if not data_list:
            return []
        if self.model is None:
            raise RuntimeError("Model is not loaded")

        processed_data = self.preprocess_batch(data_list)
        probabilities = self.model.predict_proba(processed_data)[:, 1]

        results = []
        for prob in probabilities:
            fraud_prob = float(prob)
            prediction = int(fraud_prob >= self.threshold)
            confidence = fraud_prob * 100.0 if prediction == 1 else (1.0 - fraud_prob) * 100.0
            results.append(
                {
                    "prediction": prediction,
                    "prediction_label": "Fraud" if prediction == 1 else "Normal",
                    "fraud_probability": round(fraud_prob, 4),
                    "confidence": round(confidence, 2),
                }
            )
        return results

    def is_loaded(self) -> bool:
        """Check if both model and scaler are loaded"""
        return self.model is not None and self.scaler is not None


model_service: Optional[ModelService] = None


def get_model_service() -> ModelService:
    """Get or create model service instance"""
    global model_service
    if model_service is None:
        model_service = ModelService()
    return model_service


def reset_model_service() -> None:
    """Reset the cached model service instance (useful in tests or reloads)"""
    global model_service
    model_service = None
