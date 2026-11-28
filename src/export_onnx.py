import argparse
import json
from pathlib import Path
import pickle
from typing import Tuple

import numpy as np
import onnx
import onnxruntime as ort
from onnxmltools.convert.xgboost.operator_converters.XGBoost import convert_xgboost
import pandas as pd
from skl2onnx import convert_sklearn, update_registered_converter
from skl2onnx.common.data_types import FloatTensorType
from skl2onnx.common.shape_calculator import calculate_linear_classifier_output_shapes
from sklearn.pipeline import Pipeline
from xgboost import XGBClassifier

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES
from src.utils import get_logger, load_params

logger = get_logger(__name__)

_CONVERTER_REGISTERED = False


def register_xgboost_onnx_converter() -> None:
    """Register XGBClassifier converter with skl2onnx once."""
    global _CONVERTER_REGISTERED
    if _CONVERTER_REGISTERED:
        return
    update_registered_converter(
        XGBClassifier,
        "XGBoostXGBClassifier",
        calculate_linear_classifier_output_shapes,
        convert_xgboost,
        options={"nocl": [True, False], "zipmap": [True, False, "columns"]},
    )
    _CONVERTER_REGISTERED = True


def convert_pipeline_to_onnx(
    pipeline: Pipeline,
    n_features: int,
    output_path: Path,
    model_name: str = "fraud_detection_pipeline",
    opset: int = 15,
) -> Path:
    """Convert an sklearn Pipeline(StandardScaler + XGBClassifier) to ONNX with zipmap disabled."""
    register_xgboost_onnx_converter()
    onnx_model = convert_sklearn(
        pipeline,
        model_name,
        initial_types=[("float_input", FloatTensorType([None, n_features]))],
        target_opset={"": opset, "ai.onnx.ml": 3},
        options={id(pipeline): {"zipmap": False}},
    )
    onnx.checker.check_model(onnx_model)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(onnx_model.SerializeToString())
    return output_path


def verify_onnx_parity(
    pipeline: Pipeline,
    onnx_path: Path,
    sample_X: np.ndarray,
    atol: float = 1e-5,
    threshold: float = 0.5,
) -> Tuple[float, float]:
    """
    Compare raw XGBoost/Pipeline probabilities against ONNX Runtime output.
    Raises AssertionError if max_abs_diff > atol or binary decisions diverge.
    Returns (max_abs_diff, mean_abs_diff).
    """
    arr = np.ascontiguousarray(sample_X, dtype=np.float32)
    ref_probs = pipeline.predict_proba(arr)[:, 1].astype(np.float32)

    sess = ort.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    input_name = sess.get_inputs()[0].name
    outputs = sess.run(None, {input_name: arr})
    onnx_probs = np.asarray(outputs[1], dtype=np.float32)[:, 1]

    diffs = np.abs(ref_probs - onnx_probs)
    max_abs_diff = float(np.max(diffs))
    mean_abs_diff = float(np.mean(diffs))

    ref_decisions = (ref_probs >= threshold).astype(int)
    onnx_decisions = (onnx_probs >= threshold).astype(int)
    decision_mismatch = int(np.sum(ref_decisions != onnx_decisions))

    logger.info(
        f"🔍 ONNX parity check ({onnx_path}): max_abs_diff={max_abs_diff:.3e}, "
        f"mean_abs_diff={mean_abs_diff:.3e}, decision_mismatches={decision_mismatch}/{len(arr)}"
    )

    if max_abs_diff > atol:
        raise AssertionError(f"ONNX parity gate failed: max_abs_diff={max_abs_diff:.3e} > {atol:.3e}")
    if decision_mismatch > 0:
        raise AssertionError(
            f"ONNX parity gate failed: {decision_mismatch} binary decision mismatches at threshold={threshold}"
        )

    return max_abs_diff, mean_abs_diff


def export_streaming_onnx(params: dict) -> dict:
    """Export 38-feature streaming Pipeline to ONNX and enforce parity gate."""
    onnx_cfg = params.get("onnx", {})
    opset = int(onnx_cfg.get("opset", 15))
    atol = float(onnx_cfg.get("parity_atol", 1e-5))
    sample_size = int(onnx_cfg.get("parity_sample_size", 500))
    model_onnx_path = Path(onnx_cfg.get("model_path", "models/model.onnx"))

    pipeline_path = Path("models/streaming_pipeline.pkl")
    with open(pipeline_path, "rb") as f:
        pipeline = pickle.load(f)

    convert_pipeline_to_onnx(
        pipeline=pipeline,
        n_features=len(ALL_FEATURES),
        output_path=model_onnx_path,
        model_name="streaming_fraud_pipeline",
        opset=opset,
    )

    val_path = Path(params["data"]["streaming_val_path"])
    val_df = pd.read_parquet(val_path)
    sample_X = val_df[ALL_FEATURES].iloc[: min(sample_size, len(val_df))].to_numpy(dtype=np.float32)

    max_diff, mean_diff = verify_onnx_parity(
        pipeline=pipeline,
        onnx_path=model_onnx_path,
        sample_X=sample_X,
        atol=atol,
    )

    report = {
        "streaming_onnx_path": str(model_onnx_path),
        "n_features": len(ALL_FEATURES),
        "opset": opset,
        "parity_sample_size": len(sample_X),
        "max_abs_diff": max_diff,
        "mean_abs_diff": mean_diff,
        "atol": atol,
        "passed": True,
    }
    Path("reports").mkdir(exist_ok=True)
    Path("reports/onnx_parity.json").write_text(json.dumps(report, indent=2))
    logger.info(f"✅ Streaming ONNX exported & verified at {model_onnx_path}")
    return report


def export_legacy_onnx(params: dict) -> Path:
    """Export existing 30-feature scaler + XGBClassifier to models/legacy_model.onnx."""
    onnx_cfg = params.get("onnx", {})
    opset = int(onnx_cfg.get("opset", 15))
    atol = float(onnx_cfg.get("parity_atol", 1e-5))
    legacy_onnx_path = Path(onnx_cfg.get("legacy_model_path", "models/legacy_model.onnx"))

    with open("models/scaler.pkl", "rb") as f:
        scaler = pickle.load(f)
    with open("models/xgboost_model.pkl", "rb") as f:
        xgb = pickle.load(f)

    pipe = Pipeline([("scaler", scaler), ("xgb", xgb)])
    convert_pipeline_to_onnx(
        pipeline=pipe,
        n_features=len(STATELESS_FEATURES),
        output_path=legacy_onnx_path,
        model_name="legacy_fraud_pipeline",
        opset=opset,
    )

    rng = np.random.default_rng(params["base"]["random_state"])
    sample_X = rng.normal(size=(200, len(STATELESS_FEATURES))).astype(np.float32)
    verify_onnx_parity(pipeline=pipe, onnx_path=legacy_onnx_path, sample_X=sample_X, atol=atol)
    logger.info(f"✅ Legacy ONNX exported & verified at {legacy_onnx_path}")
    return legacy_onnx_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Export trained fraud pipeline to ONNX with parity gate")
    parser.add_argument("--mode", choices=["streaming", "legacy", "both"], default="streaming")
    args = parser.parse_args()

    cfg = load_params()
    if args.mode in ("streaming", "both"):
        export_streaming_onnx(cfg)
    if args.mode in ("legacy", "both"):
        export_legacy_onnx(cfg)
