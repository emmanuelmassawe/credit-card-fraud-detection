import argparse
import json
import os
from pathlib import Path
import pickle
import time

from dotenv import load_dotenv
import matplotlib

matplotlib.use("Agg")  # Non-interactive backend for headless servers/containers

import matplotlib.pyplot as plt
import mlflow
import numpy as np
import onnxruntime as ort
import pandas as pd
import seaborn as sns
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    classification_report,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES
from src.utils import get_logger, load_dataframe, load_params

load_dotenv()
logger = get_logger(__name__)


def plot_confusion_matrix(y_true, y_pred, save_path: str):
    """Plot and save confusion matrix."""
    cm = confusion_matrix(y_true, y_pred)

    plt.figure(figsize=(8, 6))
    sns.heatmap(
        cm,
        annot=True,
        fmt="d",
        cmap="Blues",
        xticklabels=["Normal", "Fraud"],
        yticklabels=["Normal", "Fraud"],
    )
    plt.title("Confusion Matrix - Credit Card Fraud Detection")
    plt.ylabel("True Label")
    plt.xlabel("Predicted Label")
    plt.tight_layout()
    plt.savefig(save_path, dpi=150)
    plt.close()
    logger.info(f"📊 Confusion matrix saved to {save_path}")


def plot_roc_curve(y_true, y_prob, save_path: str):
    """Plot and save ROC curve."""
    fpr, tpr, _ = roc_curve(y_true, y_prob)
    auc_score = roc_auc_score(y_true, y_prob)

    plt.figure(figsize=(8, 6))
    plt.plot(fpr, tpr, color="darkorange", lw=2, label=f"ROC Curve (AUC = {auc_score:.4f})")
    plt.plot([0, 1], [0, 1], color="navy", lw=2, linestyle="--")
    plt.xlim([0.0, 1.0])
    plt.ylim([0.0, 1.05])
    plt.xlabel("False Positive Rate")
    plt.ylabel("True Positive Rate")
    plt.title("ROC Curve - Fraud Detection")
    plt.legend(loc="lower right")
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(save_path, dpi=150)
    plt.close()
    logger.info(f"📊 ROC curve saved to {save_path}")


def plot_precision_recall_curve(y_true, y_prob, save_path: str):
    """Plot and save Precision-Recall curve."""
    precision, recall, _ = precision_recall_curve(y_true, y_prob)
    pr_auc = average_precision_score(y_true, y_prob)

    plt.figure(figsize=(8, 6))
    plt.plot(recall, precision, color="blue", lw=2, label=f"PR Curve (AP = {pr_auc:.4f})")
    plt.xlabel("Recall")
    plt.ylabel("Precision")
    plt.title("Precision-Recall Curve - Fraud Detection")
    plt.xlim([0.0, 1.0])
    plt.ylim([0.0, 1.05])
    plt.legend(loc="lower left")
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(save_path, dpi=150)
    plt.close()
    logger.info(f"📊 PR curve saved to {save_path}")


def find_best_f1_threshold(y_true, y_prob) -> float:
    """Compute probability threshold maximizing F1-score."""
    precision, recall, thresholds = precision_recall_curve(y_true, y_prob)
    if len(thresholds) == 0:
        return 0.5
    f1_scores = (2 * precision[:-1] * recall[:-1]) / np.maximum(precision[:-1] + recall[:-1], 1e-12)
    best_idx = int(np.argmax(f1_scores))
    return float(thresholds[best_idx])


def _compute_metrics(y_true: np.ndarray, y_prob: np.ndarray, threshold: float = 0.5) -> dict:
    y_pred = (y_prob >= threshold).astype(int)
    best_threshold = find_best_f1_threshold(y_true, y_prob)
    has_both_classes = len(np.unique(y_true)) > 1
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1_score": float(f1_score(y_true, y_pred, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_true, y_prob)) if has_both_classes else 0.0,
        "pr_auc": float(average_precision_score(y_true, y_prob)) if has_both_classes else 0.0,
        "optimal_f1_threshold": round(best_threshold, 4),
    }


def evaluate_model(params: dict) -> dict:
    """Legacy 30-feature evaluation function (preserved for backward compatibility)."""
    logger.info("🚀 Starting Model Evaluation...")

    tracking_uri = os.getenv("MLFLOW_TRACKING_URI") or "sqlite:///mlflow.db"
    mlflow.set_tracking_uri(tracking_uri)

    test_df = load_dataframe(params["data"]["test_path"])
    target_col = params["base"]["target_column"]

    X_test = test_df.drop(columns=[target_col]).values
    y_test = test_df[target_col].values

    logger.info(f"📊 Test data shape: {X_test.shape}")
    logger.info(f"📊 Test labels distribution: {pd.Series(y_test).value_counts().to_dict()}")

    model_path = "models/xgboost_model.pkl"
    with open(model_path, "rb") as f:
        model = pickle.load(f)
    logger.info(f"✅ Model loaded from {model_path}")

    logger.info("🔮 Making predictions...")
    y_pred = model.predict(X_test)
    y_prob = model.predict_proba(X_test)[:, 1]

    best_threshold = find_best_f1_threshold(y_test, y_prob)
    metrics = {
        "accuracy": float(accuracy_score(y_test, y_pred)),
        "precision": float(precision_score(y_test, y_pred, zero_division=0)),
        "recall": float(recall_score(y_test, y_pred, zero_division=0)),
        "f1_score": float(f1_score(y_test, y_pred, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_test, y_prob)),
        "pr_auc": float(average_precision_score(y_test, y_prob)),
        "optimal_f1_threshold": round(best_threshold, 4),
    }

    Path("reports").mkdir(exist_ok=True)
    with open("reports/metrics.json", "w") as f:
        json.dump(metrics, f, indent=4)

    report = classification_report(y_test, y_pred, target_names=["Normal", "Fraud"])
    with open("reports/classification_report.txt", "w") as f:
        f.write(report)

    plot_confusion_matrix(y_test, y_pred, "reports/confusion_matrix.png")
    plot_roc_curve(y_test, y_prob, "reports/roc_curve.png")
    plot_precision_recall_curve(y_test, y_prob, "reports/pr_curve.png")

    run_id_path = Path("models/run_id.txt")
    if run_id_path.exists():
        run_id = run_id_path.read_text().strip()
        if run_id:
            try:
                with mlflow.start_run(run_id=run_id):
                    mlflow.log_metrics(metrics)
                    mlflow.log_artifact("reports/metrics.json")
                    mlflow.log_artifact("reports/confusion_matrix.png")
                    mlflow.log_artifact("reports/roc_curve.png")
                    mlflow.log_artifact("reports/pr_curve.png")
                    mlflow.log_artifact("reports/classification_report.txt")
            except Exception as e:
                logger.warning(f"⚠️ Could not log evaluation artifacts to MLflow run '{run_id}': {e}")

    logger.info("✅ Evaluation complete!")
    return metrics


def benchmark_onnx_vs_pickle(pipeline, onnx_path: Path, sample_X: np.ndarray, iterations: int = 500) -> dict:
    """Measure single-event inference latency (ms): ONNX Runtime vs native sklearn+XGBoost."""
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 2
    opts.inter_op_num_threads = 1
    sess = ort.InferenceSession(str(onnx_path), sess_options=opts, providers=["CPUExecutionProvider"])
    input_name = sess.get_inputs()[0].name

    rows = []
    for i in range(iterations):
        idx = i % len(sample_X)
        rows.append(np.ascontiguousarray(sample_X[idx : idx + 1], dtype=np.float32))  # noqa: E203
    # Warmup
    for _ in range(20):
        sess.run(None, {input_name: rows[0]})
        pipeline.predict_proba(rows[0])

    onnx_latencies = []
    for row in rows:
        t0 = time.perf_counter()
        sess.run(None, {input_name: row})
        onnx_latencies.append((time.perf_counter() - t0) * 1000.0)

    xgb_latencies = []
    for row in rows:
        t0 = time.perf_counter()
        pipeline.predict_proba(row)
        xgb_latencies.append((time.perf_counter() - t0) * 1000.0)

    def _stats(vals):
        arr = np.array(vals)
        return {
            "p50_ms": round(float(np.percentile(arr, 50)), 4),
            "p95_ms": round(float(np.percentile(arr, 95)), 4),
            "p99_ms": round(float(np.percentile(arr, 99)), 4),
            "mean_ms": round(float(np.mean(arr)), 4),
        }

    return {
        "iterations": iterations,
        "onnx_runtime": _stats(onnx_latencies),
        "sklearn_xgb_pipeline": _stats(xgb_latencies),
    }


def evaluate_streaming_and_compare(params: dict) -> dict:
    """
    Evaluate the 38-feature ONNX model on temporal validation/test splits,
    compare side-by-side against the legacy 30-feature model, and benchmark ONNX latency.
    """
    logger.info("🚀 Evaluating Streaming 38-Feature ONNX Model...")
    target_col = params["base"]["target_column"]
    val_df = pd.read_parquet(params["data"]["streaming_val_path"])
    test_df = pd.read_parquet(params["data"]["streaming_test_path"])
    onnx_path = Path(params.get("onnx", {}).get("model_path", "models/model.onnx"))

    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 2
    opts.inter_op_num_threads = 1
    sess = ort.InferenceSession(str(onnx_path), sess_options=opts, providers=["CPUExecutionProvider"])
    input_name = sess.get_inputs()[0].name

    X_val = np.ascontiguousarray(val_df[ALL_FEATURES].to_numpy(dtype=np.float32))
    y_val = val_df[target_col].to_numpy(dtype=int)
    val_probs = np.asarray(sess.run(None, {input_name: X_val})[1], dtype=np.float32)[:, 1]
    threshold = find_best_f1_threshold(y_val, val_probs)

    X_test = np.ascontiguousarray(test_df[ALL_FEATURES].to_numpy(dtype=np.float32))
    y_test = test_df[target_col].to_numpy(dtype=int)
    test_probs = np.asarray(sess.run(None, {input_name: X_test})[1], dtype=np.float32)[:, 1]
    streaming_metrics = _compute_metrics(y_test, test_probs, threshold=threshold)
    streaming_metrics["val_optimal_f1_threshold"] = round(threshold, 4)

    # Legacy baseline on the exact same temporal test rows (30 stateless features)
    legacy_metrics = {}
    if Path("models/xgboost_model.pkl").exists() and Path("models/scaler.pkl").exists():
        with open("models/scaler.pkl", "rb") as f:
            leg_scaler = pickle.load(f)
        with open("models/xgboost_model.pkl", "rb") as f:
            leg_model = pickle.load(f)
        X_leg = leg_scaler.transform(test_df[STATELESS_FEATURES])
        leg_probs = leg_model.predict_proba(X_leg)[:, 1]
        legacy_metrics = _compute_metrics(y_test, leg_probs, threshold=0.5)

    with open("models/streaming_pipeline.pkl", "rb") as f:
        pipeline = pickle.load(f)
    bench = benchmark_onnx_vs_pickle(pipeline, onnx_path, X_test[: min(200, len(X_test))], iterations=500)

    comparison = {
        "split": "temporal_test_15pct",
        "test_rows": int(len(y_test)),
        "test_fraud_count": int(np.sum(y_test == 1)),
        "streaming_onnx_38_features": streaming_metrics,
        "legacy_stateless_30_features": legacy_metrics,
    }

    Path("reports").mkdir(exist_ok=True)
    Path("reports/model_comparison.json").write_text(json.dumps(comparison, indent=2))
    Path("reports/onnx_benchmark.json").write_text(json.dumps(bench, indent=2))
    Path("models/streaming_metadata.json").write_text(
        json.dumps(
            {
                "feature_set_version": params.get("features", {}).get("feature_set_version", "fraud_v1"),
                "n_features": len(ALL_FEATURES),
                "optimal_f1_threshold": round(threshold, 4),
            },
            indent=2,
        )
    )

    logger.info("✅ Model comparison saved to reports/model_comparison.json")
    logger.info("✅ ONNX benchmark saved to reports/onnx_benchmark.json")
    return comparison


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Evaluate fraud detection model")
    parser.add_argument("--mode", choices=["legacy", "streaming"], default="legacy")
    args = parser.parse_args()

    cfg = load_params()
    if args.mode == "streaming":
        evaluate_streaming_and_compare(cfg)
    else:
        evaluate_model(cfg)
