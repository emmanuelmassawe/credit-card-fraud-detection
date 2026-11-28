import argparse
import os
from pathlib import Path
import pickle
import subprocess

from dotenv import load_dotenv
import mlflow
import mlflow.xgboost
import pandas as pd
from sklearn.pipeline import Pipeline
from xgboost import XGBClassifier

from fraud_scoring.config import ALL_FEATURES
from src.utils import get_logger, load_dataframe, load_params

load_dotenv()
logger = get_logger(__name__)


def _configure_mlflow(experiment_name: str = "credit-card-fraud-detection") -> str:
    """Configure MLflow tracking URI safely with local SQLite fallback."""
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI") or "sqlite:///mlflow.db"
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(experiment_name)
    return tracking_uri


def _git_sha() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except Exception:
        return "unknown"


def _build_xgb(params: dict) -> XGBClassifier:
    return XGBClassifier(
        n_estimators=params["model"]["n_estimators"],
        max_depth=params["model"]["max_depth"],
        learning_rate=params["model"]["learning_rate"],
        min_child_weight=params["model"]["min_child_weight"],
        subsample=params["model"]["subsample"],
        colsample_bytree=params["model"]["colsample_bytree"],
        scale_pos_weight=params["model"]["scale_pos_weight"],
        random_state=params["base"]["random_state"],
        eval_metric="logloss",
        n_jobs=-1,
    )


def train_model(params: dict) -> str:
    """Legacy 30-feature XGBoost model training with MLflow tracking."""
    logger.info("🚀 Starting Model Training...")

    tracking_uri = _configure_mlflow()
    logger.info(f"📡 MLflow Tracking URI: {tracking_uri}")

    train_df = load_dataframe(params["data"]["train_path"])
    target_col = params["base"]["target_column"]

    X_train = train_df.drop(columns=[target_col]).values
    y_train = train_df[target_col].values

    logger.info(f"📊 Training data shape: {X_train.shape}")
    logger.info(f"📊 Training labels distribution: {pd.Series(y_train).value_counts().to_dict()}")

    model = _build_xgb(params)

    with mlflow.start_run(run_name="xgboost_fraud_detection") as run:
        logger.info(f"📊 MLflow Run ID: {run.info.run_id}")
        mlflow.log_params(
            {
                "model_name": "xgboost",
                "n_estimators": params["model"]["n_estimators"],
                "max_depth": params["model"]["max_depth"],
                "learning_rate": params["model"]["learning_rate"],
                "min_child_weight": params["model"]["min_child_weight"],
                "subsample": params["model"]["subsample"],
                "colsample_bytree": params["model"]["colsample_bytree"],
                "scale_pos_weight": params["model"]["scale_pos_weight"],
                "sampling_strategy": params["sampling"]["strategy"],
                "test_size": params["base"]["test_size"],
                "random_state": params["base"]["random_state"],
                "scaler": params["preprocessing"]["scaler"],
            }
        )

        logger.info("🏋️ Training XGBoost model...")
        model.fit(X_train, y_train)

        Path("models").mkdir(exist_ok=True)
        model_path = "models/xgboost_model.pkl"
        with open(model_path, "wb") as f:
            pickle.dump(model, f)
        logger.info(f"✅ Model saved to {model_path}")

        mlflow.xgboost.log_model(model, "model", registered_model_name="credit-card-fraud-xgboost")
        mlflow.log_artifact(model_path)

        with open("models/run_id.txt", "w") as f:
            f.write(run.info.run_id)

        logger.info("✅ Model training complete!")
        logger.info(f"✅ MLflow Run ID: {run.info.run_id}")

    return model_path


def train_streaming_model(params: dict) -> str:
    """
    Train the 38-feature XGBoost model on temporal SMOTE-balanced training data,
    bundle it with the fitted StandardScaler into an end-to-end Pipeline for ONNX export,
    and register it in MLflow with git SHA and feature_set_version metadata.
    """
    logger.info("🚀 Starting Streaming 38-Feature Model Training...")

    mlflow_cfg = params.get("mlflow", {})
    tracking_uri = _configure_mlflow(mlflow_cfg.get("experiment_name", "credit-card-fraud-detection"))
    logger.info(f"📡 MLflow Tracking URI: {tracking_uri}")

    train_path = params["data"]["streaming_train_path"]
    target_col = params["base"]["target_column"]
    train_df = pd.read_parquet(train_path)

    X_train = train_df[ALL_FEATURES].values
    y_train = train_df[target_col].values

    with open("models/feature_scaler.pkl", "rb") as f:
        scaler = pickle.load(f)

    model = _build_xgb(params)
    feature_set_version = params.get("features", {}).get("feature_set_version", "fraud_v1")
    feast_service = params.get("features", {}).get("feast_service_name", "fraud_v1")
    git_sha = _git_sha()
    registry_name = mlflow_cfg.get("streaming_registry_name", "credit-card-fraud-xgboost-streaming")

    with mlflow.start_run(run_name="xgboost_streaming_fraud_detection") as run:
        mlflow.log_params(
            {
                "mode": "streaming",
                "n_features": len(ALL_FEATURES),
                "feature_set_version": feature_set_version,
                "feast_feature_service": feast_service,
                "split_mode": params.get("split", {}).get("mode", "temporal"),
                "git_sha": git_sha,
                "n_estimators": params["model"]["n_estimators"],
                "max_depth": params["model"]["max_depth"],
                "learning_rate": params["model"]["learning_rate"],
                "sampling_strategy": params["sampling"]["strategy"],
                "random_state": params["base"]["random_state"],
            }
        )

        logger.info("🏋️ Training streaming XGBoost model...")
        model.fit(X_train, y_train)

        pipeline = Pipeline([("scaler", scaler), ("xgb", model)])

        Path("models").mkdir(exist_ok=True)
        pipeline_path = "models/streaming_pipeline.pkl"
        with open(pipeline_path, "wb") as f:
            pickle.dump(pipeline, f)

        xgb_path = "models/streaming_xgboost.pkl"
        with open(xgb_path, "wb") as f:
            pickle.dump(model, f)

        mlflow.xgboost.log_model(model, "streaming_model", registered_model_name=registry_name)
        mlflow.log_artifact(pipeline_path)

        with open("models/streaming_run_id.txt", "w") as f:
            f.write(run.info.run_id)

        try:
            client = mlflow.tracking.MlflowClient()
            versions = client.search_model_versions(f"name='{registry_name}'")
            if versions:
                latest_v = max(versions, key=lambda v: int(v.version))
                client.set_registered_model_alias(registry_name, "candidate", latest_v.version)
        except Exception as exc:
            logger.warning(f"⚠️ Could not set MLflow 'candidate' alias: {exc}")

        logger.info(f"✅ Streaming pipeline saved to {pipeline_path} (run_id={run.info.run_id})")

    return pipeline_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Train fraud detection model")
    parser.add_argument("--mode", choices=["legacy", "streaming"], default="legacy")
    args = parser.parse_args()

    cfg = load_params()
    if args.mode == "streaming":
        train_streaming_model(cfg)
    else:
        train_model(cfg)
