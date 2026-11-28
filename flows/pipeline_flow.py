import os
import subprocess
import sys

from dotenv import load_dotenv
from prefect import flow, get_run_logger, task
from prefect.task_runners import ThreadPoolTaskRunner

load_dotenv()

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.data_ingestion import ingest_data
from src.data_preprocessing import preprocess_data, preprocess_streaming_data
from src.evaluate import evaluate_model, evaluate_streaming_and_compare
from src.export_onnx import export_streaming_onnx
from src.stream.build_features import build_offline_features
from src.stream.simulate_entities import simulate_entities
from src.train import train_model, train_streaming_model
from src.utils import load_params

# ============================================================
# PREFECT TASKS
# ============================================================


@task(name="Data Ingestion", retries=2, retry_delay_seconds=30)
def data_ingestion_task(params: dict) -> str:
    """Task: Ingest credit card fraud dataset."""
    logger = get_run_logger()
    logger.info("📥 Running Data Ingestion Task...")
    result = ingest_data(params)
    logger.info(f"✅ Data validated: {result}")
    return result


@task(name="Entity Simulation", retries=1, retry_delay_seconds=15)
def simulate_entities_task(params: dict) -> str:
    """Task: Assign deterministic card/merchant entities and event timestamps."""
    logger = get_run_logger()
    logger.info("🪪 Running Entity Simulation Task...")
    return simulate_entities(params)


@task(name="Offline Feature Backfill", retries=1, retry_delay_seconds=15)
def build_features_task(params: dict) -> str:
    """Task: Build shared stateful features for training and Feast."""
    logger = get_run_logger()
    logger.info("🧮 Building Offline Streaming Features...")
    return build_offline_features(params)


@task(name="Data Preprocessing & SMOTE", retries=2, retry_delay_seconds=30)
def preprocessing_task(params: dict, mode: str = "streaming") -> tuple:
    """Task: Preprocess data and apply SMOTE sampling."""
    logger = get_run_logger()
    logger.info(f"⚙️ Running Preprocessing ({mode}) Task...")
    if mode == "streaming":
        return preprocess_streaming_data(params)
    return preprocess_data(params)


@task(name="XGBoost Training", retries=1, retry_delay_seconds=60)
def training_task(params: dict, mode: str = "streaming") -> str:
    """Task: Train XGBoost model."""
    logger = get_run_logger()
    logger.info(f"🏋️ Running XGBoost Training ({mode}) Task...")
    if mode == "streaming":
        return train_streaming_model(params)
    return train_model(params)


@task(name="ONNX Export & Parity Gate")
def export_onnx_task(params: dict) -> dict:
    """Task: Export trained Pipeline to ONNX and verify <=1e-5 parity."""
    logger = get_run_logger()
    logger.info("📦 Exporting Pipeline to ONNX & verifying parity...")
    return export_streaming_onnx(params)


@task(name="Feast Registry Sync")
def feast_sync_task(repo_path: str = "feature_repo") -> None:
    """Task: Apply Feast feature definitions and optionally materialize."""
    logger = get_run_logger()
    logger.info("🍽️ Applying Feast feature definitions...")
    subprocess.run(["feast", "-c", repo_path, "apply"], check=True)


@task(name="Model Evaluation")
def evaluation_task(params: dict, mode: str = "streaming") -> dict:
    """Task: Evaluate model and generate metrics."""
    logger = get_run_logger()
    logger.info(f"📊 Running Model Evaluation ({mode}) Task...")
    if mode == "streaming":
        return evaluate_streaming_and_compare(params)
    return evaluate_model(params)


@task(name="DVC Push to DagsHub")
def dvc_push_task() -> None:
    """Task: Push data/models to DagsHub with DVC."""
    logger = get_run_logger()
    logger.info("📤 Pushing artifacts to DagsHub with DVC...")
    subprocess.run(["dvc", "commit", "-f"], check=True)
    subprocess.run(["dvc", "push"], check=True)
    logger.info("✅ DVC Push complete!")


@task(name="Git Commit & Push")
def git_push_task(metrics: dict, branch: str | None = None) -> None:
    """Task: Commit pipeline outputs to Git."""
    logger = get_run_logger()
    logger.info("📤 Committing results to Git...")

    accuracy = metrics.get("accuracy", 0)
    f1 = metrics.get("f1_score", 0)
    roc_auc = metrics.get("roc_auc", 0)

    target_branch = branch or subprocess.check_output(["git", "rev-parse", "--abbrev-ref", "HEAD"], text=True).strip()

    subprocess.run(["git", "add", "models/", "reports/", "dvc.lock"], check=True)
    diff_result = subprocess.run(["git", "diff", "--cached", "--quiet"])
    if diff_result.returncode == 0:
        logger.info("ℹ️ No staged changes to commit.")
        return

    commit_msg = f"Pipeline run: Acc={accuracy:.4f}, F1={f1:.4f}, AUC={roc_auc:.4f}"
    subprocess.run(["git", "commit", "-m", commit_msg], check=True)
    subprocess.run(["git", "push", "origin", target_branch], check=True)
    logger.info("✅ Git Push complete!")


# ============================================================
# MAIN FLOW
# ============================================================


@flow(
    name="Credit Card Fraud Detection Pipeline",
    description="End-to-end MLOps pipeline: Entities + Features + XGBoost + ONNX + MLflow + DVC",
    task_runner=ThreadPoolTaskRunner(),
    version="2.0.0",
)
def fraud_detection_pipeline(
    config_path: str = "params.yaml",
    mode: str = "streaming",
    push_artifacts: bool = False,
    sync_feast: bool = False,
):
    """Complete MLOps Pipeline supporting both streaming 38-feature ONNX and legacy 30-feature flows."""
    logger = get_run_logger()
    logger.info("=" * 70)
    logger.info(f"🚀 Starting Credit Card Fraud Detection Pipeline (mode={mode})")
    logger.info("=" * 70)

    params = load_params(config_path)
    data_ingestion_task(params)

    if mode == "streaming":
        simulate_entities_task(params)
        build_features_task(params)

    preprocessing_task(params, mode=mode)
    training_task(params, mode=mode)

    if mode == "streaming":
        export_onnx_task(params)
        if sync_feast:
            feast_sync_task()

    metrics = evaluation_task(params, mode=mode)

    if push_artifacts:
        dvc_push_task()
        git_push_task(metrics)

    logger.info("🎉 Pipeline Completed Successfully!")
    return metrics


if __name__ == "__main__":
    fraud_detection_pipeline()
