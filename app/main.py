import asyncio
from contextlib import asynccontextmanager
import logging
import os
from pathlib import Path
import time
from typing import List

from fastapi import FastAPI, HTTPException, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
import uvicorn

from app.model_service import ModelService, get_model_service, reset_model_service
from app.schemas import (
    BatchPredictionRequest,
    BatchPredictionResponse,
    HealthResponse,
    PredictionResponse,
    TransactionInput,
)

# Setup logging
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
FRONTEND_DIR = BASE_DIR / "frontend"
STATIC_DIR = FRONTEND_DIR / "static"

APP_VERSION = "2.0.0"

# Existing Prometheus metrics (backward compatible)
PREDICTION_COUNTER = Counter(
    "fraud_predictions_total",
    "Total number of fraud predictions made",
    ["label"],
)
PREDICTION_LATENCY = Histogram(
    "fraud_prediction_latency_seconds",
    "Latency of fraud prediction requests in seconds",
)

# Extended Prometheus metrics
SCORING_LATENCY = Histogram(
    "fraud_scoring_latency_seconds",
    "End-to-end scoring latency by path",
    ["path"],
)
STAGE_LATENCY = Histogram(
    "fraud_stage_latency_seconds",
    "Stage-level scoring latency in seconds",
    ["stage"],
)
ONLINE_STORE_ERRORS = Counter(
    "fraud_online_store_errors_total",
    "Total online feature store lookup errors",
    ["operation"],
)

# Module-level service reference
model_service: ModelService | None = None


def _get_cors_origins() -> List[str]:
    raw_origins = os.getenv("CORS_ORIGINS", "*").strip()
    if raw_origins == "*" or not raw_origins:
        return ["*"]
    return [origin.strip() for origin in raw_origins.split(",") if origin.strip()]


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Modern FastAPI lifespan event handler."""
    global model_service
    logger.info("🚀 Starting up...")
    reset_model_service()
    model_service = get_model_service()
    logger.info("✅ Application ready!")
    yield
    if model_service is not None and model_service.redis_store is not None:
        model_service.redis_store.close()
    logger.info("🛑 Shutting down...")


app = FastAPI(
    title="Credit Card Fraud Detection API",
    description="Real-time fraud detection using XGBoost + ONNX Runtime + Redis Online Features",
    version=APP_VERSION,
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

cors_origins = _get_cors_origins()
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=cors_origins != ["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Serve static assets & frontend
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

if (FRONTEND_DIR / "index.html").exists():

    @app.get("/", include_in_schema=False)
    async def serve_frontend():
        return FileResponse(str(FRONTEND_DIR / "index.html"))


def _ensure_service_ready() -> ModelService:
    if model_service is None or not model_service.is_loaded():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Model or scaler not loaded.",
        )
    return model_service


@app.get("/api")
async def api_root():
    loaded = model_service is not None and model_service.is_loaded()
    return {
        "app": "Credit Card Fraud Detection API",
        "version": APP_VERSION,
        "status": "running",
        "model_loaded": loaded,
        "docs": "/docs",
    }


@app.get("/health", response_model=HealthResponse)
async def health_check():
    model_loaded = model_service is not None and model_service.model is not None
    scaler_loaded = model_service is not None and model_service.scaler is not None
    onnx_loaded = model_service is not None and model_service.has_onnx_streaming_model()
    redis_connected = await asyncio.to_thread(model_service.check_redis_connected) if model_service else False
    return HealthResponse(
        status="healthy" if (model_loaded and scaler_loaded) else "unhealthy",
        model_loaded=model_loaded,
        scaler_loaded=scaler_loaded,
        model_name="xgboost",
        version=APP_VERSION,
        onnx_loaded=onnx_loaded,
        redis_connected=redis_connected,
        degraded_ready=model_loaded and scaler_loaded,
    )


@app.get("/ready")
async def readiness_check():
    """Readiness probe verifying scoring artifacts are loaded."""
    service = _ensure_service_ready()
    redis_ok = await asyncio.to_thread(service.check_redis_connected)
    return {
        "status": "ready",
        "onnx_loaded": service.has_onnx_streaming_model(),
        "redis_connected": redis_ok,
        "degraded_ready": True,
    }


@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/alerts/webhook", include_in_schema=False)
async def alertmanager_webhook(payload: dict):
    """Local Alertmanager webhook sink logging firing/resolved alerts."""
    alerts = payload.get("alerts", []) if isinstance(payload, dict) else []
    logger.warning(f"🚨 Alertmanager webhook received ({len(alerts)} alerts): {payload}")
    return {"status": "received", "alerts_count": len(alerts)}


@app.post("/predict", response_model=PredictionResponse)
async def predict_transaction(transaction: TransactionInput):
    """Predict if a credit card transaction is fraudulent (stateless or online-feature enriched)."""
    service = _ensure_service_ready()
    start = time.perf_counter()
    try:
        data = transaction.model_dump()
        logger.info(f"📥 Transaction: Amount=${data['Amount']:.2f}")

        decision = await asyncio.to_thread(service.score_transaction, data)
        result = decision.to_api_dict()

        PREDICTION_COUNTER.labels(label=result["prediction_label"]).inc()
        if decision.feature_ms > 0:
            STAGE_LATENCY.labels(stage="feature_read").observe(decision.feature_ms / 1000.0)
        STAGE_LATENCY.labels(stage="inference").observe(decision.inference_ms / 1000.0)

        if data.get("card_id") and data.get("merchant_id"):
            if decision.degraded:
                ONLINE_STORE_ERRORS.labels(operation="read").inc()
                path_label = "rest_degraded"
            else:
                path_label = "rest_online"
        else:
            path_label = "rest_stateless"

        SCORING_LATENCY.labels(path=path_label).observe(time.perf_counter() - start)
        logger.info(
            f"✅ Result: {result['prediction_label']} | Prob: {result['fraud_probability']:.4f} | "
            f"Degraded: {result['degraded']}"
        )
        return result
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Prediction error: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Prediction failed due to an internal error.",
        )
    finally:
        PREDICTION_LATENCY.observe(time.perf_counter() - start)


@app.post("/predict/batch", response_model=BatchPredictionResponse)
async def predict_batch(request: BatchPredictionRequest):
    """Predict fraud for a batch of transactions."""
    service = _ensure_service_ready()
    start = time.perf_counter()
    try:
        payloads = [tx.model_dump() for tx in request.transactions]
        predictions = await asyncio.to_thread(service.score_batch_detailed, payloads)

        fraud_count = sum(1 for item in predictions if item["prediction"] == 1)
        normal_count = len(predictions) - fraud_count

        for item in predictions:
            PREDICTION_COUNTER.labels(label=item["prediction_label"]).inc()

        return BatchPredictionResponse(
            predictions=predictions,
            total_transactions=len(predictions),
            fraud_count=fraud_count,
            normal_count=normal_count,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"❌ Batch prediction error: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Batch prediction failed due to an internal error.",
        )
    finally:
        PREDICTION_LATENCY.observe(time.perf_counter() - start)


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
