# Serving API Reference (`docs/07-serving-api.md`)

**Purpose:** Document every FastAPI endpoint, backward-compatibility guarantees, online-feature request parameters, response metadata, and degraded-mode semantics.  
**Audience:** Backend developers, API consumers, and integration engineers.

---

## 1. Endpoints Overview

| Method & Path | Purpose | Notes |
|---|---|---|
| `GET /` | Serves `FraudShield AI` web frontend (`frontend/index.html`) | Unchanged |
| `GET /api` | API metadata & load status | JSON |
| `GET /health` | Liveness & artifact/Redis status | Includes `onnx_loaded`, `redis_connected`, `degraded_ready` |
| `GET /ready` | Readiness check (`503` if model artifacts missing) | Non-blocking Redis ping |
| `GET /metrics` | Prometheus metrics exposition | `fraud_predictions_total`, `fraud_scoring_latency_seconds`, `fraud_stage_latency_seconds`, `fraud_online_store_errors_total` |
| `POST /predict` | Single transaction fraud scoring | Supports stateless (`30` fields) and online-enriched (`+ card_id, merchant_id`) |
| `POST /predict/batch` | Vectorized batch scoring (`1`–`1000` items) | Hard 1,000-item validation cap |
| `POST /alerts/webhook` | Local Alertmanager webhook receiver | Logs alerts cleanly without extra containers |

---

## 2. Backward Compatibility & Online Feature Extension

Existing callers sending the 30 numeric features (`Time`, `V1`–`V28`, `Amount`) receive the exact expected fields (`prediction`, `prediction_label`, `fraud_probability`, `confidence`) alongside new non-breaking metadata (`model_version`, `feature_set_version`, `degraded`, `latency_ms`).

Supplying optional `card_id` (`^card_[a-zA-Z0-9_-]+$`), `merchant_id` (`^merch_[a-zA-Z0-9_-]+$`), and optional `event_time` triggers a non-blocking (`asyncio.to_thread`) pipelined read from Redis (`RedisFeatureStore.read_online_features`), assembling the 38-feature `float32` vector for `ONNXScorer`.

### Request Example (Online Feature Path)

```bash
curl -X POST "http://localhost:8000/predict" \
  -H "Content-Type: application/json" \
  -d '{
    "Time": 406.0,
    "V1": -2.3122, "V2": 1.9519, "V3": -1.6098, "V4": 3.9979,
    "V5": -0.5221, "V6": -1.4265, "V7": -2.5373, "V8": 1.3916,
    "V9": -2.7700, "V10": -2.7722, "V11": 3.2020, "V12": -2.8999,
    "V13": -0.5952, "V14": -4.2892, "V15": 0.3897, "V16": -1.1407,
    "V17": -2.8300, "V18": -0.0168, "V19": 0.4169, "V20": 0.1269,
    "V21": 0.5172, "V22": -0.0350, "V23": -0.4652, "V24": 0.3201,
    "V25": 0.0445, "V26": 0.1778, "V27": 0.2611, "V28": -0.1432,
    "Amount": 149.62,
    "card_id": "card_00042",
    "merchant_id": "merch_0007",
    "event_time": "2026-01-01T00:05:00Z"
  }'
```

### Response Example (Healthy Online vs Degraded Fallback)

Healthy online (`Redis` + 38-feature `models/model.onnx`):
```json
{
  "prediction": 1,
  "prediction_label": "Fraud",
  "fraud_probability": 0.9412,
  "confidence": 94.12,
  "model_version": "streaming-onnx-v1",
  "feature_set_version": "fraud_v1",
  "degraded": false,
  "latency_ms": 1.38
}
```

Automatic degraded fallback (when Redis times out or `model.onnx` is absent):
```json
{
  "prediction": 1,
  "prediction_label": "Fraud",
  "fraud_probability": 0.9992,
  "confidence": 99.92,
  "model_version": "stateless-legacy",
  "feature_set_version": "stateless_v1",
  "degraded": true,
  "latency_ms": 0.12
}
```

---

*Last verified against Phase 6 (`app/main.py`, `app/schemas.py`, `app/model_service.py`).*
