# Deployment Guide: Docker Compose & Kubernetes (`kind`) (`docs/11-deployment.md`)

**Purpose:** Provide single-command deployment workflows, resource budgets (~8 GB RAM), and the complete environment variable reference for Docker Compose and local `kind` Kubernetes clusters.  
**Audience:** DevOps, SREs, and local reviewers.

---

## 1. Docker Compose Stack

All images are pinned in `docker-compose.yml` with healthchecks, `depends_on` conditions, named volumes, and memory limits sized to ~5.3 GB total (comfortably inside an 8 GB host).

```mermaid
flowchart LR
    SIM["simulator (--profile demo)"] --> KAFKA["kafka (KRaft 3.8.1)"]
    KAFKA --> SP["stream-processor"]
    SP <--> REDIS["redis (7.4-alpine)"]
    API["api (FastAPI :8000)"] --> REDIS
    SP --> LOGS[("feature-logs volume")]
    EV["evidently-job (:9091)"] --> LOGS
    EV --> DRIFT[("drift-reports volume")]
    PROM["prometheus (:9090)"] --> API & SP & EV
    PROM --> AM["alertmanager (:9093)"] --> API
    GRAF["grafana (:3000)"] --> PROM
```

### Commands

```bash
# 1. Start core streaming, API, Feast init, Evidently, Prometheus, Alertmanager, and Grafana
cp .env.example .env
docker compose up -d --build

# 2. Stream simulated transactions + poison DLQ message + delayed labels
docker compose --profile demo up --build --abort-on-container-exit simulator

# 3. Run load-testing profile
docker compose --profile load up --build --abort-on-container-exit loadgen

# 4. Tear down everything including named volumes
docker compose down -v
```

| Service | Host Port | Memory Limit | Health Endpoint |
|---|---|---|---|
| `kafka` | `9092` | `1536M` | `kafka-topics.sh --list` |
| `redis` | `6379` | `512M` | `redis-cli ping` |
| `stream-processor` | `8080` | `768M` | `http://localhost:8080/readyz` |
| `api` | `8000` | `768M` | `http://localhost:8000/ready` |
| `evidently-job` | `9091` | `768M` | `http://localhost:9091/healthz` |
| `prometheus` | `9090` | `512M` | `http://localhost:9090/-/healthy` |
| `alertmanager` | `9093` | `128M` | `http://localhost:9093/-/healthy` |
| `grafana` | `3000` | `384M` | `http://localhost:3000/api/health` |

---

## 2. Kubernetes (`kind`) Deployment

Kustomize manifests are organized under `k8s/base/` and `k8s/overlays/kind/` with Strimzi KRaft Kafka, Redis StatefulSet, `feast-init` Job, `evidently-drift-job` CronJob, `NetworkPolicy`s, `PodDisruptionBudget`s, and `HorizontalPodAutoscaler`s (`kind/cluster.yaml` maps host `8000` -> NodePort `30080` and host `3000` -> NodePort `30300`).

```bash
./deploy.sh kind-up      # Create kind cluster & install Strimzi operator
./deploy.sh deploy       # Build/load images, apply k8s/overlays/kind, sync observability ConfigMaps
./deploy.sh smoke-test   # Verify /health, /ready, and POST /predict via port-forward
./deploy.sh kind-down    # Delete kind cluster
```

---

## 3. Environment Variable Reference

| Variable | Default | Used By | Purpose |
|---|---|---|---|
| `FRAUD_THRESHOLD` | `0.5` | `api`, `stream-processor` | Probability cutoff for binary fraud flag |
| `MODEL_ONNX_PATH` | `models/model.onnx` | `fraud_scoring` | 38-feature ONNX model artifact path |
| `LEGACY_ONNX_PATH` | `models/legacy_model.onnx` | `fraud_scoring` | 30-feature ONNX model artifact path |
| `MODEL_VERSION` | `streaming-onnx-v1` | `fraud_scoring` | Model identifier emitted on decisions |
| `FEATURE_SET_VERSION` | `fraud_v1` | `fraud_scoring` | Feature contract version label |
| `REDIS_HOST` / `REDIS_PORT` | `localhost` / `6379` | `api`, `stream-processor` | Online feature & dedupe store address |
| `REDIS_PASSWORD` | `""` | `redis`, `api`, `stream-processor` | Redis password (via Secret / `.env`) |
| `REDIS_TIMEOUT_MS` | `10.0` | `fraud_scoring` | Socket/connect timeout before degraded fallback |
| `ALLOWED_LATENESS_SEC` | `300` | `fraud_scoring` | Out-of-order event lateness tolerance |
| `DEDUPE_TTL_SEC` | `86400` | `fraud_scoring` | Deduplication key retention window |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | `stream-processor`, `simulator`, `evidently-job` | Kafka broker bootstrap address |
| `KAFKA_POLL_BATCH_SIZE` | `32` | `stream-processor` | Consumer micro-batch size |
| `KAFKA_PRODUCER_LINGER_MS` | `5` | `stream-processor` | Producer batching linger window |
| `KAFKA_PRODUCER_COMPRESSION` | `lz4` | `stream-processor` | Message compression codec |
| `KAFKA_PRODUCER_ACKS` | `all` | `stream-processor` | Delivery acknowledgement guarantee |
| `FEATURE_LOG_PATH` | `""` | `stream-processor`, `evidently-job` | JSONL path of scored 38-feature events |
| `DRIFT_INTERVAL_SEC` | `60` | `evidently-job` | Daemon drift evaluation cadence |
| `DRIFT_SHARE_THRESHOLD` | `0.3` | `evidently-job` | Share of drifted columns triggering alert |
| `MLFLOW_TRACKING_URI` | `sqlite:///mlflow.db` | `src/train.py`, `src/evaluate.py` | MLflow tracking backend |

---

*Last verified against Phase 6 (`docker-compose.yml`, `deploy.sh`, `k8s/base/`, `k8s/overlays/kind/`).*
