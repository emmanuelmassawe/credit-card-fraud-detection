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
./deploy.sh smoke-test   # Verify /health, /ready, POST /predict, and stream-processor /readyz via port-forward
./deploy.sh kind-down    # Delete kind cluster
```

### Pinned Strimzi version (why `0.45.2` and not `latest`)

`deploy.sh` pins `STRIMZI_VERSION=0.45.2` and downloads
`strimzi-cluster-operator-0.45.2.yaml` from the GitHub release, then rewrites its
hard-coded `namespace: myproject` to `fraud-detection` (the same thing the
`?namespace=` query parameter on `strimzi.io` does). Do **not** switch back to
`https://strimzi.io/install/latest`:

| Constraint | Value used here | `latest` (Strimzi 1.3.x) |
|---|---|---|
| Strimzi CRD API | `kafka.strimzi.io/v1beta2` | `v1beta2` removed, `v1` only |
| Apache Kafka version | `3.8.0` | 3.8.0 unsupported (4.2+ only) |
| Tested Kubernetes | 1.25 – 1.35 (node image 1.29 / 1.34) | 1.32+ only |

Only `STRIMZI_MANIFEST` needs to change to override the download location, e.g.
for an air-gapped install.

### Overlay patches

`k8s/overlays/kind/kustomization.yaml` holds **inline JSON6902 patches with an
explicit `target`** (one document per entry: 1 replica per Deployment, NodePort
`30080`/`30300`). Kustomize fails with
`unable to parse SM or JSON patch from [...]` if a `patches:` entry resolves to
more than one YAML document, so never convert these back to a single
multi-document patch file. `tests/test_k8s_and_loadgen.py` enforces this.

Validate a render without touching the cluster:

```bash
kubectl kustomize k8s/overlays/kind | grep -n "nodePort"
```

### Observability ConfigMaps

`deploy.sh deploy` creates five ConfigMaps from `observability/` **after**
applying the manifests: `prometheus-config` (from `prometheus.kind.yml`, which
targets the Kubernetes Service names rather than the Compose DNS names),
`alertmanager-config`, `grafana-dashboards`,
`grafana-provisioning-datasources`, and `grafana-provisioning-dashboards`.
Prometheus, Alertmanager, and Grafana mount these by name, so a missing
ConfigMap keeps those pods in `ContainerCreating`.

### NetworkPolicies on kind

kind's kindnet CNI **enforces** NetworkPolicy (from kind v0.32 on), so the
policies in `k8s/base/network-policies.yaml` are load-bearing:

- the Strimzi cluster operator is explicitly allowed to reach the Kafka Admin
  API on `9092`, and the KRaft controller/replication ports (`9090`/`9091`)
  are allowed between Kafka pods — without this the Kafka CR never becomes
  `Ready`;
- the stream-processor port `8080` is open so kubelet `/healthz` and `/readyz`
  probes pass (`kubectl port-forward` bypasses the pod network, which is why the
  smoke test can still reach it).

### Troubleshooting a failed `kind` run

`deploy.sh` traps errors for `deploy`/`smoke-test` and prints pods, events,
Strimzi resources, and workload descriptions. The nightly workflow
(`.github/workflows/kind-smoke.yml`) also dumps cluster state and operator logs
on failure. Locally:

```bash
kubectl -n fraud-detection get pods -o wide
kubectl -n fraud-detection describe kafka/fraud-kafka | tail -n 40
kubectl -n fraud-detection logs deployment/strimzi-cluster-operator --tail=100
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

*Last verified against Phase 6 plus the nightly `kind` smoke-test fix (`docker-compose.yml`, `deploy.sh`, `k8s/base/`, `k8s/overlays/kind/`, `.github/workflows/kind-smoke.yml`).*
