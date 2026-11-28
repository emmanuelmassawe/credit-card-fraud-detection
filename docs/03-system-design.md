# Low-Level System Design (`docs/03-system-design.md`)

**Purpose:** Specify the Low-Level Design (LLD): sequence flows, state structures, event-time and allowed-lateness mechanics, partitioning and scaling model, degraded-mode flow, ML lifecycle flow, deployment topology, and ~8 GB RAM capacity budget.  
**Audience:** Backend, streaming, MLOps, and SRE engineers implementing and operating the platform.

---

## 1. Streaming Scoring Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant Sim as simulator
    participant KRaw as Kafka (transactions.raw)
    participant SP as stream-processor
    participant Redis as Redis Online Store
    participant ONNX as fraud_scoring (ONNXScorer)
    participant KDec as Kafka (transactions.decisions)
    participant KDLQ as Kafka (transactions.dlq)

    Sim->>KRaw: Produce TransactionEvent (key=card_id)
    SP->>KRaw: Poll micro-batch (max N messages)
    SP->>SP: Deserialize & validate (TransactionEvent)
    alt Malformed / schema failure
        SP->>KDLQ: Produce DLQRecord (original bytes, error, offset)
        SP->>KRaw: Commit offset (do not block partition)
    else Valid event
        SP->>Redis: SET dedupe:{event_id} 1 NX EX 86400
        alt Duplicate event_id
            SP->>SP: Increment fraud_duplicates_total & skip
        else New event_id
            SP->>Redis: Pipeline: ZADD card/merchant windows, ZREMRANGEBYSCORE, HSET running stats, ZRANGE/HGETALL
            alt Redis healthy
                Redis-->>SP: Windowed state & features
                SP->>SP: Build NumPy float32 vector (fixed column order)
                SP->>ONNX: InferenceSession.run(feature_vector)
                ONNX-->>SP: fraud_probability (degraded=false)
            else Redis unavailable / timeout
                SP->>SP: LegacyStatelessScorer on Time, Amount, V1-V28 (degraded=true)
            end
            SP->>KDec: Produce DecisionRecord (acks=all, key=card_id)
            KDec-->>SP: Broker acknowledgment
        end
        SP->>KRaw: Commit consumer offsets synchronously
    end
```

---

## 2. Synchronous REST Scoring Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client / FraudShield UI
    participant API as FastAPI (app/main.py)
    participant SVC as ModelService
    participant Redis as Redis Online Store
    participant ONNX as fraud_scoring (ONNXScorer)

    Client->>API: POST /predict (TransactionInput + optional card_id, merchant_id)
    API->>API: Validate via Pydantic v2 (Time>=0, Amount>=0, finite floats)
    API->>SVC: predict_detailed(payload)
    alt card_id and merchant_id omitted
        SVC->>ONNX: Score stateless features or legacy model (degraded=false)
    else card_id supplied (read-only online path)
        SVC->>Redis: Pipelined read of card/merchant online features (NO state write)
        alt Redis healthy
            Redis-->>SVC: Online feature vector
            SVC->>ONNX: InferenceSession.run(combined_vector)
            ONNX-->>SVC: score (degraded=false)
        else Redis unavailable / timeout
            SVC->>SVC: LegacyStatelessScorer fallback (degraded=true)
        end
    end
    SVC-->>API: PredictionResponse + model_version, feature_set_version, degraded, latency_ms
    API-->>Client: HTTP 200 JSON
```

**Design Rule — Read-Only REST Path:** Only `stream-processor` mutates per-card and per-merchant Redis state. `app/main.py` performs read-only lookups so REST probing/testing (including Locust load tests or UI quick samples) cannot pollute streaming velocity features or double-count transactions.

---

## 3. Degraded-Mode Path Diagram

```mermaid
flowchart LR
    REQ["Incoming Event or /predict Request"] --> CHK{"Redis Online Store Reachable within 5ms?"}
    CHK -- Yes --> READ["Pipelined Redis Feature Read"]
    READ --> ONNX["ONNXScorer (38-feature model)"]
    ONNX --> DEC_OK["Decision (degraded=false, model_version=feature-onnx)"]

    CHK -- No / Timeout --> ERR["Increment fraud_online_store_errors_total"]
    ERR --> LEG["LegacyStatelessScorer (30 stateless features)"]
    LEG --> DEC_DEG["Decision (degraded=true, model_version=stateless-legacy)"]
    DEC_DEG --> ALERT["Prometheus alert: SustainedDegradedDecisions"]
```

---

## 4. State, Event-Time, and Allowed-Lateness Design

### 4.1 Redis Keyspace & Data Structures

All stateful keys carry TTLs so memory remains bounded under sustained load:

| Key Pattern | Redis Type | Contents | TTL |
|---|---|---|---|
| `dedupe:{event_id}` | String (`1`) | Idempotency marker (`SET NX EX`) | `86400s` (24h) |
| `card:txns:{card_id}` | Sorted Set (`ZSET`) | Score = `event_time_ms`, Member = `{event_id}:{amount}:{merchant_id}` | `7200s` (2h) |
| `card:stats:{card_id}` | Hash (`HSET`) | `count`, `mean_amount`, `m2_amount` (Welford running stats), `last_event_time_ms` | `604800s` (7d) |
| `merchant:txns:{merchant_id}` | Sorted Set (`ZSET`) | Score = `event_time_ms`, Member = `{event_id}` | `7200s` (2h) |
| `feast:online:*` | Feast Hash / Keys | Materialized entity feature views from offline Parquet | Feast TTL |

### 4.2 Event-Time & Allowed-Lateness Policy

1. **Event-Time Watermark:** Each card maintains `last_event_time_ms` (and a per-partition high watermark `watermark_ms`).
2. **Allowed Lateness (`MAX_ALLOWED_LATENESS_SEC = 300`, 5 minutes):**
   - **On-time event** (`event_time_ms >= last_event_time_ms`): Updates `ZSET` and Welford stats normally; `card_secs_since_last_txn = (event_time_ms - last_event_time_ms) / 1000.0`.
   - **Late but within lateness window** (`watermark_ms - 300_000 <= event_time_ms < last_event_time_ms`): Increments `fraud_late_events_total`, inserts into `ZSET` using its `event_time_ms` score, clamps `card_secs_since_last_txn` to `0.0` (never negative), and computes window counts up to `event_time_ms`.
   - **Too late (beyond 5 minutes behind partition watermark):** Increments `fraud_late_events_total`, scores without mutating the forward sliding state (preventing stale events from corrupting current sliding counts), and tags metadata for auditability.
3. **Window Eviction:** On every update, `ZREMRANGEBYSCORE` prunes entries older than `event_time_ms - 3_600_000` (1 hour), keeping `ZSET` sizes strictly proportional to 1-hour transaction volume.

---

## 5. Partitioning, Scaling, and Backpressure

- **Partition Count (`N = 6` for `transactions.raw` and `transactions.decisions`):**
  - Allows `stream-processor` to scale from 1 up to 6 concurrent consumer replicas while maintaining strict per-`card_id` ordering.
  - Even with hot-key skew in load tests, 6 partitions keep per-partition throughput manageable on an 8 GB local stack.
- **Consumer Group & Rebalancing:**
  - Single consumer group `fraud-stream-processor`.
  - Cooperative sticky assignor (`partition.assignment.strategy=cooperative-sticky`) minimizes stop-the-world pauses on scale-up/scale-down.
  - Because state lives in Redis (not process RAM), any replica taking over a partition immediately reads the card's full history.
- **Backpressure:**
  - `stream-processor` polls micro-batches (configurable `KAFKA_BATCH_SIZE=32`, `KAFKA_POLL_TIMEOUT_MS=10`) with bounded `queued.max.messages.kbytes`.
  - If downstream Redis or Kafka producer slows down, polling naturally slows, consumer lag (`fraud_consumer_lag`) rises, and HPA / operators scale replicas up to `N = 6` partitions.

---

## 6. ML Lifecycle Flow Diagram

```mermaid
flowchart LR
    RAW["data/raw/creditcard.csv"] --> SIM["Stage 1: simulate_entities (card_id, merchant_id, event_time)"]
    SIM --> FEAT["Stage 2: build_features (shared feature logic -> Parquet)"]
    FEAT --> FEAST["Feast Apply & Materialize -> Redis"]
    FEAT --> PREP["Stage 3: data_preprocessing (time-based split + impute + scale + SMOTE on train only)"]
    PREP --> TRN["Stage 4: train (XGBoost + MLflow Registry: candidate)"]
    TRN --> ONNX["Stage 5: export_onnx (models/model.onnx + parity gate)"]
    ONNX --> EVAL["Stage 6: evaluate (PR-AUC, Recall, Threshold, ONNX vs XGB bench)"]
    EVAL -- Gate Passed --> PROM["MLflow Alias: production"]
```

---

## 7. Deployment Topology Diagrams

### 7.1 Local Docker Compose Topology

```mermaid
flowchart TB
    subgraph Compose["docker-compose.yml (fraud-net, <= 8 GB RAM)"]
        SIM["simulator (profile: demo)"] --> KFK["kafka (KRaft single broker)"]
        LOAD["loadgen (profile: load)"] --> API["api (FastAPI + ONNX)"]
        LOAD --> KFK
        KFK --> SP["stream-processor"]
        SP --> RDS["redis"]
        API --> RDS
        FINIT["feast-init (one-shot)"] --> RDS
        EVD["evidently-job"] --> KFK
        PRM["prometheus"] --> API
        PRM --> SP
        PRM --> EVD
        PRM --> AM["alertmanager"]
        GRF["grafana"] --> PRM
    end
```

### 7.2 Kubernetes (`kind`) Topology

```mermaid
flowchart TB
    subgraph K8s["kind Cluster (namespace: fraud-detection)"]
        ING["Ingress (NGINX)"] --> SVC_API["Service: fraud-detection-service"]
        SVC_API --> DEP_API["Deployment: fraud-detection-app (HPA 2-6)"]
        STRIMZI["Strimzi Kafka Operator + KafkaTopic CRs"] --> DEP_SP["Deployment: stream-processor (HPA 1-6)"]
        DEP_SP --> STS_RDS["StatefulSet: redis + PVC"]
        DEP_API --> STS_RDS
        JOB_F["Job: feast-init"] --> STS_RDS
        CRON_E["CronJob: evidently-job"] --> STRIMZI
        PROM_K["Prometheus + Alertmanager + Grafana"] --> DEP_API
        PROM_K --> DEP_SP
        NP["NetworkPolicies + PDBs"] -. enforces .-> DEP_API
        NP -. enforces .-> DEP_SP
    end
```

---

## 8. Local Capacity & Memory Budget (~8 GB RAM Target)

| Service | Container Memory Limit | Estimated Steady RSS | Purpose |
|---|---|---|---|
| `kafka` (KRaft) | `1536 MiB` | `~900 MiB` | Single-broker KRaft (`KAFKA_HEAP_OPTS="-Xmx768m -Xms512m"`) |
| `redis` | `512 MiB` | `~150 MiB` | Online store, rolling windows, dedupe (`maxmemory 384mb`) |
| `api` | `1024 MiB` | `~350 MiB` | FastAPI + ONNX Runtime + Prometheus client |
| `stream-processor` | `1024 MiB` | `~350 MiB` | Python Kafka consumer + ONNX Runtime + Redis client |
| `prometheus` | `512 MiB` | `~250 MiB` | Short local retention (`24h`) |
| `grafana` | `384 MiB` | `~180 MiB` | Provisioned dashboards |
| `alertmanager` | `128 MiB` | `~40 MiB` | Alert routing |
| `evidently-job` | `768 MiB` | `~300 MiB` (periodic) | Scheduled drift computation |
| `simulator` / `loadgen` | `512 MiB` | `~180 MiB` (profile-gated) | Demo replay / load testing |
| **Total Steady-State Core** | **`~5.1 GiB` limits** | **`~2.3 GiB` RSS** | Comfortably fits an **8 GB RAM** laptop; real `docker stats` measurements to be recorded in Phase 5 (`docs/performance.md`). |

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
