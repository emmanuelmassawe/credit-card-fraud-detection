# Data & Event Contracts (`docs/04-data-contracts.md`)

**Purpose:** Define all Kafka topics, partitioning keys, replication factors, retention policies, message schemas, compatibility rules, and DLQ structure.  
**Audience:** Platform, streaming, data, and QA engineers.

---

## 1. Topic & Data-Contract Map

```mermaid
flowchart LR
    SIM["simulator / Client"] -- "key: card_id\nJSON: TransactionEvent v1" --> T_RAW["transactions.raw\n6 partitions | RF=1 (local) / 3 (prod) | 7d retention"]
    T_RAW --> SP["stream-processor"]
    SP -- "key: card_id\nJSON: DecisionRecord v1" --> T_DEC["transactions.decisions\n6 partitions | RF=1 (local) / 3 (prod) | 30d retention"]
    SP -- "key: event_id or null\nJSON: DLQRecord v1" --> T_DLQ["transactions.dlq\n3 partitions | RF=1 (local) / 3 (prod) | 30d retention"]
    SIM -- "key: event_id\nJSON: LabelEvent v1" --> T_LBL["transactions.labels\n3 partitions | RF=1 (local) / 3 (prod) | 30d retention"]
    T_DEC --> EVD["evidently-job / Downstream Consumers"]
    T_LBL --> EVD
```

---

## 2. Topic Specifications & Rationale

| Topic | Key | Partitions | RF (Local / Prod) | Retention | Cleanup Policy | Rationale |
|---|---|---|---|---|---|---|
| `transactions.raw` | `card_id` | `6` | `1` / `3` (`min.insync.replicas=2`) | `7 days` (`604800000 ms`) | `delete` | `card_id` key guarantees per-card ordering; 6 partitions allow up to 6 stream-processor replicas within an 8 GB local footprint. |
| `transactions.decisions` | `card_id` | `6` | `1` / `3` (`min.insync.replicas=2`) | `30 days` | `delete` | Matches `transactions.raw` partitioning so downstream consumers preserve per-card decision order; 30d retention supports Evidently joins and audits. |
| `transactions.labels` | `event_id` | `3` | `1` / `3` | `30 days` | `delete` | Delayed ground truth arrives asynchronously at lower volume; `event_id` key supports direct join with decisions. |
| `transactions.dlq` | `event_id` or `null` | `3` | `1` / `3` | `30 days` | `delete` | Isolates poison messages without blocking `transactions.raw` partitions; 30d gives operators ample replay/investigation time. |

---

## 3. Canonical Message Schemas

Machine-readable JSON Schema definitions are published under [`docs/schemas/`](schemas/):
- [`docs/schemas/transaction_raw.schema.json`](schemas/transaction_raw.schema.json)
- [`docs/schemas/transaction_decision.schema.json`](schemas/transaction_decision.schema.json)
- [`docs/schemas/transaction_label.schema.json`](schemas/transaction_label.schema.json)
- [`docs/schemas/transaction_dlq.schema.json`](schemas/transaction_dlq.schema.json)

### 3.1 `transactions.raw` (`TransactionEvent`)

| Field | Type | Constraints | Description |
|---|---|---|---|
| `event_id` | `string` (UUID v4) | Required, non-empty | Unique idempotency key for event |
| `card_id` | `string` | Required, pattern `^card_[a-zA-Z0-9_-]+$` | Surrogate card identifier (partition key) |
| `merchant_id` | `string` | Required, pattern `^merch_[a-zA-Z0-9_-]+$` | Surrogate merchant identifier |
| `event_time` | `string` (ISO-8601 UTC) | Required, timezone-aware UTC | Event timestamp (`base_ts + Time`) |
| `Time` | `number` | `>= 0`, finite | Seconds since dataset start |
| `Amount` | `number` | `>= 0`, finite | Transaction amount |
| `V1`–`V28` | `number` | Finite floats | PCA-transformed dataset features |
| `schema_version` | `string` | Default `"1.0"` | Explicit contract version |
| `scenario` | `string \| null` | Optional (`"normal_replay"`, `"demo_burst"`, etc.) | Marks synthetic demo bursts for metric exclusion |

### 3.2 `transactions.decisions` (`DecisionRecord`)

| Field | Type | Description |
|---|---|---|
| `event_id` | `string` (UUID) | Matches `transactions.raw.event_id` |
| `card_id` | `string` | Surrogate card ID |
| `score` | `number` (`0.0–1.0`) | Fraud probability from ONNX or degraded fallback |
| `decision` | `integer` (`0` or `1`) | Binary decision (`int(score >= threshold)`) |
| `threshold` | `number` (`0.0–1.0`) | Decision threshold applied |
| `model_version` | `string` | MLflow registered model version / alias or `"stateless-legacy"` |
| `feature_set_version` | `string` | Feast feature service / version (e.g., `"fraud_v1"`) |
| `degraded` | `boolean` | `true` when online store unavailable and stateless fallback used |
| `event_time` | `string` (ISO-8601 UTC) | Original transaction `event_time` |
| `decision_time` | `string` (ISO-8601 UTC) | UTC timestamp when decision was emitted |
| `feature_ms` | `number` (`>= 0`) | Feature update + online read duration in ms |
| `inference_ms` | `number` (`>= 0`) | ONNX/legacy model inference duration in ms |

### 3.3 `transactions.labels` (`LabelEvent`)

| Field | Type | Description |
|---|---|---|
| `event_id` | `string` (UUID) | Correlates with `transactions.raw` and `transactions.decisions` |
| `label` | `integer` (`0` or `1`) | Delayed ground truth (`Class`) |
| `label_time` | `string` (ISO-8601 UTC) | UTC timestamp when ground truth label arrived |

### 3.4 `transactions.dlq` (`DLQRecord`)

| Field | Type | Description |
|---|---|---|
| `original_bytes` | `string` | Base64-encoded (or UTF-8 lossy) original Kafka message payload |
| `error_type` | `string` | Classification (`"JsonDecodeError"`, `"ValidationError"`, `"ProcessingError"`) |
| `error_message` | `string` | Diagnostic error description |
| `failed_at` | `string` (ISO-8601 UTC) | UTC timestamp of failure |
| `source_topic` | `string` | Originating topic (`transactions.raw`) |
| `partition` | `integer` | Source partition index |
| `offset` | `integer` | Source Kafka offset |
| `event_id` | `string \| null` | Extracted `event_id` if JSON partially parsed, else `null` |

---

## 4. Schema Evolution and Compatibility Rules

1. **Backward & Forward Compatibility (`1.x`):**
   - New optional fields (with defaults) may be added in minor revisions (`1.0` -> `1.1`).
   - Existing required fields must never be renamed, removed, or have their types narrowed within major version `1.x`.
2. **Breaking Changes (`2.0`):**
   - Require incrementing `schema_version` major number, dual-handling in `stream-processor` during migration, or introducing a versioned topic if incompatible.
3. **Validation Boundary:**
   - Pydantic v2 models validate every incoming message using `extra="ignore"` for forward-compatible optional fields, while rejecting missing required fields, negative `Time`/`Amount`, or non-finite floats (`NaN`/`Inf`) directly to `transactions.dlq`.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
