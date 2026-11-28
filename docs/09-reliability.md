# Reliability, Delivery Semantics, and Failure Handling (`docs/09-reliability.md`)

**Purpose:** Document delivery guarantees, idempotency, state recovery, graceful shutdown, and the complete failure-mode matrix.  
**Audience:** SREs, platform engineers, backend/streaming engineers, and reviewers.

---

## 1. Delivery Semantics & Idempotency

- **Kafka Semantics:** At-least-once consumption (`enable.auto.commit=False`). Offsets for a polled batch are committed **synchronously only after** every decision (or DLQ record) in the batch is acknowledged by the Kafka broker.
- **Idempotency:** Each `TransactionEvent` carries a UUID `event_id`. Before mutating Redis sliding windows or scoring, `stream-processor` executes atomic `SET dedupe:{event_id} 1 NX EX 86400`. If the key already exists, `fraud_duplicates_total` increments and the event is skipped without emitting a duplicate decision.
- **Graceful Shutdown (`SIGTERM`):** Stop Kafka polling loop -> finish in-flight micro-batch -> `producer.flush(timeout=10)` -> `consumer.commit(asynchronous=False)` -> close Redis pool and Kafka clients -> exit `0`.

---

## 2. Failure-Mode Matrix

| Failure Mode | Detection Signal | Automated / Expected System Behaviour | Verification Plan (Phase 3–5) |
|---|---|---|---|
| **Redis (online store) unavailable** | Connection/timeout error (`<= 5 ms` socket timeout) | `fraud_online_store_errors_total` increments; `fraud_scoring` falls back to `LegacyStatelessScorer` (30 stateless features); decision emitted with `degraded=true`; Prometheus alert fires on sustained degraded rate; auto-recovers when Redis returns. | Integration test stopping Redis container & asserting `degraded=true` |
| **Model file missing or corrupt at startup** | Startup load / ONNX session validation fails | `/health` / readiness probe returns `503`; pod receives zero traffic; rolling update preserves existing healthy pods. | Unit test (`test_model_service_missing_file`) + K8s readiness test |
| **Kafka broker unavailable** | Producer delivery callback / poll errors | `confluent-kafka` buffers with bounded queue & retries; readiness flips unhealthy; no committed work lost; `RisingConsumerLag` alert fires. | Chaos drill / mocked broker failure test |
| **Poison / malformed message** | JSON decode or Pydantic `ValidationError` | Original bytes + error metadata published to `transactions.dlq`; `fraud_dlq_messages_total` increments; consumer commits offset and continues processing partition. | Integration test producing invalid JSON to `transactions.raw` |
| **Consumer crash mid-batch** | Pod/process killed (`SIGKILL`) before offset commit | Kafka rebalances and redelivers uncommitted messages; Redis `dedupe:{event_id}` skips already-processed events, producing zero duplicate decisions. | Chaos test killing `stream-processor` mid-stream |
| **Duplicate event** | `SET dedupe:{event_id} NX` returns `False` | Skipped immediately; `fraud_duplicates_total` increments. | Unit + integration idempotency test |
| **Late or out-of-order event** | `event_time < last_event_time` | Handled by allowed-lateness policy (`300s` window); `fraud_late_events_total` increments; sliding windows remain consistent. | Unit test with out-of-order timestamps |
| **Traffic spike** | Increasing `fraud_consumer_lag` | Consumer lags gracefully; HPA scales `stream-processor` replicas up to `N = 6` partitions. | Load test spike profile (`reports/load/`) |
| **Bad model release** | Drift / precision regression or parity fail | Blocked by ONNX parity gate pre-release; if post-release, alias `production` in MLflow Registry rolled back to previous version per runbook. | MLflow registry rollback runbook drill |

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
