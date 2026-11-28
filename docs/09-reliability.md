# Reliability, Delivery Semantics, and Failure Handling (`docs/09-reliability.md`)

**Purpose:** Document delivery guarantees, idempotency, state recovery, graceful shutdown, and the complete failure-mode matrix with verified test evidence.  
**Audience:** SREs, platform engineers, backend/streaming engineers, and reviewers.

---

## 1. Delivery Semantics & Idempotency

- **Kafka Semantics:** At-least-once consumption (`enable.auto.commit=False`). Offsets for a polled batch are committed **synchronously only after** every decision (or DLQ record) in the batch is acknowledged by the Kafka broker (`flush()` before `commit()`).
- **Idempotency:** Each `TransactionEvent` carries a UUID `event_id`. Before mutating Redis sliding windows or scoring, `stream-processor` executes atomic `SET dedupe:{event_id} 1 NX EX 86400`. If the key already exists, `fraud_duplicates_total` increments and the event is skipped without emitting a duplicate decision.
- **Graceful Shutdown (`SIGTERM`):** Stop Kafka polling loop -> finish in-flight micro-batch -> `producer.flush(timeout=10)` -> `consumer.commit(asynchronous=False)` -> close Redis pool and Kafka clients -> exit `0`.

---

## 2. Failure-Mode Matrix

| Failure Mode | Detection Signal | Automated / Expected System Behaviour | Verified Test / Runbook Evidence |
|---|---|---|---|
| **Redis (online store) unavailable** | Connection/timeout error (`10 ms` socket timeout) | `fraud_online_store_errors_total` increments; `fraud_scoring` falls back to `LegacyStatelessScorer` (30 stateless features); decision emitted with `degraded=true`; `FraudDegradedDecisionsSustained` alert fires; auto-recovers when Redis returns. | `tests/test_api_online.py`, `tests/test_stream_processor.py::test_stream_processor_crash_recovery_and_redis_degradation`, `.github/workflows/ci-cd.yml` (`compose-integration`), [redis-outage.md](14-runbooks/redis-outage.md) |
| **Model file missing or corrupt at startup** | Startup load / ONNX session validation fails | `/health` / `/ready` / `/readyz` return `503`; pod receives zero traffic; rolling update preserves existing healthy pods. | `tests/test_model.py::test_model_service_missing_file`, `k8s/base/api-deployment.yaml` |
| **Kafka broker unavailable** | Producer delivery callback / poll errors | `confluent-kafka` retries with bounded backoff; `/readyz` flips `503`; no committed work lost; `FraudServiceDown` / `FraudConsumerLagHigh` alerts fire. | `services/stream_processor/processor.py` (`_score_with_retries`, `is_ready`), [consumer-lag-and-dlq.md](14-runbooks/consumer-lag-and-dlq.md) |
| **Poison / malformed message** | JSON decode, UTF-8, finite float, or schema failure | Original bytes + error metadata published to `transactions.dlq`; `fraud_dlq_messages_total` increments; consumer commits offset and continues processing partition. | `tests/test_stream_processor.py::test_stream_processor_decisions_dlq_dedupe_and_shutdown`, `.github/workflows/ci-cd.yml` (`compose-integration`) |
| **Consumer crash mid-batch** | Pod/process killed before offset commit | Kafka rebalances and redelivers uncommitted messages; Redis `dedupe:{event_id}` skips already-processed events, producing zero duplicate decisions. | `tests/test_stream_processor.py::test_stream_processor_crash_recovery_and_redis_degradation` |
| **Duplicate event** | `SET dedupe:{event_id} NX` returns `False` | Skipped immediately; `fraud_duplicates_total` increments. | `tests/test_feature_parity.py::test_allowed_lateness_and_dedupe_semantics`, `tests/test_stream_processor.py` |
| **Late or out-of-order event** | `event_time < last_event_time` | Handled by allowed-lateness policy (`300s` window); `fraud_late_events_total` increments; sliding windows remain consistent. | `tests/test_feature_parity.py::test_allowed_lateness_and_dedupe_semantics` |
| **Traffic spike** | Increasing `fraud_consumer_lag` | Consumer lags gracefully; HPA scales `stream-processor` replicas up to `N = 6` partitions. | `reports/load/spike/summary.json`, `docs/performance.md`, `k8s/base/stream-processor.yaml` |
| **Bad model release** | Drift / precision regression or parity fail | Blocked by ONNX parity gate (`<= 1e-5`) pre-release; if post-release, alias in MLflow Registry rolled back to previous version per runbook. | `tests/test_onnx_parity.py`, [drift-and-model-rollback.md](14-runbooks/drift-and-model-rollback.md) |

---

*Last verified against Phase 6 (`49` passing tests).*
