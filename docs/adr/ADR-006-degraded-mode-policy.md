# ADR-006: Degraded-Mode Policy

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Both `stream-processor` and the REST API rely on Redis for stateful online features. If Redis experiences a transient outage, restart, or network timeout, blocking every transaction or returning HTTP 503 / stalling Kafka partitions would halt fraud scoring across all incoming payments.

## Decision
**Degrade, do not block:**
- Enforce a tight Redis socket/connect timeout (`<= 5 ms`–`10 ms` configurable via `REDIS_TIMEOUT_MS`).
- If Redis fails or times out, `fraud_scoring` immediately falls back to `LegacyStatelessScorer` (the 30-feature stateless model using `Time`, `Amount`, `V1`–`V28`).
- Tag the resulting decision (`transactions.decisions` and REST response) with `degraded=true` and `model_version="stateless-legacy"`.
- Increment `fraud_online_store_errors_total` and `fraud_stream_decisions_total{degraded="true"}`; Alertmanager fires when degraded rate is sustained.
- Automatically resume normal 38-feature ONNX scoring (`degraded=false`) as soon as Redis responds again.

## Alternatives Considered
1. **Fail closed (block Kafka / return 503):** Stops payment processing whenever Redis hiccups.
2. **Zero-fill missing stateful features into the 38-feature model:** Distorts distributions (e.g., treating `card_txn_count_1h = 0` for an active card) without signaling degraded quality.

## Consequences
- **Positive:** High availability and bounded tail latency even during total Redis failure; downstream consumers and dashboards clearly distinguish `degraded=true` decisions.
- **Negative / Trade-offs:** Requires shipping and validating both the feature-enabled ONNX model and the legacy stateless fallback artifact inside runtime containers.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
