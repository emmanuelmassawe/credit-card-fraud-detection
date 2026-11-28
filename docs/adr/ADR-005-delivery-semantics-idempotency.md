# ADR-005: Delivery Semantics and Idempotency

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
In a Python Kafka consumer, a process crash mid-batch or during a consumer group rebalance causes Kafka to redeliver messages from the last committed offset. Without strict commit ordering and deduplication, crashes would either lose transactions (if committed too early) or double-count velocity windows and emit duplicate fraud alerts (if committed after processing).

## Decision
Implement **at-least-once consumption with idempotent processing**:
1. Disable `enable.auto.commit`.
2. Process polled micro-batches, produce `DecisionRecord` (or `DLQRecord`) with `acks=all` and flush/await broker acks.
3. Commit Kafka offsets synchronously **only after** producer acknowledgments succeed.
4. Deduplicate on `event_id` using atomic Redis `SET dedupe:{event_id} 1 NX EX 86400` (24-hour TTL window) before mutating sliding windows or emitting decisions.

## Alternatives Considered
1. **Kafka auto-commit (`enable.auto.commit=True`):** Risks losing in-flight events on crash.
2. **Kafka Transactions (EOS / read-process-write):** Covers Kafka-to-Kafka atomicity, but does **not** make external Redis state mutations atomic with Kafka offsets.
3. **In-memory deduplication set:** Lost upon container restart or partition rebalance across replicas.

## Consequences
- **Positive:** Zero lost committed events and zero duplicate decisions or double-counted card windows across consumer restarts and rebalances.
- **Negative / Trade-offs:** Deduplication window is bounded to 24 hours (configurable via `DEDUPE_TTL_SECONDS`) to cap Redis memory. Under Redis failure, deduplication falls back gracefully alongside online features ([ADR-006](ADR-006-degraded-mode-policy.md)).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
