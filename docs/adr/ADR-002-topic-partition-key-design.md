# ADR-002: Topic, Partition, and Key Design

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Kafka acts as the event backbone for incoming transactions, fraud decisions, delayed ground-truth labels, and malformed messages. Per-card stateful features (`card_secs_since_last_txn`, sliding counts, running z-score) require strict ordering per card while still allowing horizontal scaling across multiple consumer replicas.

## Decision
Use four Kafka topics in KRaft mode (no ZooKeeper):
1. `transactions.raw`: **6 partitions**, keyed by `card_id`, 7-day retention.
2. `transactions.decisions`: **6 partitions**, keyed by `card_id`, 30-day retention.
3. `transactions.labels`: **3 partitions**, keyed by `event_id`, 30-day retention.
4. `transactions.dlq`: **3 partitions**, keyed by `event_id` (or `null`), 30-day retention.

Local Docker Compose and `kind` run `replication_factor=1` (single broker) for resource budget; production guidelines specify `replication_factor=3` and `min.insync.replicas=2`.

## Alternatives Considered
1. **1 partition per topic:** Guarantees global ordering but caps `stream-processor` concurrency at 1 replica.
2. **Keying by `event_id` (UUID) on `transactions.raw`:** Uniform distribution, but scatters a single card's events across partitions, causing race conditions on concurrent sliding-window updates.
3. **32+ partitions:** Excessive metadata/file-descriptor overhead for a single-broker local 8 GB setup.

## Consequences
- **Positive:** All events for a given `card_id` arrive sequentially at one consumer instance, eliminating cross-replica write races for per-card state while permitting up to 6 parallel replicas.
- **Negative / Trade-offs:** Extreme hot-card skew can overload a single partition (explicitly tested via skewed load profiles in Phase 5). Increasing partitions later changes hash-to-partition mapping.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
