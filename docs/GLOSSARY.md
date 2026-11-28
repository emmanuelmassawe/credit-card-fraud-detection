# Glossary (`docs/GLOSSARY.md`)

**Purpose:** Establish consistent terminology across architecture documents, ADRs, code, and runbooks.  
**Audience:** All engineers and reviewers working on the repository.

- **Allowed Lateness:** Maximum delay (`300 seconds`) behind the per-partition event-time watermark within which an out-of-order event still updates sliding windows.
- **At-Least-Once Delivery:** Processing guarantee where Kafka offsets are committed only after downstream decision production succeeds, ensuring no data loss on crash (paired with deduplication for effective once-only side effects).
- **DLQ (Dead-Letter Queue):** Kafka topic `transactions.dlq` receiving unparseable or schema-invalid events so poison pills never stall a partition.
- **Degraded Mode (`degraded=true`):** Fallback scoring mode triggered when Redis is unreachable, scoring only on the 30 stateless features with the legacy stateless model.
- **Event Time (`event_time`):** UTC timestamp when a transaction occurred (`base_ts + Time`), as opposed to wall-clock processing time.
- **Feast:** Open-source feature store managing entity definitions (`card`, `merchant`), offline Parquet sources, and Redis online materialization.
- **`fraud_scoring`:** Shared Python scoring library used identically by `stream-processor` and FastAPI (`app/`) to enforce a single feature-read and ONNX inference path.
- **KRaft:** Kafka Raft metadata mode, removing ZooKeeper from Kafka deployments.
- **ONNX Runtime (`onnxruntime`):** High-performance inference runtime executing exported `models/model.onnx` without pandas overhead.
- **Point-in-Time Join:** Training feature join ensuring each transaction row uses only historical features computed strictly before its own `event_time`.
- **Surrogate Entity (`card_id`, `merchant_id`):** Deterministically simulated non-PII identifiers derived independently of `Class` for pipeline demonstration.
- **Train/Serve Parity:** Property that online streaming features equal offline training features within numeric tolerance (`1e-5`).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
