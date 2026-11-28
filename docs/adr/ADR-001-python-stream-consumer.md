# ADR-001: Python Stream Consumer Instead of Flink or Spark Streaming

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Real-time fraud detection requires consuming continuous transaction events from Kafka, updating sliding-window and running per-card/per-merchant features, scoring with ONNX Runtime, and emitting decisions within a `p99 < 50 ms` scoring budget. The whole local stack must also run smoothly inside an ~8 GB RAM laptop footprint alongside Kafka, Redis, FastAPI, Prometheus, Grafana, and Evidently.

## Decision
Implement the stream processor as a dedicated Python 3.10 service using `confluent-kafka` (librdkafka C client), pipelined Redis state, and the shared `fraud_scoring` package. Do not deploy Apache Flink or Apache Spark Streaming.

## Alternatives Considered
1. **Apache Flink:** Rich native event-time watermarks and RocksDB state, but adds JVM memory overhead (TaskManager + JobManager >= 2 GB), complex PyFlink/JNI serialization latency, and diverges from the repository's Python-only ML stack.
2. **Apache Spark Structured Streaming:** Micro-batch architecture adds scheduling overhead incompatible with consistent sub-50 ms p99 scoring latency on small local hardware, and duplicates feature code across JVM/Spark and FastAPI.

## Consequences
- **Positive:** Single Python language across training, feature engineering, streaming, and FastAPI; zero JVM tuning in the processor; direct reuse of `fraud_scoring` and ONNX Runtime; fits comfortably within 8 GB RAM.
- **Negative / Trade-offs:** We must explicitly own partitioning (`card_id` key), external Redis state, event-time watermarks, allowed lateness, deduplication, and `SIGTERM` graceful drain in Python code.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
