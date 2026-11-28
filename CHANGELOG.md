# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased] - Phase 1: Repository Audit & System Design
### Added
- `docs/00-baseline.md`: Verified audit of the existing repository, tests, artifacts, and environment constraints against `agent.md`.
- `docs/01-requirements.md`: Functional and non-functional requirements, locked decisions, and explicit non-goals.
- `docs/02-architecture.md`: High-level architecture (C4 Context, Container, and Component Mermaid diagrams) and technology map.
- `docs/03-system-design.md`: Low-level design (streaming/REST/degraded sequence diagrams, Redis state structures, event-time & lateness policy, ML lifecycle flow, Compose/kind topologies, and ~8 GB RAM budget).
- `docs/04-data-contracts.md` and `docs/schemas/*.schema.json`: Kafka topic contracts and JSON Schemas (`transactions.raw`, `transactions.decisions`, `transactions.labels`, `transactions.dlq`).
- `docs/05-feature-catalog.md`: Complete catalog of 30 stateless and 8 stateful streaming features, Feast entities/feature service (`fraud_v1`), and train/serve parity specification.
- `docs/08-latency-budget.md` & `docs/09-reliability.md`: Stage-by-stage 50 ms p99 latency budget and failure-mode reliability matrix.
- `docs/adr/ADR-001` through `docs/adr/ADR-012`: Twelve Architecture Decision Records covering streaming engine, topics, schemas, Feast hot path, delivery semantics, degraded mode, ONNX Runtime, entity simulation, time-based splits, observability/SLOs, Kubernetes packaging, and model promotion/rollback.
- `docs/GLOSSARY.md` and `docs/ROADMAP.md`: Shared terminology and 6-phase execution roadmap.
