# ADR-004: Feast Integration and the Hot-Path Decision

- **Status:** Proposed (Pending Phase 2 Hot-Path Benchmark Confirmation)
- **Date:** 2026-11-28

## Context
Feast with a Redis online store is locked for feature management, offline-to-online materialization, and consistent entity/feature definitions (`card`, `merchant`, `fraud_v1`). However, `agent.md` Section 8 identifies a critical latency risk: a per-event Python Feast SDK or HTTP Feature Server call can consume a disproportionate share of the `50 ms` `p99` scoring budget, especially because streaming state (`ZSET` sliding windows and Welford running statistics) must be updated in Redis on every event anyway.

## Decision
Use **Feast** as the authoritative feature registry, offline Parquet catalog, and initial/scheduled Redis materializer (`feast apply` / `feast materialize`), while designing the hot-path reader in `fraud_scoring` around a **single pipelined Redis read/write** (Option 3) contingent on a **Phase 2 micro-benchmark** comparing:
1. Feast Python SDK `FeatureStore.get_online_features()`
2. Feast HTTP Feature Server
3. Direct pooled + pipelined Redis read/write governed by Feast entity/feature metadata.

If the Feast Python SDK meets `< 12 ms p99` under load, we may use it directly; otherwise, Option 3 will be locked in with measured latency numbers appended to this ADR and `docs/08-latency-budget.md`.

## Alternatives Considered
1. **Feast HTTP Feature Server exclusively:** Clean service boundary, but introduces extra HTTP serialization and network hop per event.
2. **Dropping Feast entirely:** Violates locked stack decisions and loses standardized offline/online feature governance.

## Consequences
- **Positive:** Guarantees `< 50 ms p99` feasibility while keeping Feast as the single source of truth for entity schemas, offline Parquet retrieval, and parity validation.
- **Negative / Trade-offs:** Requires careful key/serialization alignment verified by `tests/test_feature_parity.py`.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
