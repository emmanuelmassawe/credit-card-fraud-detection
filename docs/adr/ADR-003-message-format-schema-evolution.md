# ADR-003: Message Format and Schema Evolution

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Kafka producers (`simulator`, load generator) and consumers (`stream-processor`, `evidently-job`) must share strict, versioned message contracts aligned with FastAPI's Pydantic v2 schemas while staying lightweight to operate locally.

## Decision
Use UTF-8 **JSON** payloads validated at ingress/egress by shared **Pydantic v2** models, with canonical JSON Schema files published under `docs/schemas/` and an explicit `schema_version` field (`"1.0"`) on `transactions.raw`. Minor additions must be optional with defaults (`extra="ignore"` on consumers); breaking changes require bumping the major version.

## Alternatives Considered
1. **Apache Avro + Confluent Schema Registry:** Compact binary wire format and centralized compatibility enforcement, but adds an extra Schema Registry container (~512 MB RAM) and diverges from existing REST JSON contracts.
2. **Untyped JSON dicts:** Zero overhead, but fragile and prone to silent field drift or `NaN` propagation.

## Consequences
- **Positive:** Human-inspectable payloads during debugging, identical Pydantic v2 validation rules (`Time >= 0`, `Amount >= 0`, finite float check) shared with FastAPI, no extra Schema Registry container in the 8 GB budget.
- **Negative / Trade-offs:** Slightly larger message byte size (~600 bytes vs ~250 bytes binary) mitigated by Kafka `lz4` batch compression; schema compatibility must be enforced via CI tests against `docs/schemas/*.schema.json`.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
