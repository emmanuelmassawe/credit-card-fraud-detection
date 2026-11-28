# Phased Execution Roadmap & Out-of-Scope Items (`docs/ROADMAP.md`)

**Purpose:** Track the six-phase execution roadmap, quality gates, and features intentionally deferred outside the current project scope.  
**Audience:** Project owner, engineers, and reviewers.

---

## 1. Six-Phase Execution Plan & Quality Gates

| Phase | Scope | Key Deliverables | Exit Quality Gate | Status |
|---|---|---|---|---|
| **Phase 1** | Repository Audit & System Design | `docs/00-baseline.md`–`05`, `08`, `09`, `docs/schemas/`, `docs/adr/ADR-001..012`, `GLOSSARY.md`, `ROADMAP.md`, `CHANGELOG.md` | Baseline tests (`pytest`), `black --check`, `flake8` pass; owner approves Phase 1 design | **Completed & Approved** |
| **Phase 2** | Feature Store, Entity Simulation, ONNX Export & `fraud_scoring` | `src/stream/simulate_entities.py`, Feast repo (`card`, `merchant`, `fraud_v1`), shared feature logic, `fraud_scoring` package, DVC 6-stage pipeline, ONNX parity gate, Feast hot-path benchmark (`ADR-004`) | Feature parity test + ONNX parity gate pass; `dvc dag` / synthetic pipeline succeeds; zero regressions | **Completed & Approved** |
| **Phase 3** | Kafka Streaming Platform & FastAPI Integration | KRaft Kafka + topics (`raw`, `decisions`, `labels`, `dlq`), Python `stream-processor` (dedupe, Redis windows, DLQ, SIGTERM), `simulator`, FastAPI online feature path (`POST /predict` with optional `card_id`/`merchant_id`) | Streaming tests, DLQ, dedupe, degraded mode (`degraded=true`), and crash-recovery tests pass | **Completed & Approved** |
| **Phase 4** | Observability, Drift Detection & Alerting | Prometheus metrics catalog, Alertmanager rules, 5 provisioned Grafana dashboards, `evidently-job` (drift + delayed-label metrics), `docs/10-observability.md`, `docs/14-runbooks/` | Dashboards provisioned; Evidently report + delayed labels tested; alert rules validated | **Completed & Approved** |
| **Phase 5** | Kubernetes (`kind`), CI/CD & Load Testing | `k8s/base` + `k8s/overlays/kind` (Strimzi, Redis StatefulSet, NetworkPolicies, PDBs, HPA), `deploy.sh` (`kind-up`, `deploy`, `smoke-test`, `kind-down`), Compose & `kind` CI, Locust + StreamProcessor load tests (`reports/load/`), `docs/performance.md` | Manifests hardened; 4 load-test profiles recorded with `p50/p95/p99 < 50 ms` | **Completed & Approved** |
| **Phase 6** | Final Documentation, Security Audit & Closing Report | Remaining docs (`06`, `07`, `11`, `12`, `13`, `INTERVIEW_NOTES.md`), top-level `README.md` sync, git history secret scan, full acceptance checklist verification | 100% of `agent.md` Section 14 checklist verified and reproducible | **Completed** |

---

## 2. Deliberately Deferred / Future Extensions

- **Live Decision Feed in UI:** Server-Sent Events (SSE) or WebSocket stream from `transactions.decisions` to `frontend/index.html` (noted in `agent.md` Section 15 as out of scope).
- **Production Kafka & Redis HA:** Multi-broker Kafka (`RF=3`, `min.insync.replicas=2`), TLS + SASL/SCRAM authentication, Redis Sentinel/Cluster, and external Secrets Manager (HashiCorp Vault / AWS Secrets Manager).
- **Lag-Driven Autoscaling:** KEDA `ScaledObject` scaling `stream-processor` directly on Kafka consumer group lag (documented as an option in [ADR-011](adr/ADR-011-kubernetes-packaging-scaling.md)).
- **Real Tokenization & PCI-DSS Compliance:** Replacing simulated `card_id` surrogates with hardware-backed payment tokenization.
- **Automated Drift-Triggered Retraining:** Connecting Evidently drift webhooks directly to Prefect deployments.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
