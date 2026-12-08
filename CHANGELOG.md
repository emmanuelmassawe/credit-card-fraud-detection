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

## [Unreleased] - Phase 2: Feature Store, Entity Simulation, ONNX Export & Shared `fraud_scoring`
### Added
- `fraud_scoring/` package (`config.py`, `features.py`, `redis_store.py`, `onnx_scorer.py`, `engine.py`): shared point-in-time 38-feature engine, pooled pipelined Redis store with atomic deduplication & allowed-lateness policy, pre-warmed ONNX Runtime scorer, legacy stateless scorer, and automatic degraded fallback.
- `src/stream/simulate_entities.py` and `src/stream/build_features.py`: deterministic seeded card/merchant/event-time enrichment independent of `Class` (plus isolated `demo_burst` option) and shared offline Parquet backfill.
- `feature_repo/` (`feature_store.yaml`, `feature_definitions.py`): Feast `card` and `merchant` entities, `FileSource` + `PushSource` definitions, and `fraud_v1` `FeatureService`.
- `src/export_onnx.py`: `sklearn.pipeline.Pipeline` -> ONNX export with automated `<= 1e-5` parity gate (`models/legacy_model.onnx` exported and verified; streaming `models/model.onnx` stage integrated).
- `scripts/benchmark_hot_path.py` and `reports/hot_path_benchmark.json`: measured ONNX vs sklearn/XGBoost (`0.051 ms` vs `25.34 ms` p50), `RedisFeatureStore`, and Feast SDK latency; recorded in `ADR-004` and `docs/08-latency-budget.md`.
- Phase 2 test suite (`tests/test_entity_simulation.py`, `tests/test_feature_parity.py`, `tests/test_onnx_parity.py`, `tests/test_fraud_scoring.py`).

### Changed
- `src/data_preprocessing.py`, `src/train.py`, `src/evaluate.py`, `dvc.yaml`, `flows/pipeline_flow.py`, `params.yaml`, `requirements.txt`, and `.gitignore` updated for the 6-stage temporal streaming ML & ONNX pipeline while preserving legacy compatibility.

## [Unreleased] - Phase 3: Kafka Streaming Platform & FastAPI Online Feature Integration
### Added
- `services/stream_processor/` (`config.py`, `validation.py`, `metrics.py`, `processor.py`, `server.py`, `main.py`, `Dockerfile`): at-least-once Kafka consumer/producer with JSON Schema validation, DLQ routing (`transactions.dlq`), Redis deduplication (`dedupe:{event_id}`), bounded transient retries, automatic Redis degraded fallback (`degraded=true`), producer flush before offset commit, `SIGTERM` graceful shutdown, `/healthz`, `/readyz`, and `/metrics`.
- `services/simulator/` (`replay.py`, `Dockerfile`): deterministic/Parquet transaction replay producer keyed by `card_id`, delayed ground-truth `transactions.labels` emitter, `demo_burst` scenario, and poison-message injection.
- `scripts/create_kafka_topics.sh`: idempotent Kafka topic provisioning (`transactions.raw`, `transactions.decisions`, `transactions.labels`, `transactions.dlq`).
- `.env.example`: non-secret environment variable template.
- Phase 3 tests (`tests/test_api_online.py`, `tests/test_stream_processor.py`, `tests/test_simulator.py`).

### Changed
- `app/schemas.py`, `app/model_service.py`, `app/main.py`: added optional `card_id`/`merchant_id`/`event_time`/`event_id` online feature path via `asyncio.to_thread`, `model_version`/`feature_set_version`/`degraded`/`latency_ms` response metadata, `/ready` probe, and streaming Prometheus histograms/counters while preserving 100% backward compatibility.
- `docker-compose.yml`: extended with KRaft `kafka` (`apache/kafka:3.8.1`), `kafka-init`, password-protected `redis` (`redis:7.4-alpine`), `feast-init`, `stream-processor`, `api`, and `simulator` (`--profile demo`) with healthchecks, named volumes, and memory limits.
- `requirements.txt`: added `confluent-kafka` and `jsonschema`.

## [Unreleased] - Phase 4: Observability, Drift Detection & Alerting
### Added
- `observability/prometheus/prometheus.yml` & `alert_rules.yml`: scrape targets for `api`, `stream-processor`, and `evidently-job`, plus 7 alert rules (`FraudScoringLatencyP99High`, `FraudConsumerLagHigh`, `FraudDegradedDecisionsSustained`, `FraudDLQRateHigh`, `FraudRateAnomaly`, `FraudDataDriftDetected`, `FraudServiceDown`).
- `observability/alertmanager/alertmanager.yml`: alert routing to local `POST /alerts/webhook` sink plus documented non-secret Slack/SMTP receiver templates.
- `observability/grafana/provisioning/` & `observability/grafana/dashboards/`: auto-provisioned Prometheus datasource and 5 Grafana dashboards (`01-overview.json`, `02-latency.json`, `03-kafka-lag.json`, `04-reliability.json`, `05-model-drift.json`).
- `services/evidently_job/` (`drift.py`, `Dockerfile`): scheduled Evidently `DataDriftPreset` report generator (HTML + JSON), delayed-label (`transactions.labels`) windowed precision/recall/F1 calculator, and Prometheus `/metrics` + Pushgateway exporter supporting both `daemon` and `once` (CronJob) modes.
- `docs/10-observability.md` & `docs/14-runbooks/` (`redis-outage.md`, `high-latency-p99.md`, `consumer-lag-and-dlq.md`, `drift-and-model-rollback.md`).
- Phase 4 tests (`tests/test_observability.py`, `tests/test_evidently_job.py`).

### Changed
- `app/main.py`: added `POST /alerts/webhook` local Alertmanager log sink.
- `docker-compose.yml`: added `evidently-job`, `prometheus`, `alertmanager`, and `grafana` services with healthchecks, named volumes, and memory limits.
- `requirements.txt`: added `evidently>=0.7.0`.

## [Unreleased] - Phase 5: Kubernetes (`kind`), CI/CD Integration & Load Testing
### Added
- `k8s/base/`, `k8s/overlays/kind/`, and `kind/cluster.yaml`: Kustomize manifests for Strimzi KRaft Kafka + 4 `KafkaTopic`s, Redis StatefulSet with PVC, `feast-init` Job, `evidently-drift-job` CronJob, Prometheus + Alertmanager + Grafana, `NetworkPolicy` per workload, `PodDisruptionBudget`, and `HorizontalPodAutoscaler` (`runAsNonRoot`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem`, dropped `ALL` capabilities).
- `loadgen/` (`locustfile.py`, `kafka_load.py`, `run_profiles.py`, `Dockerfile`) and `reports/load/`: Locust + StreamProcessor load generator and 4 recorded profile runs (`baseline`, `ramp`, `spike`, `soak`; `817 RPS` peak spike, `p99 <= 34.0 ms` REST / `<= 1.43 ms` Stream).
- `docs/performance.md`: hardware-attributed load-test summary linked to raw run directories.
- `.pre-commit-config.yaml` and `requirements-lock.txt`: pinned dependency lockfile and pre-commit hooks.
- `.github/workflows/kind-smoke.yml`: on-demand and nightly `kind` cluster deployment + smoke test workflow.
- `tests/test_k8s_and_loadgen.py`: K8s manifest security/schema validation, workflow/script syntax checks, and load-generator assertions.

### Changed
- `deploy.sh` & `k8s/kustomization.yaml`: extended with `kind-up`, `deploy`, `smoke-test`, and `kind-down` subcommands targeting `k8s/overlays/kind`.
- `docker-compose.yml`: added `loadgen` service under `--profile load`.
- `.github/workflows/tests.yml`, `ci-cd.yml`, `docker-publish.yml`: updated lint/test paths, added Compose streaming integration check, multi-image GHCR publish (`api` + `stream-processor`), and Trivy vulnerability scan.

## [Unreleased] - Phase 6: Final Documentation, Security Audit & Closing Verification
### Added
- `docs/06-ml-lifecycle.md`: complete 6-stage DVC + Prefect + MLflow + ONNX lifecycle and rollback guide.
- `docs/07-serving-api.md`: FastAPI serving specification (`POST /predict`, `/predict/batch`, `/health`, `/ready`, `/metrics`, `/alerts/webhook`), online Redis lookup semantics, and degraded fallback.
- `docs/11-deployment.md`: Docker Compose & Kubernetes (`kind`) deployment guide and complete environment variable reference.
- `docs/12-security.md`: surrogate tokenization, network/container hardening, secret hygiene, and production-vs-local threat model.
- `docs/13-testing.md`: unit, integration, parity, streaming, observability, Kubernetes, and load-test suite reference.
- `docs/INTERVIEW_NOTES.md`: plain-English engineering rationale, trade-offs, and transparent limitations.

### Changed
- `README.md`: synchronized with Mermaid architecture diagram, quick-start commands, measured latency highlights, simulation transparency note, and links to all documentation.
- `docs/09-reliability.md` & `docs/ROADMAP.md`: cross-referenced failure-mode matrix against implemented test modules and marked Phases 1–6 completed.

## [Unreleased] - Fix: Nightly Kubernetes (`kind`) Smoke Test
### Fixed
- `k8s/overlays/kind/kustomization.yaml`: replaced the multi-document `kind-patches.yaml` strategic-merge file with inline JSON6902 patches that each carry an explicit `target`. kustomize rejects a `patches:` entry that resolves to more than one document, so `kubectl apply -k k8s/overlays/kind` failed with `error: trouble configuring builtin PatchTransformer ... unable to parse SM or JSON patch from [...]`, which is what broke the nightly `Kubernetes (kind) Smoke Test` workflow after the Strimzi/images steps succeeded.
- `deploy.sh`: pinned the Strimzi operator to `0.45.2` and downloaded the published `strimzi-cluster-operator-<version>.yaml` instead of `https://strimzi.io/install/latest`. `latest` now resolves to Strimzi 1.3.x, which removed the `kafka.strimzi.io/v1beta2` API and Kafka 3.x support used by `k8s/base/kafka-strimzi.yaml`. The manifest's hard-coded `namespace: myproject` is rewritten to the target namespace (what the `?namespace=` query parameter did).
- `deploy.sh`: added `kubectl kustomize` render validation, CRD `Established` wait, longer Kafka/rollout timeouts, Strimzi operator log capture when Kafka is not Ready, and a concise failure diagnostics trap (`pods`, `events`, `kafka/kafkanodepool/kafkatopic`, workload descriptions).
- `k8s/base/observability-stack.yaml`: Prometheus, Alertmanager, and Grafana never mounted their configuration, so they would crash-loop. Added `--config.file`/`--storage.path` args plus ConfigMap-backed mounts for `prometheus-config`, `alertmanager-config`, `grafana-dashboards`, `grafana-provisioning-datasources`, and `grafana-provisioning-dashboards`, and added the missing `evidently-job` Service that the Prometheus scrape target referenced.
- `observability/prometheus/prometheus.kind.yml`: in-cluster scrape config using Kubernetes Service names (`fraud-detection-service:8000`, `stream-processor:8080`) instead of the Compose DNS names (`api:8000`), which do not resolve inside `kind`. Job names are unchanged so existing Grafana dashboards and alert rules still match.
- `k8s/base/network-policies.yaml`: allowed the Strimzi cluster/entity operator to reach the Kafka Admin API on `9092` (kindnet enforces NetworkPolicy, so Kafka otherwise never reached `Ready`), added the KRaft controller/replication ports (`9090`/`9091`), and opened the stream-processor port `8080` so kubelet `/healthz` and `/readyz` probes can succeed.
- `.github/workflows/kind-smoke.yml`: switched the kind action to `install_only: true` (it previously also created an unused `chart-testing` cluster), raised the job timeout, added a stream-processor `/readyz` assertion to the smoke test, and added a failure step that dumps cluster state and logs.
- `deploy.sh` smoke test: `grep` patterns are now whitespace-tolerant (`grep -Eq '"status": *"ready"'`). The API emits compact JSON but `services/stream_processor/server.py` uses `json.dumps()`, which inserts a space after the colon, so the literal pattern never matched `/readyz` and the smoke test aborted with exit code 1 even though the endpoint returned `200`.
- `k8s/base/stream-processor.yaml`: added a `startupProbe` (5 s × 24 failures) and removed the liveness `initialDelaySeconds`. A cold `onnxruntime` import plus Redis pool creation takes ~25–40 s on a kind node, so the liveness probe killed the container mid-startup (`RESTARTS=2`, empty pod log) before the health server bound port 8080.
- `tests/test_k8s_and_loadgen.py`: added four regression tests covering single-document/targeted overlay patches, observability ConfigMap provisioning, whitespace-tolerant smoke-test greps, and the stream-processor startupProbe, so this class of failure is caught by `pytest` instead of the nightly schedule.
