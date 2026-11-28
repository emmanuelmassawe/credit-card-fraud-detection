# Agent Brief: Production-Grade Real-Time Fraud Detection

Nov 28, 2026 · @emmanuel lelo

## 1. Mission and operating rules

Your mission is to extend the existing Credit Card Fraud Detection MLOps repository into a production-grade, real-time streaming fraud detection platform, and to document its architecture and system design so well that another engineer could rebuild it from the docs alone.

**Outcomes you must deliver**

- **Design first:** architecture, system design and ADRs are written and reviewed in the repo before any streaming code is merged.

- **Streaming platform:** Kafka ingestion, a Python stream processor with stateful features, a Feast + Redis online store, ONNX-accelerated scoring, and a decision stream.

- **Operability:** Grafana dashboards, Evidently drift monitoring, Alertmanager rules, and load tests that produce measured, reproducible numbers.

- **Runs anywhere the owner needs it:** the full stack starts with one Docker Compose command and also deploys to a local Kubernetes (kind) cluster.

- **No regressions:** everything that works today (training, evaluation, /predict, /predict/batch, frontend, CI) keeps working.

**Operating rules**

1.  Start with an audit of the repository and write the findings to docs/00-baseline.md. If the repository is not available in your workspace, stop and tell the owner.

2.  Do not ask the owner questions unless you are truly blocked. Decide, then record the decision in an ADR. Section 15 lists the few items to confirm.

3.  Work in small increments on a feature branch with conventional commits. Run the existing test suite before you start and after every increment.

4.  Respect the existing toolchain: Python 3.10, black, flake8, pytest, DVC, MLflow, Prefect.

5.  Write all documentation and code comments in English.

6.  Never invent metrics, benchmarks or screenshots. Every number in the docs must come from a command the reader can rerun.

## 2. Baseline: what already exists

The repository already implements a batch MLOps pipeline and a synchronous REST serving layer for the Kaggle Credit Card Fraud dataset (284,807 rows, 30 input features, about 0.17% fraud). This is the owner's own inventory; verify it against the code during your audit and treat any difference as a finding.

| Area                         | Where                                                                     | What exists today                                                                                                                                                                                                                                                                                                                                                                                                                                       |
|------------------------------|---------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Data and ML pipeline         | src/, params.yaml                                                         | Ingestion and profiling of data/raw/creditcard.csv. validate_features() checks the 30 columns (Time, V1–V28, Amount) and their order. Preprocessing: stratified split before any transformation (no leakage), SimpleImputer, scaler (Standard/MinMax/Robust) saved to models/scaler.pkl, class imbalance handled on training data only (SMOTE, SMOTETomek, ADASYN or RandomOverSampler).                                                                |
| Training and evaluation      | src/train.py, src/evaluate.py                                             | XGBClassifier with hyperparameters from params.yaml; MLflow tracking (DagsHub or local SQLite); saves models/xgboost_model.pkl and models/run_id.txt. Evaluation: accuracy, precision, recall, F1, ROC-AUC, PR-AUC, optimal F1 threshold; reports/metrics.json, classification report, confusion matrix, ROC and PR curves logged to MLflow.                                                                                                            |
| Versioning and orchestration | dvc.yaml, dvc.lock, flows/pipeline_flow.py                                | Three reproducible DVC stages (data_preprocessing, train, evaluate) with a DagsHub DVC remote. A Prefect flow fraud_detection_pipeline with retried tasks and optional dvc push and git commit/push.                                                                                                                                                                                                                                                    |
| Serving API                  | app/                                                                      | FastAPI with lifespan model loading, configurable CORS, and endpoints GET /, /api, /health, /metrics (Prometheus: fraud_predictions_total, fraud_prediction_latency_seconds), POST /predict, POST /predict/batch (up to 1,000), /docs, /redoc. Pydantic v2 schemas reject NaN/Inf and negative Time/Amount. ModelService holds model and scaler, FEATURE_NAMES ordering, vectorised batch prediction, and FRAUD_THRESHOLD from an environment variable. |
| Frontend                     | frontend/                                                                 | "FraudShield AI" dark-mode responsive UI: form for Time, Amount, V1–V28; quick-test buttons (legitimate, fraudulent, random); verdict, fraud probability, confidence, risk bar, toasts.                                                                                                                                                                                                                                                                 |
| Containers and Kubernetes    | Dockerfile, docker-compose.yml, k8s/, deploy.sh                           | python:3.10-slim image with libgomp1, non-root user and HEALTHCHECK. Kustomize manifests: namespace, configmap, secret, deployment (3 replicas, probes, limits), service (ClusterIP and LoadBalancer), HPA (2–10 pods on CPU/RAM), ingress (NGINX + TLS), PVC.                                                                                                                                                                                          |
| Tests and CI/CD              | tests/, .github/workflows/                                                | conftest.py with real or temporary models; tests for API, ModelService, preprocessing and samplers, and an end-to-end pipeline test. Workflows: tests.yml (pytest + coverage on Python 3.10 and 3.11, Codecov), ci-cd.yml (quick test, black --check + flake8, docker build, deployment-ready), docker-publish.yml (GHCR on release).                                                                                                                   |
| Packaging and docs           | requirements.txt, setup.py, .flake8, pytest.ini, README.md, k8s/readme.md | Dependencies, packaging, lint and test settings, project documentation.                                                                                                                                                                                                                                                                                                                                                                                 |

**Key limitation to design around:** the model today scores one transaction at a time from 30 stateless features. There is no event stream, no per-card history, no feature store, and no latency or throughput measurement.

## 3. The new requirement

The owner wants the project to demonstrate a real-time fraud detection pipeline: transactions arrive as a continuous stream, features are built on the fly, and a decision comes back within milliseconds.

The owner's source note says that banks and payment companies need low-latency answers, and asks for a system that consumes streaming transactions, creates features immediately and returns a decision. It lists Apache Kafka, Flink or Spark Streaming, Feast, XGBoost or LightGBM, and BentoML or Triton as candidate technologies. Its stated interview message is that the candidate understands batch processing versus real-time streaming and knows how to reduce latency.

The owner then chose a narrower stack than the note lists. Build the chosen one:

| Layer             | Suggested in the note    | Chosen for this project                              |
|-------------------|--------------------------|------------------------------------------------------|
| Event backbone    | Apache Kafka             | Apache Kafka (keep)                                  |
| Stream processing | Flink or Spark Streaming | Python consumer (no JVM stream engine)               |
| Feature store     | Feast                    | Feast with a Redis online store (keep)               |
| Model             | XGBoost or LightGBM      | XGBoost (keep), exported to ONNX                     |
| Model serving     | BentoML or Triton        | FastAPI with ONNX Runtime (extend the existing app/) |

Because the stream engine is a plain Python service, you must own the hard parts yourself and document them: partitioning, per-key state, event-time handling, delivery semantics and backpressure. Those choices are where the design is judged.

## 4. Locked decisions

The owner made eight decisions; do not reopen them. You may add defaults of your own where this brief is silent, but each one needs an ADR.

**Decided by the owner**

| Topic                  | Decision                                                                                       |
|------------------------|------------------------------------------------------------------------------------------------|
| Stream processing      | Kafka with a Python consumer. No Flink, no Spark Streaming.                                    |
| Dataset                | Keep creditcard.csv. Simulate card_id, merchant_id and an event timestamp (section 6).         |
| Feature store          | Feast, with Redis as the online store.                                                         |
| Model serving          | FastAPI with ONNX Runtime, extending the existing app/.                                        |
| Latency target         | p99 below 50 ms (measurement boundaries in section 8).                                         |
| Deployment             | Docker Compose for local, plus Kubernetes on kind, extending the existing k8s/ Kustomize tree. |
| Observability          | Grafana dashboards, Evidently drift detection, Alertmanager alerting, load testing.            |
| Documentation language | English for README, docs and code comments.                                                    |

**Defaults you may change only through an ADR**

| Topic              | Default                                                                                                                                                                            |
|--------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Model              | Keep XGBoost; retrain on the new feature set and export to ONNX.                                                                                                                   |
| Kafka              | KRaft mode (no ZooKeeper); single broker in Compose, Strimzi operator on kind. Client library: confluent-kafka.                                                                    |
| Partitioning       | Key every transaction by card_id so one card's events stay ordered on one partition.                                                                                               |
| Message format     | JSON validated by shared Pydantic v2 models, with JSON Schema files published in docs/. Avro with a registry is acceptable if you justify it.                                      |
| Scoring code       | One shared fraud_scoring package (feature read, ONNX inference, threshold, decision) used by both the stream processor and the FastAPI service, so there is a single scoring path. |
| Delivery semantics | At-least-once from Kafka plus an idempotent consumer (dedupe by event_id).                                                                                                         |
| Failure policy     | Degrade, do not block: if the online store is unavailable, score with stateless features and mark the decision degraded=true.                                                      |
| Offline store      | Parquet files produced by the DVC pipeline, so training and serving read the same feature definitions.                                                                             |
| Load tools         | Locust for the REST path; a purpose-built producer for Kafka throughput.                                                                                                           |

**Assumptions to verify in your audit**

- The repository matches the inventory in section 2.

- The owner can run Docker with Compose v2 and kind on a laptop; keep the full local stack within about 8 GB of RAM and document the real figure you measure.

- Python 3.10 remains the runtime, matching the current Dockerfile and CI.

## 5. Target architecture

The platform has two scoring paths that share one online feature store and one ONNX model: a new Kafka streaming path for continuous transactions, and the existing synchronous REST path.

<img src="agent_assets/media/image1.png" style="width:6in;height:3.46428in" alt="target architecture · 2 scoring paths, 1 feature store, 1 model" />

target architecture · 2 scoring paths, 1 feature store, 1 model

Events move left to right on the streaming path. The training plane in the middle publishes the model and feeds Redis, and the REST path below reads the same features and the same model.

**Components and responsibilities**

| Component                        | Responsibility                                                                                                                                                                    |
|----------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Simulator                        | Replays the dataset with simulated card_id, merchant_id and event_time at a configurable rate, and emits delayed labels.                                                          |
| Kafka                            | Durable, ordered event log with four topics (raw, decisions, labels, dlq), keyed by card_id.                                                                                      |
| Stream processor                 | Consumes, validates, deduplicates, updates windowed state, builds the feature vector, scores, publishes the decision, routes failures to the DLQ, and exposes health and metrics. |
| Redis + Feast                    | Per-card and per-merchant state and online features. Feast holds the definitions and registry and materialises offline Parquet into Redis.                                        |
| fraud_scoring library            | One shared implementation of feature read, ONNX inference, thresholding and the decision object, used by both the processor and the API.                                          |
| FastAPI                          | The existing endpoints, extended to score with online features when card_id is supplied.                                                                                          |
| DVC pipeline and MLflow registry | Reproducible training and ONNX export; versioned models with aliases for promotion and rollback.                                                                                  |
| Observability                    | Metrics, dashboards, alerts and drift reports (section 10).                                                                                                                       |

**Streaming path, step by step**

1.  A producer publishes a transaction to transactions.raw, keyed by card_id.

2.  The processor validates the event; an invalid event goes to the DLQ.

3.  It skips an event whose event_id it has already processed.

4.  It updates the card's and merchant's windowed state in Redis and reads the full feature vector.

5.  It scores with ONNX Runtime and applies the threshold.

6.  It publishes the decision to transactions.decisions, then commits the offset.

**Synchronous path, step by step**

1.  A client calls POST /predict, optionally with card_id and merchant_id.

2.  The API validates the input with Pydantic, reads online features, and scores through the shared library.

3.  It returns the decision with model_version, degraded and server-side latency.

Default: only the streaming path writes state; the REST path reads it. Record this in an ADR, with the reasoning.

## 6. Data and feature design

creditcard.csv carries no card or merchant identity, so you will simulate both. The resulting stateful features demonstrate the pipeline honestly; on this dataset they are not new predictive signal, and the docs must say so.

**Entity simulation rules**

- Build a deterministic, seeded step (for example src/stream/simulate_entities.py) that adds card_id, merchant_id and event_time to every row. Seed and sizes (number of cards, number of merchants, skew) live in params.yaml.

- Derive event_time as a fixed base timestamp plus Time seconds. Time is the offset from the first transaction, so the order of events is preserved.

- Assign card_id and merchant_id independently of Class. If ids were chosen using the label, velocity features would leak it and inflate every metric.

- Add an optional demo-only scenario that injects bursts of rapid, high-value transactions on a few cards, to exercise alerts. Tag those events with a scenario field and exclude them from every reported model metric.

**Event contracts**

| Topic                  | Key              | Value fields                                                                                                                                     | Flow                                      |
|------------------------|------------------|--------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------|
| transactions.raw       | card_id          | event_id (UUID), card_id, merchant_id, event_time (UTC ISO-8601), Time, Amount, V1–V28, schema_version                                           | Simulator or client to stream processor   |
| transactions.decisions | card_id          | event_id, card_id, score, decision, threshold, model_version, feature_set_version, degraded, event_time, decision_time, feature_ms, inference_ms | Stream processor to consumers, monitoring |
| transactions.labels    | event_id         | event_id, label, label_time (delayed ground truth)                                                                                               | Simulator to monitoring                   |
| transactions.dlq       | event_id or null | original bytes, error_type, error_message, failed_at, source topic, partition, offset                                                            | Stream processor to operators             |

Choose and justify partition counts, replication factor and retention per topic in docs/04-data-contracts.md.

**Starter feature catalog (tune and extend through ADRs)**

| Feature                       | Entity   | Window              | Definition                                                                    |
|-------------------------------|----------|---------------------|-------------------------------------------------------------------------------|
| Time, Amount, V1–V28          | event    | none                | Stateless values from the event, as today                                     |
| card_txn_count_1m, \_5m, \_1h | card     | sliding, event time | Number of transactions                                                        |
| card_amount_sum_1h            | card     | 1 hour              | Sum of Amount                                                                 |
| card_amount_zscore            | card     | running             | Distance of Amount from the card's running mean, with a minimum-history guard |
| card_secs_since_last_txn      | card     | none                | event_time minus the card's previous event_time                               |
| card_distinct_merchants_1h    | card     | 1 hour              | Distinct merchant_id count                                                    |
| merchant_txn_count_1h         | merchant | 1 hour              | Number of transactions                                                        |

**Feast definitions.** Declare entities card and merchant; feature views backed by Parquet offline sources and push sources for the streaming features; and a feature service (for example fraud_v1) that the training code and the scoring code both reference by name.

**Train/serve parity (the most common production failure)**

- Compute features with one shared implementation for offline backfill and for online streaming.

- Join features point-in-time: each training row sees only data from before its event_time.

- For the feature-enabled model use a time-based train, validation and test split instead of a random one. Keep the existing rules: split before transforming, and resample the training portion only.

- Write a parity test that replays a slice of the dataset through the real stream processor and asserts that the online feature values equal the offline values within a stated tolerance.

- Handle late and out-of-order events by event time with a documented allowed-lateness policy.

- Keep the current stateless model as a baseline for comparison and as the degraded-mode model.

## 7. ML lifecycle changes

Extend the existing DVC pipeline so that one dvc repro rebuilds the simulated entities, features, model, ONNX file and reports, and make every artifact traceable from a decision back to code, data and model version.

**New DVC stage order** (names are suggestions; keep the existing stage names where they still fit)

1.  simulate_entities: adds card_id, merchant_id and event_time. Parameters: seed, number of cards, number of merchants.

2.  build_features: writes offline Parquet feature tables using the shared feature code.

3.  data_preprocessing: existing stage, now with a time-based split for the feature-enabled model.

4.  train: XGBoost on the feature set. Log the git SHA, feature_set_version and Feast feature service name to MLflow.

5.  export_onnx: converts the model to ONNX and writes models/model.onnx.

6.  evaluate: existing metrics and plots, plus a micro-benchmark of ONNX Runtime against native XGBoost inference.

**Gates and rules**

- **ONNX parity gate:** a test must show that ONNX scores match native XGBoost scores within a stated tolerance on a held-out sample, and that decisions at the production threshold are identical. Fail the pipeline otherwise.

- **Threshold:** keep FRAUD_THRESHOLD as an environment variable. Store the evaluation's optimal F1 threshold in the model metadata as the default, and document how to change it in production.

- **Registry:** register models in the MLflow Model Registry with aliases such as candidate and production. Serving loads a pinned version or alias, and every decision event carries model_version and feature_set_version. Define the promotion gate in an ADR.

- **Prefect:** update flows/pipeline_flow.py with the new tasks, keeping retries. Add feast apply and materialisation as tasks, and describe (implementation optional) a drift-triggered retraining path.

- **Honest comparison:** report the legacy stateless model and the feature-enabled model side by side with PR-AUC and recall at the production threshold. State that simulated entities mean any difference is not evidence of real-world gain.

## 8. Serving and latency

The owner's target is p99 below 50 ms. Define it precisely before you measure anything: it covers the scoring work, not Kafka queueing or the client's network time.

| Path                            | Clock starts                                | Clock stops                              | Target                                                        |
|---------------------------------|---------------------------------------------|------------------------------------------|---------------------------------------------------------------|
| Synchronous REST, POST /predict | Request reaches FastAPI                     | Response is sent                         | p99 below 50 ms                                               |
| Streaming scoring               | Message is consumed by the stream processor | Decision record is acknowledged by Kafka | p99 below 50 ms                                               |
| End-to-end stream latency       | Producer timestamp                          | decision_time on the decision event      | Report p50, p95, p99; no target, because it includes queueing |

**Latency budget.** Write docs/08-latency-budget.md that splits the 50 ms across these stages and records the measured value for each: deserialise and validate, update streaming state, read online features, ONNX inference, build and produce the decision. Expose each stage as a Prometheus histogram so the budget can be checked on a dashboard.

**Biggest risk: Feast in the hot path.** A Python Feast call per event may use a large share of the budget. In an early spike, benchmark at least these options and record the result in an ADR: the Feast SDK online read, the Feast feature server, and a pipelined Redis read of hot state maintained by the stream processor while Feast keeps the definitions, offline retrieval and materialisation. Choose by measurement, not by preference, and state plainly if the target is only met by one of them.

**Latency techniques to implement and document**

- Load the ONNX Runtime session once, warm it up at startup, and tune its thread settings by measurement.

- Use NumPy arrays with a fixed column order in the hot path; no per-event pandas.

- Read online features in one round trip with Redis pipelining and a pooled connection.

- Poll Kafka in small batches and run vectorised inference; tune linger.ms, fetch sizes and batch size, and document the latency versus throughput trade-off you chose.

- Set producer acks and compression deliberately and explain why.

- Keep blocking calls out of async FastAPI handlers; size the worker count by measurement.

**API compatibility.** POST /predict and POST /predict/batch must keep their current request and response shape. Add optional card_id and merchant_id fields (or a versioned route) to score with online features, and add model_version, feature_set_version, degraded and server-side latency to the response.

## 9. Reliability and failure handling

Design for failure first: every component will fail at some point, and the docs must state what the system does when it does.

**Delivery and processing rules**

- **At-least-once:** commit Kafka offsets only after the decision is produced and acknowledged. Make processing idempotent by deduplicating on event_id; document the dedupe store and the window it must cover.

- **Ordering and state:** keying by card_id keeps each card's events ordered on one partition. Keep per-card state in Redis, not in process memory, so another replica can take over a partition after a rebalance without losing history.

- **Poison messages:** a message that fails validation goes to transactions.dlq with its original bytes, error and source offset, and the offset is committed. Retry transient errors a bounded number of times with backoff before sending to the DLQ. Never let one bad message block a partition.

- **Scaling and backpressure:** the consumer group can use at most as many replicas as there are partitions. Document how consumer lag drives scaling.

- **Graceful shutdown:** on SIGTERM, stop polling, finish in-flight work, flush the producer, commit offsets, then exit.

- **Health:** the stream processor exposes liveness (processing loop alive), readiness (Kafka, Redis and the model are reachable and loaded) and a Prometheus metrics endpoint.

- **Configuration:** all settings come from environment variables; secrets come from Kubernetes secrets or a local .env that is never committed.

**Failure-mode table.** Each row needs an automated test or, where that is impractical, a documented manual drill in the runbook.

| Failure                                  | Expected behaviour                                                                                                              |
|------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|
| Redis (online store) unavailable         | Score with stateless features and the legacy model, set degraded=true, raise an alert, recover automatically when Redis returns |
| Model file missing or corrupt at startup | Readiness fails and the instance receives no traffic; during a rolling update the old version keeps serving                     |
| Kafka broker unavailable                 | Producer retries with bounded buffering; readiness reflects it; no committed work is lost; lag alert fires                      |
| Poison message                           | Sent to the DLQ; DLQ counter increments; processing continues                                                                   |
| Consumer crash mid-batch                 | Redelivery from the last committed offset; deduplication prevents duplicate decisions                                           |
| Duplicate event                          | Detected and skipped; duplicate counter increments                                                                              |
| Late or out-of-order event               | Handled by the event-time policy; late_events_total increments                                                                  |
| Traffic spike                            | Lag grows; replicas scale up to the partition count; documented limit                                                           |
| Bad model release                        | Roll back by moving the registry alias to the previous version; steps in the runbook                                            |

## 10. Observability, drift and load testing

The platform needs three layers of evidence: live metrics and dashboards (Prometheus and Grafana), data and model monitoring (Evidently), and alerting (Alertmanager). Load tests then prove the numbers with measurements.

**Metrics catalog (minimum).** Keep the existing fraud_predictions_total and fraud_prediction_latency_seconds, and add:

| Metric                                          | Type      | Labels             | Answers                            |
|-------------------------------------------------|-----------|--------------------|------------------------------------|
| fraud_stream_events_consumed_total              | counter   | topic, partition   | Is traffic flowing?                |
| fraud_stream_decisions_total                    | counter   | decision, degraded | Fraud rate and degraded share      |
| fraud_stage_latency_seconds                     | histogram | stage              | Where is the latency budget spent? |
| fraud_scoring_latency_seconds                   | histogram | path               | Are we inside the 50 ms target?    |
| fraud_consumer_lag                              | gauge     | partition          | Is the processor keeping up?       |
| fraud_dlq_messages_total                        | counter   | error_type         | How many poison messages?          |
| fraud_duplicates_total, fraud_late_events_total | counter   | none               | Dedupe and event-time behaviour    |
| fraud_online_store_errors_total                 | counter   | operation          | Is Redis healthy?                  |

**Grafana.** Provision dashboards and data sources as code in the repo (no manual clicking). Provide at least four: overview (throughput, fraud rate), latency (p50, p95, p99 per stage with the 50 ms line), Kafka and lag, and reliability (DLQ, degraded decisions, store errors). Add a model and drift dashboard fed by Evidently.

**Evidently.** Run a scheduled job (a Compose service and a Kubernetes CronJob) that compares a recent window of logged features and decisions with the training reference. Write HTML reports to a volume and export drift summary metrics to Prometheus. When delayed ground truth arrives on transactions.labels, also compute windowed precision and recall.

**Alertmanager.** Keep alert rules in the repo. Cover at least: p99 scoring latency above 50 ms for a sustained period, rising consumer lag, any sustained degraded decisions, DLQ rate above its baseline, an abnormal fraud rate, drift above a threshold, and failing readiness. Send to a local webhook or log receiver, and document how to plug in Slack or email without committing credentials.

**SLOs.** Propose SLOs and error budgets in an ADR. The only value fixed by the owner is the 50 ms p99 latency target.

**Load testing**

- Use Locust for the REST path and a purpose-built producer for Kafka, with configurable rate and card-key skew.

- Run four profiles: baseline, ramp, spike and a short soak.

- Save every run under reports/load/ with the command, commit SHA, hardware and software versions, and raw results.

- Summarise results in docs/performance.md, each number linked to its run folder. State clearly which hardware the numbers came from.

## 11. Deployment, CI/CD and security

The whole platform must start with one Compose command for local work and deploy to a local kind cluster by script, with the same images in both.

**Docker Compose.** Extend the existing docker-compose.yml. Pin every image version, give every service a healthcheck and depends_on with health conditions, use named volumes, and set resource limits so the stack fits the budget you document.

| Service                           | Role                                                             |
|-----------------------------------|------------------------------------------------------------------|
| kafka                             | Single-broker KRaft cluster, with topic creation as an init step |
| redis                             | Online store and per-card state, password-protected              |
| feast-init                        | One-shot job: feast apply and initial materialisation            |
| stream-processor                  | The Python consumer: features, scoring, decisions                |
| api                               | Existing FastAPI service, extended with online features          |
| simulator                         | Replays the dataset to Kafka at a set rate (profile demo)        |
| loadgen                           | Load tests (profile load)                                        |
| prometheus, alertmanager, grafana | Metrics, alerts, provisioned dashboards                          |
| evidently-job                     | Scheduled drift and performance reports                          |

**Kubernetes on kind.** Extend the existing k8s/ Kustomize tree into a base plus a kind overlay.

- Run Kafka with the Strimzi operator and declare topics as KafkaTopic resources. Run Redis as a StatefulSet with a PVC.

- Add a Deployment for the stream processor with probes, requests and limits. Scale it with an HPA, and describe lag-based scaling (for example KEDA) as an option in an ADR.

- Deploy Prometheus, Alertmanager and Grafana (a Helm chart or plain manifests; record the choice in an ADR). Add the Feast init Job and the Evidently CronJob.

- Harden every workload: non-root user, read-only root filesystem where possible, dropped capabilities, NetworkPolicy per service, PodDisruptionBudget for the API and the processor.

- Provide a kind cluster config with port mappings and extend deploy.sh (or add a Makefile) with kind-up, deploy, smoke-test and kind-down.

**CI/CD.** Extend the existing workflows rather than replacing them.

- Keep lint (black --check, flake8) and the Python 3.10 and 3.11 test matrix.

- Add unit tests for feature logic, a feature parity test, the ONNX parity gate, and stream processor tests.

- Add an integration job that starts Compose, produces a known set of events and asserts on decisions, the DLQ path and degraded mode.

- Build the API and stream-processor images and publish them to GHCR on release. Add an image vulnerability scan.

- Pin dependencies (a lock file) and add a pre-commit configuration.

- Run a kind-based smoke test on demand or nightly, not on every push.

**Security**

- No secrets in the repository or in images. Provide .env.example with placeholders and Kubernetes Secret templates that contain no real values.

- Treat card_id as a surrogate token. Document that real card numbers must never enter the system, and what tokenisation would be needed in production.

- Keep the existing input validation and the 1,000-item batch limit.

- Local Kafka may use plaintext listeners; document the TLS and SASL changes needed for production.

## 12. Documentation deliverables

Documentation is a first-class deliverable, written in English, and the owner wants it "very well documented". Create this tree and keep it consistent with the code.

| Path                              | Content                                                                                                |
|-----------------------------------|--------------------------------------------------------------------------------------------------------|
| README.md                         | What the project is, one architecture diagram, one-command quick start, links into docs/               |
| docs/00-baseline.md               | Findings of your audit of the existing repository                                                      |
| docs/01-requirements.md           | Functional and non-functional requirements (latency, throughput, availability), constraints, non-goals |
| docs/02-architecture.md           | C4 context, container and component diagrams; responsibilities; technology map                         |
| docs/03-system-design.md          | Data flow, sequence diagrams, state and partitioning design, scaling model, capacity reasoning         |
| docs/04-data-contracts.md         | Topics, keys, schemas, partitions, retention, versioning and compatibility rules                       |
| docs/05-feature-catalog.md        | Every feature: definition, entity, window, source, parity test                                         |
| docs/06-ml-lifecycle.md           | DVC stages, MLflow and registry, ONNX export, thresholds, promotion and rollback                       |
| docs/07-serving-api.md            | API reference, versioning, request and response examples                                               |
| docs/08-latency-budget.md         | Budget per stage, how it is measured, measured results                                                 |
| docs/09-reliability.md            | Failure modes, delivery semantics, degraded mode                                                       |
| docs/10-observability.md          | Metrics catalog, dashboards, alerts, SLOs, drift monitoring                                            |
| docs/11-deployment.md             | Compose and kind guides, resource needs, full environment variable reference                           |
| docs/12-security.md               | Threat notes, secrets handling, hardening, production gaps                                             |
| docs/13-testing.md                | Test strategy, how to run each suite                                                                   |
| docs/14-runbooks/                 | One runbook per alert and per routine operation                                                        |
| docs/adr/                         | One ADR per significant decision (below)                                                               |
| docs/performance.md               | Measured load-test results, linked to raw runs                                                         |
| docs/INTERVIEW_NOTES.md           | Batch versus streaming, latency reduction, trade-offs, honest limitations                              |
| docs/GLOSSARY.md, docs/ROADMAP.md | Shared terms; what is next and what is deliberately out of scope                                       |

**Required diagrams.** Draw them in Mermaid so they render on GitHub: C4 context; container diagram; streaming scoring sequence; synchronous scoring sequence; degraded-mode path; ML lifecycle flow; Compose and Kubernetes deployment diagrams; topic and data-contract map. Name every box exactly as it appears in the code, and update a diagram in the same change as the code it describes.

**Required ADRs.** Use the format context, decision, alternatives considered, consequences, status, date. Cover at least:

1.  Python consumer instead of Flink or Spark

2.  Topic, partition and key design

3.  Message format and schema evolution

4.  Feast integration and the hot-path decision (section 8)

5.  Delivery semantics and idempotency

6.  Degraded-mode policy

7.  ONNX Runtime and the shared scoring package

8.  Simulated entities and the leakage guard

9.  Time-based split and train/serve parity

10. Monitoring stack, SLOs and alert thresholds

11. Kubernetes packaging (Strimzi, Prometheus, scaling)

12. Model promotion and rollback

**Quality bar**

- Every command in the docs runs exactly as written; run each one before you publish it.

- Each document opens with its purpose and audience, and ends with the commit it was last verified against.

- No placeholders or TODOs in merged docs; unfinished work goes in docs/ROADMAP.md.

- Terms are used consistently with docs/GLOSSARY.md.

- docs/INTERVIEW_NOTES.md must let the owner explain, in plain language, the difference between batch and real-time streaming, where the latency goes, and what was traded away to reduce it.

## 13. Phased execution plan

Work in six phases, design before code, and do not start a phase until the gate before it has passed.

<img src="agent_assets/media/image2.png" style="width:6in;height:6.21428in" alt="execution roadmap · 6 phases, 6 gates" />

execution roadmap · 6 phases, 6 gates

The diamonds are gates. Update the documentation inside each phase as you go; phase 6 only finalises and verifies it.

**Working conventions**

- Use one feature branch per phase and merge it by pull request; the pull request description lists the gate evidence.

- Use conventional commits (feat:, fix:, docs:, test:, ci:) and keep changes small enough to review.

- Run black, flake8 and the full test suite before every commit.

- If a gate fails, fix the cause; never weaken the test. If a decision in this brief proves wrong, write an ADR that says why and continue.

- Keep a running CHANGELOG.md.

## 14. Acceptance criteria and definition of done

The work is done only when every item below is true and you can show the evidence. Tick each one as you verify it.

- [ ] One Compose command starts the full stack; the demo profile streams events end to end and decisions appear on transactions.decisions.

- [ ] The existing test suite passes unchanged, and /predict, /predict/batch, /health, /metrics and the frontend keep their current contracts.

- [ ] The feature parity test passes: online and offline feature values match within the stated tolerance.

- [ ] The ONNX parity gate passes in dvc repro and in CI.

- [ ] Measured p99 latency for the REST path and the streaming path is recorded in docs/performance.md against the 50 ms target. If a path misses the target, the docs say so and an ADR explains what limits it.

- [ ] Every row of the failure-mode table has a passing automated test or a documented drill; stopping Redis produces degraded=true decisions and the matching alert.

- [ ] A malformed message reaches the DLQ without blocking its partition.

- [ ] Killing the stream processor under load and restarting it loses no committed work and produces no duplicate decisions.

- [ ] Grafana dashboards load from provisioned files and show live data; the Evidently report is generated and its drift metrics are visible in Grafana.

- [ ] The kind deployment works by script and the smoke test passes, with probes, HPA and NetworkPolicies applied.

- [ ] CI is green, including the integration job; images publish to GHCR on a tag.

- [ ] Every document in section 12 exists, links resolve, Mermaid diagrams render on GitHub, and every command has been run.

- [ ] ADRs 1 to 12 are written and linked from the architecture document.

- [ ] A secret scan of the repository history is clean.

- [ ] You have given the owner a closing report: what was built, the measured numbers, known limitations, and recommended next steps.

## 15. Honesty rules, scope limits and open items

The owner will show this project to interviewers and employers, so accuracy matters more than impressive claims.

**Honesty rules**

- Say in the top-level README that card_id, merchant_id and event_time are simulated, and that the platform demonstrates engineering, not a real-world accuracy gain.

- Report latency as percentiles (p50, p95, p99) with the load level and hardware. Never report an average alone.

- If a target is missed, report the miss and its cause. Do not tune the test until it passes.

- Describe the result as a production-grade design demonstrated on a local cluster, not as a production deployment. List the gaps to real production in docs/12-security.md and docs/ROADMAP.md: multi-broker Kafka, multi-zone operation, TLS and SASL, managed Redis with high availability, a secrets manager, and real tokenisation.

**Out of scope**

- Flink, Spark Streaming, BentoML and Triton (the owner chose against them)

- Cloud-managed services and cloud deployment

- Real card data or any personal data

- GPU inference and multi-region operation

**Open items to confirm with the owner.** Proceed with the stated default and record it in an ADR; do not wait for an answer.

1.  **Latency boundary.** Default: the 50 ms target covers the scoring path, and end-to-end stream latency is reported without a target (section 8).

2.  **Repository access.** The brief assumes the repository layout matches section 2. The owner has not yet given the repository name, so confirm what you can read before you start.

3.  **Hardware.** The owner's machine specification is unknown. Default: size the local stack to fit about 8 GB of RAM and report what you measure.

4.  **Experiment tracking in CI and Compose.** Default: local SQLite MLflow in CI and Compose; DagsHub stays available through environment variables.

5.  **Live decision feed in the frontend.** Not requested. Default: out of scope, listed in docs/ROADMAP.md as a candidate extension (server-sent events from transactions.decisions).
