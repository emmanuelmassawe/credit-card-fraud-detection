# Observability, Drift Detection & Alerting (`docs/10-observability.md`)

**Purpose:** Document the metrics catalog, Prometheus scraping/alerts, Alertmanager routing, provisioned Grafana dashboards, and Evidently drift/delayed-label monitoring job.  
**Audience:** SREs, platform engineers, and ML engineers.

---

## 1. Observability Architecture

Three telemetry layers run automatically in Docker Compose and Kubernetes:
1. **Metrics & Health Scraping (`observability/prometheus/prometheus.yml`):**
   - `fraud-api` (`api:8000/metrics`)
   - `stream-processor` (`stream-processor:8080/metrics`)
   - `evidently-job` (`evidently-job:9091/metrics`)
2. **Provisioned Grafana Dashboards (`observability/grafana/`):**
   - Auto-provisioned datasource (`Prometheus`, `uid: prometheus`) and 5 dashboards under folder **Fraud Detection** with zero manual UI setup:
     - `01-overview.json`: Scoring throughput, fraud rate, degraded share, service availability.
     - `02-latency.json`: End-to-end `p50/p95/p99` scoring latency with the `50 ms` (`0.05 s`) red threshold line + per-stage `p99` breakdown.
     - `03-kafka-lag.json`: Events consumed per partition, per-partition `fraud_consumer_lag`, duplicate & late-event rates.
     - `04-reliability.json`: DLQ message rate by `error_type`, Redis `fraud_online_store_errors_total` by `operation`, degraded vs normal decisions.
     - `05-model-drift.json`: Evidently drift status, drifted feature share/count, and windowed precision/recall/F1 from delayed ground truth.
3. **Evidently Drift & Delayed-Label Performance (`services/evidently_job/drift.py`):**
   - Compares a sliding window of scored features/decisions (`FEATURE_LOG_PATH`) against the training/validation reference dataset using `Report([DataDriftPreset()])`.
   - Writes interactive HTML reports to `reports/drift/latest_drift_report.html` and JSON summaries to `reports/drift/latest_drift_summary.json`.
   - Polls `transactions.labels` (or reads `LABELS_LOG_PATH`) to join delayed ground truth on `event_id` and compute `fraud_window_precision`, `fraud_window_recall`, and `fraud_window_f1`.

---

## 2. Prometheus Metrics Catalog

| Metric | Type | Labels | Emitted By |
|---|---|---|---|
| `fraud_predictions_total` | Counter | `label` | `api` |
| `fraud_prediction_latency_seconds` | Histogram | — | `api` |
| `fraud_stream_events_consumed_total` | Counter | `topic`, `partition` | `stream-processor` |
| `fraud_stream_decisions_total` | Counter | `decision`, `degraded` | `stream-processor` |
| `fraud_stage_latency_seconds` | Histogram | `stage` | `api`, `stream-processor` |
| `fraud_scoring_latency_seconds` | Histogram | `path` | `api`, `stream-processor` |
| `fraud_consumer_lag` | Gauge | `partition` | `stream-processor` |
| `fraud_dlq_messages_total` | Counter | `error_type` | `stream-processor` |
| `fraud_duplicates_total` | Counter | — | `stream-processor` |
| `fraud_late_events_total` | Counter | — | `stream-processor` |
| `fraud_online_store_errors_total` | Counter | `operation` | `api`, `stream-processor` |
| `fraud_drift_detected` | Gauge | — | `evidently-job` |
| `fraud_drift_share` | Gauge | — | `evidently-job` |
| `fraud_drifted_features_count` | Gauge | — | `evidently-job` |
| `fraud_window_precision` / `recall` / `f1` | Gauge | — | `evidently-job` |
| `fraud_evidently_last_run_timestamp` | Gauge | — | `evidently-job` |

---

## 3. Alert Rules & Alertmanager Routing

Alert rules live in `observability/prometheus/alert_rules.yml` and route via `observability/alertmanager/alertmanager.yml`:

| Alert | Severity | Condition | Runbook |
|---|---|---|---|
| `FraudScoringLatencyP99High` | `critical` | `p99 > 50 ms` for `5m` | [high-latency-p99.md](14-runbooks/high-latency-p99.md) |
| `FraudConsumerLagHigh` | `warning` | `sum(fraud_consumer_lag) > 500` for `5m` | [consumer-lag-and-dlq.md](14-runbooks/consumer-lag-and-dlq.md) |
| `FraudDegradedDecisionsSustained` | `critical` | Degraded decisions or Redis errors > 0 for `2m` | [redis-outage.md](14-runbooks/redis-outage.md) |
| `FraudDLQRateHigh` | `warning` | DLQ rate > `0.05 msg/s` for `5m` | [consumer-lag-and-dlq.md](14-runbooks/consumer-lag-and-dlq.md) |
| `FraudRateAnomaly` | `warning` | Fraud rate > `15%` over `10m` | [drift-and-model-rollback.md](14-runbooks/drift-and-model-rollback.md) |
| `FraudDataDriftDetected` | `warning` | `fraud_drift_detected == 1` or share > `0.3` | [drift-and-model-rollback.md](14-runbooks/drift-and-model-rollback.md) |
| `FraudServiceDown` | `critical` | `up == 0` for `1m` | [high-latency-p99.md](14-runbooks/high-latency-p99.md) |

### Plugging In Slack or Email (Without Committing Secrets)
1. Store `SLACK_WEBHOOK_URL` or `SMTP_HOST` / `ONCALL_EMAIL` in Kubernetes Secrets or a local ignored `.env`.
2. Render `observability/alertmanager/alertmanager.yml` with `envsubst` (uncommenting the `slack-notifications` or `email-oncall` blocks in `alertmanager.yml`) at deploy time.
3. By default in local Compose, Alertmanager delivers alerts to `POST http://api:8000/alerts/webhook`, logging firing and resolved notifications cleanly without external network credentials.

---

*Last verified against Phase 4 implementation (`observability/`, `services/evidently_job/`).*
