# ADR-010: Monitoring Stack, SLOs, and Alert Thresholds

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
A real-time fraud platform requires visibility into latency budgets, consumer lag, degraded-mode rate, poison messages, and feature/prediction drift, plus automated alerting when SLOs degrade.

## Decision
Adopt **Prometheus + Alertmanager + Grafana (provisioned as code) + Evidently**:
- **Metrics:** Preserve `fraud_predictions_total` and `fraud_prediction_latency_seconds`, and add `fraud_stream_events_consumed_total`, `fraud_stream_decisions_total`, `fraud_stage_latency_seconds`, `fraud_scoring_latency_seconds`, `fraud_consumer_lag`, `fraud_dlq_messages_total`, `fraud_duplicates_total`, `fraud_late_events_total`, and `fraud_online_store_errors_total`.
- **Dashboards:** Provision at least 5 JSON dashboards (Overview, Latency Budget, Kafka & Lag, Reliability, Model & Evidently Drift).
- **SLOs (Proposed):**
  - Scoring Latency SLO: `99%` of requests/events scored `< 50 ms` over rolling 5-minute windows (locked owner target).
  - Availability / Readiness SLO: `99.5%` healthy readiness probes.
  - Full-Feature Coverage SLO: `< 1%` degraded (`degraded=true`) decisions over any 15-minute window.
  - Data Integrity SLO: `< 0.5%` DLQ message ratio over 15 minutes.
- **Alertmanager Rules:** Fire on sustained `p99 > 50 ms`, rising `fraud_consumer_lag`, sustained `degraded=true`, elevated DLQ rate, abnormal fraud rate spike, Evidently drift score above threshold, and failing readiness. Route locally to a webhook/log receiver in Compose and document Slack/email integration without committed secrets.

## Alternatives Considered
1. **Manual Grafana dashboard creation via UI:** Non-reproducible across fresh Docker Compose or `kind` environments.
2. **Custom drift script instead of Evidently:** Reinvents statistical drift tests (Wasserstein / PSI / KS) and HTML reporting.

## Consequences
- **Positive:** Zero-click dashboard provisioning, full observability across latency stages, and automated drift + delayed-label quality monitoring.
- **Negative / Trade-offs:** Adds Prometheus, Alertmanager, Grafana, and Evidently containers (~1.5 GB RAM combined, kept within the 8 GB budget via short 24h local retention).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
