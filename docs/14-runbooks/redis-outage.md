# Runbook: Redis Online Store Outage (`FraudDegradedDecisionsSustained`)

**Alert:** `FraudDegradedDecisionsSustained` (`severity: critical`)  
**Expected Automatic Behavior:** `FraudScoringEngine` detects `OnlineStoreUnavailableError` within `REDIS_TIMEOUT_MS` (default `10 ms`) and automatically degrades to `LegacyStatelessScorer` (`degraded=true`, `feature_set_version="stateless_v1"`).

## 1. Triage
1. Check Redis pod/container status and logs:
   - Compose: `docker compose ps redis && docker compose logs --tail=100 redis`
   - Kubernetes: `kubectl -n fraud-detection get pods -l app=redis && kubectl -n fraud-detection logs statefulset/redis --tail=100`
2. Check Grafana dashboard **04 - Reliability, DLQ & Degraded Mode** for `fraud_online_store_errors_total{operation=...}` and `fraud_stream_decisions_total{degraded="true"}`.
3. Verify `/health` on API (`redis_connected: false, degraded_ready: true`).

## 2. Mitigation & Recovery
1. Verify `REDIS_HOST`, `REDIS_PORT`, and `REDIS_PASSWORD` Secret/environment consistency across `redis`, `api`, and `stream-processor`.
2. Restart or scale Redis if OOM/crash occurred; verify `redis-cli ping` returns `PONG`.
3. Confirm automatic recovery: `fraud_stream_decisions_total{degraded="false"}` resumes with `feature_set_version="fraud_v1"` without restarting `api` or `stream-processor`.
4. Note: While Redis was unavailable, `dedupe:{event_id}` was bypassed; monitor downstream consumers for possible duplicate evaluations during the outage window.
