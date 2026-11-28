# Runbook: High Scoring Latency (`FraudScoringLatencyP99High`) / Service Down (`FraudServiceDown`)

**Alerts:** `FraudScoringLatencyP99High` (`p99 > 50 ms` for `5m`), `FraudServiceDown` (`up == 0` for `1m`)

## 1. Triage (Identify the Bottleneck Stage)
1. Open Grafana **02 - Scoring Latency & 50ms Budget** and inspect `fraud_stage_latency_seconds` `p99` by `stage`:
   - `validate` > 3 ms -> inspect unusually large/malformed JSON payloads.
   - `state_update` / `feature_read` > 12 ms -> inspect Redis CPU, network RTT, or hot-key card `ZSET` length (`ZCARD card:txns:<hot_card>`).
   - `inference` > 8 ms -> check CPU throttling on `stream-processor` / `api` pods and confirm ONNX Runtime (`ONNX_INTRA_OP_THREADS=2`) is active rather than pickle fallback.
   - `produce_decision` > 15 ms -> inspect Kafka broker disk/network latency or `acks=all` ISR stalls.
2. For `FraudServiceDown`: inspect `/healthz`, `/readyz` (`stream-processor`), `/health`, `/ready` (`api`), and container exit codes/OOMKills.

## 2. Mitigation
1. If CPU-throttled during a spike: scale `stream-processor` replicas (up to `transactions.raw` partition count = `6`) and `api` replicas via HPA.
2. If a single hot `card_id` generates oversized `ZSET` windows: verify ZSET pruning (`ONE_HOUR_MS` cutoff) is running and check `CARD_ZSET_TTL_SEC`.
3. Re-verify `p99 < 50 ms` on Grafana dashboard `02-latency.json`.
