# Runbook: Kafka Consumer Lag (`FraudConsumerLagHigh`) & Poison Messages (`FraudDLQRateHigh`)

**Alerts:** `FraudConsumerLagHigh` (`sum(fraud_consumer_lag) > 500`), `FraudDLQRateHigh` (`rate(fraud_dlq_messages_total) > 0.05/s`)

## 1. Triage Consumer Lag
1. Open Grafana **03 - Kafka Throughput, Partitions & Lag** to see whether lag is concentrated on one partition (hot `card_id` skew) or uniform across all 6 partitions.
2. Check how many `stream-processor` replicas are running vs the 6 partitions on `transactions.raw`.
3. Check if Redis timeouts or transient retries are slowing batch throughput (`fraud_online_store_errors_total`).

## 2. Triage DLQ Spikes
1. Check `fraud_dlq_messages_total` by `error_type` (`json_decode_error`, `schema_validation_error`, `numeric_validation_error`, `utf8_decode_error`).
2. Inspect recent `DLQRecord` payloads on `transactions.dlq` (includes `source_topic`, `partition`, `offset`, `error_type`, `error_message`, `original_bytes`).
3. Confirm `stream-processor` continues advancing offsets past poison messages without stalling partitions.

## 3. Mitigation
1. Scale `stream-processor` up to the partition count (`maxReplicas: 6`).
2. Fix upstream producer schema regression (`docs/schemas/transaction_raw.schema.json`) if `schema_validation_error` spikes.
3. Replay corrected payloads from `transactions.dlq` if required after fixing upstream formatting.
