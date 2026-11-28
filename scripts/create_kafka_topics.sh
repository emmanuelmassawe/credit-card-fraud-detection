#!/usr/bin/env sh
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"

echo "Waiting for Kafka broker at ${BOOTSTRAP}..."
attempt=1
max_attempts=30
while [ "${attempt}" -le "${max_attempts}" ]; do
  if /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; then
    break
  fi
  echo "Kafka not ready yet (attempt ${attempt}/${max_attempts}); retrying in 2s..."
  attempt=$((attempt + 1))
  sleep 2
done

if [ "${attempt}" -gt "${max_attempts}" ]; then
  echo "ERROR: Kafka broker at ${BOOTSTRAP} did not become ready in time" >&2
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list || true
  exit 1
fi

create_topic() {
  topic="$1"
  partitions="$2"
  retention_ms="$3"
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}"
}

# 7 days retention = 604800000 ms; 14 days DLQ = 1209600000 ms
create_topic "transactions.raw" 6 604800000
create_topic "transactions.decisions" 6 604800000
create_topic "transactions.labels" 3 604800000
create_topic "transactions.dlq" 3 1209600000

echo "Kafka topics created/verified:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list
