import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import threading
import time
from typing import Any, Dict, List, Optional, Protocol, Tuple

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

from fraud_scoring.engine import FraudScoringEngine
from fraud_scoring.redis_store import OnlineStoreUnavailableError
from services.stream_processor.config import StreamProcessorConfig
from services.stream_processor.metrics import StreamProcessorMetrics
from services.stream_processor.validation import PayloadValidationError, RawEventValidator

logger = logging.getLogger(__name__)


@dataclass
class KafkaMessage:
    topic: str
    partition: int
    offset: int
    key: Optional[bytes]
    value: Optional[bytes]


class StreamTransport(Protocol):
    """Transport abstraction enabling real confluent-kafka execution and deterministic test harnesses."""

    def poll_batch(self, max_messages: int, timeout_sec: float) -> List[KafkaMessage]:
        raise NotImplementedError

    def produce(self, topic: str, key: Optional[bytes], value: bytes) -> None:
        raise NotImplementedError

    def flush(self, timeout_sec: float = 10.0) -> None:
        raise NotImplementedError

    def commit(self) -> None:
        raise NotImplementedError

    def get_partition_lag(self, topic: str, partition: int, current_offset: int) -> Optional[int]:
        raise NotImplementedError

    def is_healthy(self) -> bool:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError


class ConfluentKafkaTransport:
    """Production Kafka transport powered by confluent-kafka (librdkafka)."""

    def __init__(self, config: StreamProcessorConfig):
        self._config = config
        self._consumer = Consumer(
            {
                "bootstrap.servers": config.kafka_bootstrap_servers,
                "group.id": config.kafka_group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "fetch.wait.max.ms": 25,
                "max.poll.interval.ms": 300000,
            }
        )
        self._consumer.subscribe([config.raw_topic])

        self._producer = Producer(
            {
                "bootstrap.servers": config.kafka_bootstrap_servers,
                "acks": config.producer_acks,
                "compression.type": config.producer_compression,
                "linger.ms": config.producer_linger_ms,
                "enable.idempotence": True,
                "retries": 5,
            }
        )
        self._delivery_errors: List[str] = []
        self._health_lock = threading.Lock()
        self._last_health_check: float = 0.0
        self._last_health_ok: bool = False

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self._delivery_errors.append(str(err))

    def poll_batch(self, max_messages: int, timeout_sec: float) -> List[KafkaMessage]:
        raw_msgs = self._consumer.consume(num_messages=max_messages, timeout=timeout_sec)
        batch: List[KafkaMessage] = []
        for msg in raw_msgs:
            if msg is None:
                continue
            err = msg.error()
            if err:
                if err.code() == KafkaError._PARTITION_EOF:
                    continue
                if err.retriable() or err.code() in (
                    KafkaError.UNKNOWN_TOPIC_OR_PART,
                    KafkaError._TIMED_OUT,
                    KafkaError.GROUP_COORDINATOR_NOT_AVAILABLE,
                ):
                    logger.warning(f"⚠️ Transient Kafka consumer error, retrying: {err}")
                    continue
                raise KafkaException(err)
            batch.append(
                KafkaMessage(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=msg.key(),
                    value=msg.value(),
                )
            )
        return batch

    def produce(self, topic: str, key: Optional[bytes], value: bytes) -> None:
        self._producer.produce(topic=topic, key=key, value=value, on_delivery=self._on_delivery)
        self._producer.poll(0)

    def flush(self, timeout_sec: float = 10.0) -> None:
        remaining = self._producer.flush(timeout=timeout_sec)
        if remaining > 0:
            raise RuntimeError(f"Kafka producer timed out with {remaining} undelivered messages")
        if self._delivery_errors:
            errors = list(self._delivery_errors)
            self._delivery_errors.clear()
            raise RuntimeError(f"Kafka producer delivery errors: {errors}")

    def commit(self) -> None:
        self._consumer.commit(asynchronous=False)

    def get_partition_lag(self, topic: str, partition: int, current_offset: int) -> Optional[int]:
        try:
            _, high = self._consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=0.5, cached=True)
            if high >= 0:
                return max(0, high - current_offset - 1)
        except Exception:
            pass
        return None

    def is_healthy(self) -> bool:
        now = time.monotonic()
        if self._last_health_ok and (now - self._last_health_check) < 5.0:
            return True
        with self._health_lock:
            now = time.monotonic()
            if self._last_health_ok and (now - self._last_health_check) < 5.0:
                return True
            try:
                md = self._producer.list_topics(timeout=2.0)
                ok = len(md.brokers) > 0
                self._last_health_ok = ok
                self._last_health_check = time.monotonic()
                return ok
            except Exception as exc:
                logger.warning(f"⚠️ Kafka health check failed: {exc}")
                self._last_health_ok = False
                self._last_health_check = time.monotonic()
                return False

    def close(self) -> None:
        try:
            self._producer.flush(timeout=5.0)
        finally:
            self._consumer.close()


class StreamProcessor:
    """
    At-least-once Kafka fraud scoring processor:
    - Validates raw JSON against transaction_raw.schema.json -> poison messages go to DLQ
    - Deduplicates on event_id in Redis
    - Computes online features + ONNX score via shared FraudScoringEngine
    - Degrades automatically to LegacyStatelessScorer when Redis is unavailable
    - Flushes producer decisions BEFORE committing consumer offsets
    """

    def __init__(
        self,
        config: StreamProcessorConfig,
        engine: FraudScoringEngine,
        transport: StreamTransport,
        metrics: Optional[StreamProcessorMetrics] = None,
    ):
        self.config = config
        self.engine = engine
        self.transport = transport
        self.metrics = metrics or StreamProcessorMetrics()
        self.validator = RawEventValidator(config.raw_schema_path)
        self._running = False
        self._loop_alive = False

    def stop(self) -> None:
        self._running = False

    def is_alive(self) -> bool:
        return self._loop_alive

    def is_ready(self) -> bool:
        return self.engine.is_ready() and self.transport.is_healthy()

    @staticmethod
    def _iso_now() -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _encode_original_bytes(raw_bytes: Optional[bytes]) -> str:
        if raw_bytes is None:
            return ""
        try:
            return raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            return base64.b64encode(raw_bytes).decode("ascii")

    def _emit_dlq(self, msg: KafkaMessage, error_type: str, error_message: str, event_id: Optional[str] = None) -> None:
        dlq_record = {
            "event_id": event_id,
            "original_bytes": self._encode_original_bytes(msg.value),
            "error_type": error_type,
            "error_message": str(error_message)[:500],
            "failed_at": self._iso_now(),
            "source_topic": msg.topic,
            "partition": msg.partition,
            "offset": msg.offset,
        }
        self.transport.produce(
            topic=self.config.dlq_topic,
            key=msg.key,
            value=json.dumps(dlq_record).encode("utf-8"),
        )
        self.metrics.dlq_messages.labels(error_type=error_type).inc()

    def _log_feature_record(
        self,
        payload: Dict[str, Any],
        decision_record: Dict[str, Any],
        streaming_features: Optional[Dict[str, float]] = None,
    ) -> None:
        if self.config.feature_log_path is None:
            return
        try:
            path = Path(self.config.feature_log_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            entry = {**payload, **(streaming_features or {}), **decision_record}
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry) + "\n")
        except Exception as exc:
            logger.warning(f"⚠️ Failed to append feature log: {exc}")

    def _validate_message(self, msg: KafkaMessage) -> Optional[Dict[str, Any]]:
        t_val = time.perf_counter()
        try:
            if msg.value is None:
                raise PayloadValidationError("empty_payload", "Kafka message value is None")
            payload, _ = self.validator.parse_and_validate(msg.value)
            return payload
        except PayloadValidationError as exc:
            self._emit_dlq(msg, exc.error_type, str(exc), event_id=exc.event_id)
            return None
        finally:
            self.metrics.stage_latency.labels(stage="validate").observe(time.perf_counter() - t_val)

    def _check_dedupe(self, event_id: str) -> Tuple[bool, bool]:
        """Returns (should_process, redis_unavailable_on_dedupe)."""
        if self.engine.redis_store is None:
            return True, False
        try:
            is_new = self.engine.redis_store.check_and_mark_dedupe(event_id)
            if not is_new:
                self.metrics.duplicates_total.inc()
                return False, False
            return True, False
        except OnlineStoreUnavailableError as exc:
            self.metrics.online_store_errors.labels(operation="dedupe").inc()
            logger.warning(f"⚠️ Redis unavailable during dedupe, degrading event {event_id}: {exc}")
            return True, True

    def _score_with_retries(
        self,
        msg: KafkaMessage,
        payload: Dict[str, Any],
        redis_down_on_dedupe: bool,
    ):
        event_id = str(payload["event_id"])
        last_exc: Optional[Exception] = None
        for attempt in range(self.config.max_transient_retries):
            try:
                if redis_down_on_dedupe:
                    return self.engine.score_stateless(payload, degraded=True)
                return self.engine.score_with_online_features(
                    payload=payload,
                    card_id=str(payload["card_id"]),
                    merchant_id=str(payload["merchant_id"]),
                    event_time=str(payload["event_time"]),
                    event_id=event_id,
                    mutate_state=True,
                )
            except Exception as exc:
                last_exc = exc
                if attempt + 1 < self.config.max_transient_retries:
                    time.sleep((self.config.retry_backoff_ms * (2**attempt)) / 1000.0)
        self._emit_dlq(msg, "transient_scoring_failure", str(last_exc), event_id=event_id)
        return None

    def _process_single_message(self, msg: KafkaMessage) -> None:
        t_start = time.perf_counter()
        self.metrics.events_consumed.labels(topic=msg.topic, partition=str(msg.partition)).inc()

        payload = self._validate_message(msg)
        if payload is None:
            return

        event_id = str(payload["event_id"])
        should_process, redis_down_on_dedupe = self._check_dedupe(event_id)
        if not should_process:
            return

        result = self._score_with_retries(msg, payload, redis_down_on_dedupe)
        if result is None:
            return

        if result.degraded and not redis_down_on_dedupe:
            self.metrics.online_store_errors.labels(operation="state_update").inc()
        if result.is_late:
            self.metrics.late_events_total.inc()
        if result.feature_ms > 0:
            self.metrics.stage_latency.labels(stage="state_update").observe(result.feature_ms / 1000.0)
        self.metrics.stage_latency.labels(stage="inference").observe(result.inference_ms / 1000.0)

        t_prod = time.perf_counter()
        card_id = str(payload["card_id"])
        decision_record = {
            "event_id": event_id,
            "card_id": card_id,
            "score": round(float(result.score), 6),
            "decision": int(result.decision),
            "threshold": float(result.threshold),
            "model_version": result.model_version,
            "feature_set_version": result.feature_set_version,
            "degraded": bool(result.degraded),
            "event_time": str(payload["event_time"]),
            "decision_time": self._iso_now(),
            "feature_ms": round(float(result.feature_ms), 4),
            "inference_ms": round(float(result.inference_ms), 4),
        }
        self.transport.produce(
            topic=self.config.decisions_topic,
            key=card_id.encode("utf-8"),
            value=json.dumps(decision_record).encode("utf-8"),
        )
        self.metrics.stage_latency.labels(stage="produce_decision").observe(time.perf_counter() - t_prod)

        path_label = "stream_degraded" if result.degraded else "stream_online"
        self.metrics.scoring_latency.labels(path=path_label).observe(time.perf_counter() - t_start)
        self.metrics.decisions_total.labels(
            decision=str(result.decision),
            degraded=str(result.degraded).lower(),
        ).inc()
        self._log_feature_record(payload, decision_record, result.features)

    def process_once(self) -> int:
        """Poll one batch, process every message, flush producer, then commit consumer offsets."""
        batch = self.transport.poll_batch(
            max_messages=self.config.poll_batch_size,
            timeout_sec=self.config.poll_timeout_sec,
        )
        if not batch:
            return 0

        partition_offsets: Dict[int, int] = {}
        for msg in batch:
            self._process_single_message(msg)
            partition_offsets[msg.partition] = msg.offset

        # Strict at-least-once: producer delivery ACK before offset commit
        self.transport.flush()
        self.transport.commit()

        for part, offset in partition_offsets.items():
            lag = self.transport.get_partition_lag(self.config.raw_topic, part, offset)
            if lag is not None:
                self.metrics.consumer_lag.labels(partition=str(part)).set(lag)

        return len(batch)

    def run(self, max_batches: Optional[int] = None) -> None:
        """Run main polling loop until stop() is called or max_batches is reached."""
        self._running = True
        self._loop_alive = True
        batches = 0
        logger.info(
            f"🚀 StreamProcessor listening on '{self.config.raw_topic}' -> '{self.config.decisions_topic}' "
            f"(dlq='{self.config.dlq_topic}')"
        )
        try:
            while self._running:
                self.process_once()
                batches += 1
                if max_batches is not None and batches >= max_batches:
                    break
        finally:
            self._loop_alive = False
            logger.info("🛑 StreamProcessor shutting down cleanly...")
            self.transport.close()
            if self.engine.redis_store is not None:
                self.engine.redis_store.close()
