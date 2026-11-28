from dataclasses import dataclass
import os
from pathlib import Path
from typing import Optional

BASE_DIR = Path(__file__).resolve().parent.parent.parent


@dataclass
class StreamProcessorConfig:
    kafka_bootstrap_servers: str
    kafka_group_id: str
    raw_topic: str
    decisions_topic: str
    dlq_topic: str
    poll_batch_size: int
    poll_timeout_sec: float
    producer_linger_ms: int
    producer_compression: str
    producer_acks: str
    max_transient_retries: int
    retry_backoff_ms: int
    health_host: str
    health_port: int
    raw_schema_path: Path
    feature_log_path: Optional[Path]

    @classmethod
    def from_env(cls) -> "StreamProcessorConfig":
        raw_log = os.getenv("FEATURE_LOG_PATH", "").strip()
        return cls(
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_group_id=os.getenv("KAFKA_GROUP_ID", "fraud-stream-processor"),
            raw_topic=os.getenv("RAW_TOPIC", "transactions.raw"),
            decisions_topic=os.getenv("DECISIONS_TOPIC", "transactions.decisions"),
            dlq_topic=os.getenv("DLQ_TOPIC", "transactions.dlq"),
            poll_batch_size=int(os.getenv("KAFKA_POLL_BATCH_SIZE", "32")),
            poll_timeout_sec=float(os.getenv("KAFKA_POLL_TIMEOUT_SEC", "0.1")),
            producer_linger_ms=int(os.getenv("KAFKA_PRODUCER_LINGER_MS", "5")),
            producer_compression=os.getenv("KAFKA_PRODUCER_COMPRESSION", "lz4"),
            producer_acks=os.getenv("KAFKA_PRODUCER_ACKS", "all"),
            max_transient_retries=int(os.getenv("MAX_TRANSIENT_RETRIES", "3")),
            retry_backoff_ms=int(os.getenv("RETRY_BACKOFF_MS", "50")),
            health_host=os.getenv("HEALTH_HOST", "0.0.0.0"),
            health_port=int(os.getenv("HEALTH_PORT", "8080")),
            raw_schema_path=Path(
                os.getenv("RAW_SCHEMA_PATH", str(BASE_DIR / "docs/schemas/transaction_raw.schema.json"))
            ),
            feature_log_path=Path(raw_log) if raw_log else None,
        )
