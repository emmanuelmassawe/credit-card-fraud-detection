import logging
import os
import signal

from fraud_scoring.config import ScoringConfig
from fraud_scoring.engine import FraudScoringEngine
from fraud_scoring.redis_store import RedisFeatureStore
from services.stream_processor.config import StreamProcessorConfig
from services.stream_processor.processor import ConfluentKafkaTransport, StreamProcessor
from services.stream_processor.server import start_health_server

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    scoring_cfg = ScoringConfig.from_env()
    stream_cfg = StreamProcessorConfig.from_env()

    redis_store = RedisFeatureStore(
        host=scoring_cfg.redis_host,
        port=scoring_cfg.redis_port,
        password=scoring_cfg.redis_password,
        db=scoring_cfg.redis_db,
        timeout_ms=scoring_cfg.redis_timeout_ms,
        allowed_lateness_sec=scoring_cfg.allowed_lateness_sec,
        min_history_for_zscore=scoring_cfg.min_history_for_zscore,
        dedupe_ttl_sec=scoring_cfg.dedupe_ttl_sec,
    )
    engine = FraudScoringEngine(config=scoring_cfg, redis_store=redis_store)
    transport = ConfluentKafkaTransport(stream_cfg)
    processor = StreamProcessor(config=stream_cfg, engine=engine, transport=transport)

    health_server = start_health_server(
        host=stream_cfg.health_host,
        port=stream_cfg.health_port,
        is_alive=processor.is_alive,
        is_ready=processor.is_ready,
    )
    logger.info(f"🩺 Health & Prometheus server listening on {stream_cfg.health_host}:{stream_cfg.health_port}")

    def _handle_signal(signum, _frame):
        logger.info(f"🛑 Received signal {signum}, draining current batch before exit...")
        processor.stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        processor.run()
    finally:
        health_server.shutdown()


if __name__ == "__main__":
    main()
