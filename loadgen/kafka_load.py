import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import time
import uuid

from confluent_kafka import Producer
import fakeredis
import numpy as np
from prometheus_client import CollectorRegistry
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES, ScoringConfig
from fraud_scoring.engine import FraudScoringEngine
from fraud_scoring.onnx_scorer import LegacyStatelessScorer, ONNXScorer
from fraud_scoring.redis_store import RedisFeatureStore
from services.stream_processor.config import StreamProcessorConfig
from services.stream_processor.metrics import StreamProcessorMetrics
from services.stream_processor.processor import KafkaMessage, StreamProcessor
from src.export_onnx import convert_pipeline_to_onnx


def _zipf_cards(n: int, num_cards: int, alpha: float, seed: int = 42) -> list[str]:
    rng = np.random.default_rng(seed)
    ranks = np.arange(1, num_cards + 1, dtype=np.float64)
    probs = 1.0 / np.power(ranks, alpha)
    probs /= probs.sum()
    chosen = rng.choice(num_cards, size=n, replace=True, p=probs)
    return [f"card_{int(i):05d}" for i in chosen]


def _build_event(idx: int, card_id: str, ts: datetime, rng: np.random.Generator) -> dict:
    evt = {
        "event_id": str(uuid.uuid4()),
        "card_id": card_id,
        "merchant_id": f"merch_{int(rng.integers(0, 100)):04d}",
        "event_time": ts.isoformat().replace("+00:00", "Z"),
        "schema_version": "1.0",
        "Time": float(idx * 2),
        "Amount": float(abs(rng.normal(75.0, 35.0))),
    }
    for col in STATELESS_FEATURES:
        if col not in ("Time", "Amount"):
            evt[col] = float(rng.normal(0.0, 1.0))
    return evt


def run_live_kafka_load(
    bootstrap_servers: str,
    topic: str,
    num_events: int,
    rate_per_sec: float,
    num_cards: int = 500,
    zipf_alpha: float = 1.2,
) -> dict:
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 5,
        }
    )
    rng = np.random.default_rng(42)
    cards = _zipf_cards(num_events, num_cards=num_cards, alpha=zipf_alpha)
    base_ts = datetime.now(timezone.utc)
    sleep_s = (1.0 / rate_per_sec) if rate_per_sec > 0 else 0.0

    t0 = time.perf_counter()
    for i, card_id in enumerate(cards):
        evt = _build_event(i, card_id, base_ts + timedelta(milliseconds=i * 50), rng)
        producer.produce(topic, key=card_id.encode("utf-8"), value=json.dumps(evt).encode("utf-8"))
        producer.poll(0)
        if sleep_s > 0:
            time.sleep(sleep_s)
    producer.flush(timeout=30.0)
    elapsed = time.perf_counter() - t0
    return {
        "mode": "live_kafka",
        "events": num_events,
        "elapsed_sec": round(elapsed, 4),
        "throughput_eps": round(num_events / max(elapsed, 1e-6), 2),
    }


class _BenchTransport:
    def __init__(self, msgs):
        self.msgs = msgs
        self.decisions = 0

    def poll_batch(self, max_messages, timeout_sec):
        b = self.msgs[:max_messages]
        self.msgs = self.msgs[max_messages:]
        return b

    def produce(self, topic, key, value):
        self.decisions += 1

    def flush(self, timeout_sec=10.0):
        return None

    def commit(self):
        return None

    def get_partition_lag(self, topic, partition, current_offset):
        return len(self.msgs)

    def is_healthy(self):
        return True

    def close(self):
        return None


def _build_bench_engine(tmp_path: Path, rng: np.random.Generator) -> FraudScoringEngine:
    X = rng.normal(size=(80, len(ALL_FEATURES))).astype(np.float32)
    y = (X[:, 0] > 0).astype(int)
    pipe = Pipeline(
        [("scaler", StandardScaler()), ("xgb", XGBClassifier(n_estimators=20, max_depth=4, random_state=42))]
    )
    pipe.fit(X, y)
    onnx_path = tmp_path / "model.onnx"
    convert_pipeline_to_onnx(pipe, len(ALL_FEATURES), onnx_path, opset=15)

    redis_store = RedisFeatureStore(client=fakeredis.FakeRedis(decode_responses=True))
    cfg = ScoringConfig.from_env()
    cfg.model_onnx_path = onnx_path
    return FraudScoringEngine(
        config=cfg,
        redis_store=redis_store,
        onnx_scorer=ONNXScorer(onnx_path, n_features=len(ALL_FEATURES)),
        legacy_scorer=LegacyStatelessScorer(
            legacy_onnx_path=Path("models/legacy_model.onnx"),
            legacy_model_path=Path("models/xgboost_model.pkl"),
            legacy_scaler_path=Path("models/scaler.pkl"),
        ),
    )


def run_in_memory_stream_benchmark(
    num_events: int,
    batch_size: int = 32,
    num_cards: int = 500,
    zipf_alpha: float = 1.2,
) -> dict:
    """Measure end-to-end StreamProcessor (validation + dedupe + Redis + ONNX) latency per event."""
    rng = np.random.default_rng(42)
    cards = _zipf_cards(num_events, num_cards=num_cards, alpha=zipf_alpha)
    base_ts = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    with tempfile.TemporaryDirectory() as tmp:
        engine = _build_bench_engine(Path(tmp), rng)
        msgs = [
            KafkaMessage(
                topic="transactions.raw",
                partition=i % 6,
                offset=i,
                key=cards[i].encode("utf-8"),
                value=json.dumps(_build_event(i, cards[i], base_ts + timedelta(milliseconds=i * 50), rng)).encode(
                    "utf-8"
                ),
            )
            for i in range(num_events)
        ]

        stream_cfg = StreamProcessorConfig.from_env()
        stream_cfg.poll_batch_size = batch_size
        transport = _BenchTransport(msgs)
        proc = StreamProcessor(
            config=stream_cfg,
            engine=engine,
            transport=transport,
            metrics=StreamProcessorMetrics(registry=CollectorRegistry()),
        )

        batch_latencies_per_event_ms = []
        t_total_0 = time.perf_counter()
        while transport.msgs:
            t0 = time.perf_counter()
            processed = proc.process_once()
            dt_ms = (time.perf_counter() - t0) * 1000.0
            if processed > 0:
                batch_latencies_per_event_ms.extend([dt_ms / processed] * processed)
        total_sec = time.perf_counter() - t_total_0

        arr = np.asarray(batch_latencies_per_event_ms, dtype=np.float64)
        return {
            "mode": "in_memory_stream_processor_fakeredis",
            "events": num_events,
            "batch_size": batch_size,
            "zipf_alpha": zipf_alpha,
            "elapsed_sec": round(total_sec, 4),
            "throughput_eps": round(num_events / max(total_sec, 1e-6), 2),
            "per_event_p50_ms": round(float(np.percentile(arr, 50)), 4),
            "per_event_p95_ms": round(float(np.percentile(arr, 95)), 4),
            "per_event_p99_ms": round(float(np.percentile(arr, 99)), 4),
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka & StreamProcessor load generator")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="transactions.raw")
    parser.add_argument("--events", type=int, default=500)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--zipf-alpha", type=float, default=1.2)
    parser.add_argument("--in-memory", action="store_true")
    args = parser.parse_args()

    if args.in_memory:
        res = run_in_memory_stream_benchmark(num_events=args.events, zipf_alpha=args.zipf_alpha)
    else:
        res = run_live_kafka_load(
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            num_events=args.events,
            rate_per_sec=args.rate,
            zipf_alpha=args.zipf_alpha,
        )
    print(json.dumps(res, indent=2))
