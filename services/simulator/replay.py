import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, Iterable, List, Optional, Tuple
import uuid

from confluent_kafka import Producer
import numpy as np
import pandas as pd

STATELESS_FEATURES: List[str] = ["Time", *[f"V{i}" for i in range(1, 29)], "Amount"]

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def build_raw_event_from_row(row: Dict[str, Any], schema_version: str = "1.0") -> Dict[str, Any]:
    """Convert an entity-enriched transaction row into a TransactionEvent matching transaction_raw.schema.json."""
    ts = row["event_time"]
    if isinstance(ts, pd.Timestamp):
        ts_dt = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        ts_iso = ts_dt.isoformat().replace("+00:00", "Z")
    elif isinstance(ts, datetime):
        ts_dt = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
        ts_iso = ts_dt.isoformat().replace("+00:00", "Z")
    else:
        ts_iso = str(ts)

    event: Dict[str, Any] = {
        "event_id": str(row["event_id"]),
        "card_id": str(row["card_id"]),
        "merchant_id": str(row["merchant_id"]),
        "event_time": ts_iso,
        "schema_version": schema_version,
        "scenario": row.get("scenario", "normal_replay"),
    }
    for col in STATELESS_FEATURES:
        event[col] = float(row[col])
    return event


def build_label_event(event_id: str, label: int, event_time_iso: str, delay_sec: int = 300) -> Dict[str, Any]:
    """Build a delayed ground-truth LabelEvent matching transaction_label.schema.json."""
    dt = datetime.fromisoformat(event_time_iso.replace("Z", "+00:00")).astimezone(timezone.utc)
    label_dt = dt + timedelta(seconds=delay_sec)
    return {
        "event_id": event_id,
        "label": int(label),
        "label_time": label_dt.isoformat().replace("+00:00", "Z"),
    }


def generate_synthetic_replay_rows(
    count: int = 50,
    seed: int = 42,
    include_demo_burst: bool = True,
) -> List[Tuple[Dict[str, Any], int]]:
    """Generate deterministic TransactionEvent + label pairs when no Parquet file is mounted."""
    rng = np.random.default_rng(seed)
    base_dt = datetime.now(timezone.utc)
    rows: List[Tuple[Dict[str, Any], int]] = []

    for idx in range(count):
        is_burst = include_demo_burst and idx >= max(count - 10, 0)
        card_id = "card_demo_burst_00001" if is_burst else f"card_{int(rng.integers(0, 25)):05d}"
        merch_id = f"merch_{int(rng.integers(0, 10)):04d}"
        ts = base_dt + timedelta(seconds=idx * (1 if is_burst else 5))

        row: Dict[str, Any] = {
            "event_id": str(uuid.uuid4()),
            "card_id": card_id,
            "merchant_id": merch_id,
            "event_time": ts,
            "Time": float(idx * 5),
            "Amount": float(2800.0 + idx * 50.0) if is_burst else float(abs(rng.normal(65.0, 30.0))),
            "scenario": "demo_burst" if is_burst else "synthetic_replay",
        }
        for v_idx in range(1, 29):
            row[f"V{v_idx}"] = float(rng.normal(-2.5 if is_burst else 0.0, 1.0))

        label = 1 if is_burst else int(rng.random() < 0.02)
        rows.append((build_raw_event_from_row(row), label))

    return rows


def load_replay_rows(
    parquet_path: Optional[Path],
    limit: int = 100,
    include_demo_burst: bool = False,
) -> Iterable[Tuple[Dict[str, Any], int]]:
    """Yield (raw_event_dict, label) from Parquet if available, otherwise synthetic fallback."""
    if parquet_path is not None and parquet_path.exists():
        df = pd.read_parquet(parquet_path)
        if limit > 0:
            df = df.head(limit)
        for rec in df.to_dict(orient="records"):
            label = int(rec.get("Class", 0))
            yield build_raw_event_from_row(rec), label
        return

    logger.info("ℹ️ Entity Parquet not found; generating synthetic replay stream...")
    for item in generate_synthetic_replay_rows(count=limit if limit > 0 else 50, include_demo_burst=include_demo_burst):
        yield item


def replay_stream(
    bootstrap_servers: str,
    raw_topic: str = "transactions.raw",
    labels_topic: str = "transactions.labels",
    parquet_path: Optional[Path] = Path("data/processed/transactions_with_entities.parquet"),
    rate_per_sec: float = 20.0,
    limit: int = 100,
    emit_labels: bool = True,
    poison_count: int = 0,
    include_demo_burst: bool = True,
) -> Dict[str, int]:
    """Publish replayed transactions, optional delayed labels, and optional poison messages to Kafka."""
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "linger.ms": 5,
            "compression.type": "lz4",
        }
    )

    sent_raw = 0
    sent_labels = 0
    sent_poison = 0
    sleep_interval = (1.0 / rate_per_sec) if rate_per_sec > 0 else 0.0

    for raw_event, label in load_replay_rows(parquet_path, limit=limit, include_demo_burst=include_demo_burst):
        key = raw_event["card_id"].encode("utf-8")
        producer.produce(raw_topic, key=key, value=json.dumps(raw_event).encode("utf-8"))
        sent_raw += 1

        if emit_labels:
            label_evt = build_label_event(raw_event["event_id"], label, raw_event["event_time"])
            producer.produce(labels_topic, key=key, value=json.dumps(label_evt).encode("utf-8"))
            sent_labels += 1

        producer.poll(0)
        if sleep_interval > 0:
            time.sleep(sleep_interval)

    for idx in range(poison_count):
        producer.produce(
            raw_topic,
            key=f"card_poison_{idx}".encode("utf-8"),
            value=b"{invalid-json-poison-message",
        )
        sent_poison += 1

    producer.flush(timeout=15.0)
    logger.info(f"✅ Replay complete: raw={sent_raw}, labels={sent_labels}, poison={sent_poison}")
    return {"raw": sent_raw, "labels": sent_labels, "poison": sent_poison}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Replay fraud transactions into Kafka")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--raw-topic", default=os.getenv("RAW_TOPIC", "transactions.raw"))
    parser.add_argument("--labels-topic", default=os.getenv("LABELS_TOPIC", "transactions.labels"))
    parser.add_argument(
        "--parquet", default=os.getenv("ENTITIES_PARQUET", "data/processed/transactions_with_entities.parquet")
    )
    parser.add_argument("--rate", type=float, default=float(os.getenv("REPLAY_RATE", "20.0")))
    parser.add_argument("--limit", type=int, default=int(os.getenv("REPLAY_LIMIT", "100")))
    parser.add_argument("--poison-count", type=int, default=int(os.getenv("POISON_COUNT", "1")))
    parser.add_argument("--no-labels", action="store_true")
    parser.add_argument("--demo-burst", action="store_true", default=True)
    args = parser.parse_args()

    replay_stream(
        bootstrap_servers=args.bootstrap_servers,
        raw_topic=args.raw_topic,
        labels_topic=args.labels_topic,
        parquet_path=Path(args.parquet) if args.parquet else None,
        rate_per_sec=args.rate,
        limit=args.limit,
        emit_labels=not args.no_labels,
        poison_count=args.poison_count,
        include_demo_burst=args.demo_burst,
    )
