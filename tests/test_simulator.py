"""Tests for Kafka replay simulator event schemas and poison injection."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from jsonschema import Draft202012Validator

from services.simulator.replay import generate_synthetic_replay_rows, replay_stream


def test_synthetic_replay_matches_kafka_schemas():
    raw_validator = Draft202012Validator(
        json.loads(Path("docs/schemas/transaction_raw.schema.json").read_text()),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )
    rows = generate_synthetic_replay_rows(count=20, seed=42, include_demo_burst=True)
    assert len(rows) == 20
    for event, label in rows:
        raw_validator.validate(event)
        assert label in (0, 1)


def test_replay_stream_produces_raw_labels_and_poison():
    mock_producer = MagicMock()
    with patch("services.simulator.replay.Producer", return_value=mock_producer):
        counts = replay_stream(
            bootstrap_servers="localhost:9092",
            parquet_path=None,
            rate_per_sec=0.0,
            limit=12,
            emit_labels=True,
            poison_count=2,
            include_demo_burst=True,
        )

    assert counts == {"raw": 12, "labels": 12, "poison": 2}
    assert mock_producer.produce.call_count == 26
    mock_producer.flush.assert_called_once()
