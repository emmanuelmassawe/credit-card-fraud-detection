"""End-to-end reliability tests for the Kafka stream processor."""

import json
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import urllib.request
import uuid

import fakeredis
from jsonschema import Draft202012Validator
import numpy as np
from prometheus_client import CollectorRegistry
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from fraud_scoring.config import ALL_FEATURES, ScoringConfig
from fraud_scoring.engine import FraudScoringEngine
from fraud_scoring.onnx_scorer import LegacyStatelessScorer, ONNXScorer
from fraud_scoring.redis_store import OnlineStoreUnavailableError, RedisFeatureStore
from services.stream_processor.config import StreamProcessorConfig
from services.stream_processor.metrics import StreamProcessorMetrics
from services.stream_processor.processor import KafkaMessage, StreamProcessor
from services.stream_processor.server import start_health_server
from src.export_onnx import convert_pipeline_to_onnx
from tests.test_api import FRAUD_TX, NORMAL_TX


class InMemoryKafkaTransport:
    """In-memory Kafka transport tracking strict produce/flush/commit ordering."""

    def __init__(self, initial_messages: Optional[List[KafkaMessage]] = None):
        self.inbox: List[KafkaMessage] = list(initial_messages or [])
        self.unflushed: List[Tuple[str, Optional[bytes], bytes]] = []
        self.produced: Dict[str, List[Tuple[Optional[bytes], bytes]]] = {
            "transactions.decisions": [],
            "transactions.dlq": [],
        }
        self.commit_count = 0
        self.flush_count = 0
        self.closed = False
        self.healthy = True
        self.fail_on_commit = False

    def poll_batch(self, max_messages: int, timeout_sec: float) -> List[KafkaMessage]:
        batch = self.inbox[:max_messages]
        self.inbox = self.inbox[max_messages:]
        return batch

    def produce(self, topic: str, key: Optional[bytes], value: bytes) -> None:
        self.unflushed.append((topic, key, value))

    def flush(self, timeout_sec: float = 10.0) -> None:
        self.flush_count += 1
        for topic, key, val in self.unflushed:
            self.produced.setdefault(topic, []).append((key, val))
        self.unflushed.clear()

    def commit(self) -> None:
        if self.fail_on_commit:
            raise RuntimeError("Simulated crash before commit")
        # Invariant: unflushed buffer must always be empty at commit time
        assert len(self.unflushed) == 0
        self.commit_count += 1

    def get_partition_lag(self, topic: str, partition: int, current_offset: int) -> Optional[int]:
        return len(self.inbox)

    def is_healthy(self) -> bool:
        return self.healthy

    def close(self) -> None:
        self.flush()
        self.closed = True


def _make_raw_msg(
    payload_override: Optional[dict] = None,
    offset: int = 0,
    partition: int = 0,
    event_id: Optional[str] = None,
    card_id: str = "card_00001",
    merchant_id: str = "merch_0001",
    base_tx: Optional[dict] = None,
) -> KafkaMessage:
    tx = dict(base_tx or NORMAL_TX)
    eid = event_id or str(uuid.uuid4())
    tx.update(
        {
            "event_id": eid,
            "card_id": card_id,
            "merchant_id": merchant_id,
            "event_time": "2026-01-01T00:05:00Z",
            "schema_version": "1.0",
        }
    )
    if payload_override:
        tx.update(payload_override)
    return KafkaMessage(
        topic="transactions.raw",
        partition=partition,
        offset=offset,
        key=card_id.encode("utf-8"),
        value=json.dumps(tx).encode("utf-8"),
    )


def _setup_processor(tmp_path: Path, transport: InMemoryKafkaTransport, fake_redis=None):
    rng = np.random.default_rng(5)
    X = rng.normal(size=(60, len(ALL_FEATURES))).astype(np.float32)
    y = (X[:, 0] > 0).astype(int)
    pipe = Pipeline([("scaler", StandardScaler()), ("xgb", XGBClassifier(n_estimators=4, max_depth=2, random_state=5))])
    pipe.fit(X, y)
    onnx_path = tmp_path / "model.onnx"
    convert_pipeline_to_onnx(pipe, len(ALL_FEATURES), onnx_path, opset=15)

    redis_client = fake_redis or fakeredis.FakeRedis(decode_responses=True)
    redis_store = RedisFeatureStore(client=redis_client)
    cfg = ScoringConfig.from_env()
    cfg.model_onnx_path = onnx_path
    engine = FraudScoringEngine(
        config=cfg,
        redis_store=redis_store,
        onnx_scorer=ONNXScorer(onnx_path, n_features=len(ALL_FEATURES)),
        legacy_scorer=LegacyStatelessScorer(
            legacy_onnx_path=Path("models/legacy_model.onnx"),
            legacy_model_path=Path("models/xgboost_model.pkl"),
            legacy_scaler_path=Path("models/scaler.pkl"),
        ),
    )
    stream_cfg = StreamProcessorConfig.from_env()
    stream_cfg.feature_log_path = tmp_path / "decisions.jsonl"
    metrics = StreamProcessorMetrics(registry=CollectorRegistry())
    proc = StreamProcessor(config=stream_cfg, engine=engine, transport=transport, metrics=metrics)
    return proc, redis_store, metrics


def test_stream_processor_decisions_dlq_dedupe_and_shutdown(tmp_path):
    dup_id = str(uuid.uuid4())
    msgs = [
        _make_raw_msg(offset=0, event_id=dup_id, card_id="card_00001"),
        _make_raw_msg(offset=1, event_id=dup_id, card_id="card_00001"),  # duplicate
        _make_raw_msg(offset=2, card_id="card_00002", base_tx=FRAUD_TX),
        # Poison messages: invalid JSON, missing required field, non-UTF8 bytes
        KafkaMessage("transactions.raw", 0, 3, b"card_bad", b"{not-json"),
        _make_raw_msg(offset=4, payload_override={"Amount": -10.0}),
        KafkaMessage("transactions.raw", 0, 5, b"card_bytes", b"\xff\xfe\xfd"),
    ]
    transport = InMemoryKafkaTransport(msgs)
    proc, _, metrics = _setup_processor(tmp_path, transport)

    proc.run(max_batches=1)

    assert transport.flush_count >= 1
    assert transport.commit_count == 1
    assert transport.closed is True

    decisions = [json.loads(v.decode("utf-8")) for _, v in transport.produced["transactions.decisions"]]
    dlqs = [json.loads(v.decode("utf-8")) for _, v in transport.produced["transactions.dlq"]]

    assert len(decisions) == 2  # msg 0 and msg 2 (msg 1 skipped as duplicate)
    assert len(dlqs) == 3  # msgs 3, 4, 5 routed to DLQ

    decision_validator = Draft202012Validator(
        json.loads(Path("docs/schemas/transaction_decision.schema.json").read_text()),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )
    dlq_validator = Draft202012Validator(
        json.loads(Path("docs/schemas/transaction_dlq.schema.json").read_text()),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )
    for d in decisions:
        decision_validator.validate(d)
        assert d["degraded"] is False
        assert d["feature_set_version"] == "fraud_v1"
    for q in dlqs:
        dlq_validator.validate(q)

    assert metrics.duplicates_total._value.get() == 1.0
    log_lines = (tmp_path / "decisions.jsonl").read_text().strip().splitlines()
    assert len(log_lines) == 2
    first_logged = json.loads(log_lines[0])
    assert "card_txn_count_1m" in first_logged
    assert "merchant_txn_count_1h" in first_logged


def test_stream_processor_crash_recovery_and_redis_degradation(tmp_path, monkeypatch):
    eid_1 = str(uuid.uuid4())
    eid_2 = str(uuid.uuid4())
    msg1 = _make_raw_msg(offset=0, event_id=eid_1, card_id="card_00010")
    transport = InMemoryKafkaTransport([msg1])
    proc, redis_store, metrics = _setup_processor(tmp_path, transport)

    # 1. Simulate crash before commit -> message is redelivered, dedupe prevents duplicate decision
    transport.fail_on_commit = True
    try:
        proc.process_once()
    except RuntimeError:
        pass

    transport.fail_on_commit = False
    transport.inbox.append(msg1)  # Kafka redelivers uncommitted message
    proc.process_once()
    assert metrics.duplicates_total._value.get() == 1.0

    # 2. Simulate Redis outage -> degraded=True decision emitted instead of failing
    orig_dedupe = redis_store.check_and_mark_dedupe

    def _broken_dedupe(_event_id):
        raise OnlineStoreUnavailableError("Redis unreachable")

    monkeypatch.setattr(redis_store, "check_and_mark_dedupe", _broken_dedupe)
    transport.inbox.append(_make_raw_msg(offset=1, event_id=eid_2, card_id="card_00010"))
    proc.process_once()

    last_decision = json.loads(transport.produced["transactions.decisions"][-1][1].decode("utf-8"))
    assert last_decision["event_id"] == eid_2
    assert last_decision["degraded"] is True
    assert last_decision["feature_set_version"] == "stateless_v1"

    # 3. Restore Redis -> automatic recovery to degraded=False
    monkeypatch.setattr(redis_store, "check_and_mark_dedupe", orig_dedupe)
    transport.inbox.append(_make_raw_msg(offset=2, event_id=str(uuid.uuid4()), card_id="card_00010"))
    proc.process_once()
    recovered = json.loads(transport.produced["transactions.decisions"][-1][1].decode("utf-8"))
    assert recovered["degraded"] is False
    assert recovered["feature_set_version"] == "fraud_v1"


def test_stream_processor_health_server():
    registry = CollectorRegistry()
    srv = start_health_server("127.0.0.1", 0, lambda: True, lambda: True, registry=registry)
    try:
        port = srv.server_address[1]
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz") as r1:
            assert r1.status == 200
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/readyz") as r2:
            assert r2.status == 200
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics") as r3:
            assert r3.status == 200
    finally:
        srv.shutdown()
        srv.server_close()


def test_stream_processor_main_entrypoint(monkeypatch):
    from unittest.mock import MagicMock
    import services.stream_processor.main as sp_main

    mock_health = MagicMock()
    mock_transport = InMemoryKafkaTransport([])
    monkeypatch.setattr(sp_main, "ConfluentKafkaTransport", lambda cfg: mock_transport)
    monkeypatch.setattr(sp_main, "start_health_server", lambda **kw: mock_health)

    orig_cls = sp_main.StreamProcessor

    class _OneShotProcessor(orig_cls):
        def __init__(self, **kwargs):
            kwargs["metrics"] = StreamProcessorMetrics(registry=CollectorRegistry())
            super().__init__(**kwargs)

        def run(self, max_batches=None):
            return super().run(max_batches=1)

    monkeypatch.setattr(sp_main, "StreamProcessor", _OneShotProcessor)
    sp_main.main()
    mock_health.shutdown.assert_called_once()
    assert mock_transport.closed is True
