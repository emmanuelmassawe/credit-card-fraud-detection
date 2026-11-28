import argparse
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Dict, List, Optional, Tuple

from confluent_kafka import Consumer
from evidently import Report
from evidently.presets import DataDriftPreset
import numpy as np
import pandas as pd
from prometheus_client import CollectorRegistry, Gauge, REGISTRY, push_to_gateway
from sklearn.metrics import f1_score, precision_score, recall_score

from fraud_scoring.config import ALL_FEATURES, STATELESS_FEATURES
from services.stream_processor.server import start_health_server

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class DriftMetrics:
    """Prometheus gauges exported by the Evidently job."""

    def __init__(self, registry: Optional[CollectorRegistry] = None):
        reg = registry if registry is not None else REGISTRY
        self.drift_detected = Gauge(
            "fraud_drift_detected",
            "1 if Evidently data drift exceeds threshold else 0",
            registry=reg,
        )
        self.drift_share = Gauge(
            "fraud_drift_share",
            "Share of monitored features showing statistically significant drift",
            registry=reg,
        )
        self.drifted_features_count = Gauge(
            "fraud_drifted_features_count",
            "Number of drifted features detected by Evidently",
            registry=reg,
        )
        self.window_precision = Gauge(
            "fraud_window_precision",
            "Windowed precision computed against delayed ground-truth labels",
            registry=reg,
        )
        self.window_recall = Gauge(
            "fraud_window_recall",
            "Windowed recall computed against delayed ground-truth labels",
            registry=reg,
        )
        self.window_f1 = Gauge(
            "fraud_window_f1",
            "Windowed F1 score computed against delayed ground-truth labels",
            registry=reg,
        )
        self.last_run_timestamp = Gauge(
            "fraud_evidently_last_run_timestamp",
            "UTC epoch timestamp of last completed Evidently evaluation",
            registry=reg,
        )


def _synthetic_reference_df(n_rows: int = 200) -> pd.DataFrame:
    rng = np.random.default_rng(42)
    data: Dict[str, Any] = {col: rng.normal(0.0, 1.0, size=n_rows) for col in STATELESS_FEATURES}
    data["Time"] = np.arange(n_rows, dtype=float) * 10.0
    data["Amount"] = np.abs(rng.normal(60.0, 25.0, size=n_rows))
    return pd.DataFrame(data)


def load_reference_df(reference_path: Optional[Path] = None) -> pd.DataFrame:
    candidates = [
        reference_path,
        Path(os.getenv("REFERENCE_DATA_PATH", "")) if os.getenv("REFERENCE_DATA_PATH") else None,
        Path("data/processed/streaming_val.parquet"),
        Path("data/processed/features_full.parquet"),
        Path("data/processed/test.csv"),
    ]
    for cand in candidates:
        if cand is not None and cand.exists() and cand.is_file():
            if cand.suffix == ".parquet":
                return pd.read_parquet(cand)
            return pd.read_csv(cand)
    logger.info("ℹ️ No reference dataset file found; using synthetic baseline reference schema.")
    return _synthetic_reference_df()


def load_current_df(feature_log_path: Path, window_size: int = 2000) -> pd.DataFrame:
    if not feature_log_path.exists():
        return pd.DataFrame()
    if feature_log_path.suffix == ".parquet":
        df = pd.read_parquet(feature_log_path)
        return df.tail(window_size).reset_index(drop=True)

    rows: List[Dict[str, Any]] = []
    with open(feature_log_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows[-window_size:])


def load_labels_from_jsonl(labels_path: Optional[Path]) -> Dict[str, int]:
    labels: Dict[str, int] = {}
    if labels_path is None or not labels_path.exists():
        return labels
    with open(labels_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if "event_id" in obj and "label" in obj:
                    labels[str(obj["event_id"])] = int(obj["label"])
            except Exception:
                continue
    return labels


def poll_labels_from_kafka(
    bootstrap_servers: str,
    topic: str = "transactions.labels",
    group_id: str = "fraud-evidently-labels",
    max_messages: int = 5000,
) -> Dict[str, int]:
    """Drain available delayed ground-truth LabelEvents from Kafka without blocking long."""
    labels: Dict[str, int] = {}
    if not bootstrap_servers:
        return labels
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    try:
        consumer.subscribe([topic])
        msgs = consumer.consume(num_messages=max_messages, timeout=1.5)
        for m in msgs:
            if m is None or m.error() or m.value() is None:
                continue
            try:
                obj = json.loads(m.value().decode("utf-8"))
                if "event_id" in obj and "label" in obj:
                    labels[str(obj["event_id"])] = int(obj["label"])
            except Exception:
                continue
    except Exception as exc:
        logger.warning(f"⚠️ Could not poll Kafka labels topic '{topic}': {exc}")
    finally:
        consumer.close()
    return labels


def compute_delayed_performance(current_df: pd.DataFrame, labels_by_event: Dict[str, int]) -> Dict[str, float]:
    if current_df.empty or "event_id" not in current_df.columns or "decision" not in current_df.columns:
        return {}
    if not labels_by_event:
        return {}

    matched = current_df[current_df["event_id"].astype(str).isin(labels_by_event.keys())].copy()
    if matched.empty:
        return {}

    y_true = matched["event_id"].astype(str).map(labels_by_event).to_numpy(dtype=int)
    y_pred = matched["decision"].to_numpy(dtype=int)
    return {
        "matched_labels": int(len(matched)),
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1": float(f1_score(y_true, y_pred, zero_division=0)),
    }


def _extract_drift_summary(snap_dict: Dict[str, Any], drift_share_threshold: float) -> Tuple[float, float, bool]:
    drifted_count = 0.0
    drift_share = 0.0
    for metric in snap_dict.get("metrics", []):
        name = str(metric.get("metric_name", ""))
        if name.startswith("DriftedColumnsCount"):
            val = metric.get("value", {})
            if isinstance(val, dict):
                drifted_count = float(val.get("count", 0.0))
                drift_share = float(val.get("share", 0.0))
            break
    drift_detected = drift_share >= drift_share_threshold
    return drifted_count, drift_share, drift_detected


def run_drift_evaluation(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    report_dir: Path,
    metrics: Optional[DriftMetrics] = None,
    labels_by_event: Optional[Dict[str, int]] = None,
    drift_share_threshold: float = 0.3,
    min_current_rows: int = 10,
) -> Dict[str, Any]:
    """Run Evidently DataDriftPreset + delayed-label metrics and persist HTML/JSON outputs."""
    report_dir.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    now_epoch = time.time()

    if len(current_df) < min_current_rows:
        summary = {
            "status": "skipped_insufficient_data",
            "current_rows": int(len(current_df)),
            "min_current_rows": min_current_rows,
            "timestamp": now_iso,
        }
        (report_dir / "latest_drift_summary.json").write_text(json.dumps(summary, indent=2))
        if metrics is not None:
            metrics.last_run_timestamp.set(now_epoch)
        logger.info(f"ℹ️ Skipping drift evaluation: {len(current_df)} < {min_current_rows} rows.")
        return summary

    candidate_cols = [
        c for c in [*ALL_FEATURES, "score", "decision"] if c in reference_df.columns and c in current_df.columns
    ]
    numeric_cols = [
        c
        for c in candidate_cols
        if pd.api.types.is_numeric_dtype(reference_df[c]) and pd.api.types.is_numeric_dtype(current_df[c])
    ]
    if not numeric_cols:
        raise ValueError("No overlapping numeric columns between reference and current data")

    ref_slice = reference_df[numeric_cols].dropna()
    cur_slice = current_df[numeric_cols].dropna()

    report = Report([DataDriftPreset()])
    snapshot = report.run(reference_data=ref_slice, current_data=cur_slice)

    latest_html = report_dir / "latest_drift_report.html"
    snapshot.save_html(str(latest_html))

    drifted_count, drift_share, drift_detected = _extract_drift_summary(
        snapshot.dict(),
        drift_share_threshold=drift_share_threshold,
    )
    perf = compute_delayed_performance(current_df, labels_by_event or {})

    if metrics is not None:
        metrics.drift_detected.set(1.0 if drift_detected else 0.0)
        metrics.drift_share.set(drift_share)
        metrics.drifted_features_count.set(drifted_count)
        metrics.last_run_timestamp.set(now_epoch)
        if perf:
            metrics.window_precision.set(perf["precision"])
            metrics.window_recall.set(perf["recall"])
            metrics.window_f1.set(perf["f1"])

    summary = {
        "status": "completed",
        "timestamp": now_iso,
        "reference_rows": int(len(ref_slice)),
        "current_rows": int(len(cur_slice)),
        "monitored_columns": len(numeric_cols),
        "drifted_features_count": drifted_count,
        "drift_share": round(drift_share, 4),
        "drift_detected": drift_detected,
        "drift_share_threshold": drift_share_threshold,
        "delayed_performance": perf,
        "html_report": str(latest_html),
    }
    (report_dir / "latest_drift_summary.json").write_text(json.dumps(summary, indent=2))
    logger.info(
        f"✅ Evidently drift run complete: drifted={drifted_count}/{len(numeric_cols)} "
        f"(share={drift_share:.2f}, detected={drift_detected})"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Evidently drift & delayed-label evaluation job")
    parser.add_argument("--mode", choices=["daemon", "once"], default=os.getenv("EVIDENTLY_MODE", "daemon"))
    parser.add_argument("--interval-sec", type=int, default=int(os.getenv("DRIFT_INTERVAL_SEC", "60")))
    parser.add_argument("--window-size", type=int, default=int(os.getenv("DRIFT_WINDOW_SIZE", "2000")))
    parser.add_argument("--min-rows", type=int, default=int(os.getenv("DRIFT_MIN_ROWS", "10")))
    parser.add_argument("--threshold", type=float, default=float(os.getenv("DRIFT_SHARE_THRESHOLD", "0.3")))
    parser.add_argument("--port", type=int, default=int(os.getenv("EVIDENTLY_PORT", "9091")))
    args = parser.parse_args()

    feature_log_path = Path(os.getenv("FEATURE_LOG_PATH", "/app/data/feature_logs/decisions.jsonl"))
    labels_log_path = Path(os.getenv("LABELS_LOG_PATH", "")) if os.getenv("LABELS_LOG_PATH") else None
    report_dir = Path(os.getenv("DRIFT_REPORT_DIR", "reports/drift"))
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "").strip()
    labels_topic = os.getenv("LABELS_TOPIC", "transactions.labels")
    pushgateway_url = os.getenv("PUSHGATEWAY_URL", "").strip()

    registry = CollectorRegistry() if args.mode == "once" else REGISTRY
    metrics = DriftMetrics(registry=registry)
    ref_df = load_reference_df()

    def _run_once() -> None:
        cur_df = load_current_df(feature_log_path, window_size=args.window_size)
        labels = load_labels_from_jsonl(labels_log_path)
        if kafka_bootstrap and not cur_df.empty:
            labels.update(poll_labels_from_kafka(kafka_bootstrap, topic=labels_topic))
        run_drift_evaluation(
            reference_df=ref_df,
            current_df=cur_df,
            report_dir=report_dir,
            metrics=metrics,
            labels_by_event=labels,
            drift_share_threshold=args.threshold,
            min_current_rows=args.min_rows,
        )

    if args.mode == "once":
        _run_once()
        if pushgateway_url:
            push_to_gateway(pushgateway_url, job="evidently-job", registry=registry)
        return

    running = True

    def _stop(_sig, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    srv = start_health_server("0.0.0.0", args.port, lambda: True, lambda: True, registry=registry)
    logger.info(f"📊 Evidently job serving /metrics on 0.0.0.0:{args.port} (interval={args.interval_sec}s)")
    try:
        while running:
            _run_once()
            for _ in range(args.interval_sec):
                if not running:
                    break
                time.sleep(1)
    finally:
        srv.shutdown()


if __name__ == "__main__":
    main()
