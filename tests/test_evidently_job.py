"""Tests for Evidently drift detection, HTML/JSON reports, and delayed-label performance."""

import json
import uuid

import numpy as np
import pandas as pd
from prometheus_client import CollectorRegistry

from fraud_scoring.config import STATELESS_FEATURES
from services.evidently_job.drift import (
    DriftMetrics,
    load_current_df,
    load_labels_from_jsonl,
    run_drift_evaluation,
)


def _make_frame(n_rows: int = 80, shift: float = 0.0, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    data = {col: rng.normal(shift, 1.0, size=n_rows) for col in STATELESS_FEATURES}
    data["Time"] = np.arange(n_rows, dtype=float) * 10.0
    data["Amount"] = np.abs(rng.normal(60.0 + shift * 50.0, 15.0, size=n_rows))
    data["event_id"] = [str(uuid.uuid4()) for _ in range(n_rows)]
    data["decision"] = [1 if i % 4 == 0 else 0 for i in range(n_rows)]
    return pd.DataFrame(data)


def test_evidently_drift_and_delayed_labels(tmp_path):
    ref_df = _make_frame(n_rows=100, shift=0.0, seed=1)
    report_dir = tmp_path / "drift"
    metrics = DriftMetrics(registry=CollectorRegistry())

    # 1. Insufficient rows skipped cleanly
    small_summary = run_drift_evaluation(
        reference_df=ref_df,
        current_df=ref_df.head(3),
        report_dir=report_dir,
        metrics=metrics,
        min_current_rows=10,
    )
    assert small_summary["status"] == "skipped_insufficient_data"

    # 2. Un-drifted window -> drift_detected False
    clean_cur = _make_frame(n_rows=100, shift=0.0, seed=2)
    clean_summary = run_drift_evaluation(
        reference_df=ref_df,
        current_df=clean_cur,
        report_dir=report_dir,
        metrics=metrics,
        drift_share_threshold=0.3,
    )
    assert clean_summary["status"] == "completed"
    assert clean_summary["drift_detected"] is False
    assert (report_dir / "latest_drift_report.html").exists()

    # 3. Shifted window + delayed ground-truth labels -> drift_detected True + precision/recall/f1
    shifted_cur = _make_frame(n_rows=100, shift=5.0, seed=3)
    feature_log = tmp_path / "decisions.jsonl"
    labels_log = tmp_path / "labels.jsonl"

    with open(feature_log, "w", encoding="utf-8") as f_log, open(labels_log, "w", encoding="utf-8") as l_log:
        for row in shifted_cur.to_dict(orient="records"):
            f_log.write(json.dumps(row) + "\n")
            l_log.write(json.dumps({"event_id": row["event_id"], "label": int(row["decision"])}) + "\n")

    loaded_cur = load_current_df(feature_log, window_size=500)
    loaded_labels = load_labels_from_jsonl(labels_log)
    shifted_summary = run_drift_evaluation(
        reference_df=ref_df,
        current_df=loaded_cur,
        report_dir=report_dir,
        metrics=metrics,
        labels_by_event=loaded_labels,
        drift_share_threshold=0.3,
    )
    assert shifted_summary["drift_detected"] is True
    assert shifted_summary["drift_share"] >= 0.3
    assert shifted_summary["delayed_performance"]["precision"] == 1.0
    assert shifted_summary["delayed_performance"]["recall"] == 1.0
    assert metrics.drift_detected._value.get() == 1.0
    assert metrics.window_f1._value.get() == 1.0
