"""Train/serve feature parity tests between offline engine and online Redis store."""

from datetime import datetime, timedelta, timezone

import fakeredis
import numpy as np
import pandas as pd

from fraud_scoring.config import STREAMING_FEATURES
from fraud_scoring.features import StreamingFeatureEngine, compute_offline_features_batch
from fraud_scoring.redis_store import RedisFeatureStore


def test_offline_and_redis_feature_parity():
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    events = [
        # Card A: build history across 1m, 5m, 1h windows and reach min_history=5 for z-score
        ("ev-01", "card_A", "merch_1", base + timedelta(seconds=0), 10.0),
        ("ev-02", "card_A", "merch_2", base + timedelta(seconds=20), 20.0),
        ("ev-03", "card_A", "merch_1", base + timedelta(seconds=45), 30.0),
        ("ev-04", "card_A", "merch_3", base + timedelta(seconds=120), 40.0),
        ("ev-05", "card_A", "merch_4", base + timedelta(seconds=240), 50.0),
        # 6th txn triggers non-zero z-score (prior_count == 5)
        ("ev-06", "card_A", "merch_5", base + timedelta(seconds=260), 110.0),
        # Card B shares merch_1 to test merchant window independence
        ("ev-07", "card_B", "merch_1", base + timedelta(seconds=270), 25.0),
        # Over 1h later: earlier card_A txns expire from 1h window while Welford stats persist
        ("ev-08", "card_A", "merch_1", base + timedelta(seconds=4000), 35.0),
    ]

    df = pd.DataFrame(
        [
            {
                "event_id": eid,
                "card_id": cid,
                "merchant_id": mid,
                "event_time": ts,
                "Amount": amt,
            }
            for eid, cid, mid, ts, amt in events
        ]
    )

    offline_df = compute_offline_features_batch(df, allowed_lateness_sec=300, min_history_for_zscore=5)

    fake_client = fakeredis.FakeRedis(decode_responses=True)
    redis_store = RedisFeatureStore(client=fake_client, allowed_lateness_sec=300, min_history_for_zscore=5)

    for idx, (eid, cid, mid, ts, amt) in enumerate(events):
        online_feats, is_late = redis_store.update_and_compute_features(
            event_id=eid,
            card_id=cid,
            merchant_id=mid,
            event_time=ts,
            amount=amt,
        )
        assert not is_late
        for col in STREAMING_FEATURES:
            offline_val = float(offline_df.loc[idx, col])
            online_val = float(online_feats[col])
            assert (
                abs(offline_val - online_val) <= 1e-4
            ), f"Mismatch at row {idx} col {col}: {offline_val} vs {online_val}"

    # Verify first txn sentinel (-1.0) and z-score warm start (0.0 for first 5 txns, non-zero on 6th)
    assert offline_df.loc[0, "card_secs_since_last_txn"] == -1.0
    assert offline_df.loc[4, "card_amount_zscore"] == 0.0
    assert offline_df.loc[5, "card_amount_zscore"] > 2.0


def test_allowed_lateness_and_dedupe_semantics():
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    fake_client = fakeredis.FakeRedis(decode_responses=True)
    store = RedisFeatureStore(client=fake_client, allowed_lateness_sec=300, min_history_for_zscore=5)
    mem_engine = StreamingFeatureEngine(allowed_lateness_sec=300, min_history_for_zscore=5)

    # Dedupe check
    assert store.check_and_mark_dedupe("evt-dup") is True
    assert store.check_and_mark_dedupe("evt-dup") is False

    # Advance watermark to t = 1000s
    f1_mem, late1_mem = mem_engine.process_event("c1", "m1", base + timedelta(seconds=1000), 50.0)
    f1_red, late1_red = store.update_and_compute_features("e1", "c1", "m1", base + timedelta(seconds=1000), 50.0)
    assert not late1_mem and not late1_red
    assert f1_mem == f1_red

    # Out-of-order within allowed lateness (t = 850s -> 150s behind watermark <= 300s)
    f2_mem, late2_mem = mem_engine.process_event("c1", "m2", base + timedelta(seconds=850), 25.0)
    f2_red, late2_red = store.update_and_compute_features("e2", "c1", "m2", base + timedelta(seconds=850), 25.0)
    assert late2_mem is True and late2_red is True
    assert f2_mem["card_secs_since_last_txn"] == 0.0
    assert f2_red["card_secs_since_last_txn"] == 0.0

    # Too late beyond allowed lateness (t = 100s -> 900s behind watermark > 300s) -> does not mutate state
    _, late3_mem = mem_engine.process_event("c1", "m3", base + timedelta(seconds=100), 999.0)
    _, late3_red = store.update_and_compute_features("e3", "c1", "m3", base + timedelta(seconds=100), 999.0)
    assert late3_mem is True and late3_red is True

    # Read-only lookup does not mutate state
    ro1 = store.read_online_features("c1", "m1", base + timedelta(seconds=1050), 60.0)
    ro2 = store.read_online_features("c1", "m1", base + timedelta(seconds=1050), 60.0)
    assert ro1 == ro2
    assert ro1["card_txn_count_1h"] == 2.0  # e1 and e2 counted; e3 (too late) ignored
