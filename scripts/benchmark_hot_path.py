"""
Phase 2 Hot-Path Benchmark:
Measures real in-sandbox latency (p50, p95, p99) for:
1. Shared RedisFeatureStore pipelined read_online_features vs update_and_compute_features (fakeredis)
2. Feast FeatureStore initialization + get_online_features overhead (patched Redis client if no live server)
3. ONNX Runtime (30-feature & 38-feature) vs sklearn Pipeline(StandardScaler + XGBClassifier)
"""

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import time
from unittest.mock import patch

import fakeredis
from feast import FeatureStore
import numpy as np
import pandas as pd
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from fraud_scoring.config import ALL_FEATURES
from fraud_scoring.onnx_scorer import ONNXScorer
from fraud_scoring.redis_store import RedisFeatureStore
from src.export_onnx import convert_pipeline_to_onnx
from src.stream.build_features import build_offline_features
from src.stream.simulate_entities import simulate_entities_df


def _stats(samples_ms):
    arr = np.asarray(samples_ms, dtype=np.float64)
    return {
        "p50_ms": round(float(np.percentile(arr, 50)), 4),
        "p95_ms": round(float(np.percentile(arr, 95)), 4),
        "p99_ms": round(float(np.percentile(arr, 99)), 4),
        "mean_ms": round(float(np.mean(arr)), 4),
    }


def main():
    n_iters = 500
    rng = np.random.default_rng(42)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        # 1. Build synthetic 38-feature model + ONNX artifact
        n_rows = 200
        raw = {f"V{i}": rng.normal(size=n_rows) for i in range(1, 29)}
        raw["Time"] = np.arange(n_rows, dtype=float) * 5.0
        raw["Amount"] = np.abs(rng.normal(50, 20, size=n_rows))
        raw["Class"] = ([0] * 180) + ([1] * 20)
        raw_df = pd.DataFrame(raw)

        ent_df = simulate_entities_df(raw_df, num_cards=50, num_merchants=20)
        ent_pq = tmp_path / "entities.parquet"
        ent_df.to_parquet(ent_pq, index=False)

        feat_pq = tmp_path / "features.parquet"
        card_pq = tmp_path / "card_features.parquet"
        merch_pq = tmp_path / "merchant_features.parquet"

        params = {
            "data": {"entities_path": str(ent_pq), "features_path": str(feat_pq)},
            "features": {
                "allowed_lateness_sec": 300,
                "min_history_for_zscore": 5,
                "card_features_parquet": str(card_pq),
                "merchant_features_parquet": str(merch_pq),
            },
        }
        build_offline_features(params)
        feat_df = pd.read_parquet(feat_pq)

        X = feat_df[ALL_FEATURES].to_numpy(dtype=np.float32)
        y = feat_df["Class"].to_numpy(dtype=int)
        pipe = Pipeline(
            [("scaler", StandardScaler()), ("xgb", XGBClassifier(n_estimators=100, max_depth=6, random_state=42))]
        )
        pipe.fit(X, y)

        onnx_path = tmp_path / "model.onnx"
        convert_pipeline_to_onnx(pipe, len(ALL_FEATURES), onnx_path, opset=15)
        scorer = ONNXScorer(onnx_path, n_features=len(ALL_FEATURES), intra_op_threads=2, inter_op_threads=1)

        # Warmup
        for _ in range(25):
            scorer.predict_proba(X[0:1])
            pipe.predict_proba(X[0:1])

        onnx_ms, xgb_ms = [], []
        for i in range(n_iters):
            idx = i % len(X)
            row = np.ascontiguousarray(X[idx : idx + 1], dtype=np.float32)  # noqa: E203
            t0 = time.perf_counter()
            scorer.predict_proba(row)
            onnx_ms.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            pipe.predict_proba(row)
            xgb_ms.append((time.perf_counter() - t0) * 1000.0)

        # 2. Direct RedisFeatureStore benchmark (using fakeredis)
        fake_client = fakeredis.FakeRedis(decode_responses=True)
        store = RedisFeatureStore(client=fake_client)

        # Seed 20 prior txns on card_00001
        for k in range(20):
            store.update_and_compute_features(
                event_id=f"seed-{k}",
                card_id="card_00001",
                merchant_id=f"merch_{k % 5:04d}",
                event_time=datetime(2026, 1, 1, 0, k % 10, k, tzinfo=timezone.utc),
                amount=40.0 + k,
            )

        read_ms, update_ms = [], []
        for i in range(n_iters):
            ts = datetime(2026, 1, 1, 0, 11 + (i // 60), i % 60, tzinfo=timezone.utc)
            t0 = time.perf_counter()
            store.read_online_features("card_00001", "merch_0001", ts, 75.0)
            read_ms.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            store.update_and_compute_features(f"ev-{i}", "card_00001", "merch_0001", ts, 75.0)
            update_ms.append((time.perf_counter() - t0) * 1000.0)

        # 3. Feast FeatureStore apply + get_online_features benchmark (with fakeredis backend)
        feast_dir = tmp_path / "feast_repo"
        (feast_dir / "data").mkdir(parents=True)
        pd.read_parquet(card_pq).to_parquet(feast_dir / "data" / "card_features.parquet", index=False)
        pd.read_parquet(merch_pq).to_parquet(feast_dir / "data" / "merchant_features.parquet", index=False)
        (feast_dir / "feature_store.yaml").write_text(
            "project: fraud_detection\n"
            "registry: data/registry.db\n"
            "provider: local\n"
            "online_store:\n"
            "  type: redis\n"
            "  connection_string: localhost:6379\n"
            "offline_store:\n"
            "  type: file\n"
            "entity_key_serialization_version: 3\n"
        )
        (feast_dir / "feature_definitions.py").write_text(Path("feature_repo/feature_definitions.py").read_text())

        fake_bytes_redis = fakeredis.FakeRedis(decode_responses=False)
        with patch("redis.Redis.from_url", return_value=fake_bytes_redis), patch(
            "redis.Redis", return_value=fake_bytes_redis
        ):
            fs = FeatureStore(repo_path=str(feast_dir))
            from importlib.machinery import SourceFileLoader

            defs = SourceFileLoader("feature_definitions", str(feast_dir / "feature_definitions.py")).load_module()
            fs.apply([defs.card, defs.merchant, defs.card_velocity_fv, defs.merchant_velocity_fv, defs.fraud_v1])
            fs.materialize_incremental(datetime(2026, 1, 2, tzinfo=timezone.utc))

            svc = fs.get_feature_service("fraud_v1")
            entity_rows = [{"card_id": "card_00001", "merchant_id": "merch_0001"}]
            # Warmup Feast
            for _ in range(10):
                fs.get_online_features(features=svc, entity_rows=entity_rows).to_dict()

            feast_ms = []
            for _ in range(n_iters):
                t0 = time.perf_counter()
                fs.get_online_features(features=svc, entity_rows=entity_rows).to_dict()
                feast_ms.append((time.perf_counter() - t0) * 1000.0)

        results = {
            "environment": "local-sandbox-cpu-fakeredis (no live redis-server daemon)",
            "iterations": n_iters,
            "onnx_runtime_38f": _stats(onnx_ms),
            "sklearn_xgb_pipeline_38f": _stats(xgb_ms),
            "redis_store_read_only": _stats(read_ms),
            "redis_store_update_and_compute": _stats(update_ms),
            "feast_sdk_get_online_features": _stats(feast_ms),
        }
        Path("reports").mkdir(exist_ok=True)
        Path("reports/hot_path_benchmark.json").write_text(json.dumps(results, indent=2))
        print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
