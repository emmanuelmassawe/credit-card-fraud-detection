from pathlib import Path

import pandas as pd

from fraud_scoring.features import compute_offline_features_batch
from src.utils import get_logger, load_params

logger = get_logger(__name__)

CARD_FEATURE_COLS = [
    "card_txn_count_1m",
    "card_txn_count_5m",
    "card_txn_count_1h",
    "card_amount_sum_1h",
    "card_amount_zscore",
    "card_secs_since_last_txn",
    "card_distinct_merchants_1h",
]
MERCHANT_FEATURE_COLS = ["merchant_txn_count_1h"]


def build_offline_features(params: dict) -> str:
    """
    DVC stage 2: compute point-in-time stateful features using the shared
    fraud_scoring implementation and write Parquet offline tables for training & Feast.
    """
    logger.info("🚀 Building offline streaming feature tables...")
    entities_path = params["data"]["entities_path"]
    features_out = params["data"]["features_path"]
    feat_cfg = params.get("features", {})

    df = pd.read_parquet(entities_path)
    if "scenario" in df.columns:
        df = df[df["scenario"] != "demo_burst"].reset_index(drop=True)

    featured_df = compute_offline_features_batch(
        df=df,
        allowed_lateness_sec=int(feat_cfg.get("allowed_lateness_sec", 300)),
        min_history_for_zscore=int(feat_cfg.get("min_history_for_zscore", 5)),
    )

    Path(features_out).parent.mkdir(parents=True, exist_ok=True)
    featured_df.to_parquet(features_out, index=False)
    logger.info(f"✅ Full feature table saved to {features_out} ({featured_df.shape})")

    # Write Feast entity feature Parquet files
    card_out = Path(feat_cfg.get("card_features_parquet", "feature_repo/data/card_features.parquet"))
    merch_out = Path(feat_cfg.get("merchant_features_parquet", "feature_repo/data/merchant_features.parquet"))
    card_out.parent.mkdir(parents=True, exist_ok=True)
    merch_out.parent.mkdir(parents=True, exist_ok=True)

    card_table = featured_df[["card_id", "event_time", *CARD_FEATURE_COLS]].copy()
    card_table["event_timestamp"] = pd.to_datetime(card_table["event_time"], utc=True)
    card_table = card_table.drop(columns=["event_time"])
    card_table.to_parquet(card_out, index=False)

    merch_table = featured_df[["merchant_id", "event_time", *MERCHANT_FEATURE_COLS]].copy()
    merch_table["event_timestamp"] = pd.to_datetime(merch_table["event_time"], utc=True)
    merch_table = merch_table.drop(columns=["event_time"])
    merch_table.to_parquet(merch_out, index=False)

    logger.info(f"✅ Feast Parquet sources written: {card_out}, {merch_out}")
    return features_out


if __name__ == "__main__":
    build_offline_features(load_params())
