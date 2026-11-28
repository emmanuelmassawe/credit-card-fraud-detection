from datetime import datetime, timedelta, timezone
from pathlib import Path
import uuid

import numpy as np
import pandas as pd

from src.utils import get_logger, load_dataframe, load_params

logger = get_logger(__name__)


def _deterministic_zipf_indices(rng: np.random.Generator, n_rows: int, n_entities: int, alpha: float) -> np.ndarray:
    """Sample entity indices independently of labels using a seeded Zipf-like power-law distribution."""
    ranks = np.arange(1, n_entities + 1, dtype=np.float64)
    weights = 1.0 / np.power(ranks, alpha)
    probs = weights / weights.sum()
    return rng.choice(n_entities, size=n_rows, replace=True, p=probs)


def simulate_entities_df(
    df: pd.DataFrame,
    seed: int = 42,
    num_cards: int = 5000,
    num_merchants: int = 500,
    card_zipf_alpha: float = 1.2,
    base_timestamp_utc: str = "2026-01-01T00:00:00Z",
    include_demo_burst: bool = False,
) -> pd.DataFrame:
    """
    Add deterministic event_id, card_id, merchant_id, event_time, and scenario columns
    strictly independent of the target column (`Class`) to avoid label leakage.
    """
    out = df.copy().reset_index(drop=True)
    n_rows = len(out)
    rng = np.random.default_rng(seed)

    # Shuffle entity assignment permutation only on row indices (never touching Class)
    card_indices = _deterministic_zipf_indices(rng, n_rows, num_cards, card_zipf_alpha)
    merchant_indices = rng.integers(0, num_merchants, size=n_rows)

    base_dt = datetime.fromisoformat(base_timestamp_utc.replace("Z", "+00:00")).astimezone(timezone.utc)
    namespace = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")

    out["event_id"] = [str(uuid.uuid5(namespace, f"tx-{seed}-{idx}")) for idx in range(n_rows)]
    out["card_id"] = [f"card_{idx:05d}" for idx in card_indices]
    out["merchant_id"] = [f"merch_{idx:04d}" for idx in merchant_indices]
    out["event_time"] = [base_dt + timedelta(seconds=float(t)) for t in out["Time"]]
    out["scenario"] = "normal_replay"

    if include_demo_burst and n_rows > 0:
        burst_rows = out.iloc[: min(15, n_rows)].copy()
        burst_card = "card_demo_burst_00001"
        burst_start = out["event_time"].max() + timedelta(seconds=10)
        for idx_offset, row_idx in enumerate(burst_rows.index):
            burst_rows.at[row_idx, "event_id"] = str(uuid.uuid5(namespace, f"burst-{seed}-{idx_offset}"))
            burst_rows.at[row_idx, "card_id"] = burst_card
            burst_rows.at[row_idx, "merchant_id"] = f"merch_{idx_offset % min(5, num_merchants):04d}"
            burst_rows.at[row_idx, "event_time"] = burst_start + timedelta(seconds=idx_offset)
            burst_rows.at[row_idx, "Amount"] = float(2500.0 + idx_offset * 100.0)
            burst_rows.at[row_idx, "scenario"] = "demo_burst"
        out = pd.concat([out, burst_rows], ignore_index=True)

    return out


def simulate_entities(params: dict) -> str:
    """DVC stage 1: simulate deterministic entities and timestamps onto raw dataset."""
    logger.info("🚀 Starting Entity Simulation...")
    raw_path = params["data"]["raw_data_path"]
    out_path = params["data"]["entities_path"]
    ent_cfg = params.get("entities", {})

    df = load_dataframe(raw_path)
    enriched = simulate_entities_df(
        df=df,
        seed=int(ent_cfg.get("seed", 42)),
        num_cards=int(ent_cfg.get("num_cards", 5000)),
        num_merchants=int(ent_cfg.get("num_merchants", 500)),
        card_zipf_alpha=float(ent_cfg.get("card_zipf_alpha", 1.2)),
        base_timestamp_utc=str(ent_cfg.get("base_timestamp_utc", "2026-01-01T00:00:00Z")),
        include_demo_burst=bool(ent_cfg.get("include_demo_burst", False)),
    )

    Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    enriched.to_parquet(out_path, index=False)
    logger.info(f"✅ Simulated entities saved to {out_path} ({len(enriched)} rows)")
    return out_path


if __name__ == "__main__":
    simulate_entities(load_params())
