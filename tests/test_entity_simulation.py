"""Tests for deterministic entity simulation independent of target labels."""

import numpy as np
import pandas as pd

from src.feature_engineering import EXPECTED_FEATURES
from src.stream.simulate_entities import simulate_entities_df


def _make_raw_df(n_rows: int = 60) -> pd.DataFrame:
    rng = np.random.default_rng(123)
    data = {col: rng.normal(size=n_rows) for col in EXPECTED_FEATURES}
    data["Time"] = np.arange(n_rows, dtype=float) * 10.0
    data["Amount"] = np.abs(rng.normal(40, 15, size=n_rows))
    data["Class"] = [0] * (n_rows - 10) + [1] * 10
    return pd.DataFrame(data)


def test_entity_simulation_is_deterministic_and_label_independent():
    df_a = _make_raw_df(80)
    df_b = df_a.copy()
    # Flip all target labels to verify entity generation never reads Class
    df_b["Class"] = 1 - df_b["Class"]

    sim_a1 = simulate_entities_df(df_a, seed=42, num_cards=50, num_merchants=15)
    sim_a2 = simulate_entities_df(df_a, seed=42, num_cards=50, num_merchants=15)
    sim_b = simulate_entities_df(df_b, seed=42, num_cards=50, num_merchants=15)

    for col in ("event_id", "card_id", "merchant_id", "event_time", "scenario"):
        assert sim_a1[col].equals(sim_a2[col])
        assert sim_a1[col].equals(sim_b[col])

    assert sim_a1["event_id"].is_unique
    assert (sim_a1["scenario"] == "normal_replay").all()


def test_entity_simulation_demo_burst_isolated():
    df = _make_raw_df(40)
    sim = simulate_entities_df(df, seed=42, num_cards=25, num_merchants=10, include_demo_burst=True)

    normal = sim[sim["scenario"] == "normal_replay"]
    burst = sim[sim["scenario"] == "demo_burst"]
    assert len(normal) == 40
    assert len(burst) == 15
    assert (burst["card_id"] == "card_demo_burst_00001").all()
    assert burst["event_time"].min() > normal["event_time"].max()
