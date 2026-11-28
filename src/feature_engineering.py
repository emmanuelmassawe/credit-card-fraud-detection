from typing import List

import pandas as pd

EXPECTED_FEATURES: List[str] = [
    "Time",
    *[f"V{i}" for i in range(1, 29)],
    "Amount",
]


def validate_features(df: pd.DataFrame, target_column: str = "Class") -> pd.DataFrame:
    """Validate that required feature columns exist and contain numeric values."""
    missing_cols = [col for col in EXPECTED_FEATURES if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Missing expected feature columns: {missing_cols}")

    if target_column in df.columns:
        ordered_cols = EXPECTED_FEATURES + [target_column]
    else:
        ordered_cols = EXPECTED_FEATURES

    return df[ordered_cols].copy()
