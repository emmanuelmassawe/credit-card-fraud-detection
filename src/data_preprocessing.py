import argparse
import pickle
from pathlib import Path

import pandas as pd
from imblearn.combine import SMOTETomek
from imblearn.over_sampling import ADASYN, SMOTE, RandomOverSampler
from sklearn.impute import SimpleImputer
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import MinMaxScaler, RobustScaler, StandardScaler

from fraud_scoring.config import ALL_FEATURES
from src.utils import get_logger, load_dataframe, load_params, save_dataframe

logger = get_logger(__name__)

SAMPLERS = {
    "SMOTE": SMOTE,
    "ADASYN": ADASYN,
    "RandomOverSampler": RandomOverSampler,
    "SMOTETomek": SMOTETomek,
}

SCALERS = {
    "standard": StandardScaler,
    "minmax": MinMaxScaler,
    "robust": RobustScaler,
}


def build_sampler(params: dict):
    """Build imbalanced-learn sampler with strategy-appropriate arguments."""
    sampling_cfg = params["sampling"]
    sampling_strategy = sampling_cfg["strategy"]
    random_state = params["base"]["random_state"]
    target_ratio = sampling_cfg.get("sampling_strategy", "auto")
    k_neighbors = sampling_cfg.get("k_neighbors", 5)

    if sampling_strategy not in SAMPLERS:
        raise ValueError(f"Unsupported sampling strategy: {sampling_strategy}. Choose from {list(SAMPLERS.keys())}")

    if sampling_strategy == "SMOTE":
        return SMOTE(
            random_state=random_state,
            sampling_strategy=target_ratio,
            k_neighbors=k_neighbors,
        )
    if sampling_strategy == "SMOTETomek":
        return SMOTETomek(
            random_state=random_state,
            sampling_strategy=target_ratio,
            smote=SMOTE(random_state=random_state, k_neighbors=k_neighbors),
        )
    if sampling_strategy == "ADASYN":
        return ADASYN(
            random_state=random_state,
            sampling_strategy=target_ratio,
            n_neighbors=k_neighbors,
        )
    return RandomOverSampler(
        random_state=random_state,
        sampling_strategy=target_ratio,
    )


def apply_sampling(X_train, y_train, params: dict):
    """Apply imbalanced sampling strategy."""
    sampling_strategy = params["sampling"]["strategy"]
    logger.info(f"🔄 Applying {sampling_strategy} sampling...")

    sampler = build_sampler(params)

    logger.info(f"📊 Before sampling: {pd.Series(y_train).value_counts().to_dict()}")
    X_resampled, y_resampled = sampler.fit_resample(X_train, y_train)
    logger.info(f"📊 After sampling:  {pd.Series(y_resampled).value_counts().to_dict()}")

    return X_resampled, y_resampled


def preprocess_data(params: dict) -> tuple:
    """Legacy 30-feature preprocessing function (preserved for backward compatibility)."""
    logger.info("🚀 Starting Data Preprocessing...")

    df = load_dataframe(params["data"]["raw_data_path"])
    target_col = params["base"]["target_column"]

    X = df.drop(columns=[target_col])
    y = df[target_col]

    logger.info(f"📊 Features shape: {X.shape}")
    logger.info(f"📊 Feature columns: {list(X.columns)}")

    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=params["base"]["test_size"],
        random_state=params["base"]["random_state"],
        stratify=y,
    )

    logger.info(f"📊 Train set: {X_train.shape}")
    logger.info(f"📊 Test set: {X_test.shape}")

    imputer_strategy = params.get("preprocessing", {}).get("numerical_imputer", "median")
    if X_train.isnull().any().any() or X_test.isnull().any().any():
        logger.info(f"🧹 Imputing missing values using strategy='{imputer_strategy}'...")
        imputer = SimpleImputer(strategy=imputer_strategy)
        X_train = pd.DataFrame(imputer.fit_transform(X_train), columns=X.columns, index=X_train.index)
        X_test = pd.DataFrame(imputer.transform(X_test), columns=X.columns, index=X_test.index)

    scaler_name = params["preprocessing"]["scaler"]
    if scaler_name not in SCALERS:
        raise ValueError(f"Unsupported scaler: {scaler_name}. Choose from {list(SCALERS.keys())}")
    logger.info(f"🔄 Applying {scaler_name} scaling...")

    scaler = SCALERS[scaler_name]()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)

    Path("models").mkdir(exist_ok=True)
    with open("models/scaler.pkl", "wb") as f:
        pickle.dump(scaler, f)
    logger.info("✅ Scaler saved to models/scaler.pkl")

    X_train_resampled, y_train_resampled = apply_sampling(X_train_scaled, y_train.values, params)

    train_df = pd.DataFrame(X_train_resampled, columns=X.columns)
    train_df[target_col] = y_train_resampled

    test_df = pd.DataFrame(X_test_scaled, columns=X.columns)
    test_df[target_col] = y_test.values

    save_dataframe(train_df, params["data"]["train_path"])
    save_dataframe(test_df, params["data"]["test_path"])

    logger.info("✅ Data Preprocessing complete!")
    return params["data"]["train_path"], params["data"]["test_path"]


def preprocess_streaming_data(params: dict) -> tuple:
    """
    Temporal 70/15/15 split on the 38-feature Parquet dataset.
    Fits scaler & SMOTE strictly on the training slice; saves raw unscaled
    validation and test slices for end-to-end ONNX Pipeline evaluation.
    """
    logger.info("🚀 Starting Temporal Streaming Data Preprocessing (70/15/15)...")
    features_path = params["data"]["features_path"]
    target_col = params["base"]["target_column"]
    split_cfg = params.get("split", {})
    train_ratio = float(split_cfg.get("train_ratio", 0.70))
    val_ratio = float(split_cfg.get("val_ratio", 0.15))

    df = pd.read_parquet(features_path)
    if "scenario" in df.columns:
        df = df[df["scenario"] != "demo_burst"].reset_index(drop=True)
    if "event_time" in df.columns:
        df = df.sort_values("event_time").reset_index(drop=True)

    n_total = len(df)
    train_end = int(n_total * train_ratio)
    val_end = int(n_total * (train_ratio + val_ratio))

    train_raw = df.iloc[:train_end].reset_index(drop=True)
    val_raw = df.iloc[train_end:val_end].reset_index(drop=True)
    test_raw = df.iloc[val_end:].reset_index(drop=True)

    logger.info(f"📊 Temporal split sizes -> train={len(train_raw)}, val={len(val_raw)}, test={len(test_raw)}")

    X_train = train_raw[ALL_FEATURES].copy()
    y_train = train_raw[target_col].astype(int).values

    imputer_strategy = params.get("preprocessing", {}).get("numerical_imputer", "median")
    if X_train.isnull().any().any():
        imputer = SimpleImputer(strategy=imputer_strategy)
        X_train = pd.DataFrame(imputer.fit_transform(X_train), columns=ALL_FEATURES)

    scaler_name = params["preprocessing"]["scaler"]
    if scaler_name not in SCALERS:
        raise ValueError(f"Unsupported scaler: {scaler_name}. Choose from {list(SCALERS.keys())}")
    scaler = SCALERS[scaler_name]()
    X_train_scaled = scaler.fit_transform(X_train)

    Path("models").mkdir(exist_ok=True)
    with open("models/feature_scaler.pkl", "wb") as f:
        pickle.dump(scaler, f)
    logger.info("✅ Feature scaler saved to models/feature_scaler.pkl")

    # Apply SMOTE only if minority class has enough samples for k_neighbors
    class_counts = pd.Series(y_train).value_counts()
    min_class_count = int(class_counts.min()) if len(class_counts) > 1 else 0
    k_neighbors = int(params.get("sampling", {}).get("k_neighbors", 5))
    if len(class_counts) > 1 and min_class_count > 1:
        effective_k = min(k_neighbors, min_class_count - 1)
        params_copy = {**params, "sampling": {**params["sampling"], "k_neighbors": effective_k}}
        X_train_res, y_train_res = apply_sampling(X_train_scaled, y_train, params_copy)
    else:
        logger.warning("⚠️ Insufficient minority samples for SMOTE in train slice; skipping oversampling.")
        X_train_res, y_train_res = X_train_scaled, y_train

    train_out_df = pd.DataFrame(X_train_res, columns=ALL_FEATURES)
    train_out_df[target_col] = y_train_res

    val_out_df = val_raw[[*ALL_FEATURES, target_col]].copy()
    test_out_df = test_raw[[*ALL_FEATURES, target_col]].copy()

    train_out = Path(params["data"]["streaming_train_path"])
    val_out = Path(params["data"]["streaming_val_path"])
    test_out = Path(params["data"]["streaming_test_path"])
    train_out.parent.mkdir(parents=True, exist_ok=True)

    train_out_df.to_parquet(train_out, index=False)
    val_out_df.to_parquet(val_out, index=False)
    test_out_df.to_parquet(test_out, index=False)

    logger.info(f"✅ Streaming splits saved: {train_out}, {val_out}, {test_out}")
    return str(train_out), str(val_out), str(test_out)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Preprocess fraud dataset")
    parser.add_argument("--mode", choices=["legacy", "streaming"], default="legacy")
    args = parser.parse_args()

    cfg = load_params()
    if args.mode == "streaming":
        preprocess_streaming_data(cfg)
    else:
        preprocess_data(cfg)
