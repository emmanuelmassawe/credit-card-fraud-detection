import pickle
from pathlib import Path

import pandas as pd
from imblearn.combine import SMOTETomek
from imblearn.over_sampling import ADASYN, SMOTE, RandomOverSampler
from sklearn.impute import SimpleImputer
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import MinMaxScaler, RobustScaler, StandardScaler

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
    """Apply imbalanced sampling strategy"""
    sampling_strategy = params["sampling"]["strategy"]
    logger.info(f"🔄 Applying {sampling_strategy} sampling...")

    sampler = build_sampler(params)

    logger.info(f"📊 Before sampling: {pd.Series(y_train).value_counts().to_dict()}")
    X_resampled, y_resampled = sampler.fit_resample(X_train, y_train)
    logger.info(f"📊 After sampling:  {pd.Series(y_resampled).value_counts().to_dict()}")

    return X_resampled, y_resampled


def preprocess_data(params: dict) -> tuple:
    """Main preprocessing function"""
    logger.info("🚀 Starting Data Preprocessing...")

    # Load raw data
    df = load_dataframe(params["data"]["raw_data_path"])
    target_col = params["base"]["target_column"]

    # Split features and target
    X = df.drop(columns=[target_col])
    y = df[target_col]

    logger.info(f"📊 Features shape: {X.shape}")
    logger.info(f"📊 Feature columns: {list(X.columns)}")

    # Train-test split (stratified before imputation/scaling/SMOTE to avoid leakage)
    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=params["base"]["test_size"],
        random_state=params["base"]["random_state"],
        stratify=y,
    )

    logger.info(f"📊 Train set: {X_train.shape}")
    logger.info(f"📊 Test set: {X_test.shape}")

    # Impute missing values if configured / present
    imputer_strategy = params.get("preprocessing", {}).get("numerical_imputer", "median")
    if X_train.isnull().any().any() or X_test.isnull().any().any():
        logger.info(f"🧹 Imputing missing values using strategy='{imputer_strategy}'...")
        imputer = SimpleImputer(strategy=imputer_strategy)
        X_train = pd.DataFrame(imputer.fit_transform(X_train), columns=X.columns, index=X_train.index)
        X_test = pd.DataFrame(imputer.transform(X_test), columns=X.columns, index=X_test.index)

    # Apply scaling
    scaler_name = params["preprocessing"]["scaler"]
    if scaler_name not in SCALERS:
        raise ValueError(f"Unsupported scaler: {scaler_name}. Choose from {list(SCALERS.keys())}")
    logger.info(f"🔄 Applying {scaler_name} scaling...")

    scaler = SCALERS[scaler_name]()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)

    # Save scaler
    Path("models").mkdir(exist_ok=True)
    with open("models/scaler.pkl", "wb") as f:
        pickle.dump(scaler, f)
    logger.info("✅ Scaler saved to models/scaler.pkl")

    # Apply SMOTE ONLY on training data
    X_train_resampled, y_train_resampled = apply_sampling(X_train_scaled, y_train.values, params)

    # Convert back to DataFrames
    train_df = pd.DataFrame(X_train_resampled, columns=X.columns)
    train_df[target_col] = y_train_resampled

    test_df = pd.DataFrame(X_test_scaled, columns=X.columns)
    test_df[target_col] = y_test.values

    # Save processed data
    save_dataframe(train_df, params["data"]["train_path"])
    save_dataframe(test_df, params["data"]["test_path"])

    logger.info("✅ Data Preprocessing complete!")
    return params["data"]["train_path"], params["data"]["test_path"]


if __name__ == "__main__":
    params = load_params()
    preprocess_data(params)
