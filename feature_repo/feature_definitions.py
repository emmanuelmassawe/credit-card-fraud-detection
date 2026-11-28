from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, FileSource, PushSource, ValueType
from feast.types import Float32

card = Entity(
    name="card",
    join_keys=["card_id"],
    value_type=ValueType.STRING,
    description="Surrogate credit card identifier",
)

merchant = Entity(
    name="merchant",
    join_keys=["merchant_id"],
    value_type=ValueType.STRING,
    description="Surrogate merchant identifier",
)

card_features_source = FileSource(
    name="card_features_parquet",
    path="data/card_features.parquet",
    timestamp_field="event_timestamp",
)

merchant_features_source = FileSource(
    name="merchant_features_parquet",
    path="data/merchant_features.parquet",
    timestamp_field="event_timestamp",
)

card_push_source = PushSource(
    name="card_features_push",
    batch_source=card_features_source,
)

merchant_push_source = PushSource(
    name="merchant_features_push",
    batch_source=merchant_features_source,
)

card_velocity_fv = FeatureView(
    name="card_velocity_fv",
    entities=[card],
    ttl=timedelta(days=7),
    schema=[
        Field(name="card_txn_count_1m", dtype=Float32),
        Field(name="card_txn_count_5m", dtype=Float32),
        Field(name="card_txn_count_1h", dtype=Float32),
        Field(name="card_amount_sum_1h", dtype=Float32),
        Field(name="card_amount_zscore", dtype=Float32),
        Field(name="card_secs_since_last_txn", dtype=Float32),
        Field(name="card_distinct_merchants_1h", dtype=Float32),
    ],
    online=True,
    source=card_push_source,
)

merchant_velocity_fv = FeatureView(
    name="merchant_velocity_fv",
    entities=[merchant],
    ttl=timedelta(days=7),
    schema=[
        Field(name="merchant_txn_count_1h", dtype=Float32),
    ],
    online=True,
    source=merchant_push_source,
)

fraud_v1 = FeatureService(
    name="fraud_v1",
    features=[card_velocity_fv, merchant_velocity_fv],
)
