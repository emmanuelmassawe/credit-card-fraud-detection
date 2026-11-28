from datetime import datetime, timezone
import os
import random

from locust import HttpUser, between, task
import numpy as np


def _zipf_card_id(num_cards: int = 500, alpha: float = 1.2) -> str:
    idx = int(np.random.zipf(alpha)) % num_cards
    return f"card_{idx:05d}"


BASE_TX = {
    "Time": 406.0,
    "V1": -1.3598,
    "V2": -0.0727,
    "V3": 2.5363,
    "V4": 1.3781,
    "V5": -0.3383,
    "V6": 0.4623,
    "V7": 0.2395,
    "V8": 0.0986,
    "V9": 0.3637,
    "V10": 0.0907,
    "V11": -0.5515,
    "V12": -0.6178,
    "V13": -0.9913,
    "V14": -0.3111,
    "V15": 1.4681,
    "V16": -0.4704,
    "V17": 0.2079,
    "V18": 0.0257,
    "V19": 0.4039,
    "V20": 0.2514,
    "V21": -0.0183,
    "V22": 0.2778,
    "V23": -0.1104,
    "V24": 0.0669,
    "V25": 0.1285,
    "V26": -0.1891,
    "V27": 0.1335,
    "V28": -0.0210,
    "Amount": 149.62,
}


class FraudAPIUser(HttpUser):
    wait_time = between(0.01, 0.05)

    @task(8)
    def predict_stateless(self):
        payload = dict(BASE_TX)
        payload["Amount"] = round(random.uniform(5.0, 500.0), 2)
        if os.getenv("LOAD_USE_ONLINE_FIELDS", "0") == "1":
            payload["card_id"] = _zipf_card_id()
            payload["merchant_id"] = f"merch_{random.randint(0, 99):04d}"
            payload["event_time"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        self.client.post("/predict", json=payload, name="/predict")

    @task(1)
    def health(self):
        self.client.get("/health", name="/health")
