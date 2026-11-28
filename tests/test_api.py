"""
API Tests for Credit Card Fraud Detection
"""

import sys
from pathlib import Path

from fastapi.testclient import TestClient

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.main import app  # noqa: E402

NORMAL_TX = {
    "Time": 0.0,
    "V1": -1.3598071336738,
    "V2": -0.0727811733098497,
    "V3": 2.53634673796914,
    "V4": 1.37815522427443,
    "V5": -0.338320769942518,
    "V6": 0.462387777762292,
    "V7": 0.239598554061257,
    "V8": 0.0986979012610507,
    "V9": 0.363786969611213,
    "V10": 0.0907941719789316,
    "V11": -0.551599533260813,
    "V12": -0.617800855762348,
    "V13": -0.991389847235408,
    "V14": -0.311169353699879,
    "V15": 1.46817697209427,
    "V16": -0.470400525259478,
    "V17": 0.207971241929242,
    "V18": 0.0257905801985591,
    "V19": 0.403992960255733,
    "V20": 0.251412098239705,
    "V21": -0.018306777944153,
    "V22": 0.277837575558899,
    "V23": -0.110473910188767,
    "V24": 0.0669280749146731,
    "V25": 0.128539358273528,
    "V26": -0.189114843888824,
    "V27": 0.133558376740387,
    "V28": -0.0210530534538215,
    "Amount": 149.62,
}

FRAUD_TX = {
    "Time": 406.0,
    "V1": -2.3122265423263,
    "V2": 1.95199201064158,
    "V3": -1.60985073229769,
    "V4": 3.9979055875468,
    "V5": -0.522187864667764,
    "V6": -1.42654531920595,
    "V7": -2.53738730624579,
    "V8": 1.39165724829804,
    "V9": -2.77008927719433,
    "V10": -2.77227214465915,
    "V11": 3.20203320709635,
    "V12": -2.89990738849473,
    "V13": -0.595221881324605,
    "V14": -4.28925378244217,
    "V15": 0.389724120274487,
    "V16": -1.14074717980657,
    "V17": -2.83005567450437,
    "V18": -0.0168224681808257,
    "V19": 0.416955705037907,
    "V20": 0.126910559061474,
    "V21": 0.517232370861764,
    "V22": -0.0350493686052974,
    "V23": -0.465211076182388,
    "V24": 0.320198198514526,
    "V25": 0.0445191674731724,
    "V26": 0.177839798284401,
    "V27": 0.261145002567677,
    "V28": -0.143275874698919,
    "Amount": 0.0,
}


def test_serve_frontend_and_static_assets():
    """Test frontend HTML and static CSS/JS are served"""
    with TestClient(app) as client:
        html_res = client.get("/")
        assert html_res.status_code == 200
        assert "/static/js/app.js" in html_res.text

        css_res = client.get("/static/css/style.css")
        assert css_res.status_code == 200

        js_res = client.get("/static/js/app.js")
        assert js_res.status_code == 200


def test_read_root():
    """Test API root endpoint"""
    with TestClient(app) as client:
        response = client.get("/api")
        assert response.status_code == 200
        data = response.json()
        assert data["app"] == "Credit Card Fraud Detection API"
        assert data["model_loaded"] is True
        assert "version" in data


def test_health_check():
    """Test health endpoint"""
    with TestClient(app) as client:
        response = client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["model_loaded"] is True
        assert data["scaler_loaded"] is True


def test_prometheus_metrics():
    """Test Prometheus metrics endpoint"""
    with TestClient(app) as client:
        response = client.get("/metrics")
        assert response.status_code == 200
        assert "fraud_prediction_latency_seconds" in response.text


def test_predict_normal_transaction():
    """Test prediction with normal transaction"""
    with TestClient(app) as client:
        response = client.post("/predict", json=NORMAL_TX)
        assert response.status_code == 200, f"Unexpected {response.status_code}: {response.text}"

        data = response.json()
        assert data["prediction"] == 0
        assert data["prediction_label"] == "Normal"
        assert 0.0 <= data["fraud_probability"] <= 1.0
        assert 0.0 <= data["confidence"] <= 100.0


def test_predict_fraud_transaction():
    """Test prediction with fraud transaction"""
    with TestClient(app) as client:
        response = client.post("/predict", json=FRAUD_TX)
        assert response.status_code == 200, f"Unexpected {response.status_code}: {response.text}"

        data = response.json()
        assert data["prediction"] == 1
        assert data["prediction_label"] == "Fraud"
        assert 0.5 <= data["fraud_probability"] <= 1.0
        assert 50.0 <= data["confidence"] <= 100.0


def test_predict_batch():
    """Test batch prediction endpoint"""
    with TestClient(app) as client:
        response = client.post("/predict/batch", json={"transactions": [NORMAL_TX, FRAUD_TX]})
        assert response.status_code == 200

        data = response.json()
        assert data["total_transactions"] == 2
        assert data["fraud_count"] == 1
        assert data["normal_count"] == 1
        assert len(data["predictions"]) == 2
        assert data["predictions"][0]["prediction"] == 0
        assert data["predictions"][1]["prediction"] == 1


def test_predict_invalid_data():
    """Test prediction with missing fields"""
    invalid_transaction = {"Time": 0, "Amount": 100}

    with TestClient(app) as client:
        response = client.post("/predict", json=invalid_transaction)
        assert response.status_code == 422


def test_predict_invalid_types():
    """Test prediction with invalid data types"""
    invalid_tx = {**NORMAL_TX, "Time": "invalid"}

    with TestClient(app) as client:
        response = client.post("/predict", json=invalid_tx)
        assert response.status_code == 422


def test_predict_negative_amount_and_time():
    """Test prediction rejects negative Amount and Time"""
    with TestClient(app) as client:
        res_amount = client.post("/predict", json={**NORMAL_TX, "Amount": -5.0})
        assert res_amount.status_code == 422

        res_time = client.post("/predict", json={**NORMAL_TX, "Time": -1.0})
        assert res_time.status_code == 422
