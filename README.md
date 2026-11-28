## DEMO: https://credit-card-fraud-detection-x1da.onrender.com/

# 🛡️ Credit Card Fraud Detection - Complete MLOps Pipeline

[![Tests](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/tests.yml/badge.svg)](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/tests.yml)
[![CI/CD](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/emmanuelmassawe/credit-card-fraud-detection/actions/workflows/ci-cd.yml)
[![Python 3.10](https://img.shields.io/badge/python-3.10-blue.svg)](https://www.python.org/downloads/release/python-3100/)
[![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)
[![Kubernetes](https://img.shields.io/badge/kubernetes-%23326ce5.svg?style=flat&logo=kubernetes&logoColor=white)](https://kubernetes.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> **Real-time credit card fraud detection system built with XGBoost, SMOTE, and complete MLOps best practices including Docker, Kubernetes, CI/CD, and Prometheus metrics.**

---

## 📋 Table of Contents

- [Overview](#-overview)
- [Features](#-features)
- [Tech Stack](#-tech-stack)
- [Architecture](#-architecture)
- [Quick Start](#-quick-start)
- [Installation](#-installation)
- [Usage](#-usage)
- [Kubernetes Deployment](#-kubernetes-deployment)
- [API Documentation](#-api-documentation)
- [MLOps Pipeline](#-mlops-pipeline)
- [Monitoring](#-monitoring)
- [Development](#-development)
- [Testing](#-testing)
- [Model Performance](#-model-performance)
- [Contributing](#-contributing)
- [License](#-license)

---

## 🎯 Overview

This project implements a **production-ready** credit card fraud detection system using machine learning and MLOps best practices. The system handles highly imbalanced datasets using SMOTE, provides real-time single and batch predictions through a FastAPI backend, and includes a web interface for interactive testing.

### Key Highlights

- ✅ **97.7% ROC-AUC & 88.8% Recall** on fraud detection
- ✅ **Real-time predictions** with sub-100ms response time
- ✅ **Handles class imbalance** using SMOTE resampling
- ✅ **Production-ready** with Docker & Kubernetes
- ✅ **Complete CI/CD** pipeline with GitHub Actions
- ✅ **Experiment tracking** with MLflow & DagsHub
- ✅ **Data versioning** with DVC
- ✅ **Prometheus `/metrics` endpoint** for observability

---

## 🚀 Features

### Machine Learning
- **XGBoost Classifier** - Gradient boosted decision trees
- **SMOTE Resampling** - Handles 99.83% class imbalance (supports SMOTE, SMOTETomek, ADASYN, RandomOverSampler)
- **Imputation & Scaling** - Missing value imputation and Standard/MinMax/Robust scaling
- **Model Versioning** - Track experiments with MLflow
- **Automated Retraining** - Pipeline orchestration with Prefect

### Backend & API
- **FastAPI** - High-performance async API
- **Single & Batch Prediction** - `/predict` and `/predict/batch` JSON endpoints
- **Auto Documentation** - Interactive Swagger UI (`/docs`) & ReDoc (`/redoc`)
- **Health Checks & Metrics** - `/health` probe and `/metrics` Prometheus endpoint
- **CORS Support** - Configurable via `CORS_ORIGINS`

### Frontend
- **Modern UI** - Responsive dark-mode web dashboard (`FraudShield AI`)
- **Real-time Predictions** - Instant fraud detection connected directly to FastAPI
- **Sample Data** - Test with legitimate, fraudulent, or random transactions

### DevOps & MLOps
- **Docker** - Non-root slim container with healthchecks
- **Kubernetes** - Scalable deployment with HPA
- **GitHub Actions** - Automated testing, linting (`flake8`, `black`), and Docker build
- **DVC** - Data & pipeline versioning
- **MLflow** - Experiment tracking
- **Prefect** - Workflow orchestration

---

## 🛠️ Tech Stack

| Component | Technology |
|-----------|-----------|
| **ML Framework** | XGBoost, Scikit-learn |
| **Sampling** | Imbalanced-learn (SMOTE) |
| **Backend** | FastAPI, Uvicorn, Pydantic v2 |
| **Frontend** | HTML5, CSS3, JavaScript |
| **Database** | CSV (DVC tracked) |
| **Experiment Tracking** | MLflow, DagsHub |
| **Data Versioning** | DVC |
| **Orchestration** | Prefect |
| **Containerization** | Docker, Docker Compose |
| **Container Orchestration** | Kubernetes |
| **CI/CD** | GitHub Actions |
| **Testing** | Pytest, Coverage |
| **Code Quality** | Flake8, Black |
| **Monitoring** | Prometheus `/metrics` |

---

## 🏗️ Architecture

<img width="1440" height="1440" alt="Architecture" src="https://github.com/user-attachments/assets/e02be1e2-f3f7-4c98-87d9-040a4120fcce" />

---

## ⚡ Quick Start

### Option 1: Docker (Recommended)

```bash
# Clone repository
git clone https://github.com/emmanuelmassawe/credit-card-fraud-detection.git
cd credit-card-fraud-detection

# Build and run
docker compose up -d --build

# Access application
open http://localhost:8000
```

### Option 2: Local Python Environment

```bash
# Clone repository
git clone https://github.com/emmanuelmassawe/credit-card-fraud-detection.git
cd credit-card-fraud-detection

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Run FastAPI server
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

---

## 📦 Installation

### Prerequisites

- Python 3.10+
- Docker & Docker Compose
- Git
- Kubernetes (optional)

### Download Dataset & Configure Environment

```bash
# Download from Kaggle
kaggle datasets download -d mlg-ulb/creditcardfraud
unzip creditcardfraud.zip -d data/raw/

# Optional: configure MLflow / DagsHub environment variables
cp .env.example .env
```

### Run ML Pipeline

```bash
# Data preprocessing
python -m src.data_preprocessing

# Train model
python -m src.train

# Evaluate model
python -m src.evaluate
```

---

## 📖 Usage

### Web Interface

1. Access Frontend: `http://localhost:8000`
2. Quick Test: Click **Legitimate transaction** or **Fraudulent transaction**
3. Analyze: Click **Analyze Transaction**
4. View Results: See prediction label, fraud probability, and confidence score

### API Usage

#### Health Check

```bash
curl http://localhost:8000/health
```

#### Predict Fraud

```bash
curl -X POST "http://localhost:8000/predict" \
  -H "Content-Type: application/json" \
  -d '{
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
    "Amount": 0.0
  }'
```

---

## ☸️ Kubernetes Deployment

### Deploy to Minikube

```bash
# Start Minikube
minikube start --cpus=4 --memory=8192

# Build & load image
docker build -t fraud-detection-app:latest .
minikube image load fraud-detection-app:latest

# Deploy
kubectl apply -k k8s/

# Access service
minikube service fraud-detection-loadbalancer -n fraud-detection
```

### Deploy to Cloud (GKE/EKS/AKS)

```bash
# Build & push image to registry
docker build -t your-registry/fraud-detection:v1.0 .
docker push your-registry/fraud-detection:v1.0

# Update deployment image
kubectl set image deployment/fraud-detection-app \
  fraud-detection=your-registry/fraud-detection:v1.0 \
  -n fraud-detection

# Check rollout
kubectl rollout status deployment/fraud-detection-app -n fraud-detection
```

---

## 📚 API Documentation

### Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Frontend UI |
| `/health` | GET | Health check |
| `/api` | GET | API info |
| `/metrics` | GET | Prometheus metrics |
| `/predict` | POST | Single transaction fraud prediction |
| `/predict/batch` | POST | Batch fraud prediction (up to 1000 transactions) |
| `/docs` | GET | Swagger UI |
| `/redoc` | GET | ReDoc UI |

### Prediction Response Example

```json
{
  "prediction": 1,
  "prediction_label": "Fraud",
  "fraud_probability": 0.9992,
  "confidence": 99.92
}
```

---

## 🔄 MLOps Pipeline

### Data Pipeline (DVC)

```bash
# Run complete pipeline
dvc repro

# Run specific stage
dvc repro train

# Check metrics
dvc metrics show
```

### Experiment Tracking (MLflow)

```bash
# View experiments locally
mlflow ui
```

### Workflow Orchestration (Prefect)

```bash
# Run pipeline
python flows/pipeline_flow.py
```

---

## 📊 Monitoring

```bash
# Health endpoint
curl http://localhost:8000/health

# Prometheus metrics endpoint
curl http://localhost:8000/metrics

# Kubernetes metrics
kubectl top pods -n fraud-detection
kubectl get hpa -n fraud-detection -w
```

---

## 🧪 Development

### Project Structure

```text
credit-card-fraud-detection/
├── app/                        # FastAPI application
│   ├── main.py                 # Main API routes & Prometheus metrics
│   ├── schemas.py              # Pydantic v2 models & validation
│   └── model_service.py        # Model loading & prediction service
├── frontend/                   # Web interface
│   ├── index.html              # Main HTML
│   └── static/
│       ├── css/style.css       # Styles
│       └── js/app.js           # Client JavaScript
├── src/                        # ML pipeline
│   ├── data_ingestion.py       # Data loading & validation
│   ├── data_preprocessing.py   # Imputation, scaling & resampling
│   ├── feature_engineering.py  # Feature schema validation
│   ├── train.py                # Model training with MLflow
│   ├── evaluate.py             # Evaluation, plots & threshold analysis
│   └── utils.py                # Shared utilities
├── flows/                      # Prefect workflows
│   └── pipeline_flow.py        # End-to-end orchestration
├── tests/                      # Test suite
│   ├── conftest.py             # Fixtures
│   ├── test_api.py             # API tests
│   ├── test_model.py           # Model & ModelService tests
│   └── test_preprocessing.py   # Preprocessing & sampling tests
├── k8s/                        # Kubernetes manifests
├── .github/workflows/          # CI/CD pipelines
├── Dockerfile                  # Container config
├── docker-compose.yml          # Multi-container setup
├── dvc.yaml                    # DVC pipeline
├── params.yaml                 # Pipeline parameters
├── requirements.txt            # Python dependencies
└── README.md                   # Documentation
```

### Linting & Formatting

```bash
black --check --line-length 120 app/ src/ flows/ tests/
flake8 app/ src/ flows/ tests/
```

---

## 🧪 Testing

```bash
# Run all tests with coverage
pytest tests/ -v --cov=app --cov=src --cov-report=term-missing
```

---

## 📈 Model Performance

Measured on the held-out stratified test set (`reports/metrics.json`):

| Metric | Score |
|--------|-------|
| **Accuracy** | 99.73% |
| **Precision** | 37.66% |
| **Recall** | 88.78% |
| **F1-Score** | 52.89% |
| **ROC-AUC** | 97.73% |

> **Note:** Training with full SMOTE oversampling maximizes fraud recall (`88.78%`) at the default `0.5` probability threshold at the cost of lower precision (`37.66%`). You can tune `FRAUD_THRESHOLD` at inference time (or use `optimal_f1_threshold` computed in `src/evaluate.py`) to balance precision vs. recall for your business risk tolerance.

### Dataset Statistics

- **Total Transactions:** 284,807
- **Fraudulent:** 492 (0.17%)
- **Normal:** 284,315 (99.83%)
- **Features:** 30 (`Time`, `V1`–`V28`, `Amount`)

---

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Run tests and linters (`pytest`, `flake8`, `black --check`)
4. Commit your changes and open a Pull Request

---

## 📝 License

This project is licensed under the MIT License.

---

## 👤 Author

**Emmanuel Massawe**

- GitHub: [@emmanuelmassawe](https://github.com/emmanuelmassawe)
- DagsHub: [@emmanuelmassawe200](https://dagshub.com/emmanuelmassawe200)
