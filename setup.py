from setuptools import find_packages, setup

setup(
    name="credit-card-fraud-detection",
    version="1.0.0",
    author="Emmanuel Massawe",
    description="Real-time credit card fraud detection system with XGBoost, SMOTE, and MLOps",
    packages=find_packages(exclude=["tests", "tests.*"]),
    python_requires=">=3.10",
    install_requires=[
        "pandas>=2.0.0",
        "numpy>=1.24.0",
        "scikit-learn>=1.3.0",
        "imbalanced-learn>=0.11.0",
        "xgboost>=2.0.0",
        "fastapi>=0.110.0",
        "uvicorn[standard]>=0.27.0",
        "pydantic>=2.5.0",
        "PyYAML>=6.0",
    ],
)
