# Runbook: Data Drift (`FraudDataDriftDetected`), Fraud Rate Anomaly (`FraudRateAnomaly`) & Model Rollback

**Alerts:** `FraudDataDriftDetected`, `FraudRateAnomaly`

## 1. Triage
1. Open Grafana **05 - Model Performance & Evidently Drift** to inspect `fraud_drift_share`, `fraud_drifted_features_count`, and windowed `fraud_window_precision` / `fraud_window_recall`.
2. Inspect the latest Evidently HTML report (`reports/drift/latest_drift_report.html` or `drift-reports` volume) and `reports/drift/latest_drift_summary.json` to identify which features drifted (`V1..V28`, `Amount`, or streaming velocity features).
3. Determine whether the shift is a legitimate attack campaign (`demo_burst` / velocity spike) or upstream feature pipeline drift.

## 2. Model Rollback Procedure (Zero-Downtime)
If a newly promoted model (`champion`) shows degraded precision/recall or unexpected score calibration:
1. In MLflow Model Registry (`credit-card-fraud-xgboost-streaming`), move the `champion` alias back to the previous verified model version (keeping `candidate` separate).
2. Re-export and verify ONNX parity (`python -m src.export_onnx --mode streaming`) on the previous version, or restore the previous versioned `models/model.onnx` artifact from DVC (`dvc checkout` / artifact store).
3. Perform a rolling restart of `stream-processor` and `api` (`kubectl rollout undo` / `docker compose up -d --no-deps`). Readiness probes ensure old replicas keep serving until the rolled-back ONNX model passes startup warmup.

## 3. Retraining Follow-up
Once drift reflects a sustained distribution shift, trigger the 6-stage pipeline (`dvc repro` or `flows/pipeline_flow.py`), verify `reports/onnx_parity.json` (`<= 1e-5`), and validate PR-AUC on the temporal test split before promoting to `champion`.
