"""Validation tests for Prometheus, Alertmanager, Grafana provisioning, and alert webhook."""

import json
from pathlib import Path

from fastapi.testclient import TestClient
import yaml

import app.main as main_mod


def test_prometheus_and_alertmanager_configs_valid():
    prom_cfg = yaml.safe_load(Path("observability/prometheus/prometheus.yml").read_text())
    jobs = {j["job_name"] for j in prom_cfg["scrape_configs"]}
    assert {"prometheus", "fraud-api", "stream-processor", "evidently-job"}.issubset(jobs)

    rules_cfg = yaml.safe_load(Path("observability/prometheus/alert_rules.yml").read_text())
    rules = rules_cfg["groups"][0]["rules"]
    alert_names = {r["alert"] for r in rules}
    expected_alerts = {
        "FraudScoringLatencyP99High",
        "FraudConsumerLagHigh",
        "FraudDegradedDecisionsSustained",
        "FraudDLQRateHigh",
        "FraudRateAnomaly",
        "FraudDataDriftDetected",
        "FraudServiceDown",
    }
    assert expected_alerts == alert_names
    for rule in rules:
        assert rule.get("expr")
        assert rule.get("for")
        assert "severity" in rule.get("labels", {})
        assert "runbook" in rule.get("annotations", {})

    am_cfg = yaml.safe_load(Path("observability/alertmanager/alertmanager.yml").read_text())
    assert am_cfg["route"]["receiver"] == "local-webhook-logger"


def test_grafana_provisioning_and_five_dashboards():
    ds = yaml.safe_load(Path("observability/grafana/provisioning/datasources/prometheus.yml").read_text())
    assert ds["datasources"][0]["uid"] == "prometheus"

    prov = yaml.safe_load(Path("observability/grafana/provisioning/dashboards/dashboards.yml").read_text())
    assert prov["providers"][0]["options"]["path"] == "/var/lib/grafana/dashboards"

    dashboards_dir = Path("observability/grafana/dashboards")
    expected_files = [
        "01-overview.json",
        "02-latency.json",
        "03-kafka-lag.json",
        "04-reliability.json",
        "05-model-drift.json",
    ]
    for fname in expected_files:
        data = json.loads((dashboards_dir / fname).read_text())
        assert len(data["panels"]) >= 3
        for panel in data["panels"]:
            assert panel["datasource"]["uid"] == "prometheus"
            assert len(panel["targets"]) >= 1

    latency_dash = json.loads((dashboards_dir / "02-latency.json").read_text())
    steps = latency_dash["panels"][0]["fieldConfig"]["defaults"]["thresholds"]["steps"]
    assert any(step.get("value") == 0.05 for step in steps)


def test_alertmanager_webhook_endpoint():
    with TestClient(main_mod.app) as client:
        res = client.post(
            "/alerts/webhook",
            json={"status": "firing", "alerts": [{"labels": {"alertname": "FraudDataDriftDetected"}}]},
        )
        assert res.status_code == 200
        assert res.json() == {"status": "received", "alerts_count": 1}
