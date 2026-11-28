"""Validation tests for Kubernetes manifests, CI/CD workflows, and load testing."""

import json
from pathlib import Path
import subprocess

import yaml

from loadgen.kafka_load import run_in_memory_stream_benchmark


def _load_all_yaml_docs(path: Path):
    return [doc for doc in yaml.safe_load_all(path.read_text()) if doc is not None]


def test_k8s_manifests_valid_and_hardened():
    base_dir = Path("k8s/base")
    overlay_dir = Path("k8s/overlays/kind")
    assert base_dir.exists()
    assert overlay_dir.exists()

    docs = []
    for yml in sorted(base_dir.glob("*.yaml")):
        docs.extend(_load_all_yaml_docs(yml))
    for yml in sorted(overlay_dir.glob("*.yaml")):
        docs.extend(_load_all_yaml_docs(yml))
    docs.extend(_load_all_yaml_docs(Path("k8s/kustomization.yaml")))
    docs.extend(_load_all_yaml_docs(Path("kind/cluster.yaml")))

    kinds = {d.get("kind") for d in docs}
    assert {"Namespace", "ConfigMap", "Secret", "Deployment", "StatefulSet", "CronJob", "Job"}.issubset(kinds)
    assert {"NetworkPolicy", "PodDisruptionBudget", "HorizontalPodAutoscaler", "Kafka", "KafkaTopic"}.issubset(kinds)

    topics = {d["metadata"]["name"] for d in docs if d.get("kind") == "KafkaTopic"}
    assert topics == {"transactions.raw", "transactions.decisions", "transactions.labels", "transactions.dlq"}

    # Verify securityContext hardening on Deployments and StatefulSets
    workloads = [d for d in docs if d.get("kind") in ("Deployment", "StatefulSet") and "template" in d.get("spec", {})]
    assert len(workloads) >= 6
    for wl in workloads:
        pod_spec = wl["spec"]["template"]["spec"]
        assert pod_spec["securityContext"]["runAsNonRoot"] is True
        for container in pod_spec["containers"]:
            sc = container["securityContext"]
            assert sc["allowPrivilegeEscalation"] is False
            assert "ALL" in sc["capabilities"]["drop"]

    # Ensure template secret contains placeholders only
    secret_doc = next(d for d in docs if d.get("kind") == "Secret")
    for val in secret_doc["stringData"].values():
        assert "ghp_" not in val and "dapi" not in val


def test_workflows_precommit_and_deploy_script():
    res = subprocess.run(["bash", "-n", "deploy.sh"], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr

    precommit = yaml.safe_load(Path(".pre-commit-config.yaml").read_text())
    assert len(precommit["repos"]) >= 3

    ci = yaml.safe_load(Path(".github/workflows/ci-cd.yml").read_text())
    assert "compose-integration" in ci["jobs"]

    pub = yaml.safe_load(Path(".github/workflows/docker-publish.yml").read_text())
    steps = pub["jobs"]["build-scan-and-push"]["steps"]
    assert any("trivy" in s.get("uses", "") for s in steps)

    kind_wf = yaml.safe_load(Path(".github/workflows/kind-smoke.yml").read_text())
    assert "kind-smoke" in kind_wf["jobs"]


def test_loadgen_kafka_in_memory_and_reports():
    res = run_in_memory_stream_benchmark(num_events=64, batch_size=16, zipf_alpha=1.2)
    assert res["events"] == 64
    assert res["throughput_eps"] > 0
    assert res["per_event_p99_ms"] < 50.0

    summary_path = Path("reports/load/all_profiles_summary.json")
    assert summary_path.exists()
    summary = json.loads(summary_path.read_text())
    assert set(summary.keys()) == {"baseline", "ramp", "spike", "soak"}
    for profile, data in summary.items():
        assert data["rest_locust"]["failures"] == 0
        assert data["rest_locust"]["p99_ms"] < 50.0, f"{profile} REST p99 exceeded 50ms"
        assert data["stream_processor"]["per_event_p99_ms"] < 50.0
