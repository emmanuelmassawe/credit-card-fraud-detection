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


def _kustomize_docs(path: Path):
    return _load_all_yaml_docs(path)


def test_kind_overlay_patches_are_single_document_and_targeted():
    """Regression guard for the `unable to parse SM or JSON patch` CI failure.

    Kustomize requires every entry under `patches:` to resolve to exactly ONE
    patch document. A single file holding several YAML documents (the old
    kind-patches.yaml) makes `kubectl apply -k k8s/overlays/kind` fail, which is
    what broke the nightly Kubernetes (kind) smoke test.
    """
    overlay = yaml.safe_load(Path("k8s/overlays/kind/kustomization.yaml").read_text())
    patches = overlay.get("patches", [])
    assert patches, "kind overlay must override replicas/NodePort for a single node"

    # No multi-document patch files may be referenced.
    patch_files = [p["path"] for p in patches if "path" in p]
    assert patch_files == [], f"inline patches only, found files: {patch_files}"

    base_docs = []
    for yml in sorted(Path("k8s/base").glob("*.yaml")):
        if yml.name == "kustomization.yaml":
            continue  # kustomize config, not a cluster resource
        base_docs.extend(_kustomize_docs(yml))
    base_index = {(d["kind"], d["metadata"]["name"]) for d in base_docs}

    for entry in patches:
        assert "target" in entry and "name" in entry["target"], entry
        assert "kind" in entry["target"], f"patch target must be kind-qualified: {entry['target']}"

        raw = entry["patch"]
        assert "---" not in raw, f"patch for {entry['target']['name']} contains more than one document"
        ops = yaml.safe_load(raw)
        assert isinstance(ops, list) and ops, f"patch must be a JSON6902 op list: {raw[:60]}"
        for op in ops:
            assert op["op"] in {"add", "replace", "remove"}, op
            assert op["path"].startswith("/"), op

        key = (entry["target"]["kind"], entry["target"]["name"])
        assert key in base_index, f"patch target {key} does not exist in k8s/base"

    replicas = {
        e["target"]["name"]: next(
            (op["value"] for op in yaml.safe_load(e["patch"]) if op["path"] == "/spec/replicas"), None
        )
        for e in patches
    }
    assert replicas["fraud-detection-app"] == 1
    assert replicas["stream-processor"] == 1


def test_kind_overlay_configmaps_are_provisioned_for_workloads():
    """Prometheus/Grafana/Alertmanager must mount their config, else they crash-loop."""
    docs = _kustomize_docs(Path("k8s/base/observability-stack.yaml"))
    workloads = {d["metadata"]["name"]: d for d in docs if d.get("kind") == "Deployment"}

    expected = {
        "prometheus": ("prometheus-config", "/etc/prometheus"),
        "alertmanager": ("alertmanager-config", "/etc/alertmanager"),
    }
    for name, (cm_name, mount_path) in expected.items():
        spec = workloads[name]["spec"]["template"]["spec"]
        pod_volumes = {v["name"]: v for v in spec["volumes"]}
        assert any(v.get("configMap", {}).get("name") == cm_name for v in pod_volumes.values()), name
        mounts = [m for c in spec["containers"] for m in c.get("volumeMounts", [])]
        assert any(m["mountPath"] == mount_path for m in mounts), name

    grafana_spec = workloads["grafana"]["spec"]["template"]["spec"]
    grafana_volumes = {v["name"]: v.get("configMap", {}).get("name") for v in grafana_spec["volumes"]}
    assert "grafana-dashboards" in grafana_volumes.values()
    assert "grafana-provisioning-datasources" in grafana_volumes.values()

    # The kind variant of the Prometheus config must scrape in-cluster Service names.
    kind_prom = Path("observability/prometheus/prometheus.kind.yml").read_text()
    assert "fraud-detection-service:8000" in kind_prom
    assert "stream-processor:8080" in kind_prom
    assert "api:8000" not in kind_prom, "Compose DNS names do not resolve inside kind"


def test_deploy_smoke_test_greps_are_whitespace_tolerant():
    """Regression guard for the kind smoke-test failure.

    FastAPI emits compact JSON ({"status":"ready"}) while the stream-processor
    health server uses json.dumps(), which emits {"status": "ready"} with a
    space. A literal grep for '"status":"ready"' therefore fails against the
    stream-processor even though /readyz returned 200.
    """
    script = Path("deploy.sh").read_text()
    assert '"status":"healthy"' not in script
    assert '"status":"ready"' not in script
    assert script.count("grep -Eq") == 3
    # The stream-processor probe must be covered by the smoke test.
    assert "/readyz" in script


def test_stream_processor_liveness_waits_for_startup():
    """A slow ONNX/Redis startup must not trigger the liveness probe."""
    docs = _kustomize_docs(Path("k8s/base/stream-processor.yaml"))
    deployment = next(d for d in docs if d.get("kind") == "Deployment")
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    assert "startupProbe" in container, "stream-processor needs a startupProbe (slow cold start)"
    assert container["startupProbe"]["httpGet"]["path"] == "/healthz"
    assert container["startupProbe"]["failureThreshold"] >= 12
    # Liveness must not carry its own initialDelaySeconds any more.
    assert "initialDelaySeconds" not in container["livenessProbe"]
