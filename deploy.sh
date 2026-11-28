#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${KIND_CLUSTER_NAME:-fraud-detection}"
NAMESPACE="fraud-detection"
STRIMZI_VERSION="${STRIMZI_VERSION:-0.43.0}"

cmd_kind_up() {
  if kind get clusters | grep -qx "${CLUSTER_NAME}"; then
    echo "kind cluster '${CLUSTER_NAME}' already exists."
  else
    echo "Creating kind cluster '${CLUSTER_NAME}'..."
    kind create cluster --config kind/cluster.yaml
  fi

  echo "Installing Strimzi Kafka operator (${STRIMZI_VERSION})..."
  kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
  kubectl apply -n "${NAMESPACE}" -f "https://strimzi.io/install/latest?namespace=${NAMESPACE}"
  kubectl wait --for=condition=available --timeout=180s deployment/strimzi-cluster-operator -n "${NAMESPACE}"
}

cmd_deploy() {
  echo "Building local container images..."
  docker build -t fraud-detection-app:latest .
  docker build -t fraud-stream-processor:latest -f services/stream_processor/Dockerfile .
  docker build -t fraud-evidently-job:latest -f services/evidently_job/Dockerfile .

  if command -v kind >/dev/null 2>&1 && kind get clusters | grep -qx "${CLUSTER_NAME}"; then
    echo "Loading images into kind cluster '${CLUSTER_NAME}'..."
    kind load docker-image fraud-detection-app:latest --name "${CLUSTER_NAME}"
    kind load docker-image fraud-stream-processor:latest --name "${CLUSTER_NAME}"
    kind load docker-image fraud-evidently-job:latest --name "${CLUSTER_NAME}"
  fi

  echo "Applying Kustomize manifests (k8s/overlays/kind)..."
  kubectl apply -k k8s/overlays/kind

  echo "Syncing observability ConfigMaps from observability/..."
  kubectl -n "${NAMESPACE}" create configmap prometheus-config \
    --from-file=observability/prometheus/prometheus.yml \
    --from-file=observability/prometheus/alert_rules.yml \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "${NAMESPACE}" create configmap alertmanager-config \
    --from-file=observability/alertmanager/alertmanager.yml \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "${NAMESPACE}" create configmap grafana-dashboards \
    --from-file=observability/grafana/dashboards/ \
    --dry-run=client -o yaml | kubectl apply -f -

  echo "Waiting for core workloads..."
  kubectl -n "${NAMESPACE}" rollout status statefulset/redis --timeout=120s
  kubectl -n "${NAMESPACE}" wait kafka/fraud-kafka --for=condition=Ready --timeout=300s || true
  kubectl -n "${NAMESPACE}" rollout status deployment/fraud-detection-app --timeout=180s
  kubectl -n "${NAMESPACE}" rollout status deployment/stream-processor --timeout=180s
}

cmd_smoke_test() {
  echo "Running Kubernetes smoke test against API and stream-processor..."
  kubectl -n "${NAMESPACE}" get pods
  kubectl -n "${NAMESPACE}" port-forward svc/fraud-detection-service 18000:8000 >/tmp/pf-api.log 2>&1 &
  PF_PID=$!
  trap 'kill ${PF_PID} >/dev/null 2>&1 || true' EXIT
  sleep 3

  curl -sf http://127.0.0.1:18000/health | grep -q '"status":"healthy"'
  curl -sf http://127.0.0.1:18000/ready | grep -q '"status":"ready"'
  curl -sf -X POST http://127.0.0.1:18000/predict \
    -H "Content-Type: application/json" \
    -d '{"Time":0,"V1":-1.35,"V2":-0.07,"V3":2.53,"V4":1.37,"V5":-0.33,"V6":0.46,"V7":0.23,"V8":0.09,"V9":0.36,"V10":0.09,"V11":-0.55,"V12":-0.61,"V13":-0.99,"V14":-0.31,"V15":1.46,"V16":-0.47,"V17":0.20,"V18":0.02,"V19":0.40,"V20":0.25,"V21":-0.01,"V22":0.27,"V23":-0.11,"V24":0.06,"V25":0.12,"V26":-0.18,"V27":0.13,"V28":-0.02,"Amount":149.62}' \
    | grep -q '"prediction"'

  echo "Smoke test passed!"
}

cmd_kind_down() {
  echo "Deleting kind cluster '${CLUSTER_NAME}'..."
  kind delete cluster --name "${CLUSTER_NAME}"
}

SUBCOMMAND="${1:-deploy}"
case "${SUBCOMMAND}" in
  kind-up) cmd_kind_up ;;
  deploy) cmd_deploy ;;
  smoke-test) cmd_smoke_test ;;
  kind-down) cmd_kind_down ;;
  *)
    echo "Usage: $0 {kind-up|deploy|smoke-test|kind-down}"
    exit 1
    ;;
esac
