#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${KIND_CLUSTER_NAME:-fraud-detection}"
NAMESPACE="${NAMESPACE:-fraud-detection}"
# Pinned on purpose: `https://strimzi.io/install/latest` now serves Strimzi 1.3.x,
# which dropped the `kafka.strimzi.io/v1beta2` API and Kafka 3.x support used by
# k8s/base/kafka-strimzi.yaml. 0.45.2 still ships v1beta2 + Kafka 3.8.0 and is
# supported on the Kubernetes 1.29 node image that CI creates.
STRIMZI_VERSION="${STRIMZI_VERSION:-0.45.2}"
STRIMZI_MANIFEST="${STRIMZI_MANIFEST:-/tmp/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml}"

log() { printf '==> %s\n' "$*"; }

diag() {
  local rc=$?
  echo "---- diagnostics (exit ${rc}) ----" >&2
  kubectl -n "${NAMESPACE}" get pods -o wide || true
  kubectl -n "${NAMESPACE}" get events --sort-by=.lastTimestamp | tail -n 40 || true
  kubectl -n "${NAMESPACE}" get kafka,kafkanodepool,kafkatopic || true
  for wl in deployment/fraud-detection-app deployment/stream-processor statefulset/redis; do
    kubectl -n "${NAMESPACE}" describe "${wl}" | tail -n 40 || true
  done
  exit "${rc}"
}

cmd_kind_up() {
  if kind get clusters | grep -qx "${CLUSTER_NAME}"; then
    echo "kind cluster '${CLUSTER_NAME}' already exists."
  else
    echo "Creating kind cluster '${CLUSTER_NAME}'..."
    kind create cluster --config kind/cluster.yaml
  fi

  log "Installing Strimzi Kafka operator (${STRIMZI_VERSION}) in namespace '${NAMESPACE}'..."
  kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
  # The published operator manifest hard-codes `namespace: myproject` in its
  # ClusterRoleBinding subjects, so rewrite it to the target namespace (this is
  # exactly what the `?namespace=` query parameter on strimzi.io does).
  curl -fsSL --retry 3 --retry-delay 2 -o "${STRIMZI_MANIFEST}" \
    "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml"
  sed "s/namespace: myproject/namespace: ${NAMESPACE}/g" "${STRIMZI_MANIFEST}" > "${STRIMZI_MANIFEST}.tmp"
  mv "${STRIMZI_MANIFEST}.tmp" "${STRIMZI_MANIFEST}"

  kubectl apply -n "${NAMESPACE}" -f "${STRIMZI_MANIFEST}"
  kubectl wait --for=condition=Established --timeout=180s \
    crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io crd/kafkatopics.kafka.strimzi.io
  kubectl wait --for=condition=available --timeout=240s deployment/strimzi-cluster-operator -n "${NAMESPACE}"
}

cmd_deploy() {
  log "Building local container images..."
  docker build -t fraud-detection-app:latest .
  docker build -t fraud-stream-processor:latest -f services/stream_processor/Dockerfile .
  docker build -t fraud-evidently-job:latest -f services/evidently_job/Dockerfile .

  if command -v kind >/dev/null 2>&1 && kind get clusters | grep -qx "${CLUSTER_NAME}"; then
    log "Loading images into kind cluster '${CLUSTER_NAME}'..."
    kind load docker-image fraud-detection-app:latest --name "${CLUSTER_NAME}"
    kind load docker-image fraud-stream-processor:latest --name "${CLUSTER_NAME}"
    kind load docker-image fraud-evidently-job:latest --name "${CLUSTER_NAME}"
  fi

  # Render the overlay before applying so Kustomize errors fail fast and clearly.
  log "Validating Kustomize render (k8s/overlays/kind)..."
  kubectl kustomize k8s/overlays/kind > /tmp/fraud-kind-rendered.yaml
  grep -q 'nodePort: 30080' /tmp/fraud-kind-rendered.yaml

  log "Applying Kustomize manifests (k8s/overlays/kind)..."
  kubectl apply -k k8s/overlays/kind

  log "Syncing observability ConfigMaps from observability/..."
  # The Compose config targets Compose DNS names (api:8000); the kind overlay
  # needs the Kubernetes Service names (fraud-detection-service:8000).
  kubectl -n "${NAMESPACE}" create configmap prometheus-config \
    --from-file=prometheus.yml=observability/prometheus/prometheus.kind.yml \
    --from-file=alert_rules.yml=observability/prometheus/alert_rules.yml \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "${NAMESPACE}" create configmap alertmanager-config \
    --from-file=observability/alertmanager/alertmanager.yml \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "${NAMESPACE}" create configmap grafana-dashboards \
    --from-file=observability/grafana/dashboards/ \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "${NAMESPACE}" create configmap grafana-provisioning-datasources \
    --from-file=observability/grafana/provisioning/datasources/ \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "${NAMESPACE}" create configmap grafana-provisioning-dashboards \
    --from-file=observability/grafana/provisioning/dashboards/ \
    --dry-run=client -o yaml | kubectl apply -f -

  log "Waiting for core workloads..."
  kubectl -n "${NAMESPACE}" rollout status statefulset/redis --timeout=120s
  if ! kubectl -n "${NAMESPACE}" wait kafka/fraud-kafka --for=condition=Ready --timeout=420s; then
    echo "Kafka cluster did not become Ready; dumping operator logs:" >&2
    kubectl -n "${NAMESPACE}" logs deployment/strimzi-cluster-operator --tail=80 >&2 || true
    kubectl -n "${NAMESPACE}" describe kafka/fraud-kafka | tail -n 40 >&2 || true
    return 1
  fi
  kubectl -n "${NAMESPACE}" rollout status deployment/fraud-detection-app --timeout=300s
  kubectl -n "${NAMESPACE}" rollout status deployment/stream-processor --timeout=300s
}

cmd_smoke_test() {
  log "Running Kubernetes smoke test against API and stream-processor..."
  kubectl -n "${NAMESPACE}" get pods -o wide

  kubectl -n "${NAMESPACE}" port-forward svc/fraud-detection-service 18000:8000 >/tmp/pf-api.log 2>&1 &
  PF_API_PID=$!
  kubectl -n "${NAMESPACE}" port-forward svc/stream-processor 18080:8080 >/tmp/pf-processor.log 2>&1 &
  PF_PROC_PID=$!
  trap 'kill ${PF_API_PID} ${PF_PROC_PID} >/dev/null 2>&1 || true' EXIT
  sleep 5

  # `-E` + optional whitespace: FastAPI emits compact JSON, while the
  # stream-processor health server uses json.dumps() (which inserts a space).
  curl -sf --retry 10 --retry-delay 2 --retry-connrefused http://127.0.0.1:18000/health \
    | grep -Eq '"status": *"healthy"'
  curl -sf --retry 10 --retry-delay 2 --retry-connrefused http://127.0.0.1:18000/ready \
    | grep -Eq '"status": *"ready"'
  curl -sf -X POST http://127.0.0.1:18000/predict \
    -H "Content-Type: application/json" \
    -d '{"Time":0,"V1":-1.35,"V2":-0.07,"V3":2.53,"V4":1.37,"V5":-0.33,"V6":0.46,"V7":0.23,"V8":0.09,"V9":0.36,"V10":0.09,"V11":-0.55,"V12":-0.61,"V13":-0.99,"V14":-0.31,"V15":1.46,"V16":-0.47,"V17":0.20,"V18":0.02,"V19":0.40,"V20":0.25,"V21":-0.01,"V22":0.27,"V23":-0.11,"V24":0.06,"V25":0.12,"V26":-0.18,"V27":0.13,"V28":-0.02,"Amount":149.62}' \
    | grep -q '"prediction"'
  curl -sf --retry 10 --retry-delay 2 --retry-connrefused http://127.0.0.1:18080/readyz \
    | grep -Eq '"status": *"ready"'

  log "Smoke test passed!"
}

cmd_kind_down() {
  echo "Deleting kind cluster '${CLUSTER_NAME}'..."
  kind delete cluster --name "${CLUSTER_NAME}"
}

SUBCOMMAND="${1:-deploy}"
case "${SUBCOMMAND}" in
  kind-up) cmd_kind_up ;;
  deploy)
    trap diag ERR
    cmd_deploy
    ;;
  smoke-test)
    trap diag ERR
    cmd_smoke_test
    ;;
  kind-down) cmd_kind_down ;;
  *)
    echo "Usage: $0 {kind-up|deploy|smoke-test|kind-down}"
    exit 1
    ;;
esac
