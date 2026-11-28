# Security, Privacy & Production Readiness Gaps (`docs/12-security.md`)

**Purpose:** Document threat considerations, surrogate entity tokenization, secrets management, container/Kubernetes hardening, and honest gaps required before real production card processing.  
**Audience:** Security engineers, reviewers, and platform architects.

---

## 1. Data Privacy & Card Tokenization Boundary

- **No Real Cardholder Data (PAN/PCI-DSS):** The dataset (`data/raw/creditcard.csv`) contains anonymized PCA components (`V1`–`V28`). `card_id` (`^card_[a-zA-Z0-9_-]+$`) and `merchant_id` (`^merch_[a-zA-Z0-9_-]+$`) are **simulated surrogate identifiers** assigned deterministically in `src/stream/simulate_entities.py`.
- **Input Pattern Enforcement:** Both FastAPI (`app/schemas.py`) and the Kafka JSON Schema (`docs/schemas/transaction_raw.schema.json`) reject arbitrary unprefixed identifiers (such as raw 16-digit PANs).
- **Production Requirement:** Real payment systems must run tokenization in an isolated PCI-DSS Cardholder Data Environment (vaulted format-preserving or HMAC-SHA256 keyed tokenization) upstream of Kafka so raw PANs never touch Kafka topics, Redis keys, feature logs, or Prometheus labels.

---

## 2. Secrets Handling

- **Zero Committed Secrets:** `.gitignore` excludes `.env`, `mlflow.db*`, and local data artifacts. `.env.example` and `k8s/base/secret.yaml` contain non-functional placeholders only.
- **Pre-commit Guard:** `.pre-commit-config.yaml` includes `detect-private-key`.
- **Git History Audit:** Repository history scanned across all commits for common secret tokens (`AKIA`, `ghp_`, `glpat-`, `dapi`, `xoxb-`, private key headers) with zero matches.
- **Production Requirement:** Replace template `Secret` manifests with Sealed Secrets, External Secrets Operator (AWS Secrets Manager / HashiCorp Vault), and automatic credential rotation.

---

## 3. Container & Kubernetes Hardening

- **Non-Root Containers:** Every Dockerfile (`Dockerfile`, `services/stream_processor/Dockerfile`, `services/simulator/Dockerfile`, `services/evidently_job/Dockerfile`, `loadgen/Dockerfile`) runs as unprivileged user `appuser`.
- **Kubernetes `securityContext`:** All workloads under `k8s/base/` enforce:
  - `runAsNonRoot: true`
  - `allowPrivilegeEscalation: false`
  - `capabilities.drop: ["ALL"]`
  - `readOnlyRootFilesystem: true` (mounting `emptyDir` strictly for `/tmp` and runtime logs)
- **Network Isolation:** `k8s/base/network-policies.yaml` defines `NetworkPolicy` rules restricting ingress to `redis` (only `api`, `stream-processor`, `feast-init`), `stream-processor` (only `prometheus`), `kafka` (only `stream-processor`, `evidently-job`, Strimzi), and `prometheus` (only `grafana`).
- **API Input Limits:** Finite float checks reject `NaN`/`Inf`; `POST /predict/batch` caps payloads at `1,000` transactions.
- **Supply-Chain Scanning:** `.github/workflows/docker-publish.yml` runs `aquasecurity/trivy-action` (`CRITICAL,HIGH`) on built container images before release.

---

## 4. Honest Gaps to Real Production

1. **Kafka Security & High Availability:** Local Compose/kind uses plaintext listeners (`PLAINTEXT`) and a 1-broker Kafka cluster (`RF=1`). Production requires 3+ brokers across availability zones, `RF=3`, `min.insync.replicas=2`, TLS encryption in transit, and SASL/SCRAM or mTLS authentication + ACLs.
2. **Redis High Availability:** Local Redis runs as a single StatefulSet replica (`appendonly yes`). Production requires Redis Cluster or managed HA replication with TLS and automated failover.
3. **Authentication & Authorization:** FastAPI endpoints (`/predict`, `/metrics`, `/alerts/webhook`) do not enforce API keys, OAuth2/JWT, or rate limiting; production requires an API Gateway / mTLS mesh.
4. **Compliance & Audit Logging:** Production requires immutable WORM audit logs for decisions, model promotions, and access events.

---

*Last verified against Phase 6 (`k8s/base/`, `app/schemas.py`, `.github/workflows/docker-publish.yml`).*
