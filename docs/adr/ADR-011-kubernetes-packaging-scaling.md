# ADR-011: Kubernetes Packaging (Strimzi, Prometheus, Scaling)

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
The repository currently contains single-environment `k8s/` manifests without Kafka, Redis, stream processor, observability, network isolation, or multi-environment overlays, and needs to deploy reproducibly to a local `kind` cluster as well as support future production hardening.

## Decision
1. Restructure `k8s/` into **`k8s/base/`** and **`k8s/overlays/kind/`** using Kustomize.
2. Deploy Kafka via the **Strimzi Kafka Operator** (`Kafka` KRaft single-node CR for `kind` + `KafkaTopic` CRs for `transactions.raw`, `decisions`, `labels`, `dlq`).
3. Deploy Redis as a **StatefulSet** with a persistent volume and password secret, plus Kubernetes `Job` (`feast-init`) and `CronJob` (`evidently-job`).
4. Deploy **Prometheus, Alertmanager, and Grafana** via plain Kustomize manifests (avoiding heavy Helm operator CRDs on `kind` to stay within local RAM limits and keep `kubectl apply -k` self-contained).
5. Scale `api` and `stream-processor` with **HPA** (CPU/memory, capped at 6 replicas for `stream-processor` matching topic partitions), and document **KEDA** `ScaledObject` (Kafka consumer-lag scaling) as the recommended production upgrade.
6. Enforce **Pod Security** (non-root, dropped capabilities, `readOnlyRootFilesystem` where writable `/tmp` is mounted via `emptyDir`), **NetworkPolicies** per service, and **PodDisruptionBudgets**.

## Alternatives Considered
1. **kube-prometheus-stack Helm chart:** Rich CRDs, but consumes >1.5 GB extra RAM and requires Helm + CRD lifecycle management alongside Kustomize.
2. **Raw Kafka Deployment without Strimzi:** Harder to declare topics declaratively or scale cleanly to multi-broker KRaft clusters.

## Consequences
- **Positive:** Single `deploy.sh` workflow (`kind-up`, `deploy`, `smoke-test`, `kind-down`), clean `kustomize` diffs between local `kind` and production overlays, strong workload hardening.
- **Negative / Trade-offs:** Strimzi operator adds ~30–60s startup time during `kind-up` / `deploy`.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
