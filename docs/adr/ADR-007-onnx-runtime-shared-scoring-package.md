# ADR-007: ONNX Runtime and the Shared `fraud_scoring` Package

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Today `app/model_service.py` executes `pickle`-loaded `StandardScaler` + `XGBClassifier` over a per-request `pandas.DataFrame`, which creates pandas allocation overhead, Python pickle version sensitivity (`InconsistentVersionWarning`), and code duplication risk once a second scoring service (`stream-processor`) is introduced.

## Decision
1. Create a single shared Python package **`fraud_scoring`** used identically by both `stream-processor` and `app/` (`ModelService`).
2. Export trained XGBoost pipelines (scaler + classifier or preprocessed float32 tensor + XGBoost ONNX graph) to **`models/model.onnx`** using `onnxmltools` / `skl2onnx` and execute inference via **`onnxruntime.InferenceSession`**.
3. Warm up the ONNX session at process startup and pass contiguous **`numpy.ndarray` (`dtype=np.float32`)** with fixed column ordering in the hot path — zero `pandas.DataFrame` allocations per transaction.
4. Enforce an automated **ONNX parity gate** (`max_abs_diff <= 1e-5` and 100% decision match at production threshold vs native XGBoost) during `dvc repro` and CI.

## Alternatives Considered
1. **Native `xgboost` Python `DMatrix`/`inplace_predict` separately in API and stream processor:** Still risks scoring divergence between services unless wrapped in a shared library, and lacks standardized cross-runtime graph packaging.
2. **BentoML / Triton Inference Server:** Excluded by the owner's locked architecture decisions.

## Consequences
- **Positive:** One scoring code path guarantees identical predictions between Kafka streaming and REST API; eliminates per-event pandas overhead and pickle version warnings.
- **Negative / Trade-offs:** Adds `onnxruntime`, `onnxmltools`, and `skl2onnx` to build/training dependencies and requires verifying ONNX parity on every model retrain.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
