# ADR-009: Time-Based Split and Train/Serve Parity

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
The legacy `src/data_preprocessing.py` used a random stratified `train_test_split`, which is invalid once stateful temporal features (`card_txn_count_1h`, `card_amount_zscore`, etc.) are included because future transactions would leak into earlier cards' histories. Furthermore, separate feature code for offline training vs online streaming is the #1 source of silent production skew.

## Decision
1. **Time-based split for the feature-enabled model:** Sort chronologically by `event_time` and split `70%` Train / `15%` Validation / `15%` Test (retaining strict pre-split imputation, scaling, and training-only resampling). Keep the legacy 30-feature stateless model as a baseline and degraded fallback.
2. **Single shared feature calculator:** Implement stateful rolling-window and Welford statistics once in `fraud_scoring` and invoke that exact logic for both offline Parquet backfill (`build_features`) and online `stream-processor` state updates.
3. **Point-in-time joins & parity test:** Exclude the current row from its own window/running stats (`event_time < t`), and enforce `tests/test_feature_parity.py` (replaying events through the real stream processor and asserting online == offline within `1e-5`).

## Alternatives Considered
1. **Random split on pre-computed feature Parquet:** Leaks future card velocity statistics into past training samples.
2. **Separate SQL/Pandas offline code and Python online code:** Prone to subtle window-boundary and cold-start drift.

## Consequences
- **Positive:** Eliminates temporal leakage and guarantees exact mathematical parity between offline training tables and live Redis features.
- **Negative / Trade-offs:** Chronological splitting yields slightly fewer fraud examples in each slice depending on temporal fraud clustering; documented honestly in evaluation comparisons.

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
