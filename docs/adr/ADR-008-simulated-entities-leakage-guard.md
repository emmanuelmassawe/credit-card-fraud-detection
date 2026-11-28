# ADR-008: Simulated Entities and the Leakage Guard

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
`creditcard.csv` contains 284,807 transactions with `Time`, `V1`–`V28`, `Amount`, and `Class`, but lacks `card_id`, `merchant_id`, and absolute `event_time`. Stateful sliding-window features require entity keys and timestamps. If simulated entity IDs correlated with `Class`, velocity features would leak target labels and produce artificially inflated accuracy.

## Decision
Add a deterministic, seeded DVC stage (`simulate_entities`, `src/stream/simulate_entities.py`) driven by `params.yaml` (`seed`, `num_cards`, `num_merchants`, `card_zipf_alpha`, `base_timestamp_utc`) that:
1. Derives `event_time = base_timestamp_utc + timedelta(seconds=Time)` so strict chronological order is preserved.
2. Assigns `card_id` and `merchant_id` strictly independently of `Class` (using a seeded Zipf/categorical RNG over row index only, verified by an automated statistical independence test).
3. Supports an optional `demo_burst` scenario tagged `scenario="demo_burst"` strictly for alerting demos and explicitly excluded from all model evaluation metrics.

## Alternatives Considered
1. **Using `Time` bucketed hashes as synthetic cards:** Produces non-realistic uniform single-use IDs with little window history.
2. **Assigning concentrated card IDs to fraud rows:** Causes severe label leakage and dishonest model benchmarks.

## Consequences
- **Positive:** Fully reproducible entity assignment across runs; zero label leakage; realistic Zipf card frequency skew for Redis/partition stress testing.
- **Negative / Trade-offs:** Because entities are synthetic, stateful features validate pipeline correctness and train/serve parity rather than real-world predictive gain (documented explicitly in `README.md` and `docs/05-feature-catalog.md`).

---

*Last verified against commit `a245f34` (working tree synced with `59fdb6d`, `agent.md` from `origin/main` `f9c78c9`).*
