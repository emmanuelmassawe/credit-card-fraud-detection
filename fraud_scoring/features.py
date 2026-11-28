from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
from typing import Deque, Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

from fraud_scoring.config import STREAMING_FEATURES

ONE_MINUTE_MS = 60_000
FIVE_MINUTES_MS = 300_000
ONE_HOUR_MS = 3_600_000


def parse_event_time_ms(event_time: object) -> int:
    """Convert ISO-8601 string, datetime, pandas.Timestamp, or int/float ms into UTC epoch ms."""
    if isinstance(event_time, (int, np.integer)):
        return int(event_time)
    if isinstance(event_time, (float, np.floating)):
        return int(round(float(event_time)))
    if isinstance(event_time, pd.Timestamp):
        ts = event_time.tz_localize("UTC") if event_time.tzinfo is None else event_time.tz_convert("UTC")
        return int(round(ts.timestamp() * 1000))
    if isinstance(event_time, datetime):
        dt = (
            event_time.replace(tzinfo=timezone.utc)
            if event_time.tzinfo is None
            else event_time.astimezone(timezone.utc)
        )
        return int(round(dt.timestamp() * 1000))
    if isinstance(event_time, str):
        normalized = event_time.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        return int(round(dt.timestamp() * 1000))
    raise ValueError(f"Unsupported event_time type: {type(event_time)}")


def compute_card_features_from_history(
    prior_card_events: Iterable[Tuple[int, float, str]],
    prior_count: int,
    prior_mean: float,
    prior_m2: float,
    last_event_time_ms: Optional[int],
    merchant_txn_count_1h: int,
    event_time_ms: int,
    amount: float,
    min_history_for_zscore: int = 5,
) -> Dict[str, float]:
    """
    Pure point-in-time feature computation shared identically by offline backfill
    and online Redis feature reads.

    All `prior_card_events` and running stats strictly reflect events before the current event.
    """
    cutoff_1m = event_time_ms - ONE_MINUTE_MS
    cutoff_5m = event_time_ms - FIVE_MINUTES_MS
    cutoff_1h = event_time_ms - ONE_HOUR_MS

    count_1m = 0
    count_5m = 0
    count_1h = 0
    sum_1h = 0.0
    distinct_merchants = set()

    for ts_ms, amt, merch_id in prior_card_events:
        if ts_ms > event_time_ms:
            continue
        if ts_ms >= cutoff_1h:
            count_1h += 1
            sum_1h += amt
            distinct_merchants.add(merch_id)
            if ts_ms >= cutoff_5m:
                count_5m += 1
                if ts_ms >= cutoff_1m:
                    count_1m += 1

    if prior_count < min_history_for_zscore or prior_count <= 0:
        zscore = 0.0
    else:
        std = math.sqrt(max(prior_m2, 0.0) / prior_count)
        zscore = 0.0 if std < 1e-6 else (amount - prior_mean) / std

    if last_event_time_ms is None:
        secs_since_last = -1.0
    else:
        secs_since_last = max(0.0, (event_time_ms - last_event_time_ms) / 1000.0)

    return {
        "card_txn_count_1m": float(count_1m),
        "card_txn_count_5m": float(count_5m),
        "card_txn_count_1h": float(count_1h),
        "card_amount_sum_1h": float(sum_1h),
        "card_amount_zscore": float(zscore),
        "card_secs_since_last_txn": float(secs_since_last),
        "card_distinct_merchants_1h": float(len(distinct_merchants)),
        "merchant_txn_count_1h": float(merchant_txn_count_1h),
    }


def update_welford_stats(count: int, mean: float, m2: float, amount: float) -> Tuple[int, float, float]:
    """Update Welford running mean and M2 accumulator."""
    new_count = count + 1
    delta = amount - mean
    new_mean = mean + delta / new_count
    delta2 = amount - new_mean
    new_m2 = m2 + delta * delta2
    return new_count, new_mean, new_m2


@dataclass
class _CardWindowState:
    events: Deque[Tuple[int, float, str]] = field(default_factory=deque)
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    last_event_time_ms: Optional[int] = None


class StreamingFeatureEngine:
    """
    In-memory stateful feature engine mirroring Redis state semantics exactly.
    Used for offline Parquet generation and deterministic feature parity tests.
    """

    def __init__(self, allowed_lateness_sec: int = 300, min_history_for_zscore: int = 5):
        self.allowed_lateness_ms = allowed_lateness_sec * 1000
        self.min_history_for_zscore = min_history_for_zscore
        self._cards: Dict[str, _CardWindowState] = defaultdict(_CardWindowState)
        self._merchants: Dict[str, Deque[int]] = defaultdict(deque)
        self._watermark_ms: Optional[int] = None

    def _prune_card(self, state: _CardWindowState, ref_ms: int) -> None:
        cutoff = ref_ms - ONE_HOUR_MS
        while state.events and state.events[0][0] < cutoff:
            state.events.popleft()

    def _prune_merchant(self, q: Deque[int], ref_ms: int) -> None:
        cutoff = ref_ms - ONE_HOUR_MS
        while q and q[0] < cutoff:
            q.popleft()

    def process_event(
        self,
        card_id: str,
        merchant_id: str,
        event_time: object,
        amount: float,
    ) -> Tuple[Dict[str, float], bool]:
        """
        Compute point-in-time features from prior state, enforce allowed-lateness policy,
        and update state unless the event falls beyond allowed lateness.

        Returns:
            (features_dict, is_late)
        """
        event_time_ms = parse_event_time_ms(event_time)
        if self._watermark_ms is None:
            self._watermark_ms = event_time_ms

        too_late = (self._watermark_ms - event_time_ms) > self.allowed_lateness_ms
        card_state = self._cards[card_id]
        merch_queue = self._merchants[merchant_id]

        is_late = bool(
            too_late or (card_state.last_event_time_ms is not None and event_time_ms < card_state.last_event_time_ms)
        )

        ref_ms = max(self._watermark_ms, event_time_ms)
        self._prune_card(card_state, ref_ms)
        self._prune_merchant(merch_queue, ref_ms)

        cutoff_1h = event_time_ms - ONE_HOUR_MS
        merch_count_1h = sum(1 for ts in merch_queue if cutoff_1h <= ts <= event_time_ms)

        features = compute_card_features_from_history(
            prior_card_events=card_state.events,
            prior_count=card_state.count,
            prior_mean=card_state.mean,
            prior_m2=card_state.m2,
            last_event_time_ms=card_state.last_event_time_ms,
            merchant_txn_count_1h=merch_count_1h,
            event_time_ms=event_time_ms,
            amount=float(amount),
            min_history_for_zscore=self.min_history_for_zscore,
        )

        if not too_late:
            if event_time_ms > self._watermark_ms:
                self._watermark_ms = event_time_ms

            if card_state.last_event_time_ms is None or event_time_ms >= card_state.last_event_time_ms:
                card_state.events.append((event_time_ms, float(amount), merchant_id))
                card_state.last_event_time_ms = event_time_ms
            else:
                # Out-of-order within allowed lateness: maintain sorted order in deque
                items = list(card_state.events)
                items.append((event_time_ms, float(amount), merchant_id))
                items.sort(key=lambda x: x[0])
                card_state.events = deque(items)

            card_state.count, card_state.mean, card_state.m2 = update_welford_stats(
                card_state.count, card_state.mean, card_state.m2, float(amount)
            )

            if not merch_queue or event_time_ms >= merch_queue[-1]:
                merch_queue.append(event_time_ms)
            else:
                m_items = list(merch_queue)
                m_items.append(event_time_ms)
                m_items.sort()
                self._merchants[merchant_id] = deque(m_items)

        return features, is_late


def compute_offline_features_batch(
    df: pd.DataFrame,
    allowed_lateness_sec: int = 300,
    min_history_for_zscore: int = 5,
) -> pd.DataFrame:
    """
    Compute the 8 stateful streaming features deterministically across a DataFrame
    using the shared StreamingFeatureEngine.
    """
    required = {"card_id", "merchant_id", "event_time", "Amount"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns for feature computation: {sorted(missing)}")

    ordered = df.copy()
    ordered["_orig_idx"] = np.arange(len(ordered))
    ordered["_event_ms"] = ordered["event_time"].map(parse_event_time_ms)
    ordered = ordered.sort_values(["_event_ms", "_orig_idx"], kind="mergesort")

    engine = StreamingFeatureEngine(
        allowed_lateness_sec=allowed_lateness_sec,
        min_history_for_zscore=min_history_for_zscore,
    )

    records: List[Dict[str, float]] = []
    for card_id, merchant_id, event_ms, amount in zip(
        ordered["card_id"],
        ordered["merchant_id"],
        ordered["_event_ms"],
        ordered["Amount"],
    ):
        feats, _ = engine.process_event(
            card_id=card_id,
            merchant_id=merchant_id,
            event_time=int(event_ms),
            amount=float(amount),
        )
        records.append(feats)

    feat_df = pd.DataFrame(records, index=ordered.index, columns=STREAMING_FEATURES).astype(np.float32)
    for col in STREAMING_FEATURES:
        ordered[col] = feat_df[col]

    result = ordered.sort_values("_orig_idx").drop(columns=["_orig_idx", "_event_ms"]).reset_index(drop=True)
    return result
