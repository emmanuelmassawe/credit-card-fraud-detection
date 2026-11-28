import logging
from typing import Dict, List, Optional, Tuple

import redis
from redis.exceptions import RedisError

from fraud_scoring.features import (
    ONE_HOUR_MS,
    compute_card_features_from_history,
    parse_event_time_ms,
    update_welford_stats,
)

logger = logging.getLogger(__name__)


class OnlineStoreUnavailableError(RuntimeError):
    """Raised when Redis online store cannot be reached or times out."""


class RedisFeatureStore:
    """Pooled, pipelined Redis client for online features, per-card state, and deduplication."""

    CARD_ZSET_TTL_SEC = 7200
    CARD_STATS_TTL_SEC = 604800
    MERCHANT_ZSET_TTL_SEC = 7200
    WATERMARK_KEY = "stream:watermark_ms"

    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        password: str = "",
        db: int = 0,
        timeout_ms: float = 10.0,
        allowed_lateness_sec: int = 300,
        min_history_for_zscore: int = 5,
        dedupe_ttl_sec: int = 86400,
        client: Optional[redis.Redis] = None,
    ):
        self.allowed_lateness_ms = allowed_lateness_sec * 1000
        self.min_history_for_zscore = min_history_for_zscore
        self.dedupe_ttl_sec = dedupe_ttl_sec

        if client is not None:
            self._client = client
        else:
            timeout_sec = max(timeout_ms / 1000.0, 0.005)
            pool = redis.ConnectionPool(
                host=host,
                port=port,
                password=password or None,
                db=db,
                socket_timeout=timeout_sec,
                socket_connect_timeout=timeout_sec,
                decode_responses=True,
                max_connections=64,
            )
            self._client = redis.Redis(connection_pool=pool)

    def ping(self) -> bool:
        try:
            return bool(self._client.ping())
        except RedisError as exc:
            raise OnlineStoreUnavailableError(f"Redis ping failed: {exc}") from exc

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass

    def check_and_mark_dedupe(self, event_id: str) -> bool:
        """
        Atomically check and mark event_id in Redis.
        Returns True if the event is NEW (marked), False if DUPLICATE.
        """
        try:
            created = self._client.set(
                f"dedupe:{event_id}",
                "1",
                nx=True,
                ex=self.dedupe_ttl_sec,
            )
            return bool(created)
        except RedisError as exc:
            raise OnlineStoreUnavailableError(f"Redis dedupe failed: {exc}") from exc

    @staticmethod
    def _parse_zset_members(members: List[str], zset_scores: List[Tuple[str, float]]) -> List[Tuple[int, float, str]]:
        parsed: List[Tuple[int, float, str]] = []
        for member, score in zset_scores:
            parts = member.split("|", 2)
            if len(parts) != 3:
                continue
            _, amount_str, merch_id = parts
            parsed.append((int(round(score)), float(amount_str), merch_id))
        return parsed

    def _read_state_pipeline(
        self,
        card_id: str,
        merchant_id: str,
        event_time_ms: int,
    ) -> Tuple[List[Tuple[int, float, str]], int, float, float, Optional[int], int, Optional[int]]:
        cutoff_1h = event_time_ms - ONE_HOUR_MS
        card_zset_key = f"card:txns:{card_id}"
        card_stats_key = f"card:stats:{card_id}"
        merch_zset_key = f"merchant:txns:{merchant_id}"

        try:
            pipe = self._client.pipeline(transaction=False)
            pipe.zrangebyscore(card_zset_key, cutoff_1h, event_time_ms, withscores=True)
            pipe.hgetall(card_stats_key)
            pipe.zcount(merch_zset_key, cutoff_1h, event_time_ms)
            pipe.get(self.WATERMARK_KEY)
            raw_card_events, raw_stats, merch_count_1h, raw_watermark = pipe.execute()
        except RedisError as exc:
            raise OnlineStoreUnavailableError(f"Redis pipeline read failed: {exc}") from exc

        prior_card_events = self._parse_zset_members([], raw_card_events)
        prior_count = int(raw_stats.get("count", 0)) if raw_stats else 0
        prior_mean = float(raw_stats.get("mean", 0.0)) if raw_stats else 0.0
        prior_m2 = float(raw_stats.get("m2", 0.0)) if raw_stats else 0.0
        last_ts_raw = raw_stats.get("last_event_time_ms") if raw_stats else None
        last_event_time_ms = int(last_ts_raw) if last_ts_raw is not None else None
        watermark_ms = int(raw_watermark) if raw_watermark is not None else None

        return (
            prior_card_events,
            prior_count,
            prior_mean,
            prior_m2,
            last_event_time_ms,
            int(merch_count_1h),
            watermark_ms,
        )

    def read_online_features(
        self,
        card_id: str,
        merchant_id: str,
        event_time: object,
        amount: float,
    ) -> Dict[str, float]:
        """Read-only pipelined online feature lookup for synchronous REST serving."""
        event_time_ms = parse_event_time_ms(event_time)
        (
            prior_card_events,
            prior_count,
            prior_mean,
            prior_m2,
            last_event_time_ms,
            merch_count_1h,
            _,
        ) = self._read_state_pipeline(card_id, merchant_id, event_time_ms)

        return compute_card_features_from_history(
            prior_card_events=prior_card_events,
            prior_count=prior_count,
            prior_mean=prior_mean,
            prior_m2=prior_m2,
            last_event_time_ms=last_event_time_ms,
            merchant_txn_count_1h=merch_count_1h,
            event_time_ms=event_time_ms,
            amount=float(amount),
            min_history_for_zscore=self.min_history_for_zscore,
        )

    def update_and_compute_features(
        self,
        event_id: str,
        card_id: str,
        merchant_id: str,
        event_time: object,
        amount: float,
    ) -> Tuple[Dict[str, float], bool]:
        """
        Compute point-in-time features from Redis state, enforce allowed-lateness policy,
        and update Redis sliding windows + running stats in one write pipeline.
        """
        event_time_ms = parse_event_time_ms(event_time)
        (
            prior_card_events,
            prior_count,
            prior_mean,
            prior_m2,
            last_event_time_ms,
            merch_count_1h,
            watermark_ms,
        ) = self._read_state_pipeline(card_id, merchant_id, event_time_ms)

        effective_wm = event_time_ms if watermark_ms is None else watermark_ms
        too_late = (effective_wm - event_time_ms) > self.allowed_lateness_ms
        is_late = bool(too_late or (last_event_time_ms is not None and event_time_ms < last_event_time_ms))

        features = compute_card_features_from_history(
            prior_card_events=prior_card_events,
            prior_count=prior_count,
            prior_mean=prior_mean,
            prior_m2=prior_m2,
            last_event_time_ms=last_event_time_ms,
            merchant_txn_count_1h=merch_count_1h,
            event_time_ms=event_time_ms,
            amount=float(amount),
            min_history_for_zscore=self.min_history_for_zscore,
        )

        if not too_late:
            new_wm = max(effective_wm, event_time_ms)
            prune_cutoff = new_wm - ONE_HOUR_MS - 1
            new_count, new_mean, new_m2 = update_welford_stats(prior_count, prior_mean, prior_m2, float(amount))
            new_last_ts = event_time_ms if last_event_time_ms is None else max(last_event_time_ms, event_time_ms)

            card_zset_key = f"card:txns:{card_id}"
            card_stats_key = f"card:stats:{card_id}"
            merch_zset_key = f"merchant:txns:{merchant_id}"

            try:
                pipe = self._client.pipeline(transaction=True)
                pipe.zadd(card_zset_key, {f"{event_id}|{float(amount):.8f}|{merchant_id}": float(event_time_ms)})
                pipe.zremrangebyscore(card_zset_key, "-inf", prune_cutoff)
                pipe.expire(card_zset_key, self.CARD_ZSET_TTL_SEC)

                pipe.hset(
                    card_stats_key,
                    mapping={
                        "count": str(new_count),
                        "mean": repr(new_mean),
                        "m2": repr(new_m2),
                        "last_event_time_ms": str(new_last_ts),
                    },
                )
                pipe.expire(card_stats_key, self.CARD_STATS_TTL_SEC)

                pipe.zadd(merch_zset_key, {event_id: float(event_time_ms)})
                pipe.zremrangebyscore(merch_zset_key, "-inf", prune_cutoff)
                pipe.expire(merch_zset_key, self.MERCHANT_ZSET_TTL_SEC)

                if watermark_ms is None or event_time_ms > watermark_ms:
                    pipe.set(self.WATERMARK_KEY, str(new_wm))

                pipe.execute()
            except RedisError as exc:
                raise OnlineStoreUnavailableError(f"Redis pipeline write failed: {exc}") from exc

        return features, is_late
