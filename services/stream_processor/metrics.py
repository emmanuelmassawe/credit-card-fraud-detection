from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram


class StreamProcessorMetrics:
    """Prometheus metrics catalog for the stream processor (supports isolated registries in tests)."""

    def __init__(self, registry: CollectorRegistry | None = None):
        kw = {"registry": registry} if registry is not None else {}

        self.events_consumed = Counter(
            "fraud_stream_events_consumed_total",
            "Total Kafka events consumed",
            ["topic", "partition"],
            **kw,
        )
        self.decisions_total = Counter(
            "fraud_stream_decisions_total",
            "Total fraud decisions emitted by the stream processor",
            ["decision", "degraded"],
            **kw,
        )
        self.stage_latency = Histogram(
            "fraud_stage_latency_seconds",
            "Stage-by-stage scoring latency in seconds",
            ["stage"],
            **kw,
        )
        self.scoring_latency = Histogram(
            "fraud_scoring_latency_seconds",
            "End-to-end scoring latency in seconds",
            ["path"],
            **kw,
        )
        self.consumer_lag = Gauge(
            "fraud_consumer_lag",
            "Current Kafka consumer lag per partition",
            ["partition"],
            **kw,
        )
        self.dlq_messages = Counter(
            "fraud_dlq_messages_total",
            "Total messages routed to the dead-letter queue",
            ["error_type"],
            **kw,
        )
        self.duplicates_total = Counter(
            "fraud_duplicates_total",
            "Total duplicate events skipped via deduplication",
            **kw,
        )
        self.late_events_total = Counter(
            "fraud_late_events_total",
            "Total out-of-order / late events observed",
            **kw,
        )
        self.online_store_errors = Counter(
            "fraud_online_store_errors_total",
            "Total Redis online store errors",
            ["operation"],
            **kw,
        )
