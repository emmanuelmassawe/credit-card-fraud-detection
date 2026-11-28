import json
import math
from pathlib import Path
from typing import Any, Dict, Tuple

from jsonschema import Draft202012Validator

from fraud_scoring.config import STATELESS_FEATURES
from fraud_scoring.features import parse_event_time_ms


class PayloadValidationError(ValueError):
    """Raised when an incoming Kafka payload fails decoding, schema, or numeric checks."""

    def __init__(self, error_type: str, message: str, event_id: str | None = None):
        super().__init__(message)
        self.error_type = error_type
        self.event_id = event_id


class RawEventValidator:
    """Compiled JSON Schema + numeric finiteness validator for transactions.raw."""

    def __init__(self, schema_path: Path):
        schema = json.loads(Path(schema_path).read_text())
        self._validator = Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)

    def _decode_json_object(self, raw_bytes: bytes) -> Dict[str, Any]:
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PayloadValidationError("utf8_decode_error", str(exc)) from exc
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise PayloadValidationError("json_decode_error", str(exc)) from exc
        if not isinstance(payload, dict):
            raise PayloadValidationError("schema_validation_error", "Payload JSON root must be an object")
        return payload

    def parse_and_validate(self, raw_bytes: bytes) -> Tuple[Dict[str, Any], int]:
        payload = self._decode_json_object(raw_bytes)
        event_id = payload.get("event_id") if isinstance(payload.get("event_id"), str) else None

        errors = sorted(self._validator.iter_errors(payload), key=lambda e: list(e.path))
        if errors:
            first = errors[0]
            field = ".".join(str(p) for p in first.path) or "<root>"
            raise PayloadValidationError("schema_validation_error", f"{field}: {first.message}", event_id=event_id)

        for col in STATELESS_FEATURES:
            val = payload[col]
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
                raise PayloadValidationError(
                    "numeric_validation_error", f"{col} must be finite number", event_id=event_id
                )

        try:
            event_time_ms = parse_event_time_ms(payload["event_time"])
        except Exception as exc:
            raise PayloadValidationError("timestamp_parse_error", str(exc), event_id=event_id) from exc

        return payload, event_time_ms
