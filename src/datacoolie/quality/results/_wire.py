"""Wire primitives for the versioned Quality Result and Receipt contract."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from typing import Any
from urllib.parse import quote

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.metadata.documents.quality_codec import dump_quality_json


SCHEMA_VERSION = "1.1"
MAX_RECORDS = 134  # Run + up to 32 row groups, one aggregate group and 100 checks.
MAX_BUNDLE_BYTES = 8 * 1024**2
MAX_RECORD_BYTES = 64 * 1024
MAX_FIELD_BYTES = 4096
MAX_DEPTH = 16
MAX_RECORD_NODES = 4096
WIRE_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
WIRE_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
UTC_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z")


def require(condition: object, code: str) -> None:
    if not condition:
        raise ConfigurationError("Invalid Quality result evidence", details={"reason_code": code})


def wire_id(kind: str, *parts: str) -> str:
    return ":".join([kind, *(quote(part, safe="") for part in parts)])


def digest(payload: bytes) -> str:
    return f"sha256:{sha256(payload).hexdigest()}"


def utc(value: datetime) -> str:
    require(isinstance(value, datetime) and value.utcoffset() is not None, "TIMEZONE_REQUIRED")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def rate_decimal(value: Fraction) -> Decimal:
    """Round the exact ratio once, independently of the Decimal context."""
    require(0 <= value <= 1, "INVALID_RATE")
    scaled = round(value * 10**17)
    return Decimal((0, tuple(int(digit) for digit in str(scaled)), -17))


def canonical_json(value: Any) -> bytes:
    try:
        return dump_quality_json(
            value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        raise ConfigurationError(
            "Quality evidence is not serializable", details={"reason_code": "INVALID_JSON"}
        ) from None


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        require(key not in result, "DUPLICATE_JSON_KEY")
        result[key] = value
    return result


def _nonfinite(_value: str) -> None:
    require(False, "NON_FINITE_JSON")


def parse_record(raw: bytes) -> dict[str, Any]:
    require(0 < len(raw) <= MAX_RECORD_BYTES, "RECORD_SIZE")
    try:
        result = json.loads(
            raw.decode("utf-8"), parse_float=Decimal, parse_constant=_nonfinite,
            object_pairs_hook=_object,
        )
    except (ValueError, RecursionError, ArithmeticError):
        raise ConfigurationError(
            "Invalid Quality record JSON", details={"reason_code": "INVALID_JSON"}
        ) from None
    require(isinstance(result, dict), "RECORD_OBJECT_REQUIRED")
    check_bounds(result)
    return result


def check_bounds(value: Any) -> None:
    pending = [(value, 0)]
    nodes = 1
    while pending:
        item, depth = pending.pop()
        require(depth <= MAX_DEPTH, "MAX_DEPTH")
        if isinstance(item, str):
            try:
                length = len(item.encode("utf-8"))
            except UnicodeError:
                require(False, "INVALID_UTF8")
            else:
                require(length <= MAX_FIELD_BYTES, "FIELD_SIZE")
        elif isinstance(item, dict):
            nodes += 2 * len(item)
            require(nodes <= MAX_RECORD_NODES, "RECORD_NODE_LIMIT")
            pending.extend((child, depth + 1) for pair in item.items() for child in pair)
        elif isinstance(item, (list, tuple)):
            nodes += len(item)
            require(nodes <= MAX_RECORD_NODES, "RECORD_NODE_LIMIT")
            pending.extend((child, depth + 1) for child in item)
