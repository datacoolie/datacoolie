"""Exact numeric codecs for Quality-owned metadata values."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Any


from datacoolie.core.constants import QUALITY_SECTION_KEYS

_QUALITY_TYPES = frozenset(QUALITY_SECTION_KEYS)


class _QualityCodecError(ValueError):
    """A source location failed a Quality-specific codec constraint."""


class _PairMap(dict[str, Any]):
    """Mapping that retains source pairs until Quality-scoped checks finish."""

    def __init__(self, pairs: list[tuple[Any, Any]] | None = None) -> None:
        super().__init__()
        self.pairs: list[tuple[Any, Any]] = []
        if pairs is not None:
            self.set_pairs(pairs)

    def set_pairs(self, pairs: list[tuple[Any, Any]]) -> None:
        self.pairs = pairs
        self.clear()
        for key, value in pairs:
            self[key] = value


class _YamlDecimal:
    __slots__ = ("exact", "legacy")

    def __init__(self, exact: Decimal, legacy: float) -> None:
        self.exact = exact
        self.legacy = legacy


class _YamlTimestamp:
    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value


def _pairs(value: Any) -> list[tuple[Any, Any]] | None:
    if isinstance(value, _PairMap):
        return value.pairs
    return None


def _values(value: Any, key: Any) -> list[Any]:
    pairs = _pairs(value)
    if pairs is not None:
        return [nested for name, nested in pairs if name == key]
    if isinstance(value, Mapping) and key in value:
        return [value[key]]
    return []


def _flow_has_quality(value: Any) -> bool:
    return isinstance(value, list) and any(
        _values(flow, "quality")
        for flow in value
        if isinstance(flow, Mapping)
    )


def _patch_type(item: Any) -> Any:
    for match in _values(item, "match"):
        kinds = _values(match, "type")
        for kind in reversed(kinds):
            if isinstance(kind, str) and (
                kind in _QUALITY_TYPES or kind == "dataflows"
            ):
                return kind
    return None


def _patches_have_quality(value: Any) -> bool:
    if not isinstance(value, list):
        return False
    for item in value:
        kind = _patch_type(item)
        patches = _values(item, "patch")
        if isinstance(kind, str) and kind in _QUALITY_TYPES and patches:
            return True
        if kind == "dataflows" and any(_values(patch, "quality") for patch in patches):
            return True
    return False


def _has_quality_document(value: Any, visited: set[int] | None = None) -> bool:
    if not isinstance(value, Mapping):
        return False
    if visited is None:
        visited = set()
    identity = id(value)
    if identity in visited:
        return False
    visited.add(identity)
    if any(_values(value, key) for key in _QUALITY_TYPES):
        return True
    if _flow_has_quality(value.get("dataflows")):
        return True
    if _patches_have_quality(value.get("patches")):
        return True
    return any(
        _has_quality_document(nested, visited)
        for nested in _values(value, "metadata")
    )


def _plain(value: Any, memo: dict[int, Any] | None = None) -> Any:
    """Apply the legacy last-key-wins and scalar behavior recursively."""

    if isinstance(value, _YamlDecimal):
        return value.legacy
    if isinstance(value, _YamlTimestamp):
        return value.value
    if isinstance(value, Decimal):
        return float(value)
    if memo is None:
        memo = {}
    if isinstance(value, Mapping):
        identity = id(value)
        if identity in memo:
            return memo[identity]
        result: dict[Any, Any] = {}
        memo[identity] = result
        pairs = _pairs(value)
        for key, nested in value.items() if pairs is None else pairs:
            result[_plain(key, memo)] = _plain(nested, memo)
        return result
    if isinstance(value, list):
        identity = id(value)
        if identity in memo:
            return memo[identity]
        result_list: list[Any] = []
        memo[identity] = result_list
        result_list.extend(_plain(nested, memo) for nested in value)
        return result_list
    if isinstance(value, tuple):
        return tuple(_plain(nested, memo) for nested in value)
    if isinstance(value, set):
        return {_plain(nested, memo) for nested in value}
    return value


def _strict(value: Any, path: str, active: set[int] | None = None, memo: dict[int, Any] | None = None) -> Any:
    """Decode a Quality subtree, rejecting duplicate keys and cyclic aliases."""

    if isinstance(value, _YamlDecimal):
        return value.exact
    if isinstance(value, _YamlTimestamp):
        raise _QualityCodecError(f"Unquoted YAML timestamp in Quality at {path}")
    if active is None:
        active = set()
    if memo is None:
        memo = {}
    if isinstance(value, Mapping):
        identity = id(value)
        if identity in active:
            raise _QualityCodecError(f"Recursive YAML alias in Quality at {path}")
        if identity in memo:
            return memo[identity]
        active.add(identity)
        result: dict[str, Any] = {}
        memo[identity] = result
        try:
            pairs = _pairs(value)
            source_pairs = value.items() if pairs is None else pairs
            for key, nested in source_pairs:
                if not isinstance(key, str):
                    raise _QualityCodecError(
                        f"Quality mapping keys must be strings at {path}"
                    )
                if key in result:
                    raise _QualityCodecError(
                        f"Duplicate Quality key at {path}.{key}"
                    )
                result[key] = _strict(nested, f"{path}.{key}", active, memo)
        finally:
            active.remove(identity)
        return result
    if isinstance(value, list):
        identity = id(value)
        if identity in active:
            raise _QualityCodecError(f"Recursive YAML alias in Quality at {path}")
        if identity in memo:
            return memo[identity]
        active.add(identity)
        result_list: list[Any] = []
        memo[identity] = result_list
        try:
            result_list.extend(
                _strict(nested, f"{path}[{index}]", active, memo)
                for index, nested in enumerate(value)
            )
        finally:
            active.remove(identity)
        return result_list
    if isinstance(value, tuple):
        return tuple(_strict(nested, path, active, memo) for nested in value)
    if isinstance(value, set):
        return {_strict(nested, path, active, memo) for nested in value}
    return value


def _strict_flow(flow: Any, path: str) -> Any:
    if not isinstance(flow, Mapping):
        return _plain(flow)
    quality_values = _values(flow, "quality")
    if len(quality_values) > 1:
        raise _QualityCodecError(f"Duplicate Quality key at {path}.quality")
    result: dict[Any, Any] = {}
    pairs = _pairs(flow)
    for key, nested in flow.items() if pairs is None else pairs:
        result[_plain(key)] = (
            _strict(nested, f"{path}.quality")
            if key == "quality"
            else _plain(nested)
        )
    return result


def _flow_list(value: Any, path: str) -> Any:
    if not isinstance(value, list):
        return _plain(value)
    return [_strict_flow(flow, f"{path}[{index}]") for index, flow in enumerate(value)]


def _patch(item: Any, path: str) -> Any:
    if not isinstance(item, Mapping):
        return _plain(item)
    kind = _patch_type(item)
    patches = _values(item, "patch")
    matches = _values(item, "match")
    quality_patch = isinstance(kind, str) and kind in _QUALITY_TYPES and bool(patches)
    dataflow_patch = kind == "dataflows" and any(
        _values(patch, "quality") for patch in patches
    )
    if (quality_patch or dataflow_patch) and (len(patches) > 1 or len(matches) > 1):
        raise _QualityCodecError(f"Duplicate Quality patch fields at {path}")
    result: dict[Any, Any] = {}
    pairs = _pairs(item)
    for key, nested in item.items() if pairs is None else pairs:
        if key == "patch" and quality_patch:
            result[_plain(key)] = _strict(nested, f"{path}.patch")
        elif key == "patch" and dataflow_patch:
            result[_plain(key)] = _strict_flow(nested, f"{path}.patch")
        else:
            result[_plain(key)] = _plain(nested)
    return result


def _patch_list(value: Any, path: str) -> Any:
    if not isinstance(value, list):
        return _plain(value)
    return [_patch(item, f"{path}[{index}]") for index, item in enumerate(value)]


def _document(
    value: Any, path: str = "document", memo: dict[int, Any] | None = None
) -> Any:
    if not isinstance(value, Mapping):
        return _plain(value, memo)
    if memo is None:
        memo = {}
    identity = id(value)
    if identity in memo:
        return memo[identity]
    result: dict[Any, Any] = {}
    memo[identity] = result
    pairs = _pairs(value)
    source_pairs = value.items() if pairs is None else pairs
    counts: dict[Any, int] = {}
    for key, _ in source_pairs:
        counts[key] = counts.get(key, 0) + 1
    for key, count in counts.items():
        if count < 2:
            continue
        candidates = _values(value, key)
        if key in _QUALITY_TYPES:
            raise _QualityCodecError(f"Duplicate Quality section at {path}.{key}")
        if key == "$schema" and _has_quality_document(value):
            raise _QualityCodecError(f"Duplicate Quality schema marker at {path}.{key}")
        contains_quality = (
            key == "metadata"
            and any(_has_quality_document(candidate) for candidate in candidates)
        ) or (
            key == "dataflows"
            and any(_flow_has_quality(candidate) for candidate in candidates)
        ) or (
            key == "patches"
            and any(_patches_have_quality(candidate) for candidate in candidates)
        )
        if contains_quality:
            raise _QualityCodecError(f"Duplicate Quality-owned key at {path}.{key}")

    for key, nested in source_pairs:
        if key == "metadata" and isinstance(nested, Mapping):
            result[key] = _document(nested, f"{path}.metadata", memo)
        elif key in _QUALITY_TYPES:
            result[key] = _strict(nested, f"{path}.{key}")
        elif key == "dataflows":
            result[key] = _flow_list(nested, f"{path}.dataflows")
        elif key == "patches":
            result[key] = _patch_list(nested, f"{path}.patches")
        else:
            result[_plain(key, memo)] = _plain(nested, memo)
    return result


def parse_json_document(raw: str, path: str) -> Any:
    """Parse JSON with Decimal values only at Quality-owned locations."""

    parsed = json.loads(raw, parse_float=Decimal, object_pairs_hook=_PairMap)
    return _document(parsed, path) if isinstance(parsed, Mapping) else _plain(parsed)


def parse_quality_json_value(raw: str, path: str) -> Any:
    """Decode a standalone Quality JSON value with exact numbers and strict keys."""

    def reject_constant(token: str) -> None:
        raise _QualityCodecError(f"Non-finite JSON number at {path}")

    value = json.loads(
        raw, parse_float=Decimal, object_pairs_hook=_PairMap, parse_constant=reject_constant,
    )
    return _strict(value, path)


def _decimal_from_yaml(token: str) -> Decimal:
    cleaned = token.replace("_", "")
    lowered = cleaned.lower()
    if lowered in {".inf", "+.inf"}:
        return Decimal("Infinity")
    if lowered == "-.inf":
        return Decimal("-Infinity")
    if lowered in {".nan", "+.nan", "-.nan"}:
        return Decimal("NaN")
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        sign = Decimal(-1) if cleaned.startswith("-") else Decimal(1)
        parts = cleaned.lstrip("+-").split(":")
        if len(parts) < 2:
            raise
        number = Decimal(0)
        for part in parts:
            number = number * 60 + Decimal(part)
        return sign * number


def parse_yaml_document(raw: str, path: str) -> Any:
    """Parse YAML with scoped exact decimals and legacy scalar compatibility."""

    import yaml  # noqa: WPS433 — optional dependency

    class _QualitySafeLoader(yaml.SafeLoader):
        pass

    def construct_mapping(loader: Any, node: Any) -> Any:
        loader.flatten_mapping(node)
        result = _PairMap()
        yield result
        pairs = [
            (loader.construct_object(key), loader.construct_object(value))
            for key, value in node.value
        ]
        result.set_pairs(pairs)

    def construct_decimal(loader: Any, node: Any) -> _YamlDecimal:
        legacy = yaml.SafeLoader.construct_yaml_float(loader, node)
        return _YamlDecimal(_decimal_from_yaml(loader.construct_scalar(node)), legacy)

    def construct_timestamp(loader: Any, node: Any) -> _YamlTimestamp:
        return _YamlTimestamp(yaml.SafeLoader.construct_yaml_timestamp(loader, node))

    _QualitySafeLoader.add_constructor("tag:yaml.org,2002:map", construct_mapping)
    _QualitySafeLoader.add_constructor("tag:yaml.org,2002:float", construct_decimal)
    _QualitySafeLoader.add_constructor("tag:yaml.org,2002:timestamp", construct_timestamp)
    value = yaml.load(raw, Loader=_QualitySafeLoader)
    return _document(value, path) if isinstance(value, Mapping) else _plain(value)


def has_quality_metadata(document: Any) -> bool:
    """Return whether a document or overlay contains authored Quality data."""
    return _has_quality_document(document)


def dump_quality_json(value: Any, **kwargs: Any) -> str:
    """Serialize JSON-compatible values while emitting Decimal as JSON numbers."""

    token_prefix = f"__QUALITY_DECIMAL_{uuid.uuid4().hex}_"
    string_values: set[str] = set()

    def collect_strings(item: Any, active: set[int]) -> None:
        if isinstance(item, str):
            string_values.add(item)
        elif isinstance(item, Mapping):
            identity = id(item)
            if identity in active:
                return
            active.add(identity)
            for key, nested in item.items():
                collect_strings(key, active)
                collect_strings(nested, active)
            active.remove(identity)
        elif isinstance(item, (list, tuple)):
            identity = id(item)
            if identity in active:
                return
            active.add(identity)
            for nested in item:
                collect_strings(nested, active)
            active.remove(identity)

    collect_strings(value, set())
    while any(token_prefix in item for item in string_values):
        token_prefix = f"__QUALITY_DECIMAL_{uuid.uuid4().hex}_"

    decimal_tokens: list[str] = []
    memo: dict[int, Any] = {}

    def replace_decimals(item: Any) -> Any:
        if isinstance(item, Decimal):
            token = f"{token_prefix}{len(decimal_tokens)}__"
            decimal = str(item)
            if (
                item.is_finite()
                and "." not in decimal
                and "e" not in decimal.lower()
            ):
                decimal += ".0"
            decimal_tokens.append(decimal)
            return token
        if isinstance(item, Mapping):
            identity = id(item)
            if identity in memo:
                return memo[identity]
            result: dict[Any, Any] = {}
            memo[identity] = result
            for key, nested in item.items():
                result[key] = replace_decimals(nested)
            return result
        if isinstance(item, list):
            identity = id(item)
            if identity in memo:
                return memo[identity]
            result_list: list[Any] = []
            memo[identity] = result_list
            result_list.extend(replace_decimals(nested) for nested in item)
            return result_list
        if isinstance(item, tuple):
            return tuple(replace_decimals(nested) for nested in item)
        return item

    encoded = json.dumps(replace_decimals(value), **kwargs)
    decimal_pattern = re.compile(rf'"{re.escape(token_prefix)}(\d+)__"')

    def replace_token(match: re.Match[str]) -> str:
        token = decimal_tokens[int(match.group(1))]
        decimal = Decimal(token)
        if not decimal.is_finite():
            if kwargs.get("allow_nan", True) is False:
                raise ValueError("Out of range Decimal values are not JSON compliant")
            token = "NaN" if decimal.is_nan() else (
                "-Infinity" if decimal.is_signed() else "Infinity"
            )
        return token

    return decimal_pattern.sub(replace_token, encoded)


def dump_quality_yaml(value: Any) -> str:
    """Serialize YAML while keeping Decimal values as numeric scalars."""

    import yaml  # noqa: WPS433 — optional dependency

    class _QualitySafeDumper(yaml.SafeDumper):
        pass

    def represent_decimal(dumper: Any, decimal: Decimal) -> Any:
        return dumper.represent_scalar("tag:yaml.org,2002:float", str(decimal))

    _QualitySafeDumper.add_representer(Decimal, represent_decimal)
    return yaml.dump(
        value,
        Dumper=_QualitySafeDumper,
        sort_keys=False,
        allow_unicode=True,
    )


__all__ = [
    "QUALITY_SECTION_KEYS",
    "dump_quality_json",
    "dump_quality_yaml",
    "has_quality_metadata",
    "parse_json_document",
    "parse_yaml_document",
]
