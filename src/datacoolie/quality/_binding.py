"""Exact Quality check binding against a native schema description."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Context, Decimal, InvalidOperation
from math import isfinite
from struct import pack, unpack
from typing import Literal

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.core.models.quality import (
    QualityBound,
    QualityCheck,
    QualityComposition,
    QualityPolicy,
    QualityProfile,
)
from datacoolie.engines.data_types import LogicalKind, ResolvedDataType, resolve_schema_hint
from datacoolie.quality._semantics import CheckFact


NativeLiteral = bool | int | float | str | date | Decimal


@dataclass(frozen=True, slots=True)
class RowCheck:
    name: str
    column: str
    kind: str
    monitoring_only: bool
    values: tuple[NativeLiteral, ...] = ()
    minimum: NativeLiteral | None = None
    maximum: NativeLiteral | None = None
    finite_only: bool = False


def _validate_envelope(profile: QualityProfile, policy: QualityPolicy) -> None:
    if len(profile.checks) > 100 or len(policy.row_groups) > 32:
        raise ConfigurationError("Quality exceeds the evaluator check or group limit")
    if any(check.values is not None and len(check.values) > 256 for check in profile.checks):
        raise ConfigurationError("Quality exceeds the membership literal limit")
    compositions = [group.composition for group in policy.row_groups]
    if policy.aggregate is not None:
        compositions.append(policy.aggregate.composition)
    pending = [(composition, 1) for composition in compositions]
    while pending:
        composition, depth = pending.pop()
        if depth > 8:
            raise ConfigurationError("Quality exceeds the composition depth limit")
        pending.extend(
            (child, depth + 1) for child in composition.children
            if isinstance(child, QualityComposition)
        )


def _signature(dtype: ResolvedDataType) -> tuple:
    return dtype.kind, dtype.bit_width, dtype.precision, dtype.scale, dtype.timestamp_kind


def _structural_fact(
    check: QualityCheck, column_types: Mapping[str, ResolvedDataType | None],
    unsupported_logical_kinds: frozenset[LogicalKind],
) -> CheckFact:
    expected = None
    if check.type == "logical_type":
        expected = resolve_schema_hint(check.expected_type, type_system=check.type_system)
        if expected.kind in unsupported_logical_kinds:
            raise ConfigurationError(
                "Quality logical type is unsupported on this engine",
                details={"check": check.name, "reason_code": "UNSUPPORTED_LOGICAL_TYPE"},
            )
    if check.column not in column_types:
        return CheckFact(check.name, check.type, check.monitoring_only, "FAIL", "COLUMN_MISSING")
    if expected is None:
        return CheckFact(check.name, check.type, check.monitoring_only, "PASS")

    actual = column_types[check.column]
    matched = actual is not None and _signature(actual) == _signature(expected)
    return CheckFact(
        check.name, check.type, check.monitoring_only,
        "PASS" if matched else "FAIL", None if matched else "TYPE_MISMATCH",
        observed_type=actual,
    )


def _literal_error(check: QualityCheck) -> ConfigurationError:
    return ConfigurationError(
        "Quality literal cannot be represented exactly for the bound column",
        details={"check": check.name, "reason_code": "UNSUPPORTED_LITERAL"},
    )


def _signed_integer(value: int, bits: int, check: QualityCheck) -> int:
    if not -(1 << (bits - 1)) <= value < (1 << (bits - 1)):
        raise _literal_error(check)
    return value


def _date_literal(value: str, check: QualityCheck) -> date:
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise _literal_error(check) from None
    if parsed.isoformat() != value:
        raise _literal_error(check)
    return parsed


def _decimal_literal(value: int | Decimal, dtype: ResolvedDataType, check: QualityCheck) -> Decimal:
    number = Decimal(value)
    try:
        quantum = Decimal((0, (1,), -dtype.scale))
        exact = number.quantize(quantum, context=Context(prec=dtype.precision))
    except InvalidOperation:
        raise _literal_error(check) from None
    if exact != number:
        raise _literal_error(check)
    return exact


def _float_literal(value: int | Decimal, dtype: ResolvedDataType, check: QualityCheck) -> float:
    try:
        bound = float(value)
        if dtype.bit_width == 32:
            bound = unpack("!f", pack("!f", bound))[0]
    except OverflowError:
        raise _literal_error(check) from None
    if not isfinite(bound) or Decimal.from_float(bound) != value:
        raise _literal_error(check)
    return bound


def _membership(
    check: QualityCheck, dtype: ResolvedDataType,
) -> tuple[NativeLiteral, ...] | None:
    values = check.values
    kind = type(values[0])
    if dtype.kind is LogicalKind.SIGNED_INTEGER and kind is int:
        return tuple(_signed_integer(value, dtype.bit_width, check) for value in values)
    if dtype.kind is LogicalKind.DATE and kind is str:
        return tuple(_date_literal(value, check) for value in values)
    if (dtype.kind is LogicalKind.STRING and kind is str) or (
        dtype.kind is LogicalKind.BOOLEAN and kind is bool
    ):
        return tuple(values)
    return None


def _range_bound(
    value: QualityBound, dtype: ResolvedDataType, check: QualityCheck,
) -> NativeLiteral | None:
    if isinstance(value, str):
        return _date_literal(value, check) if dtype.kind is LogicalKind.DATE else None
    if dtype.kind is LogicalKind.SIGNED_INTEGER:
        if type(value) is not int:
            raise _literal_error(check)
        return _signed_integer(value, dtype.bit_width, check)
    if dtype.kind is LogicalKind.FLOAT:
        return _float_literal(value, dtype, check)
    if dtype.kind is LogicalKind.DECIMAL:
        if dtype.precision > 18 or dtype.scale > 6:
            raise ConfigurationError(
                "Quality range exceeds the supported decimal precision or scale",
                details={"check": check.name, "reason_code": "UNSUPPORTED_DECIMAL_RANGE"},
            )
        return _decimal_literal(value, dtype, check)
    return None


def _bind_row(check: QualityCheck, column_types: Mapping[str, ResolvedDataType | None]) -> RowCheck | None:
    if check.column not in column_types:
        return None
    args = (check.name, check.column, check.type, check.monitoring_only)
    if check.type == "not_null":
        return RowCheck(*args)

    dtype = column_types[check.column]
    if dtype is None:
        return None
    if check.type == "accepted_values":
        values = _membership(check, dtype)
        return RowCheck(*args, values=values) if values is not None else None

    minimum = _range_bound(check.min, dtype, check) if check.min is not None else None
    maximum = _range_bound(check.max, dtype, check) if check.max is not None else None
    if minimum is None and maximum is None:
        return None
    return RowCheck(
        *args, minimum=minimum, maximum=maximum,
        finite_only=dtype.kind is LogicalKind.FLOAT,
    )


def bind_checks(
    profile: QualityProfile,
    policy: QualityPolicy,
    column_types: Mapping[str, ResolvedDataType | None],
    *,
    mode: Literal["inline", "standalone"],
    unsupported_logical_kinds: frozenset[LogicalKind] = frozenset(),
) -> tuple[dict[str, CheckFact], tuple[RowCheck, ...]]:
    """Resolve schema checks and bind each independently usable row predicate."""
    _validate_envelope(profile, policy)
    policy.validate_profile(profile, mode=mode)
    facts: dict[str, CheckFact] = {}
    blockers: dict[str, list[str]] = {}
    for check in profile.checks:
        if check.type not in ("required_column", "logical_type"):
            continue
        fact = _structural_fact(check, column_types, unsupported_logical_kinds)
        facts[check.name] = fact
        if fact.outcome == "FAIL" and not check.monitoring_only and (
            check.type == "required_column" or check.column in column_types
        ):
            blockers.setdefault(check.column, []).append(check.name)

    row_checks = []
    for check in profile.checks:
        if check.name in facts or check.type == "row_count":
            continue
        if check.type == "accepted_values" and isinstance(check.values[0], Decimal):
            raise _literal_error(check)
        bound = _bind_row(check, column_types)
        if bound is not None:
            row_checks.append(bound)
            continue
        dependencies = tuple(blockers.get(check.column, ()))
        facts[check.name] = CheckFact(
            check.name, check.type, check.monitoring_only,
            "NOT_EVALUATED_DEPENDENCY" if dependencies else "ERROR",
            "COLUMN_MISSING" if check.column not in column_types else "INCOMPATIBLE_COLUMN_TYPE",
            dependencies=dependencies,
        )
    return facts, tuple(row_checks)
