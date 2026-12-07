"""Native Polars Quality evaluation over one caller-owned stable candidate."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import polars as pl
import polars.selectors as cs

from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.core.models.quality import QualityComposition, QualityPolicy, QualityProfile
from datacoolie.engines.data_types import LogicalKind, ResolvedDataType, TimestampKind
from datacoolie.quality._binding import RowCheck, bind_checks
from datacoolie.quality._semantics import (
    CheckFact,
    EvaluationFacts,
    RowCensus,
    count_fact,
    evaluate_policy,
    row_check_fact,
)


# Keep one sentinel row representable on the standard UInt32 index build.
MAX_CANDIDATE_ROWS = (1 << 32) - 2
_NATIVE_ERRORS = (pl.exceptions.PolarsError, pl.exceptions.PanicException)
_SIMPLE_TYPES = {
    pl.Boolean: (LogicalKind.BOOLEAN, None),
    pl.String: (LogicalKind.STRING, None),
    pl.Binary: (LogicalKind.BINARY, None),
    pl.Date: (LogicalKind.DATE, None),
    pl.Int8: (LogicalKind.SIGNED_INTEGER, 8),
    pl.Int16: (LogicalKind.SIGNED_INTEGER, 16),
    pl.Int32: (LogicalKind.SIGNED_INTEGER, 32),
    pl.Int64: (LogicalKind.SIGNED_INTEGER, 64),
    pl.UInt8: (LogicalKind.UNSIGNED_INTEGER, 8),
    pl.UInt16: (LogicalKind.UNSIGNED_INTEGER, 16),
    pl.UInt32: (LogicalKind.UNSIGNED_INTEGER, 32),
    pl.UInt64: (LogicalKind.UNSIGNED_INTEGER, 64),
    pl.Float32: (LogicalKind.FLOAT, 32),
    pl.Float64: (LogicalKind.FLOAT, 64),
}


@dataclass(frozen=True, slots=True)
class PolarsEvaluation:
    facts: EvaluationFacts
    # One boolean column per determined row group in candidate row order.
    # Consumers keep this lazy plan within the candidate's stable lifetime.
    group_pass_masks: pl.LazyFrame | None
    accepted_rows_predicate: pl.Expr | None = None


def route_rows(candidate: pl.LazyFrame, count: int, evaluation: PolarsEvaluation) -> tuple[pl.LazyFrame, pl.LazyFrame, int]:
    """Split the complete required masks on the same staged frame."""
    facts = evaluation.facts
    required = (check for check in facts.checks if not check.monitoring_only)
    if any(check.outcome not in ("PASS", "FAIL") or (
        check.check_type in ("required_column", "logical_type") and check.outcome != "PASS"
    ) for check in required):
        raise EngineError("Required checks prevent Inline routing", details={"reason_code": "INLINE_ROUTING_CHECKS"})
    if any(group.kind == "aggregate" and group.verdict != "PASS" for group in facts.groups):
        raise EngineError("Aggregate prevents Inline routing", details={"reason_code": "INLINE_ROUTING_AGGREGATE"})
    groups = tuple(group for group in facts.groups if group.kind == "row_acceptance")
    keep = evaluation.accepted_rows_predicate
    if keep is None or not groups or facts.scope_rows != count or any(
        group.verdict not in ("PASS", "FAIL") or group.census is None
        or group.census.applicable_rows != count or group.census.not_applicable_rows != 0
        or group.census.undetermined_rows != 0 or group.census.scope_rows != count
        for group in groups
    ):
        raise EngineError("Inline routing masks are incomplete", details={"reason_code": "INLINE_ROUTING_MASKS"})
    rows, known, kept = candidate.select(
        pl.len().alias("rows"), keep.count().alias("known"), keep.sum().alias("kept"),
    ).collect().row(0)
    if rows != count or known != count or not 0 <= kept <= count:
        raise EngineError("Inline routing masks changed", details={"reason_code": "INLINE_ROUTING_MASKS"})
    return candidate.filter(keep), candidate.filter(~keep), kept


def _describe(dtype: pl.DataType) -> ResolvedDataType | None:
    simple = _SIMPLE_TYPES.get(dtype.base_type())
    if simple is not None:
        kind, width = simple
        return ResolvedDataType(kind, str(dtype), "polars", bit_width=width)
    if isinstance(dtype, pl.Decimal) and dtype.precision is not None:
        return ResolvedDataType(
            LogicalKind.DECIMAL, str(dtype), "polars", precision=dtype.precision, scale=dtype.scale
        )
    if isinstance(dtype, pl.Datetime):
        kind = TimestampKind.INSTANT if dtype.time_zone else TimestampKind.NAIVE
        return ResolvedDataType(LogicalKind.TIMESTAMP, str(dtype), "polars", timestamp_kind=kind)
    return None


def _predicate(check: RowCheck, dtype: pl.DataType) -> pl.Expr:
    column = cs.by_name(check.column).as_expr()
    if check.kind == "not_null":
        return column.is_not_null()
    if check.kind == "accepted_values":
        values = pl.Series("values", check.values, dtype=dtype)
        return column.is_in(pl.lit(values).implode()).fill_null(False)

    conditions = []
    if check.minimum is not None:
        conditions.append(column >= pl.lit(check.minimum, dtype=dtype))
    if check.maximum is not None:
        conditions.append(column <= pl.lit(check.maximum, dtype=dtype))
    if check.finite_only:
        conditions.append(column.is_finite())
    return pl.all_horizontal(conditions).fill_null(False)


def _group_mask(tree: QualityComposition, leaves: dict[str, pl.Expr]) -> pl.Expr:
    children = [
        leaves[child] if isinstance(child, str) else _group_mask(child, leaves)
        for child in tree.children
    ]
    combine = pl.all_horizontal if tree.operator == "all" else pl.any_horizontal
    return combine(children)


def _fail_count(predicate: pl.Expr, name: str) -> pl.Expr:
    return (~predicate).cast(pl.UInt64).sum().alias(name)


def _measure_batch(
    candidate: pl.LazyFrame,
    checks: tuple[RowCheck, ...],
    groups: dict[str, QualityComposition],
    schema: pl.Schema,
    scope_rows: int,
) -> tuple[dict[str, int], dict[str, int], pl.LazyFrame | None, pl.Expr | None]:
    aliases = {check.name: f"check_{index}" for index, check in enumerate(checks)}
    predicates = {check.name: _predicate(check, schema[check.column]) for check in checks}
    projected = candidate.select(
        predicate.alias(aliases[name]) for name, predicate in predicates.items()
    )
    leaves = {name: pl.col(alias) for name, alias in aliases.items()}
    masks = {name: _group_mask(tree, leaves) for name, tree in groups.items()}
    row = projected.select(
        pl.len().alias("rows"),
        *(_fail_count(predicate, aliases[name]) for name, predicate in leaves.items()),
        *(_fail_count(predicate, f"group_{index}") for index, predicate in enumerate(masks.values())),
    ).collect().row(0, named=True)
    if row["rows"] != scope_rows:
        raise EngineError(
            "Quality candidate row count changed during evaluation",
            details={"reason_code": "CANDIDATE_CHANGED"},
        )
    check_counts = {name: row[alias] for name, alias in aliases.items()}
    group_counts = {name: row[f"group_{index}"] for index, name in enumerate(masks)}
    mask_frame = projected.select(expr.alias(name) for name, expr in masks.items()) if masks else None
    accepted = pl.all_horizontal([_group_mask(tree, predicates) for tree in groups.values()]) if groups else None
    return check_counts, group_counts, mask_frame, accepted


def evaluate_quality(
    candidate: pl.LazyFrame,
    profile: QualityProfile,
    policy: QualityPolicy,
    *,
    mode: Literal["inline", "standalone"],
    row_limit: int = MAX_CANDIDATE_ROWS,
) -> PolarsEvaluation:
    """Evaluate typed Quality rules on a stable Polars candidate with bounded scalar actions."""
    if type(row_limit) is not int or not 0 <= row_limit <= MAX_CANDIDATE_ROWS:
        raise ConfigurationError("Quality row limit is outside the Polars evaluator envelope")
    try:
        schema = candidate.collect_schema()
    except _NATIVE_ERRORS:
        raise EngineError(
            "Quality could not resolve the candidate schema",
            details={"reason_code": "CANDIDATE_SCHEMA_ERROR"},
        ) from None
    observations, row_checks = bind_checks(
        profile, policy, {name: _describe(dtype) for name, dtype in schema.items()}, mode=mode
    )
    count_checks = tuple(check for check in profile.checks if check.type == "row_count")
    if not row_checks and not count_checks:
        return PolarsEvaluation(evaluate_policy(profile, policy, observations, None, {}), None)

    # The sentinel prevents any fact or mask from describing a truncated scope.
    bounded = candidate.head(row_limit + 1)
    try:
        scope_rows = bounded.select(pl.len()).collect().item()
    except _NATIVE_ERRORS:
        raise EngineError(
            "Quality could not establish the candidate scope",
            details={"reason_code": "CANDIDATE_SCOPE_ERROR"},
        ) from None
    if scope_rows > row_limit:
        raise EngineError(
            "Quality candidate exceeds the Polars evaluator row limit",
            details={"reason_code": "CANDIDATE_ROW_LIMIT", "row_limit": row_limit},
        )
    observations.update((check.name, count_fact(check, scope_rows)) for check in count_checks)

    metadata = {check.name: check for check in profile.checks}
    group_counts = {}
    mask_frame = None
    accepted = None
    for monitoring in (False, True):
        batch = tuple(check for check in row_checks if check.monitoring_only == monitoring)
        if not batch:
            continue
        available = {check.name for check in batch}
        groups = {
            group.name: group.composition
            for group in policy.row_groups
            if available.issuperset(group.composition.check_names())
        }
        try:
            counts, measured_groups, masks, accepted_predicate = _measure_batch(bounded, batch, groups, schema, scope_rows)
        except _NATIVE_ERRORS:
            observations.update(
                (check.name, CheckFact(
                    check.name, check.kind, check.monitoring_only, "ERROR",
                    "NATIVE_BATCH_ERROR", census=RowCensus(scope_rows),
                ))
                for check in batch
            )
        else:
            observations.update(
                (name, row_check_fact(metadata[name], scope_rows, invalid)) for name, invalid in counts.items()
            )
            if not monitoring:
                group_counts, mask_frame = measured_groups, masks
                accepted = accepted_predicate

    group_censuses = {
        name: RowCensus.determined(scope_rows, invalid) for name, invalid in group_counts.items()
    }
    facts = evaluate_policy(profile, policy, observations, scope_rows, group_censuses)
    return PolarsEvaluation(facts, mask_frame, accepted)
