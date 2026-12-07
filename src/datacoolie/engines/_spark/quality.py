"""Native Spark Quality evaluation over one caller-owned stable candidate."""

from __future__ import annotations

from dataclasses import dataclass
from functools import reduce
from operator import and_, or_
from typing import Literal

from py4j.protocol import Py4JError
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as sf
from pyspark.sql import types as st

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


# Dataset.limit takes a signed JVM Int. Leave one representable sentinel row.
MAX_CANDIDATE_ROWS = (1 << 31) - 2
_NATIVE_ERRORS = (PySparkException, Py4JError)
_SIMPLE_TYPES = {
    st.BooleanType: (LogicalKind.BOOLEAN, None),
    st.StringType: (LogicalKind.STRING, None),
    st.BinaryType: (LogicalKind.BINARY, None),
    st.DateType: (LogicalKind.DATE, None),
    st.ByteType: (LogicalKind.SIGNED_INTEGER, 8),
    st.ShortType: (LogicalKind.SIGNED_INTEGER, 16),
    st.IntegerType: (LogicalKind.SIGNED_INTEGER, 32),
    st.LongType: (LogicalKind.SIGNED_INTEGER, 64),
    st.FloatType: (LogicalKind.FLOAT, 32),
    st.DoubleType: (LogicalKind.FLOAT, 64),
}


@dataclass(frozen=True, slots=True)
class SparkEvaluation:
    facts: EvaluationFacts
    # Evaluate these expressions in a projection of the same stable candidate.
    # Spark row order cannot associate a detached mask frame with that candidate.
    group_pass_masks: tuple[tuple[str, Column], ...]


def _describe(dtype: st.DataType) -> ResolvedDataType | None:
    simple = _SIMPLE_TYPES.get(type(dtype))
    if simple is not None:
        kind, width = simple
        return ResolvedDataType(kind, dtype.simpleString(), "spark", bit_width=width)
    if isinstance(dtype, st.DecimalType) and 0 <= dtype.scale <= dtype.precision <= 38:
        return ResolvedDataType(
            LogicalKind.DECIMAL, dtype.simpleString(), "spark",
            precision=dtype.precision, scale=dtype.scale,
        )
    if isinstance(dtype, (st.TimestampType, st.TimestampNTZType)):
        kind = TimestampKind.NAIVE if isinstance(dtype, st.TimestampNTZType) else TimestampKind.INSTANT
        return ResolvedDataType(LogicalKind.TIMESTAMP, dtype.simpleString(), "spark", timestamp_kind=kind)
    return None


def _candidate_schema(candidate: DataFrame) -> dict[str, st.DataType]:
    try:
        case_sensitive = candidate.sparkSession.conf.get("spark.sql.caseSensitive")
        if case_sensitive.lower() != "true" or candidate.isStreaming:
            raise ConfigurationError(
                "Spark Quality requires case-sensitive analysis and a batch candidate",
                details={"reason_code": "UNSUPPORTED_SPARK_CANDIDATE"},
            )
        fields = candidate.schema.fields
    except _NATIVE_ERRORS:
        raise EngineError(
            "Quality could not resolve the candidate schema",
            details={"reason_code": "CANDIDATE_SCHEMA_ERROR"},
        ) from None
    if len({field.name for field in fields}) != len(fields):
        raise ConfigurationError(
            "Spark Quality candidate contains duplicate top-level column names",
            details={"reason_code": "AMBIGUOUS_COLUMN"},
        )
    return {field.name: field.dataType for field in fields}


def _column(name: str) -> Column:
    return sf.col("`" + name.replace("`", "``") + "`")


def _predicate(check: RowCheck, dtype: st.DataType) -> Column:
    column = _column(check.column)
    if check.kind == "not_null":
        return column.isNotNull()
    if check.kind == "accepted_values":
        accepted = column.isin(*(sf.lit(value).cast(dtype) for value in check.values))
        return sf.coalesce(accepted, sf.lit(False))

    conditions = []
    if check.minimum is not None:
        conditions.append(column >= sf.lit(check.minimum).cast(dtype))
    if check.maximum is not None:
        conditions.append(column <= sf.lit(check.maximum).cast(dtype))
    if check.finite_only:
        positive = sf.lit(float("inf")).cast(dtype)
        negative = sf.lit(float("-inf")).cast(dtype)
        conditions.append(~sf.isnan(column) & ~column.isin(positive, negative))
    return sf.coalesce(reduce(and_, conditions), sf.lit(False))


def _group_mask(tree: QualityComposition, leaves: dict[str, Column]) -> Column:
    children = [
        leaves[child] if isinstance(child, str) else _group_mask(child, leaves)
        for child in tree.children
    ]
    return reduce(and_ if tree.operator == "all" else or_, children)


def _fail_count(predicate: Column, name: str) -> Column:
    # COUNT of non-null failure flags keeps a confirmed empty count at zero.
    return sf.count(sf.when(~predicate, sf.lit(1))).alias(name)


def _measure_batch(
    candidate: DataFrame,
    checks: tuple[RowCheck, ...],
    groups: dict[str, QualityComposition],
    schema: dict[str, st.DataType],
    scope_rows: int,
) -> tuple[dict[str, int], dict[str, int], tuple[tuple[str, Column], ...]]:
    predicates = {check.name: _predicate(check, schema[check.column]) for check in checks}
    aliases = {check.name: f"check_{index}" for index, check in enumerate(checks)}
    projected = candidate.select(*(predicates[name].alias(alias) for name, alias in aliases.items()))
    leaves = {name: sf.col(alias) for name, alias in aliases.items()}
    masks = {name: _group_mask(tree, leaves) for name, tree in groups.items()}
    row = projected.agg(
        sf.count(sf.lit(1)).alias("rows"),
        *(_fail_count(predicate, aliases[name]) for name, predicate in leaves.items()),
        *(_fail_count(predicate, f"group_{index}") for index, predicate in enumerate(masks.values())),
    ).collect()[0]
    if row["rows"] != scope_rows:
        raise EngineError(
            "Quality candidate row count changed during evaluation",
            details={"reason_code": "CANDIDATE_CHANGED"},
        )
    check_counts = {name: row[alias] for name, alias in aliases.items()}
    group_counts = {name: row[f"group_{index}"] for index, name in enumerate(masks)}
    candidate_masks = tuple((name, _group_mask(tree, predicates)) for name, tree in groups.items())
    return check_counts, group_counts, candidate_masks


def evaluate_quality(
    candidate: DataFrame,
    profile: QualityProfile,
    policy: QualityPolicy,
    *,
    mode: Literal["inline", "standalone"],
    row_limit: int = MAX_CANDIDATE_ROWS,
) -> SparkEvaluation:
    """Evaluate the supplied candidate without changing its Spark session."""
    if type(row_limit) is not int or not 0 <= row_limit <= MAX_CANDIDATE_ROWS:
        raise ConfigurationError("Quality row limit is outside the Spark evaluator envelope")
    schema = _candidate_schema(candidate)
    observations, row_checks = bind_checks(
        profile, policy, {name: _describe(dtype) for name, dtype in schema.items()},
        mode=mode, unsupported_logical_kinds=frozenset({LogicalKind.UNSIGNED_INTEGER}),
    )
    count_checks = tuple(check for check in profile.checks if check.type == "row_count")
    if not row_checks and not count_checks:
        return SparkEvaluation(evaluate_policy(profile, policy, observations, None, {}), ())

    try:
        scope_rows = candidate.limit(row_limit + 1).agg(sf.count(sf.lit(1))).collect()[0][0]
    except _NATIVE_ERRORS:
        raise EngineError(
            "Quality could not establish the candidate scope",
            details={"reason_code": "CANDIDATE_SCOPE_ERROR"},
        ) from None
    if scope_rows > row_limit:
        raise EngineError(
            "Quality candidate exceeds the Spark evaluator row limit",
            details={"reason_code": "CANDIDATE_ROW_LIMIT", "row_limit": row_limit},
        )
    observations.update((check.name, count_fact(check, scope_rows)) for check in count_checks)

    metadata = {check.name: check for check in profile.checks}
    group_counts = {}
    candidate_masks = ()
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
            # The sentinel admitted the whole stable candidate. Keep this
            # aggregate distributed rather than carrying a global LIMIT into it.
            counts, measured_groups, masks = _measure_batch(candidate, batch, groups, schema, scope_rows)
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
                group_counts, candidate_masks = measured_groups, masks

    group_censuses = {
        name: RowCensus.determined(scope_rows, invalid) for name, invalid in group_counts.items()
    }
    facts = evaluate_policy(profile, policy, observations, scope_rows, group_censuses)
    return SparkEvaluation(facts, candidate_masks)
