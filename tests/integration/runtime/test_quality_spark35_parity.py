"""Targeted native Quality parity on the isolated Spark 3.5 profile."""

from __future__ import annotations

import json
import os
import platform
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from math import isfinite
from types import SimpleNamespace

import pytest

from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines import BaseEngine
from datacoolie.engines.contracts.quality import QualityCapability, QualityEvaluation


pytestmark = [pytest.mark.integration, pytest.mark.spark, pytest.mark.runtime_qualification]

_SQL_SETTINGS = {
    "spark.sql.ansi.enabled": "true",
    "spark.sql.caseSensitive": "true",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.timestampType": "TIMESTAMP_LTZ",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.shuffle.partitions": "8",
    "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
}


@pytest.fixture(scope="module")
def spark35(tmp_path_factory):
    import polars as pl
    import pyspark
    from pyspark.sql import SparkSession

    assert os.environ.get("DATACOOLIE_SPARK_PROFILE") == "spark35"
    assert pyspark.__version__ == "3.5.9"
    assert pl.__version__ == "1.40.1"
    root = tmp_path_factory.mktemp("spark35-quality")
    events = root / "events"
    events.mkdir()
    builder = SparkSession.builder.master("local[4]").appName("datacoolie-quality-spark35")
    for name, value in {
        **_SQL_SETTINGS,
        "spark.ui.enabled": "false",
        "spark.driver.memory": "4g",
        "spark.eventLog.enabled": "true",
        "spark.eventLog.compress": "false",
        "spark.eventLog.dir": events.as_uri(),
    }.items():
        builder = builder.config(name, value)
    session = builder.getOrCreate()
    try:
        java = session.sparkContext._jvm.java.lang.System.getProperty("java.version")
        actual_settings = {name: session.conf.get(name) for name in _SQL_SETTINGS}
        assert session.version == "3.5.9"
        assert java.split(".")[0] == "17"
        assert actual_settings == _SQL_SETTINGS
        (root / "profile.json").write_text(json.dumps({
            "image_id": os.environ.get("DATACOOLIE_QUALITY_IMAGE_ID"),
            "spark": session.version,
            "pyspark": pyspark.__version__,
            "polars": pl.__version__,
            "java": java,
            "python": platform.python_version(),
            "platform": platform.platform(),
            "master": session.sparkContext.master,
            "driver_memory": session.sparkContext.getConf().get("spark.driver.memory"),
            "session": actual_settings,
        }, indent=2), encoding="utf-8")
        yield session
    finally:
        session.stop()


def _check(name, kind, column=None, **options):
    return {
        "name": name, "type": kind, **({"column": column} if column is not None else {}), **options,
    }


def _group(name, composition, **options):
    return {"name": name, "composition": composition, **options}


def _definition(checks, *, groups=(), aggregate=None, **options):
    profile = QualityProfile(name="profile", checks=checks)
    policy = QualityPolicy(
        name="policy", actions={"inline": {"action": "observe"}, "standalone": {"action": "report"}},
        row_groups=list(groups), **options,
        **({"aggregate": {"composition": aggregate}} if aggregate is not None else {}),
    )
    return profile, policy


def _frames(spark, rows, fields):
    import polars as pl
    from pyspark.sql import types as st

    polars = pl.DataFrame(rows, orient="row", schema={name: dtype for name, dtype, _ in fields})
    spark_schema = st.StructType([st.StructField(name, dtype) for name, _, dtype in fields])
    return polars.lazy(), spark.createDataFrame(rows, spark_schema)


def _logical_facts(facts):
    # Type provenance identifies the adapter. The rest of the facts must compare exactly.
    return replace(facts, checks=tuple(
        replace(fact, observed_type=replace(fact.observed_type, source_type="", source_type_system=""))
        if fact.observed_type is not None else fact
        for fact in facts.checks
    ))


@pytest.fixture(scope="module")
def quality_engines(spark35) -> tuple[BaseEngine, BaseEngine]:
    from datacoolie.engines import PolarsEngine, SparkEngine

    return PolarsEngine(), SparkEngine(spark_session=spark35)


@pytest.fixture(params=["inline", "standalone"])
def quality_mode(request):
    return request.param


def _evaluate_pair(quality_engines, frames, definition, mode):
    polars, spark = (
        engine.evaluate_quality(frame, *definition, mode=mode)
        for engine, frame in zip(quality_engines, frames, strict=True)
    )
    assert all(isinstance(result, QualityEvaluation) for result in (polars, spark))
    assert polars.routing_evidence is None and spark.routing_evidence is None
    assert _logical_facts(spark.facts) == _logical_facts(polars.facts)
    return polars, spark


def _evaluate_native_pair(frames, definition, **options):
    from datacoolie.engines._polars.quality import evaluate_quality as polars_evaluate
    from datacoolie.engines._spark.quality import evaluate_quality as spark_evaluate

    polars = polars_evaluate(frames[0], *definition, mode="standalone", **options)
    spark = spark_evaluate(frames[1], *definition, mode="standalone", **options)
    assert _logical_facts(spark.facts) == _logical_facts(polars.facts)
    return polars, spark


def test_facades_advertise_evaluation_with_spark35_only_qualified_for_facts(quality_engines):
    polars, spark = quality_engines
    assert QualityCapability.EVALUATION in polars.quality_capabilities()
    assert spark.quality_capabilities() == frozenset({QualityCapability.EVALUATION})


def test_spark_facade_refuses_unqualified_session_before_candidate_access(quality_engines, monkeypatch):
    _, spark = quality_engines
    monkeypatch.setattr(spark, "_spark", SimpleNamespace(version="4.1.0"))
    assert not spark.quality_capabilities()
    with pytest.raises(EngineError) as rejected:
        spark.evaluate_quality(None, None, None, mode="inline")
    assert rejected.value.details == {"reason_code": "QUALITY_ENGINE_UNSUPPORTED", "capability": "evaluation"}


def _six_families_fixture(spark35):
    import polars as pl
    from pyspark.sql import types as st

    leap = date(2024, 2, 29)
    next_day = date(2024, 3, 1)
    instant = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)
    wall = datetime(2026, 1, 1, 12, 0, 0, 123456)
    fields = [
        ("fixture_id", pl.Int64, st.LongType()),
        ("small", pl.Int8, st.ByteType()),
        ("amount", pl.Decimal(10, 2), st.DecimalType(10, 2)),
        ("b.c`d", pl.String, st.StringType()),
        ("score", pl.Float32, st.FloatType()),
        ("day", pl.Date, st.DateType()),
        ("*", pl.Boolean, st.BooleanType()),
        ("instant", pl.Datetime("us", "UTC"), st.TimestampType()),
        ("wall", pl.Datetime("us"), st.TimestampNTZType()),
    ]
    rows = [
        (3, 127, Decimal("10.25"), "ok", 1.0, leap, True, instant, wall),
        (1, -128, Decimal("-1.25"), "BAD", float("nan"), next_day, False, instant, wall),
        (5, -128, Decimal("-1.25"), "BAD", float("nan"), next_day, False, instant, wall),
        (4, None, None, "ok", 0.5, None, True, instant, wall),
        (2, 127, Decimal("10.25"), "ok ", float("inf"), leap, True, instant, wall),
        (6, None, None, None, float("-inf"), leap, None, instant, wall),
        (7, None, None, None, None, None, None, instant, wall),
    ]
    checks = [
        _check("has_amount", "required_column", "amount"),
        _check("amount_type", "logical_type", "amount", expected_type="decimal(10,2)"),
        _check("instant", "logical_type", "instant", expected_type="timestamp"),
        _check("wall", "logical_type", "wall", expected_type="timestamp_ntz"),
        _check("small_type", "logical_type", "small", expected_type="tinyint"),
        _check("has_score", "not_null", "score"),
        _check("small", "accepted_values", "small", values=[127]),
        _check("code", "accepted_values", "b.c`d", values=["ok"]),
        _check("day", "accepted_values", "day", values=["2024-02-29"]),
        _check("flag", "accepted_values", "*", values=[True]),
        _check("amount", "range", "amount", min=Decimal("10.2500"), max=Decimal("10.25")),
        _check("finite", "range", "score", min=Decimal("0.5")),
        _check("date_span", "range", "day", min="2024-02-29", max="2024-03-01"),
        _check("exact_scope", "row_count", min=7, max=7),
    ]
    definition = _definition(
        checks,
        groups=[
            _group("sales", {"any": ["amount", {"all": ["code", "finite"]}]},
                   acceptance={"max_invalid_rows": 4, "max_invalid_row_rate": Decimal("0.6")}),
            _group("calendar", {"all": ["small", "day", "flag"]}),
            _group("span", {"all": ["date_span"]}),
            _group("score_present", {"all": ["has_score"]}),
        ],
        aggregate={"all": ["has_amount", "amount_type", "instant", "wall", "small_type", "exact_scope"]},
    )
    frames = _frames(spark35, rows, fields)
    expected = {
        key: (
            amount == Decimal("10.25") or (
                code == "ok" and score is not None and isfinite(score) and score >= 0.5
            ),
            small == 127 and day == leap and flag is True,
            day is not None and leap <= day <= next_day,
            score is not None,
        )
        for key, small, amount, code, score, day, flag, _, _ in rows
    }
    return frames, definition, expected


def test_six_families_native_masks_match_independent_oracle(spark35):
    frames, definition, expected = _six_families_fixture(spark35)
    polars, spark = _evaluate_native_pair(frames, definition)
    spark_masks = frames[1].select(
        "fixture_id", *(mask.alias(name) for name, mask in spark.group_pass_masks)
    ).collect()
    assert {row[0]: tuple(row[1:]) for row in spark_masks} == expected
    assert dict(zip(expected, polars.group_pass_masks.collect().iter_rows(), strict=True)) == expected


def test_six_families_facade_facts_match_independent_oracle(spark35, quality_engines, quality_mode):
    frames, definition, expected = _six_families_fixture(spark35)
    _, spark = _evaluate_pair(quality_engines, frames, definition, quality_mode)
    for index, group in enumerate(spark.facts.groups[:4]):
        invalid_rows = sum(not masks[index] for masks in expected.values())
        assert group.census.invalid_rows == invalid_rows
        assert group.census.invalid_row_rate == Fraction(invalid_rows, len(expected))
    assert [group.verdict for group in spark.facts.groups] == ["PASS", "FAIL", "FAIL", "FAIL", "PASS"]
    by_name = {check.name: check for check in spark.facts.checks}
    assert by_name["exact_scope"].observed_count == 7
    assert by_name["has_score"].census.valid_rows == 6
    assert by_name["finite"].census.valid_rows == 2
    assert spark.facts.overall_verdict == "FAIL"
    assert spark.facts.evaluation_complete


def test_schema_only_no_row_actions_and_spark_rejects_ambiguous_schema(
    spark35, quality_engines, quality_mode, monkeypatch,
):
    import polars as pl
    from pyspark.sql import DataFrame, functions as sf, types as st

    def no_row_action(*args, **kwargs):
        pytest.fail("Schema-only evaluation or rejection attempted a row action")

    monkeypatch.setattr(DataFrame, "collect", no_row_action)
    monkeypatch.setattr(pl.LazyFrame, "collect", no_row_action)
    portable_types = [
        ("a", pl.Int8, st.ByteType(), "tinyint"),
        ("A", pl.Int64, st.LongType(), "bigint"),
        ("short", pl.Int16, st.ShortType(), "smallint"),
        ("int", pl.Int32, st.IntegerType(), "int"),
        ("double", pl.Float64, st.DoubleType(), "double"),
        ("flag", pl.Boolean, st.BooleanType(), "boolean"),
        ("text", pl.String, st.StringType(), "string"),
        ("binary", pl.Binary, st.BinaryType(), "binary"),
        ("day", pl.Date, st.DateType(), "date"),
    ]
    checks = [
        _check(f"type_{index}", "logical_type", name, expected_type=expected)
        for index, (name, _, _, expected) in enumerate(portable_types)
    ]
    checks.extend([_check("wrong_width", "logical_type", "a", expected_type="int"),
                   _check("no_fallback", "required_column", "aA")])
    definition = _definition(
        checks, aggregate={"all": [check["name"] for check in checks]},
    )
    pair = _frames(
        spark35, [(1, 2, 3, 4, 0.5, False, "x", b"x", date(2026, 1, 1))],
        [(name, polars_dtype, spark_dtype) for name, polars_dtype, spark_dtype, _ in portable_types],
    )
    _, spark = _evaluate_pair(quality_engines, pair, definition, quality_mode)
    assert [check.outcome for check in spark.facts.checks] == ["PASS"] * len(portable_types) + ["FAIL", "FAIL"]
    assert spark.facts.scope_rows is None
    duplicate = pair[1].select(sf.col("a"), sf.col("A").alias("a"))
    case_insensitive = spark35.newSession()
    case_insensitive.conf.set("spark.sql.caseSensitive", "false")
    case_insensitive_frame = case_insensitive.createDataFrame([(1, 2)], ["a", "A"])
    for frame, reason in (
        (duplicate, "AMBIGUOUS_COLUMN"),
        (case_insensitive_frame, "UNSUPPORTED_SPARK_CANDIDATE"),
    ):
        with pytest.raises(ConfigurationError) as rejected:
            quality_engines[1].evaluate_quality(frame, *definition, mode=quality_mode)
        assert rejected.value.details["reason_code"] == reason
    assert spark35.conf.get("spark.sql.caseSensitive") == "true"
    assert case_insensitive.conf.get("spark.sql.caseSensitive") == "false"
    assert {name: spark35.conf.get(name) for name in _SQL_SETTINGS} == _SQL_SETTINGS


@pytest.mark.parametrize(("empty", "count_min", "group_verdict", "overall"), [
    ("accept", 0, "NOT_APPLICABLE", "PASS"),
    ("accept", 1, "NOT_APPLICABLE", "FAIL"),
    ("reject", 0, "FAIL", "FAIL"),
    ("undetermined", 0, "UNDETERMINED", "UNDETERMINED"),
])
def test_confirmed_empty_census_and_independent_count(
    spark35, quality_engines, quality_mode, empty, count_min, group_verdict, overall,
):
    import polars as pl
    from pyspark.sql import types as st

    _, spark = _evaluate_pair(
        quality_engines,
        _frames(spark35, [], [("x", pl.Date, st.DateType())]),
        _definition(
            [_check("x", "accepted_values", "x", values=["2024-02-29"]),
             _check("count", "row_count", min=count_min)],
            groups=[_group("core", {"all": ["x"]})],
            aggregate={"all": ["count"]}, empty_selection=empty,
        ),
        quality_mode,
    )
    group = spark.facts.groups[0]
    assert group.verdict == group_verdict
    assert group.census.scope_rows == group.census.applicable_rows == group.census.invalid_rows == 0
    assert group.census.invalid_row_rate is None
    assert spark.facts.checks[1].observed_count == 0
    assert spark.facts.overall_verdict == overall


def test_all_monitoring_checks_incomplete_has_one_verdict(spark35, quality_engines, quality_mode):
    import polars as pl
    from pyspark.sql import types as st

    polars, _ = _evaluate_pair(
        quality_engines,
        _frames(spark35, [(1,)], [("x", pl.Int64, st.LongType())]),
        _definition([_check("monitor", "not_null", "removed", monitoring_only=True)]),
        quality_mode,
    )
    assert (polars.facts.evaluation_status, polars.facts.overall_verdict) == ("FAILED", "UNDETERMINED")
    check, = polars.facts.checks
    assert (check.outcome, check.reason_code) == ("ERROR", "COLUMN_MISSING")


@pytest.mark.parametrize(("rate", "outcome"), [
    (Decimal("0.5"), "PASS"),
    (Decimal("0.4999999999999999999999999999999999999"), "FAIL"),
])
def test_tolerance_is_exact_at_the_inclusive_boundary(spark35, quality_engines, quality_mode, rate, outcome):
    import polars as pl
    from pyspark.sql import types as st

    _, spark = _evaluate_pair(
        quality_engines,
        _frames(spark35, [(1,), (None,)], [("x", pl.Int64, st.LongType())]),
        _definition(
            [_check("x", "not_null", "x")],
            groups=[_group("core", {"all": ["x"]},
                           acceptance={"max_invalid_rows": 1, "max_invalid_row_rate": rate})],
        ),
        quality_mode,
    )
    assert spark.facts.groups[0].census.invalid_row_rate == Fraction(1, 2)
    assert spark.facts.overall_verdict == outcome


@pytest.mark.parametrize(("operator", "include_error", "overall"), [
    ("all", False, "FAIL"), ("any", False, "UNDETERMINED"), ("all", True, "UNDETERMINED"),
])
def test_dependency_precedence_keeps_independent_results(
    spark35, quality_engines, quality_mode, operator, include_error, overall,
):
    import polars as pl
    from pyspark.sql import types as st

    checks = [
        _check("dtype", "logical_type", "x", expected_type="bigint"),
        _check("unusable", "range", "x", min=0),
        _check("present", "not_null", "x"),
        _check("count", "row_count", min=1),
    ]
    tree = {"any": ["present", "unusable"]}
    if include_error:
        checks.append(_check("implicit", "not_null", "absent"))
        tree = {"any": ["present", {"all": ["unusable", "implicit"]}]}
    _, spark = _evaluate_pair(
        quality_engines,
        _frames(spark35, [("wrong type",)], [("x", pl.String, st.StringType())]),
        _definition(checks, groups=[_group("core", tree)], aggregate={operator: ["dtype", "count"]}),
        quality_mode,
    )
    facts = {check.name: check for check in spark.facts.checks}
    assert facts["dtype"].outcome == "FAIL"
    assert facts["unusable"].outcome == "NOT_EVALUATED_DEPENDENCY"
    assert facts["present"].outcome == "PASS"
    if include_error:
        assert facts["implicit"].outcome == "ERROR"
    assert spark.facts.groups[0].census.invalid_rows is None
    assert spark.facts.overall_verdict == overall


@pytest.mark.parametrize("case", ["int8_overflow", "inexact_float", "inexact_decimal", "decimal_membership", "bad_date"])
def test_unqualified_literals_reject_before_row_actions(spark35, quality_engines, quality_mode, monkeypatch, case):
    import polars as pl
    from pyspark.sql import DataFrame, types as st

    def no_row_action(*args, **kwargs):
        pytest.fail("Unsupported literal attempted a row action")

    monkeypatch.setattr(DataFrame, "collect", no_row_action)
    monkeypatch.setattr(pl.LazyFrame, "collect", no_row_action)
    polars_dtype, spark_dtype, check = {
        "int8_overflow": (pl.Int8, st.ByteType(), _check("x", "range", "x", min=128)),
        "inexact_float": (pl.Float32, st.FloatType(), _check("x", "range", "x", min=16777217)),
        "inexact_decimal": (pl.Decimal(8, 2), st.DecimalType(8, 2),
                            _check("x", "range", "x", min=Decimal("1.234"))),
        "decimal_membership": (pl.Float64, st.DoubleType(),
                               _check("x", "accepted_values", "x", values=[Decimal("0.5")])),
        "bad_date": (pl.Date, st.DateType(), _check("x", "accepted_values", "x", values=["20240229"])),
    }[case]
    definition = _definition([check], groups=[_group("core", {"all": ["x"]})])
    for engine, frame in zip(quality_engines, _frames(spark35, [], [("x", polars_dtype, spark_dtype)]), strict=True):
        with pytest.raises(ConfigurationError) as rejected:
            engine.evaluate_quality(frame, *definition, mode=quality_mode)
        assert rejected.value.details["reason_code"] == "UNSUPPORTED_LITERAL"


def test_unsigned_expectation_is_polars_only(spark35, quality_engines, quality_mode):
    import polars as pl
    from pyspark.sql import types as st

    definition = _definition(
        [_check("x", "logical_type", "x", expected_type="TINYINT UNSIGNED", type_system="mysql")],
        aggregate={"all": ["x"]},
    )
    frames = _frames(spark35, [(1,)], [("x", pl.UInt8, st.ShortType())])
    assert quality_engines[0].evaluate_quality(frames[0], *definition, mode=quality_mode).facts.overall_verdict == "PASS"
    with pytest.raises(ConfigurationError) as rejected:
        quality_engines[1].evaluate_quality(frames[1], *definition, mode=quality_mode)
    assert rejected.value.details["reason_code"] == "UNSUPPORTED_LOGICAL_TYPE"


@pytest.mark.parametrize("monitoring_only", [False, True])
def test_native_predicate_faults_isolate_required_and_monitoring(
    spark35, quality_engines, quality_mode, monitoring_only, monkeypatch,
):
    import polars as pl
    from pyspark.sql import functions as sf, types as st

    from datacoolie.engines._polars import quality as polars_quality
    from datacoolie.engines._spark import quality as spark_quality

    polars_predicate = polars_quality._predicate
    spark_predicate = spark_quality._predicate

    def polars_fault(check, dtype):
        return (
            pl.col("bad").cast(pl.Int8).is_not_null()
            if check.name == "bad" else polars_predicate(check, dtype)
        )

    def spark_fault(check, dtype):
        return (
            sf.col("bad").cast(st.ByteType()).isNotNull()
            if check.name == "bad" else spark_predicate(check, dtype)
        )

    monkeypatch.setattr(polars_quality, "_predicate", polars_fault)
    monkeypatch.setattr(spark_quality, "_predicate", spark_fault)
    frames = _frames(
        spark35, [("not-a-number", 1)],
        [("bad", pl.String, st.StringType()), ("safe", pl.Int64, st.LongType())],
    )
    _, spark = _evaluate_pair(
        quality_engines, frames, _definition(
            [_check("bad", "not_null", "bad", monitoring_only=monitoring_only),
             _check("safe", "not_null", "safe", monitoring_only=not monitoring_only),
             _check("count", "row_count", min=1)],
            groups=[_group("core", {"all": ["safe" if monitoring_only else "bad"]})],
            aggregate={"all": ["count"]},
        ),
        quality_mode,
    )
    facts = {fact.name: fact for fact in spark.facts.checks}
    assert facts["bad"].reason_code == "NATIVE_BATCH_ERROR"
    assert facts["bad"].census.invalid_rows is None
    assert facts["safe"].outcome == "PASS"
    assert facts["count"].observed_count == 1
    assert spark.facts.evaluation_status == "PARTIAL"
    assert spark.facts.overall_verdict == ("PASS" if monitoring_only else "UNDETERMINED")


def test_shared_row_limit_accepts_complete_scope_and_rejects_oversize(spark35):
    import polars as pl
    from pyspark.sql import types as st

    from datacoolie.engines._polars.quality import evaluate_quality as polars_evaluate
    from datacoolie.engines._spark.quality import MAX_CANDIDATE_ROWS, evaluate_quality as spark_evaluate

    assert MAX_CANDIDATE_ROWS == (1 << 31) - 2
    definition = _definition(
        [_check("present", "not_null", "x")], groups=[_group("core", {"all": ["present"]})],
    )
    frames = _frames(spark35, [(1,), (2,), (3,)], [("x", pl.Int64, st.LongType())])
    _, spark = _evaluate_native_pair(frames, definition, row_limit=3)
    assert spark.facts.scope_rows == 3
    for evaluate, frame in zip((polars_evaluate, spark_evaluate), frames):
        with pytest.raises(EngineError) as rejected:
            evaluate(frame, *definition, mode="standalone", row_limit=2)
        assert rejected.value.details == {"reason_code": "CANDIDATE_ROW_LIMIT", "row_limit": 2}
    with pytest.raises(ConfigurationError, match="Spark evaluator envelope"):
        spark_evaluate(frames[1], *definition, mode="standalone", row_limit=MAX_CANDIDATE_ROWS + 1)


def test_native_scope_failure_does_not_report_an_empty_candidate(spark35, quality_engines, quality_mode):
    import polars as pl
    from pyspark.sql import functions as sf, types as st

    polars, spark = _frames(spark35, [("invalid",)], [("x", pl.String, st.StringType())])
    definition = _definition(
        [_check("count", "row_count", max=0)], aggregate={"all": ["count"]},
    )
    frames = polars.filter(pl.col("x").cast(pl.Int8) >= 0), spark.where(sf.col("x").cast(st.ByteType()) >= 0)
    for engine, frame in zip(quality_engines, frames, strict=True):
        with pytest.raises(EngineError) as rejected:
            engine.evaluate_quality(frame, *definition, mode=quality_mode)
        assert rejected.value.details == {"reason_code": "CANDIDATE_SCOPE_ERROR"}


@pytest.mark.parametrize("rules", [2, 60])
def test_parquet_scalar_batches_stay_bounded_with_physical_plan_evidence(
    spark35, quality_engines, quality_mode, rules, monkeypatch, tmp_path,
):
    import polars as pl
    from pyspark.sql import DataFrame

    candidate = tmp_path / "candidate.parquet"
    pl.DataFrame({"x": [1, 2, 3]}).write_parquet(candidate)
    frames = pl.scan_parquet(candidate), spark35.read.parquet(str(candidate))
    checks = [_check(f"check_{i}", "range", "x", min=i, monitoring_only=i % 2 == 1) for i in range(rules)]
    definition = _definition(checks, groups=[_group("core", {"all": [check["name"] for check in checks[::2]]})])
    polars_collect = pl.LazyFrame.collect
    spark_collect = DataFrame.collect
    polars_heights = []
    spark_heights = []
    plans = []

    def polars_trace(query, *args, **kwargs):
        result = polars_collect(query, *args, **kwargs)
        polars_heights.append(result.height)
        return result

    def spark_trace(query):
        result = spark_collect(query)
        spark_heights.append(len(result))
        plans.append(query._jdf.queryExecution().executedPlan().toString())
        return result

    monkeypatch.setattr(pl.LazyFrame, "collect", polars_trace)
    monkeypatch.setattr(DataFrame, "collect", spark_trace)
    context = spark35.sparkContext
    properties = ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    previous = {name: context.getLocalProperty(name) for name in properties}
    context.setJobGroup(f"quality-parity-{quality_mode}-{rules}", f"Quality parity {quality_mode} {rules} rules")
    try:
        _, spark = _evaluate_pair(quality_engines, frames, definition, quality_mode)
    finally:
        for name, value in previous.items():
            context.setLocalProperty(name, value)
    for index, plan in enumerate(plans):
        (tmp_path / f"spark-action-{index + 1}.txt").write_text(plan, encoding="utf-8")
    assert spark_heights == polars_heights == [1, 1, 1]
    assert all("HashAggregate" in plan and "FileScan parquet" in plan for plan in plans)
    assert "GlobalLimit" in plans[0] or "CollectLimit" in plans[0]
    assert all("GlobalLimit" not in plan and "CollectLimit" not in plan for plan in plans[1:])
    assert len(spark.facts.checks) == rules
