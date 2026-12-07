from datetime import date, datetime, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
from math import isfinite

import polars as pl
import pytest

from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines._polars import quality
from datacoolie.engines._polars.quality import MAX_CANDIDATE_ROWS, evaluate_quality


def _check(name, kind, column=None, **options):
    return {
        "name": name, "type": kind, **({"column": column} if column is not None else {}), **options,
    }


def _group(name, composition, **options):
    return {"name": name, "composition": composition, **options}


def _evaluate(frame, checks, *, groups=(), aggregate=None, row_limit=MAX_CANDIDATE_ROWS, **options):
    profile = QualityProfile(name="profile", checks=checks)
    policy = QualityPolicy(
        name="policy", actions={"standalone": {"action": "report"}}, row_groups=list(groups),
        **({"aggregate": {"composition": aggregate}} if aggregate is not None else {}), **options,
    )
    return evaluate_quality(frame, profile, policy, mode="standalone", row_limit=row_limit)


def _checks(outcome):
    return {check.name: check for check in outcome.facts.checks}


def test_native_checks_and_final_group_masks_match_independent_row_oracle():
    feb_29 = date(2024, 2, 29)
    mar_01 = date(2024, 3, 1)
    rows = [
        (1, Decimal("10.25"), "ok", 1.0, feb_29),
        (2, Decimal("-1.25"), "bad", float("nan"), mar_01),
        (2, Decimal("-1.25"), "bad", float("nan"), mar_01),
        (None, None, "ok", 0.5, None),
    ]
    candidate = pl.DataFrame(
        rows, orient="row",
        schema={
            "id": pl.Int64, "amount": pl.Decimal(10, 2), "code": pl.String,
            "score": pl.Float32, "day": pl.Date,
        },
    ).lazy()
    checks = [
        _check("id_exists", "required_column", "id"),
        _check("amount_type", "logical_type", "amount", expected_type="DECIMAL(10,2)"),
        _check("has_id", "not_null", "id"),
        _check("code", "accepted_values", "code", values=["ok"]),
        _check("date", "accepted_values", "day", values=["2024-02-29"]),
        _check("amount", "range", "amount", min=Decimal("10.2500"), max=Decimal("10.25")),
        _check("score", "range", "score", min=Decimal("0.5"), max=1),
        _check("exact_scope", "row_count", min=4, max=4),
    ]
    result = _evaluate(
        candidate, checks,
        groups=[
            _group("sales", {"any": ["amount", {"all": ["code", "score"]}]},
                   acceptance={"max_invalid_rows": 2, "max_invalid_row_rate": Decimal("0.5")}),
            _group("calendar", {"all": ["has_id", "date"]}),
        ],
        aggregate={"all": ["id_exists", "amount_type", "exact_scope"]},
    )
    expected_sales = [
        amount == Decimal("10.25") or (
            code == "ok" and isfinite(score) and 0.5 <= score <= 1.0
        )
        for _, amount, code, score, _ in rows
    ]
    expected_calendar = [identifier is not None and day == feb_29 for identifier, _, _, _, day in rows]
    assert result.group_pass_masks.collect().to_dict(as_series=False) == {
        "sales": expected_sales, "calendar": expected_calendar,
    }
    sales, calendar, aggregate = result.facts.groups
    assert (sales.verdict, calendar.verdict, aggregate.verdict) == ("PASS", "FAIL", "PASS")
    assert sales.census.valid_rows == expected_sales.count(True)
    assert sales.census.invalid_rows == expected_sales.count(False) == 2
    assert sales.census.applicable_rows == 4
    assert sales.census.not_applicable_rows == sales.census.undetermined_rows == 0
    assert sales.census.invalid_row_rate == Fraction(1, 2)
    assert calendar.census.invalid_rows == expected_calendar.count(False) == 3
    assert _checks(result)["exact_scope"].observed_count == 4
    assert _checks(result)["amount_type"].observed_type.scale == 2
    assert result.facts.overall_verdict == "FAIL"
    assert result.facts.evaluation_status == "COMPLETED"


def test_null_nan_and_infinities_have_explicit_row_semantics():
    candidate = pl.DataFrame({"x": [None, float("nan"), float("inf"), float("-inf"), 1.0]}).lazy()
    result = _evaluate(
        candidate, [_check("present", "not_null", "x"), _check("finite", "range", "x", min=0)],
        groups=[_group("presence", {"all": ["present"]}), _group("finite", {"all": ["finite"]})],
    )
    assert result.group_pass_masks.collect().to_dict(as_series=False) == {
        "presence": [False, True, True, True, True],
        "finite": [False, False, False, False, True],
    }


def test_date_range_compares_exact_calendar_days_inclusively():
    frame = pl.DataFrame({
        "day": [date(2024, 2, 28), date(2024, 2, 29), date(2024, 3, 1), date(2024, 3, 2), None],
    }).lazy()
    result = _evaluate(
        frame,
        [_check("dates", "range", "day", min="2024-02-29", max="2024-03-01")],
        groups=[_group("calendar", {"all": ["dates"]})],
    )
    assert result.group_pass_masks.collect().get_column("calendar").to_list() == [
        False, True, True, False, False,
    ]


def test_membership_preserves_booleans_integer_width_and_literal_column_names():
    frame = pl.DataFrame({
        "*": [True, False, None],
        "^a$": pl.Series([127, -128, None], dtype=pl.Int8),
        "a": [False, False, False],
        "A": [True, True, True],
        "b.c`d": ["OK", "ok", "OK "],
    }).lazy()
    checks = [
        _check("b", "accepted_values", "*", values=[True]),
        _check("i", "accepted_values", "^a$", values=[127]),
        _check("s", "accepted_values", "b.c`d", values=["OK"]),
        _check("lower", "accepted_values", "a", values=[False]),
        _check("upper", "accepted_values", "A", values=[True]),
        _check("case_missing", "required_column", "B.C`D"),
    ]
    result = _evaluate(
        frame, checks, groups=[_group("exact", {"all": ["b", "i", "s", "lower", "upper"]})],
        aggregate={"all": ["case_missing"]},
    )
    assert result.group_pass_masks.collect().get_column("exact").to_list() == [True, False, False]
    assert _checks(result)["case_missing"].outcome == "FAIL"
    assert _checks(result)["lower"].outcome == _checks(result)["upper"].outcome == "PASS"


def test_schema_only_inspects_native_types_without_any_row_action(monkeypatch):
    frame = pl.DataFrame({
        "i": pl.Series([1], dtype=pl.Int8),
        "u": pl.Series([1], dtype=pl.UInt8),
        "p": pl.Series([Decimal("1.0")], dtype=pl.Decimal(22, 1)),
        "instant": [datetime(2026, 1, 1, tzinfo=timezone.utc)],
        "wall": [datetime(2026, 1, 1)],
        "flag": [False], "text": ["x"], "binary": [b"x"], "day": [date(2026, 1, 1)],
    }).lazy()

    def fail_if_collected(*args, **kwargs):
        pytest.fail("Schema-only evaluator submitted a row action")

    monkeypatch.setattr(pl.LazyFrame, "collect", fail_if_collected)
    checks = [
        _check("i8", "logical_type", "i", expected_type="TINYINT"),
        _check("i32", "logical_type", "i", expected_type="INT"),
        _check("signed", "logical_type", "u", expected_type="TINYINT"),
        _check("unsigned", "logical_type", "u", expected_type="TINYINT UNSIGNED", type_system="mysql"),
        _check("decimal", "logical_type", "p", expected_type="DECIMAL(22,1)"),
        _check("scale", "logical_type", "p", expected_type="DECIMAL(22,2)"),
        _check("instant", "logical_type", "instant", expected_type="timestamp"),
        _check("wall", "logical_type", "wall", expected_type="timestamp_ntz"),
        _check("not_instant", "logical_type", "wall", expected_type="timestamp"),
        _check("flag", "logical_type", "flag", expected_type="boolean"),
        _check("text", "logical_type", "text", expected_type="string"),
        _check("binary", "logical_type", "binary", expected_type="binary"),
        _check("day", "logical_type", "day", expected_type="date"),
    ]
    result = _evaluate(frame, checks, aggregate={"all": [check["name"] for check in checks]})
    assert [fact.outcome for fact in result.facts.checks] == [
        "PASS", "FAIL", "FAIL", "PASS", "PASS", "FAIL", "PASS", "PASS", "FAIL",
        "PASS", "PASS", "PASS", "PASS",
    ]
    assert result.facts.scope_rows is None
    assert result.group_pass_masks is None


@pytest.mark.parametrize(("operator", "expected"), [("all", "FAIL"), ("any", "UNDETERMINED")])
def test_dependency_skip_does_not_claim_a_structural_failure_hidden_by_any(operator, expected):
    result = _evaluate(
        pl.DataFrame({"x": ["no", None]}).lazy(),
        [
            _check("type", "logical_type", "x", expected_type="BIGINT"),
            _check("range", "range", "x", min=0),
            _check("present", "not_null", "x"),
            _check("count", "row_count", min=1),
        ],
        groups=[_group("must_range", {"all": ["range"]}),
                _group("must_exist", {"all": ["present"]}, acceptance={"max_invalid_rows": 1})],
        aggregate={operator: ["type", "count"]},
    )
    checks = _checks(result)
    assert checks["type"].outcome == "FAIL"
    assert checks["range"].outcome == "NOT_EVALUATED_DEPENDENCY"
    assert checks["present"].census.invalid_rows == 1
    unknown = result.facts.groups[0].census
    assert unknown.scope_rows == 2 and unknown.invalid_rows is unknown.invalid_row_rate is None
    assert result.group_pass_masks.collect().to_dict(as_series=False) == {"must_exist": [True, False]}
    assert result.facts.overall_verdict == expected
    assert result.facts.evaluation_status == "PARTIAL"
    assert result.facts.evaluation_complete is False


def test_independent_required_dependency_error_dominates_known_structural_failure():
    result = _evaluate(
        pl.DataFrame({"x": [1, 2]}).lazy(),
        [
            _check("missing", "required_column", "other"),
            _check("dep", "not_null", "other"),
            _check("unknown", "not_null", "different"),
            _check("ready", "not_null", "x"),
            _check("count", "row_count", min=1),
        ],
        groups=[_group("core", {"any": ["ready", {"all": ["dep", "unknown"]}]})],
        aggregate={"all": ["missing", "count"]},
    )
    checks = _checks(result)
    assert checks["missing"].outcome == "FAIL"
    assert checks["dep"].outcome == "NOT_EVALUATED_DEPENDENCY"
    assert checks["unknown"].outcome == "ERROR"
    assert checks["ready"].outcome == "PASS"
    assert result.facts.groups[0].census.invalid_rows is None
    assert result.facts.overall_verdict == "UNDETERMINED"
    assert result.group_pass_masks is None


def test_a_masked_structural_failure_cannot_explain_an_unrelated_aggregate_failure():
    result = _evaluate(
        pl.DataFrame({"x": [1]}).lazy(),
        [
            _check("missing", "required_column", "other"),
            _check("dep", "not_null", "other"),
            _check("present", "required_column", "x"),
            _check("count", "row_count", min=2),
        ],
        groups=[_group("pending", {"all": ["dep"]})],
        aggregate={"all": [{"any": ["missing", "present"]}, "count"]},
    )
    assert _checks(result)["dep"].outcome == "NOT_EVALUATED_DEPENDENCY"
    assert result.facts.groups[-1].verdict == "FAIL"
    assert result.facts.overall_verdict == "UNDETERMINED"


def test_structural_failures_can_prove_unsatisfied_any_together():
    result = _evaluate(
        pl.DataFrame({"x": [1]}).lazy(),
        [
            _check("a_exists", "required_column", "a"),
            _check("b_exists", "required_column", "b"),
            _check("a_dep", "not_null", "a"),
            _check("b_dep", "not_null", "b"),
        ],
        groups=[_group("a", {"all": ["a_dep"]}), _group("b", {"all": ["b_dep"]})],
        aggregate={"any": ["a_exists", "b_exists"]},
    )
    assert [_checks(result)[name].outcome for name in ("a_dep", "b_dep")] == [
        "NOT_EVALUATED_DEPENDENCY", "NOT_EVALUATED_DEPENDENCY",
    ]
    assert result.facts.scope_rows is None
    assert result.facts.overall_verdict == "FAIL"


@pytest.mark.parametrize(("empty", "row_verdict", "overall"), [
    ("accept", "NOT_APPLICABLE", "PASS"),
    ("reject", "FAIL", "FAIL"),
    ("undetermined", "UNDETERMINED", "UNDETERMINED"),
])
def test_confirmed_empty_policy_has_zero_census_and_undefined_rate(empty, row_verdict, overall):
    result = _evaluate(
        pl.DataFrame(schema={"x": pl.Date}).lazy(),
        [_check("known_date", "accepted_values", "x", values=["2024-02-29"])],
        groups=[_group("dates", {"all": ["known_date"]})], empty_selection=empty,
    )
    group = result.facts.groups[0]
    assert group.verdict == row_verdict
    assert group.census.scope_rows == group.census.applicable_rows == group.census.invalid_rows == 0
    assert group.census.invalid_row_rate is None
    assert result.group_pass_masks.collect().height == 0
    assert result.facts.overall_verdict == overall
    assert result.facts.evaluation_complete


def test_empty_waiver_preserves_independent_row_count_failure():
    result = _evaluate(
        pl.DataFrame(schema={"x": pl.Int64}).lazy(),
        [_check("present", "not_null", "x"), _check("count", "row_count", min=1)],
        groups=[_group("core", {"all": ["present"]})],
        aggregate={"all": ["count"]}, empty_selection="accept",
    )
    assert _checks(result)["count"].observed_count == 0
    assert _checks(result)["count"].outcome == "FAIL"
    assert result.facts.overall_verdict == "FAIL"


def test_monitoring_only_has_no_required_acceptance_basis():
    frame = pl.DataFrame({"x": [1]}).lazy()
    result = _evaluate(frame, [_check("present", "not_null", "x", monitoring_only=True)])
    assert _checks(result)["present"].outcome == "PASS"
    assert result.facts.overall_verdict == "NOT_EVALUATED"


@pytest.mark.parametrize(("rate", "count", "verdict"), [
    (Decimal("0.5"), 1, "PASS"),
    (Decimal("0.49999999999999999999999999999999999999"), 1, "FAIL"),
    (Decimal("1e-10000000"), 1, "FAIL"),
    (Decimal("0.5"), 0, "FAIL"),
])
def test_tolerance_uses_exact_ratio_and_both_bounds(rate, count, verdict):
    with localcontext() as context:
        context.prec = 2
        result = _evaluate(
            pl.DataFrame({"x": [1, None]}).lazy(), [_check("present", "not_null", "x")],
            groups=[_group("core", {"all": ["present"]},
                           acceptance={"max_invalid_row_rate": rate, "max_invalid_rows": count})],
        )
    assert result.facts.groups[0].verdict == verdict
    assert result.facts.groups[0].census.invalid_row_rate == Fraction(1, 2)


@pytest.mark.parametrize(("dtype", "check"), [
    (pl.Int8, _check("overflow", "range", "x", max=128)),
    (pl.Int16, _check("overflow", "accepted_values", "x", values=[-32769])),
    (pl.Float32, _check("rounded", "range", "x", min=16777217)),
    (pl.Float64, _check("rounded", "range", "x", min=Decimal("0.1"))),
    (pl.Decimal(4, 2), _check("rounded", "range", "x", min=Decimal("1.234"))),
    (pl.Decimal(20, 4), _check("wide", "range", "x", min=1)),
    (pl.Date, _check("noncanonical", "accepted_values", "x", values=["20240229"])),
    (pl.Float64, _check("float_membership", "accepted_values", "x", values=[Decimal("0.5")])),
])
def test_unqualified_or_inexact_literals_fail_before_row_actions(dtype, check, monkeypatch):
    def fail_if_collected(*args, **kwargs):
        pytest.fail("Inexpressible literal submitted a row action")

    monkeypatch.setattr(pl.LazyFrame, "collect", fail_if_collected)
    with pytest.raises(ConfigurationError, match="Quality"):
        _evaluate(
            pl.DataFrame(schema={"x": dtype}).lazy(), [check],
            groups=[_group("core", {"all": [check["name"]]})],
        )


@pytest.mark.parametrize("monitoring_only", [False, True])
def test_real_native_batch_failure_keeps_independent_facts(monitoring_only, monkeypatch):
    candidate = pl.DataFrame({"bad": ["not-a-number"], "safe": [1]}).lazy()
    original_predicate = quality._predicate

    def inject_native_failure(check, dtype):
        if check.name == "bad":
            return pl.col("bad").cast(pl.Int8).is_not_null()
        return original_predicate(check, dtype)

    monkeypatch.setattr(quality, "_predicate", inject_native_failure)
    result = _evaluate(
        candidate,
        [_check("safe", "not_null", "safe", monitoring_only=not monitoring_only),
         _check("bad", "not_null", "bad", monitoring_only=monitoring_only),
         _check("count", "row_count", min=1)],
        groups=[_group("core", {"all": ["safe" if monitoring_only else "bad"]})],
        aggregate={"all": ["count"]},
    )
    facts = _checks(result)
    assert facts["safe"].outcome == facts["count"].outcome == "PASS"
    assert facts["bad"].outcome == "ERROR"
    assert facts["bad"].reason_code == "NATIVE_BATCH_ERROR"
    assert facts["bad"].census.invalid_rows is None
    assert result.facts.scope_rows == 1
    assert result.facts.overall_verdict == ("PASS" if monitoring_only else "UNDETERMINED")
    assert result.facts.evaluation_status == "PARTIAL"
    assert result.facts.evaluation_complete is False


@pytest.mark.parametrize("rules", [2, 60])
def test_required_and_monitoring_have_bounded_scalar_actions(rules, monkeypatch, tmp_path):
    path = tmp_path / "candidate.parquet"
    pl.DataFrame({"x": [1, 2, 3]}).write_parquet(path)
    original_collect = pl.LazyFrame.collect
    actions = []

    def trace_collect(query, *args, **kwargs):
        result = original_collect(query, *args, **kwargs)
        graph = query.show_graph(show=False, raw_output=True, plan_stage="physical")
        actions.append((query.explain(), graph, result.height))
        return result

    monkeypatch.setattr(pl.LazyFrame, "collect", trace_collect)
    checks = [_check(f"rule_{i}", "range", "x", min=i, monitoring_only=i % 2 == 1) for i in range(rules)]
    result = _evaluate(
        pl.scan_parquet(path), checks,
        groups=[_group("core", {"all": [check["name"] for check in checks[::2]]})],
    )
    assert [height for _, _, height in actions] == [1, 1, 1]
    assert all("strict_cast(UInt64).sum()" in plan for plan, _, _ in actions[1:])
    assert all(graph.count("Parquet SCAN") == 1 for _, graph, _ in actions)
    assert len(result.facts.checks) == rules


def test_inline_policy_can_evaluate_only_the_supplied_candidate():
    profile = QualityProfile(name="p", checks=[_check("count", "row_count", min=2)])
    policy = QualityPolicy(
        name="policy", actions={"inline": {"action": "block"}},
        aggregate={"composition": {"all": ["count"]}},
    )
    candidate = pl.DataFrame({"x": [1]}).lazy()
    assert evaluate_quality(candidate, profile, policy, mode="inline").facts.overall_verdict == "FAIL"


def test_row_limit_collects_a_sentinel_and_rejects_oversize_before_predicate_batch(monkeypatch):
    original_collect = pl.LazyFrame.collect
    actions = []

    def trace_collect(query, *args, **kwargs):
        result = original_collect(query, *args, **kwargs)
        actions.append(result.item())
        return result

    monkeypatch.setattr(pl.LazyFrame, "collect", trace_collect)
    with pytest.raises(EngineError, match="row limit") as rejected:
        _evaluate(
            pl.DataFrame({"x": [1, 2, 3, 4]}).lazy(), [_check("present", "not_null", "x")],
            groups=[_group("core", {"all": ["present"]})], row_limit=2,
        )
    assert rejected.value.details["reason_code"] == "CANDIDATE_ROW_LIMIT"
    assert actions == [3]


def test_row_limit_allows_a_complete_selection_at_the_limit():
    result = _evaluate(
        pl.DataFrame({"x": [None, 1]}).lazy(),
        [_check("count", "row_count", min=2, max=2)],
        aggregate={"all": ["count"]}, row_limit=2,
    )
    assert _checks(result)["count"].observed_count == 2
    assert result.facts.overall_verdict == "PASS"


def test_scope_read_failure_is_not_an_empty_result():
    candidate = pl.DataFrame({"x": ["invalid"]}).lazy().filter(pl.col("x").cast(pl.Int8) >= 0)
    with pytest.raises(EngineError, match="establish the candidate scope") as failure:
        _evaluate(candidate, [_check("count", "row_count", max=0)], aggregate={"all": ["count"]})
    assert failure.value.details["reason_code"] == "CANDIDATE_SCOPE_ERROR"
    assert "invalid" not in str(failure.value)
