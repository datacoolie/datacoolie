import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext

import pytest

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines.data_types import LogicalKind, ResolvedDataType
from datacoolie.quality._semantics import CheckFact, RowCensus, count_fact, evaluate_policy, row_check_fact
from datacoolie.quality.results import (
    ResultContext,
    build_bundle,
    freeze_evidence,
    project_reporting_rows,
    validate_bundle,
    validate_stage_pair,
)
from datacoolie.quality.results._wire import canonical_json, parse_record


_TIME = datetime(2026, 11, 28, 8, tzinfo=timezone(timedelta(hours=7)))
_TARGET = {
    "connection_id": "conn-1", "connection_name": "silver", "table": "orders",
    "schema_name": "sales", "workspace_id": "default",
}


def _context(mode="inline", **kwargs):
    fields = (
        {"dataflow_id": "orders-flow", "dataflow_run_id": "etl-1", "attempt_number": 1}
        if mode == "inline" else {"assessment_run_id": "audit-1", "assessment_name": "audit"}
    )
    scope = (
        {"kind": "transformed_candidate"}
        if mode == "inline" else {"kind": "full", "snapshot": {"kind": "delta", "version": 42}}
    )
    base = dict(
        quality_run_id="qr:đ%", mode=mode, evaluated_at=_TIME, target=_TARGET,
        evaluation_scope=scope, **fields,
    )
    return ResultContext(**(base | kwargs))


def _scenario(*, partial=False, empty=False, provenance="spark"):
    profile = QualityProfile(name="p", checks=[
        {"name": "café:%", "type": "accepted_values", "column": "private", "values": ["sensitive-value"]},
        {"name": "count", "type": "row_count", "min": 0},
        {"name": "type", "type": "logical_type", "column": "id", "expected_type": "BIGINT"},
    ])
    policy = QualityPolicy(
        name="rule", actions={"inline": {"action": "block"}, "standalone": {"action": "report"}},
        row_groups=[
            {"name": "aggregate", "composition": {"all": ["café:%"]},
             "acceptance": {"max_invalid_row_rate": Decimal("0.33333333333333334")}},
            {"name": "row:aggregate", "composition": {"any": ["café:%"]},
             "acceptance": {"max_invalid_rows": 1}},
        ],
        aggregate={"composition": {"all": ["count", "type"]}},
        empty_selection="accept",
    )
    scope = 0 if empty else 3
    invalid = 0 if empty else 1
    row = RowCensus.determined(scope, invalid)
    observations = {
        "café:%": (
            CheckFact("café:%", "accepted_values", False, "ERROR", "NATIVE_BATCH_ERROR", census=RowCensus(scope))
            if partial else row_check_fact(profile.checks[0], scope, invalid)
        ),
        "count": count_fact(profile.checks[1], scope),
        "type": CheckFact("type", "logical_type", False, "PASS", observed_type=ResolvedDataType(
            LogicalKind.SIGNED_INTEGER, f"private-native-{provenance}", provenance, bit_width=64
        )),
    }
    rows = {} if partial else {group.name: row for group in policy.row_groups}
    return profile, policy, evaluate_policy(profile, policy, observations, scope, rows)


def _freeze(context=None, **options):
    profile, policy, facts = _scenario(**options)
    return freeze_evidence(context or _context(), facts, profile=profile, policy=policy)


def _terminal(context=None, **options):
    context = context or _context()
    return build_bundle(
        _freeze(context, **options),
        stage="terminal", action_outcome="ALLOWED" if context.mode == "inline" else "REPORT_ONLY",
    )


def _rewrite(bundle, index, **fields):
    records = bundle.payload.splitlines()
    record = json.loads(records[index])
    record.update(fields)
    records[index] = json.dumps(record).encode()
    return b"\n".join([*records, b""])


def test_reporting_projects_the_same_target_with_distinct_scopes():
    inline = project_reporting_rows(_terminal())
    standalone = project_reporting_rows(_terminal(_context("standalone", quality_run_id="audit-qr")))

    assert inline.run["target"] == standalone.run["target"] == _TARGET
    assert inline.run["evaluation_scope"] == {"kind": "transformed_candidate"}
    assert inline.run["dataflow_id"] == "orders-flow"
    assert inline.run["dataflow_run_id"] == "etl-1"
    assert standalone.run["evaluation_scope"] == {"kind": "full", "snapshot": {"kind": "delta", "version": 42}}
    assert standalone.run["assessment_name"] == "audit"
    assert "dataflow_id" not in standalone.run
    for result in (inline, standalone):
        run_id = result.run["quality_run_id"]
        assert len({(row["quality_run_id"], row["group_id"]) for row in result.groups}) == len(result.groups) == 3
        assert len({(row["quality_run_id"], row["check_instance_id"]) for row in result.checks}) == len(result.checks) == 3
        assert all(row["quality_run_id"] == run_id for row in (*result.groups, *result.checks))
        assert len(result.checks[0]["group_ids"]) == 2
    assert project_reporting_rows(_terminal()) == inline


def test_legacy_draft_projects_unknown_target_and_flow_as_null():
    bundle = _terminal()
    records = [parse_record(line) for line in bundle.payload.splitlines()]
    first = records[0]
    del first["target"], first["dataflow_id"]
    first.update(dataset="sales.orders", evaluation_scope={
        "kind": "transformed_candidate",
        "selection_fingerprint": "sha256:832b32e78c17264ed53289316ab394866cf953c5384f3c2d9597e6e3d9556e2d",
    })
    for record in records:
        record["quality_result_schema_version"] = "1.0"
    legacy = replace(bundle, payload=b"".join(canonical_json(record) + b"\n" for record in records))
    reporting = project_reporting_rows(legacy)
    assert reporting.run["dataset"] == "sales.orders"
    assert reporting.run["target"] is reporting.run["dataflow_id"] is None
    assert reporting.run["dataflow_run_id"] == "etl-1"


def test_reporting_projection_excludes_decision_and_rejects_a_forged_envelope():
    evidence = _freeze()
    decision = build_bundle(evidence, stage="decision", action_outcome="NOT_APPLICABLE", requested_action="ALLOWED")
    with pytest.raises(ConfigurationError) as failure:
        project_reporting_rows(decision)
    assert failure.value.details["reason_code"] == "REPORTING_REQUIRES_TERMINAL"
    with pytest.raises(ConfigurationError) as failure:
        project_reporting_rows(replace(_terminal(), record_count=1))
    assert failure.value.details["reason_code"] == "RECEIPT_BUNDLE_MISMATCH"


def test_stage_ids_and_shared_record_bytes_survive_changed_metadata_object():
    profile, policy, facts = _scenario()
    evidence = freeze_evidence(_context(), facts, profile=profile, policy=policy)
    decision = build_bundle(evidence, stage="decision", action_outcome="NOT_APPLICABLE", requested_action="ALLOWED")
    profile.checks[1].min = 999
    terminal = build_bundle(evidence, stage="terminal", action_outcome="BLOCKED")
    validate_stage_pair(decision.payload, terminal.payload)
    first, *first_children = validate_bundle(decision.payload)
    last, *last_children = validate_bundle(terminal.payload)
    assert first["quality_run_id"] == last["quality_run_id"] == "qr:đ%"
    assert first["record_id"] == "run:qr%3A%C4%91%25:decision"
    assert last["record_id"] == "run:qr%3A%C4%91%25:terminal"
    assert terminal.publication_id == "publication:qr%3A%C4%91%25:terminal"
    assert decision.publication_id != terminal.publication_id
    assert decision.payload.splitlines()[1:] == terminal.payload.splitlines()[1:]
    assert first_children == last_children
    assert [group["group_id"] for group in first_children[:3]] == ["row:aggregate", "row:row%3Aaggregate", "aggregate"]
    assert first_children[3]["record_id"] == "check:qr%3A%C4%91%25:caf%C3%A9%3A%25"
    assert first_children[3]["group_ids"] == ["row:aggregate", "row:row%3Aaggregate"]
    assert first_children[4]["expectation"] == {"min": 0}
    assert first["result_group_count"] == first["result_check_count"] == 3
    assert terminal.record_count == decision.record_count == 7
    assert b"sensitive-value" not in decision.payload
    assert b"private-native" not in decision.payload
    assert b"metadata_fingerprint" not in terminal.payload
    assert terminal == build_bundle(evidence, stage="terminal", action_outcome="BLOCKED")
    assert decision.payload_digest == "sha256:1baa9bbb477f50c10b9d7f39df1f9ef90566167065d5cb17877b1bdb94d8284b"
    assert terminal.payload_digest == "sha256:cae9c3ced40338a726e074bd4f5b705f06b212ba41afaaf3f0e17920ae5e7b5a"


def test_stage_pair_detects_conflicting_bytes_and_changed_run_context():
    evidence = _freeze()
    decision = build_bundle(evidence, stage="decision", action_outcome="NOT_APPLICABLE", requested_action="ALLOWED")
    terminal = build_bundle(evidence, stage="terminal", action_outcome="BLOCKED")
    for payload, reason in (
        (_rewrite(terminal, 5, expectation={"min": 1}), "STAGE_EVIDENCE_MISMATCH"),
        (_rewrite(terminal, 0, target=_TARGET | {"table": "other-table"}), "STAGE_RUN_MISMATCH"),
    ):
        with pytest.raises(ConfigurationError) as failed:
            validate_stage_pair(decision.payload, payload)
        assert failed.value.details["reason_code"] == reason


def test_output_canonical_bytes_are_engine_neutral_and_round_rate_once():
    with localcontext() as context:
        context.prec = 2
        polars = _terminal(_context("standalone"), provenance="Polars")
        spark = _terminal(_context("standalone"), provenance="Spark")
    assert polars.payload == spark.payload
    assert b'"invalid_row_rate":0.33333333333333333' in polars.payload
    run, *records = validate_bundle(polars.payload)
    assert run["evaluated_at"] == "2026-11-28T01:00:00Z"
    assert run["assessment_run_id"] == "audit-1"
    assert "dataflow_run_id" not in run
    assert records[-1]["observed_metrics"] == [
        {"name": "logical_type", "value": "signed_integer(64)", "unit": "type", "denominator": None},
    ]
    assert polars.payload.endswith(b"\n")


def test_empty_and_incomplete_measurement_remain_distinct():
    empty = validate_bundle(_terminal(empty=True).payload)
    partial = validate_bundle(_terminal(partial=True).payload)
    assert empty[0]["overall_verdict"] == "PASS"
    assert partial[0]["overall_verdict"] == "UNDETERMINED"
    assert empty[1]["scope_rows"] == empty[1]["invalid_rows"] == 0
    assert partial[1]["scope_rows"] == 3 and partial[1]["invalid_rows"] is None
    assert empty[1]["invalid_row_rate"] is partial[1]["invalid_row_rate"] is None
    assert empty[4]["failed_rows"] == 0
    assert partial[4]["failed_rows"] is None


def test_partial_evaluation_keeps_target_and_scope_for_its_measured_evidence():
    payload = _rewrite(_terminal(partial=True), 0, evaluation_scope=None)
    with pytest.raises(ConfigurationError) as failed:
        validate_bundle(payload)
    assert failed.value.details["reason_code"] == "WIRE_SCHEMA"


def test_unresolved_preflight_emits_run_only_with_explicit_unknowns():
    evidence = freeze_evidence(
        _context("standalone", target=None, evaluation_scope=None, error_code="SOURCE_NOT_READY"), None,
    )
    bundle = build_bundle(evidence, stage="terminal", action_outcome="NOT_APPLICABLE")
    (run,) = validate_bundle(bundle.payload)
    assert run["evaluation_status"] == "FAILED"
    assert run["target"] is run["evaluation_scope"] is run["profile_ref"] is None
    assert run["result_group_count"] is run["result_check_count"] is None
    assert run["error_code"] == "SOURCE_NOT_READY"
    reporting = project_reporting_rows(bundle)
    assert reporting.groups == reporting.checks == ()


def test_real_polars_facts_feed_result_builder_without_adapter_changes():
    import polars as pl

    from datacoolie.engines._polars.quality import evaluate_quality

    profile, policy, _ = _scenario()
    frame = pl.DataFrame({"id": [1, 2, 3], "private": ["sensitive-value", "sensitive-value", None]}).lazy()
    facts = evaluate_quality(frame, profile, policy, mode="standalone").facts
    evidence = freeze_evidence(_context("standalone"), facts, profile=profile, policy=policy)
    result = build_bundle(evidence, stage="terminal", action_outcome="REPORT_ONLY")
    run, first_group, *_ = validate_bundle(result.payload)
    assert run["overall_verdict"] == "PASS"
    assert first_group["scope_rows"] == 3 and first_group["invalid_rows"] == 1
    assert b"sensitive-value" not in result.payload


@pytest.mark.parametrize(("index", "fields", "expected"), [
    (0, {"metadata_fingerprint": "sha256:old"}, "WIRE_SCHEMA"),
    (0, {"target": {"connection_name": "silver", "table": "orders", "credential": "secret"}}, "WIRE_SCHEMA"),
    (0, {"target": None}, "WIRE_SCHEMA"),
    (0, {"dataflow_id": None}, "INLINE_IDENTITY"),
    (0, {"evaluation_scope": {"kind": "full"}}, "SCOPE_MODE"),
    (0, {"evaluation_scope": {"kind": "transformed_candidate", "snapshot": {"kind": "delta", "version": 1}}},
     "INLINE_SNAPSHOT"),
    (0, {"evaluated_at": "2026-02-30T00:00:00Z"}, "WIRE_SCHEMA"),
    (0, {"result_check_count": 4}, "BUNDLE_COUNT_MISMATCH"),
    (0, {"result_check_count": None}, "UNKNOWN_MEMBERSHIP"),
    (0, {"evaluation_complete": False}, "COMPLETENESS_STATUS"),
    (0, {"result_stage": "decision", "record_id": "run:qr%3A%C4%91%25:decision",
         "requested_action": "ALLOWED"}, "STAGE_ACTION"),
    (0, {"assessment_name": "audit"}, "INLINE_IDENTITY"),
    (1, {"applicable_rows": 1}, "APPLICABLE_CENSUS"),
    (1, {"invalid_row_rate": 0.2}, "RATE_CENSUS_MISMATCH"),
    (1, {"scope_rows": True}, "WIRE_SCHEMA"),
    (1, {"max_invalid_row_rate": 1.1}, "WIRE_SCHEMA"),
    (4, {"quality_result_schema_version": "1.0"}, "BUNDLE_VERSION_MISMATCH"),
    (4, {"group_ids": ["row:aggregate", "row:aggregate"]}, "WIRE_SCHEMA"),
    (4, {"group_ids": ["not-in-this-bundle"]}, "UNKNOWN_GROUP_REFERENCE"),
    (4, {"expectation": {"values": ["sensitive-value"]}}, "UNSAFE_EXPECTATION"),
    (4, {"reason_code": "raw exception with credentials"}, "INVALID_REASON_CODE"),
    (4, {"observed_metrics": [{"name": "rate", "unit": "ratio", "value": 0.5}]}, "RATE_DENOMINATOR"),
    (4, {"observed_metrics": [{"name": "rate", "unit": "ratio", "value": "0.5", "denominator": 2}]},
     "INVALID_RATIO_METRIC"),
    (4, {"quality_run_id": "another-run"}, "RUN_MEMBERSHIP"),
    (4, {"record_id": "check:wrong-run:wrong-check"}, "RESULT_RECORD_ID"),
    (4, {"record_id": "group:qr%3A%C4%91%25:row%3Aaggregate"}, "DUPLICATE_RECORD_ID"),
])
def test_semantic_validator_rejects_inconsistent_evidence(index, fields, expected):
    with pytest.raises(ConfigurationError) as failed:
        validate_bundle(_rewrite(_terminal(), index, **fields))
    assert failed.value.details["reason_code"] == expected
    assert "credentials" not in str(failed.value)
    assert "sensitive-value" not in str(failed.value)


@pytest.mark.parametrize("version", [-1, True, "42"])
def test_standalone_snapshot_requires_a_non_negative_integer_version(version):
    payload = _rewrite(_terminal(_context("standalone")), 0, evaluation_scope={
        "kind": "full", "snapshot": {"kind": "delta", "version": version},
    })
    with pytest.raises(ConfigurationError) as failed:
        validate_bundle(payload)
    assert failed.value.details["reason_code"] == "WIRE_SCHEMA"


@pytest.mark.parametrize(("payload", "expected"), [
    (b"{}", "JSONL_FRAMING"),
    (b"{}\r\n", "JSONL_FRAMING"),
    (b'{"match":1,"match":2}\n', "DUPLICATE_JSON_KEY"),
    (b'{"value":NaN}\n', "NON_FINITE_JSON"),
    (b'{"x":"' + b"x" * 4097 + b'"}\n', "FIELD_SIZE"),
    (b'{"x":' + b"[" * 17 + b"]" * 17 + b"}\n", "MAX_DEPTH"),
    (b"{}\n" * 135, "BUNDLE_RECORD_LIMIT"),
])
def test_validator_bounds_and_wire_framing(payload, expected):
    with pytest.raises(ConfigurationError) as failed:
        validate_bundle(payload)
    assert failed.value.details["reason_code"] == expected
