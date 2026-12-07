"""Shape and cross-record validation of Quality wire evidence."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from fractions import Fraction
from typing import Any

from datacoolie.quality.results._records import (
    CheckRecord,
    GroupRecord,
    LegacyScopeRecord,
    ReceiptRecord,
    RunRecord,
    ScopeRecord,
    validate_shape,
)
from datacoolie.quality.results._wire import (
    MAX_BUNDLE_BYTES,
    MAX_RECORDS,
    UTC_TIMESTAMP,
    WIRE_CODE,
    check_bounds,
    parse_record,
    rate_decimal,
    require,
    wire_id,
)


_INCOMPLETE = {"ERROR", "UNSUPPORTED", "NOT_EVALUATED_DEPENDENCY"}
_EXPECTATIONS = {
    "required_column": frozenset(),
    "logical_type": frozenset({"logical_type"}),
    "not_null": frozenset(),
    "accepted_values": frozenset(),
    "range": frozenset(),
    "row_count": frozenset({"min", "max"}),
}


_RECORD_TYPES = {
    "quality_run_result": RunRecord,
    "quality_group_result": GroupRecord,
    "quality_check_result": CheckRecord,
}


def _timestamp(value: str) -> None:
    require(bool(UTC_TIMESTAMP.fullmatch(value)), "NON_UTC_TIMESTAMP")
    try:
        datetime.fromisoformat(value)
    except ValueError:
        require(False, "WIRE_SCHEMA")


def _code(value: str | None) -> None:
    require(value is None or bool(WIRE_CODE.fullmatch(value)), "INVALID_REASON_CODE")


def _validate_run(run: dict[str, Any], groups: list[dict], checks: list[dict]) -> None:
    _timestamp(run["evaluated_at"])
    if run.get("observed_at") is not None:
        _timestamp(run["observed_at"])
    _code(run.get("error_code"))

    inline = run["mode"] == "inline"
    decision = run["result_stage"] == "decision"
    scope = run["evaluation_scope"]
    legacy = run["quality_result_schema_version"] == "1.0"
    if legacy:
        require("dataset" in run and "target" not in run and "dataflow_id" not in run, "WIRE_SCHEMA")
    else:
        require("target" in run and "dataset" not in run, "WIRE_SCHEMA")
    if scope is not None:
        validate_shape(scope, LegacyScopeRecord if legacy else ScopeRecord)
        require(scope["kind"] == ("transformed_candidate" if inline else "full"), "SCOPE_MODE")
        require(not inline or scope.get("snapshot") is None, "INLINE_SNAPSHOT")
    require(not decision or "requested_action" in run, "WIRE_SCHEMA")
    if inline:
        require("dataflow_run_id" in run and "attempt_number" in run, "WIRE_SCHEMA")
        require("assessment_name" not in run and "assessment_run_id" not in run, "INLINE_IDENTITY")
        require(run.get("requested_action") != "REPORT_ONLY", "INLINE_ACTION")
        allowed = ("BLOCKED", "NOT_APPLICABLE") if decision else ("ALLOWED", "BLOCKED", "NOT_APPLICABLE")
    else:
        require("assessment_name" in run and "assessment_run_id" in run and not decision, "WIRE_SCHEMA")
        require(not ({"attempt_number", "dataflow_id", "dataflow_run_id"} & run.keys()), "STANDALONE_IDENTITY")
        require(run.get("requested_action") in (None, "REPORT_ONLY"), "STANDALONE_ACTION")
        allowed = ("REPORT_ONLY", "NOT_APPLICABLE")
    require(run["action_outcome"] in allowed, "STAGE_ACTION")

    status = run["evaluation_status"]
    for key, records in (("result_group_count", groups), ("result_check_count", checks)):
        count = run[key]
        if count is None:
            require(status == "FAILED" and not groups and not checks, "UNKNOWN_MEMBERSHIP")
            require(run.get("error_code") and run["action_outcome"] != "ALLOWED", "PREFLIGHT_EVIDENCE")
        else:
            require(count == len(records), "BUNDLE_COUNT_MISMATCH")

    incomplete = sum(check["outcome"] in _INCOMPLETE for check in checks)
    require(run["evaluation_complete"] == (status == "COMPLETED"), "COMPLETENESS_STATUS")
    if not legacy and (status == "COMPLETED" or groups or checks):
        require(run["target"] and scope and run["profile_ref"] and run["policy_ref"], "WIRE_SCHEMA")
        require(not inline or run.get("dataflow_id"), "INLINE_IDENTITY")
    if status == "COMPLETED":
        if legacy:
            require(run["dataset"] and scope and run["profile_ref"] and run["policy_ref"], "WIRE_SCHEMA")
        require(not incomplete, "INCOMPLETE_CHECK_EVIDENCE")
        require(all(group["group_kind"] != "row_acceptance" or group["undetermined_rows"] == 0
                    for group in groups), "INCOMPLETE_GROUP_EVIDENCE")
    if status == "SKIPPED":
        require(not groups and not checks and run["overall_verdict"] == "NOT_EVALUATED", "SKIPPED_EVIDENCE")
    if status == "PARTIAL":
        require(0 < incomplete < len(checks), "PARTIAL_EVIDENCE")
    if status == "FAILED":
        require(incomplete == len(checks) and run["overall_verdict"] == "UNDETERMINED", "FAILED_EVALUATION")
    if any(check["outcome"] in ("ERROR", "UNSUPPORTED") and not check.get("monitoring_only")
           for check in checks):
        require(run["overall_verdict"] == "UNDETERMINED", "REQUIRED_ERROR_VERDICT")


def _validate_group(group: dict[str, Any]) -> None:
    if group["group_kind"] != "row_acceptance":
        return
    require({"scope_rows", "applicable_rows", "valid_rows", "invalid_rows", "not_applicable_rows",
             "undetermined_rows", "invalid_row_rate"} <= group.keys(), "WIRE_SCHEMA")
    scope, applicable = group["scope_rows"], group["applicable_rows"]
    valid, invalid = group["valid_rows"], group["invalid_rows"]
    excluded, unknown = group["not_applicable_rows"], group["undetermined_rows"]
    if all(value is not None for value in (applicable, valid, invalid, unknown)):
        require(applicable == valid + invalid + unknown, "APPLICABLE_CENSUS")
    if all(value is not None for value in (scope, applicable, excluded)):
        require(scope == applicable + excluded, "SCOPE_CENSUS")
    if scope is not None:
        require(all(value is None or value <= scope for value in (applicable, valid, invalid, excluded, unknown)),
                "COUNT_EXCEEDS_SCOPE")
    rate = group["invalid_row_rate"]
    if not all(value is not None for value in (scope, applicable, valid, invalid, excluded, unknown)):
        require(rate is None, "INCOMPLETE_RATE")
    elif not applicable or unknown:
        require(rate is None, "INCOMPLETE_RATE")
    else:
        require(rate == rate_decimal(Fraction(invalid, applicable)), "RATE_CENSUS_MISMATCH")


def _validate_check(check: dict[str, Any], group_ids: set[str]) -> None:
    related = check.get("group_ids", ())
    require(len(set(related)) == len(related), "WIRE_SCHEMA")
    require(group_ids.issuperset(related), "UNKNOWN_GROUP_REFERENCE")
    require(not related or not check.get("monitoring_only"), "MONITORING_GROUP_REFERENCE")
    check_type = check["check_type"]
    require(check_type in _EXPECTATIONS, "UNSUPPORTED_CHECK_TYPE")
    expectation = check.get("expectation", {})
    require(_EXPECTATIONS[check_type].issuperset(expectation), "UNSAFE_EXPECTATION")
    if check_type == "row_count":
        require(all(type(value) is int and value >= 0 for value in expectation.values()), "ROW_COUNT_EXPECTATION")
        if "min" in expectation and "max" in expectation:
            require(expectation["min"] <= expectation["max"], "ROW_COUNT_EXPECTATION")
    if "logical_type" in expectation:
        require(isinstance(expectation["logical_type"], str) and expectation["logical_type"],
                "LOGICAL_TYPE_EXPECTATION")
    if check["outcome"] in _INCOMPLETE:
        require(check.get("failed_rows") is None, "UNMEASURED_FAILED_ROWS")


def _validate_measurements(record: dict[str, Any]) -> None:
    _code(record.get("reason_code"))
    metrics = record.get("observed_metrics", ())
    require(len({metric["name"] for metric in metrics}) == len(metrics), "DUPLICATE_METRIC")
    for metric in metrics:
        value = metric["value"]
        if metric["unit"] == "ratio":
            require("denominator" in metric and metric["denominator"] is not None, "RATE_DENOMINATOR")
            require(value is None or (type(value) is not bool and isinstance(value, (int, Decimal))
                                      and 0 <= value <= 1 and metric["denominator"] > 0),
                    "INVALID_RATIO_METRIC")
            if value is not None and metric["name"] == "invalid_row_rate" and record.get("failed_rows") is not None:
                require(value == rate_decimal(Fraction(record["failed_rows"], metric["denominator"])),
                        "RATE_CENSUS_MISMATCH")
        elif metric["name"] == "row_count":
            require(metric["unit"] == "rows" and (value is None or type(value) is int and value >= 0),
                    "ROW_COUNT_METRIC")
        elif isinstance(value, str):
            require(metric["name"] == "logical_type" and metric["unit"] == "type", "UNKNOWN_CATEGORICAL_METRIC")


def validate_bundle(payload: bytes) -> tuple[dict[str, Any], ...]:
    """Validate one complete JSONL stage and return its decoded records."""
    require(isinstance(payload, bytes) and 0 < len(payload) <= MAX_BUNDLE_BYTES, "BUNDLE_SIZE")
    require(payload.endswith(b"\n") and b"\r" not in payload, "JSONL_FRAMING")
    require(1 <= payload.count(b"\n") <= MAX_RECORDS, "BUNDLE_RECORD_LIMIT")
    records = tuple(parse_record(line) for line in payload[:-1].split(b"\n"))
    for record in records:
        kind = record.get("_type")
        require(isinstance(kind, str) and kind in _RECORD_TYPES, "WIRE_SCHEMA")
        validate_shape(record, _RECORD_TYPES[kind])
    run, *children = records
    require(run["_type"] == "quality_run_result", "FIRST_RECORD_NOT_RUN")
    require(all(child["_type"] != "quality_run_result" for child in children), "MULTIPLE_RUN_RECORDS")
    require(all(child["quality_run_id"] == run["quality_run_id"] for child in children), "RUN_MEMBERSHIP")
    require(all(child["quality_result_schema_version"] == run["quality_result_schema_version"]
                for child in children), "BUNDLE_VERSION_MISMATCH")
    require(len({record["record_id"] for record in records}) == len(records), "DUPLICATE_RECORD_ID")
    groups = [child for child in children if child["_type"] == "quality_group_result"]
    checks = [child for child in children if child["_type"] == "quality_check_result"]
    group_ids = {group["group_id"] for group in groups}
    require(len(group_ids) == len(groups), "DUPLICATE_GROUP_ID")
    require(sum(group["group_kind"] == "aggregate" for group in groups) <= 1, "DUPLICATE_AGGREGATE")
    require(len({check["check_instance_id"] for check in checks}) == len(checks), "DUPLICATE_CHECK_INSTANCE")
    if run["quality_result_schema_version"] != "1.0":
        run_id = run["quality_run_id"]
        require(run["record_id"] == wire_id("run", run_id, run["result_stage"]), "RESULT_RECORD_ID")
        require(all(group["record_id"] == wire_id("group", run_id, group["group_id"]) for group in groups),
                "RESULT_RECORD_ID")
        require(all(check["record_id"] == wire_id("check", run_id, check["check_instance_id"]) for check in checks),
                "RESULT_RECORD_ID")
    _validate_run(run, groups, checks)
    for group in groups:
        _validate_group(group)
        require(not group.get("expectation"), "UNSAFE_GROUP_EXPECTATION")
    for check in checks:
        _validate_check(check, group_ids)
    for child in children:
        _validate_measurements(child)
    return records


def validate_stage_pair(decision: bytes, terminal: bytes) -> None:
    """Check that an Inline run's two bundles share the same frozen evaluation evidence."""
    first, *_ = validate_bundle(decision)
    last, *_ = validate_bundle(terminal)
    require(
        first["mode"] == last["mode"] == "inline"
        and first["result_stage"] == "decision" and last["result_stage"] == "terminal"
        and first["quality_run_id"] == last["quality_run_id"]
        and first["record_id"] != last["record_id"],
        "STAGE_PAIR_IDENTITY",
    )
    stage_fields = {"record_id", "result_stage", "action_outcome", "requested_action"}
    require({key: value for key, value in first.items() if key not in stage_fields}
            == {key: value for key, value in last.items() if key not in stage_fields}, "STAGE_RUN_MISMATCH")
    require(decision.partition(b"\n")[2] == terminal.partition(b"\n")[2], "STAGE_EVIDENCE_MISMATCH")


def validate_receipt(receipt: dict[str, Any]) -> None:
    """Validate Receipt shape and state semantics for the initial publication profile."""
    check_bounds(receipt)
    validate_shape(receipt, ReceiptRecord)
    status, mode, stage = receipt["status"], receipt["mode"], receipt["stage"]
    legacy = receipt["publication_receipt_schema_version"] == "1.0"
    require(not legacy or "payload_digest" not in receipt, "WIRE_SCHEMA")
    _code(receipt["error_code"])
    if status == "NOT_REQUESTED":
        require(mode == "off" and stage == "none", "NOT_REQUESTED_STATE")
        require(all(receipt.get(key) is None for key in (
            "publication_id", "acknowledged_at", "record_count", "error_code", "manifest_digest",
            "safe_output_ref", "payload_digest",
        )), "NOT_REQUESTED_EVIDENCE")
        return
    require(mode != "off" and stage != "none" and bool(receipt["publication_id"]), "ATTEMPTED_RECEIPT_STATE")
    require(status != "PARTIAL", "PARTIAL_PUBLICATION_UNSUPPORTED")
    if status == "CONFIRMED":
        require(receipt["acknowledged_at"] is not None and receipt["record_count"] is not None
                and receipt.get("manifest_digest") is not None, "WIRE_SCHEMA")
        require(legacy or receipt.get("payload_digest") is not None, "WIRE_SCHEMA")
        require(receipt["record_count"] > 0 and receipt["error_code"] is None, "CONFIRMATION_EVIDENCE")
        _timestamp(receipt["acknowledged_at"])
    else:
        require(receipt["acknowledged_at"] is None and receipt.get("manifest_digest") is None
                and receipt.get("payload_digest") is None and receipt["error_code"] is not None,
                "FAILED_RECEIPT_EVIDENCE")
