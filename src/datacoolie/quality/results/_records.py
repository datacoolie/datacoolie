"""Typed wire records and strict shape validation for Quality evidence."""

from decimal import Decimal
from types import UnionType
from typing import Annotated, Any, Literal, NotRequired, TypedDict, Union, get_args, get_origin, is_typeddict

from datacoolie.quality.results._wire import WIRE_DIGEST, require


def _nonempty(value: str) -> bool:
    return bool(value)


def _nonnegative(value: int) -> bool:
    return value >= 0


def _positive(value: int) -> bool:
    return value >= 1


def _ratio(value: int | Decimal) -> bool:
    return 0 <= value <= 1


def _digest(value: str) -> bool:
    return WIRE_DIGEST.fullmatch(value) is not None


Text = Annotated[str, _nonempty]
Count = Annotated[int, _nonnegative]
Attempt = Annotated[int, _positive]
Number = int | Decimal
Rate = Annotated[Number, _ratio]
Digest = Annotated[str, _digest]
Version = Literal["1.0", "1.1"]
Stage = Literal["decision", "terminal"]
Action = Literal["ALLOWED", "BLOCKED", "REPORT_ONLY", "NOT_APPLICABLE"]
Mode = Literal["inline", "standalone"]
ReceiptMode = Literal["off", "best_effort", "require_confirmed"]
ReceiptStatus = Literal["NOT_REQUESTED", "CONFIRMED", "FAILED", "UNKNOWN", "PARTIAL"]


class TargetRecord(TypedDict):
    connection_name: Text
    table: Text
    workspace_id: NotRequired[Text | None]
    connection_id: NotRequired[Text | None]
    catalog: NotRequired[Text | None]
    database: NotRequired[Text | None]
    schema_name: NotRequired[Text | None]


class SnapshotRecord(TypedDict):
    kind: Literal["delta"]
    version: Count
    table_id: NotRequired[Text | None]


class ScopeRecord(TypedDict):
    kind: Literal["full", "transformed_candidate"]
    snapshot: NotRequired[SnapshotRecord | None]
    selection_ref: NotRequired[Text | None]


class LegacyScopeRecord(TypedDict):
    kind: Literal["full", "transformed_candidate", "filter", "partition", "range"]
    selection_fingerprint: Digest
    selection_ref: NotRequired[str | None]


class _ResultRecord(TypedDict):
    quality_result_schema_version: Version
    record_id: Text
    quality_run_id: Text


class RunRecord(_ResultRecord):
    _type: Literal["quality_run_result"]
    result_stage: Stage
    mode: Mode
    evaluation_scope: ScopeRecord | LegacyScopeRecord | None
    profile_ref: Text | None
    policy_ref: Text | None
    evaluated_at: str
    overall_verdict: Literal["PASS", "FAIL", "UNDETERMINED", "NOT_EVALUATED"]
    evaluation_status: Literal["COMPLETED", "PARTIAL", "FAILED", "SKIPPED"]
    action_outcome: Action
    evaluation_complete: bool
    result_group_count: Count | None
    result_check_count: Count | None
    dataset: NotRequired[Text | None]
    target: NotRequired[TargetRecord | None]
    observed_at: NotRequired[str | None]
    dataflow_id: NotRequired[Text | None]
    dataflow_run_id: NotRequired[Text]
    attempt_number: NotRequired[Attempt]
    job_id: NotRequired[str]
    log_session_id: NotRequired[str]
    assessment_name: NotRequired[Text]
    assessment_run_id: NotRequired[Text]
    error_code: NotRequired[str | None]
    requested_action: NotRequired[Literal["ALLOWED", "BLOCKED", "REPORT_ONLY"]]


class MetricRecord(TypedDict):
    name: Text
    value: Number | str | bool | None
    unit: Text
    denominator: NotRequired[Count | None]


class _MeasuredRecord(_ResultRecord):
    observed_metrics: NotRequired[list[MetricRecord]]
    expectation: NotRequired[dict]
    reason_code: NotRequired[str | None]


class GroupRecord(_MeasuredRecord):
    _type: Literal["quality_group_result"]
    group_id: Text
    group_kind: Literal["row_acceptance", "aggregate"]
    group_verdict: Literal["PASS", "FAIL", "UNDETERMINED", "NOT_APPLICABLE"]
    scope_rows: NotRequired[Count | None]
    applicable_rows: NotRequired[Count | None]
    valid_rows: NotRequired[Count | None]
    invalid_rows: NotRequired[Count | None]
    not_applicable_rows: NotRequired[Count | None]
    undetermined_rows: NotRequired[Count | None]
    invalid_row_rate: NotRequired[Rate | None]
    max_invalid_row_rate: NotRequired[Rate | None]
    max_invalid_rows: NotRequired[Count | None]


class CheckRecord(_MeasuredRecord):
    _type: Literal["quality_check_result"]
    check_instance_id: Text
    check_id: Text
    check_type: Text
    outcome: Literal["PASS", "FAIL", "NOT_APPLICABLE", "ERROR", "UNSUPPORTED", "NOT_EVALUATED_DEPENDENCY"]
    group_ids: NotRequired[list[Text]]
    monitoring_only: NotRequired[bool]
    failed_rows: NotRequired[Count | None]


class ReceiptRecord(TypedDict):
    publication_receipt_schema_version: Version
    mode: ReceiptMode
    status: ReceiptStatus
    stage: Stage | Literal["none"]
    publication_id: str | None
    acknowledged_at: str | None
    record_count: Count | None
    error_code: str | None
    manifest_digest: NotRequired[Digest | None]
    payload_digest: NotRequired[Digest | None]
    safe_output_ref: NotRequired[str | None]


def _matches(value: Any, annotation: Any) -> bool:
    """Validate the wire types used above without coercing booleans or numbers."""
    origin = get_origin(annotation)
    arguments = get_args(annotation)
    if origin is Annotated:
        base, predicate = arguments
        return _matches(value, base) and predicate(value)
    if origin is NotRequired:
        return _matches(value, arguments[0])
    if origin in (Union, UnionType):
        return any(_matches(value, item) for item in arguments)
    if origin is Literal:
        return any(type(value) is type(item) and value == item for item in arguments)
    if origin is list:
        return isinstance(value, list) and all(_matches(item, arguments[0]) for item in value)
    if is_typeddict(annotation):
        fields = annotation.__annotations__
        return (
            isinstance(value, dict)
            and annotation.__required_keys__ <= value.keys() <= fields.keys()
            and all(_matches(item, fields[key]) for key, item in value.items())
        )
    if annotation is Decimal:
        return type(value) is Decimal and value.is_finite()
    return type(value) is annotation


def validate_shape(record: dict, model: Any) -> None:
    require(_matches(record, model), "WIRE_SCHEMA")
