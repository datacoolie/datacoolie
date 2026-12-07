"""Build immutable stage evidence from detached Quality evaluation facts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines.data_types import LogicalKind, ResolvedDataType, resolve_schema_hint
from datacoolie.quality._semantics import EvaluationFacts
from datacoolie.quality.results._records import (
    Action,
    CheckRecord,
    GroupRecord,
    Mode,
    RunRecord,
    ScopeRecord,
    Stage,
    TargetRecord,
)
from datacoolie.quality.results._validate import validate_bundle
from datacoolie.quality.results._wire import (
    MAX_BUNDLE_BYTES,
    MAX_RECORDS,
    MAX_RECORD_BYTES,
    SCHEMA_VERSION,
    canonical_json,
    check_bounds,
    digest,
    parse_record,
    rate_decimal,
    require,
    utc,
    wire_id,
)


@dataclass(frozen=True, slots=True, kw_only=True)
class ResultContext:
    """Run identity and resolved, redacted reporting labels supplied by the caller."""

    quality_run_id: str
    mode: Mode
    evaluated_at: datetime
    target: TargetRecord | None = None
    evaluation_scope: ScopeRecord | None = None
    dataflow_id: str | None = None
    dataflow_run_id: str | None = None
    attempt_number: int | None = None
    assessment_name: str | None = None
    assessment_run_id: str | None = None
    job_id: str | None = None
    log_session_id: str | None = None
    observed_at: datetime | None = None
    error_code: str | None = None


@dataclass(frozen=True, slots=True)
class ResultEvidence:
    """Stage-independent bytes for one evaluation attempt."""

    run_fields: bytes
    children: tuple[bytes, ...]


@dataclass(frozen=True, slots=True)
class ResultBundle:
    """A validated, self-contained stage payload ready for a publisher."""

    publication_id: str
    stage: Stage
    payload: bytes
    record_count: int

    @property
    def payload_digest(self) -> str:
        return digest(self.payload)


@dataclass(frozen=True, slots=True)
class ReportingRows:
    """Detached terminal rows at the Run, Group and Check grains."""

    run: RunRecord
    groups: tuple[GroupRecord, ...]
    checks: tuple[CheckRecord, ...]


def _publication_records(bundle: ResultBundle) -> tuple[dict[str, Any], ...]:
    records = validate_bundle(bundle.payload)
    run = records[0]
    require(
        bundle.record_count == len(records)
        and bundle.stage == run["result_stage"]
        and bundle.publication_id == wire_id("publication", run["quality_run_id"], bundle.stage),
        "RECEIPT_BUNDLE_MISMATCH",
    )
    return records


def project_reporting_rows(bundle: ResultBundle) -> ReportingRows:
    """Return one final Run and its details without including decision evidence."""
    run, *children = _publication_records(bundle)
    require(bundle.stage == "terminal", "REPORTING_REQUIRES_TERMINAL")
    if run["quality_result_schema_version"] == "1.0":
        run.update(target=None, dataflow_id=None)
    groups = tuple(cast(GroupRecord, row) for row in children if row["_type"] == "quality_group_result")
    checks = tuple(cast(CheckRecord, row) for row in children if row["_type"] == "quality_check_result")
    return ReportingRows(cast(RunRecord, run), groups, checks)


def _record(kind: str, record_id: str, run_id: str, **fields: Any) -> dict[str, Any]:
    return {
        "quality_result_schema_version": SCHEMA_VERSION,
        "_type": f"quality_{kind}_result",
        "record_id": record_id,
        "quality_run_id": run_id,
        **fields,
    }


def _encode_record(record: dict[str, Any]) -> bytes:
    check_bounds(record)
    encoded = canonical_json(record)
    require(len(encoded) <= MAX_RECORD_BYTES, "RECORD_SIZE")
    return encoded


def _logical_type(dtype: ResolvedDataType) -> str:
    kind = dtype.kind.value
    if dtype.bit_width is not None:
        return f"{kind}({dtype.bit_width})"
    if dtype.kind is LogicalKind.DECIMAL:
        return f"{kind}({dtype.precision},{dtype.scale})"
    if dtype.timestamp_kind is not None:
        return f"{kind}({dtype.timestamp_kind.value})"
    return kind


def _children(
    run_id: str, facts: EvaluationFacts, profile: QualityProfile, policy: QualityPolicy,
) -> tuple[bytes, ...]:
    checks = {item.name: item for item in profile.checks}
    require(tuple(checks) == tuple(fact.name for fact in facts.checks), "PROFILE_FACTS_MISMATCH")
    require(tuple((item.name, "row_acceptance") for item in policy.row_groups)
            + (((None, "aggregate"),) if policy.aggregate is not None else ())
            == tuple((fact.name, fact.kind) for fact in facts.groups), "POLICY_FACTS_MISMATCH")
    membership: dict[str, list[str]] = {name: [] for name in checks}
    records = []
    rows = {item.name: item for item in policy.row_groups}
    for fact in facts.groups:
        row = rows[fact.name] if fact.kind == "row_acceptance" else None
        group_id = wire_id("row", row.name) if row is not None else "aggregate"
        definition = row if row is not None else policy.aggregate
        for name in definition.composition.check_names():
            membership[name].append(group_id)
        record = _record(
            "group", wire_id("group", run_id, group_id), run_id,
            group_id=group_id, group_kind=fact.kind, group_verdict=fact.verdict,
        )
        if fact.reason_code is not None:
            record["reason_code"] = fact.reason_code
        if row is not None:
            census = fact.census
            require(census is not None, "ROW_CENSUS_REQUIRED")
            rate = census.invalid_row_rate
            record.update(
                scope_rows=census.scope_rows, applicable_rows=census.applicable_rows,
                valid_rows=census.valid_rows, invalid_rows=census.invalid_rows,
                not_applicable_rows=census.not_applicable_rows, undetermined_rows=census.undetermined_rows,
                invalid_row_rate=rate_decimal(rate) if rate is not None else None,
            )
            if row.acceptance is not None:
                record["max_invalid_rows"] = row.acceptance.max_invalid_rows
                record["max_invalid_row_rate"] = row.acceptance.max_invalid_row_rate
        records.append(_encode_record(record))

    for fact in facts.checks:
        definition = checks[fact.name]
        require((fact.check_type, fact.monitoring_only) == (definition.type, definition.monitoring_only),
                "CHECK_FACTS_MISMATCH")
        record = _record(
            "check", wire_id("check", run_id, fact.name), run_id,
            check_instance_id=fact.name, check_id=fact.name, check_type=fact.check_type,
            outcome=fact.outcome, monitoring_only=fact.monitoring_only,
        )
        if membership[fact.name]:
            record["group_ids"] = membership[fact.name]
        if fact.reason_code is not None:
            record["reason_code"] = fact.reason_code
        if fact.census is not None:
            record["failed_rows"] = fact.census.invalid_rows
        if fact.check_type == "row_count":
            record["observed_metrics"] = [{
                "name": "row_count", "value": fact.observed_count, "unit": "rows", "denominator": None,
            }]
            record["expectation"] = {
                key: value for key, value in (("min", definition.min), ("max", definition.max))
                if value is not None
            }
        if fact.check_type == "logical_type":
            expected = resolve_schema_hint(definition.expected_type, type_system=definition.type_system)
            record["expectation"] = {"logical_type": _logical_type(expected)}
            record["observed_metrics"] = [{
                "name": "logical_type", "value": _logical_type(fact.observed_type) if fact.observed_type else None,
                "unit": "type", "denominator": None,
            }]
        # Membership and range literals are business data. Omit them from default evidence.
        records.append(_encode_record(record))
    return tuple(records)


def freeze_evidence(
    context: ResultContext,
    facts: EvaluationFacts | None,
    *,
    profile: QualityProfile | None = None,
    policy: QualityPolicy | None = None,
) -> ResultEvidence:
    """Freeze one attempt. An unresolved preflight failure can produce a Run only."""
    require(isinstance(context.quality_run_id, str) and context.quality_run_id.strip(), "RUN_ID")
    check_bounds(context.quality_run_id)
    if facts is None:
        require(context.error_code is not None, "PREFLIGHT_ERROR_CODE_REQUIRED")
        children = ()
    else:
        require(profile is not None and policy is not None, "EFFECTIVE_DEFINITION_REQUIRED")
        require(len(facts.groups) + len(facts.checks) < MAX_RECORDS, "BUNDLE_RECORD_LIMIT")
        policy.validate_profile(profile, mode=context.mode)
        children = _children(context.quality_run_id, facts, profile, policy)
    run = {
        "quality_run_id": context.quality_run_id,
        "mode": context.mode,
        "evaluated_at": utc(context.evaluated_at),
        "target": context.target,
        "evaluation_scope": context.evaluation_scope,
        "profile_ref": profile.name if profile else None,
        "policy_ref": policy.name if policy else None,
        "overall_verdict": facts.overall_verdict if facts is not None else "UNDETERMINED",
        "evaluation_status": facts.evaluation_status if facts is not None else "FAILED",
        "evaluation_complete": facts.evaluation_complete if facts is not None else False,
        "result_group_count": len(facts.groups) if facts is not None else None,
        "result_check_count": len(facts.checks) if facts is not None else None,
    }
    for name in ("dataflow_id", "dataflow_run_id", "attempt_number", "assessment_name", "assessment_run_id",
                 "job_id", "log_session_id", "error_code"):
        value = getattr(context, name)
        if value is not None:
            run[name] = value
    if context.observed_at is not None:
        run["observed_at"] = utc(context.observed_at)
    return ResultEvidence(_encode_record(run), children)


def terminal_publication_id(quality_run_id: str) -> str:
    """Return the publication identity of a run's terminal Result."""
    return wire_id("publication", quality_run_id, "terminal")


def build_bundle(
    evidence: ResultEvidence,
    *,
    stage: Stage,
    action_outcome: Action,
    requested_action: Literal["ALLOWED", "BLOCKED", "REPORT_ONLY"] | None = None,
) -> ResultBundle:
    """Build a stage without recalculating its Group and Check records."""
    common = parse_record(evidence.run_fields)
    run_id = common.pop("quality_run_id")
    run = _record(
        "run", wire_id("run", run_id, stage), run_id, **common,
        result_stage=stage, action_outcome=action_outcome,
    )
    if requested_action is not None:
        run["requested_action"] = requested_action
    records = (_encode_record(run), *evidence.children)
    require(sum(len(record) + 1 for record in records) <= MAX_BUNDLE_BYTES, "BUNDLE_SIZE")
    payload = b"\n".join((*records, b""))
    validate_bundle(payload)
    publication_id = terminal_publication_id(run_id) if stage == "terminal" else wire_id("publication", run_id, stage)
    return ResultBundle(publication_id, stage, payload, len(records))
