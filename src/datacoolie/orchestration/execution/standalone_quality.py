"""Evaluate a single read-only assessment and optionally deliver its Result."""

from __future__ import annotations

import sys
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Callable, Literal
from uuid import uuid4

from datacoolie.core.constants import ConnectionType, Format
from datacoolie.core.exceptions import ConfigurationError, DataCoolieError
from datacoolie.core.models.connection import Connection
from datacoolie.engines.polars_engine import PolarsEngine
from datacoolie.metadata.documents.quality import ResolvedQualityAssessment
from datacoolie.orchestration.execution._quality_paths import (
    check_quality_isolation as _check_isolation,
    local_quality_path as _local_path,
    quality_paths_overlap as _overlaps,
)
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.quality.results import ResultBundle, ResultContext, build_bundle, build_receipt, freeze_evidence
from datacoolie.quality.results._records import ReceiptRecord
from datacoolie.quality.results._wire import WIRE_CODE, canonical_json, utc
from datacoolie.quality.results.jsonl import JsonlResultSink
from datacoolie.utils.time import utc_now


@dataclass(frozen=True, slots=True)
class StandaloneQualityOutcome:
    quality_run_id: str
    assessment_run_id: str
    evaluation_status: Literal["COMPLETED", "PARTIAL", "FAILED"]
    verdict: Literal["PASS", "FAIL", "UNDETERMINED", "NOT_EVALUATED"]
    result: ResultBundle
    receipt: ReceiptRecord
    part_id: str | None = None
    technical_error_code: str | None = None
    log_error_code: str | None = None


def _reject(code: str) -> ConfigurationError:
    return ConfigurationError("Unsupported Standalone Quality configuration", details={"reason_code": code})


def _resolved_sink(
    platform: LocalPlatform, connection: Connection, recovery_root: str | None,
) -> JsonlResultSink:
    if recovery_root is None:
        raise _reject("QUALITY_RECOVERY_ROOT_REQUIRED")
    if sys.platform != "linux":
        raise _reject("PART_BACKEND_UNSUPPORTED")
    root = _local_path(platform, connection.base_path)
    connection.configure["base_path"] = str(root)
    return JsonlResultSink(connection, _local_path(platform, recovery_root))


def _reason(error: DataCoolieError) -> str:
    code = error.details.get("reason_code")
    return code if isinstance(code, str) and WIRE_CODE.fullmatch(code) else "QUALITY_EVALUATION_ERROR"


def _write_diagnostic(
    root: Path, started: datetime, context: ResultContext, selection: ResolvedQualityAssessment,
    outcome: StandaloneQualityOutcome,
) -> None:
    day = utc(started)[:10]
    directory = root / "quality_run_log" / f"__run_date={day}"
    if directory.resolve() != directory:
        raise OSError("Quality log directory is no longer rooted")
    directory.mkdir(parents=True, exist_ok=True)
    binding = selection.binding
    policy = binding.policy.model_dump()
    checks = []
    for rule in binding.profile.checks:
        check = rule.model_dump()
        if rule.type == "accepted_values":
            check["values"] = "[redacted]"
        if rule.type == "range":
            for bound in ("min", "max"):
                if bound in check:
                    check[bound] = "[redacted]"
        checks.append(check)
    entry = {
        "_type": "quality_run_log", "version": "1.0",
        "quality_run_id": outcome.quality_run_id, "assessment_run_id": outcome.assessment_run_id,
        "assessment_name": binding.name, "started_at": utc(started), "finished_at": utc(utc_now()),
        "target": context.target, "evaluation_scope": context.evaluation_scope,
        "evaluation_status": outcome.evaluation_status, "verdict": outcome.verdict,
        "technical_error_code": outcome.technical_error_code, "receipt": outcome.receipt, "part_id": outcome.part_id,
        "profile_ref": binding.profile_ref, "policy_ref": binding.policy_ref,
        "checks": checks, "policy": policy,
    }
    with (directory / f"{outcome.quality_run_id}.jsonl").open("xb") as stream:
        stream.write(canonical_json(entry) + b"\n")


def run_assessment(
    engine: PolarsEngine,
    platform: LocalPlatform,
    selection: ResolvedQualityAssessment,
    *,
    version: int,
    started_at: datetime,
    recovery_root: str | None,
    log_base_path: str | None,
    protected_roots: tuple[str, ...],
    existing_log_roots: tuple[str, ...],
    resolve_secrets: Callable[[Connection], None],
) -> StandaloneQualityOutcome:
    binding = selection.binding
    assessment = binding.assessment
    if assessment.selection.kind != "full" or assessment.strategy not in (None, "lazy"):
        raise _reject("QUALITY_SELECTION_UNSUPPORTED")
    publication = binding.policy.publication
    if publication is not None and publication.mode == "require_confirmed":
        raise _reject("QUALITY_STRICT_PUBLICATION_UNSUPPORTED")

    connection = selection.target_connection
    if connection.connection_type != ConnectionType.LAKEHOUSE.value or connection.format != Format.DELTA.value:
        raise _reject("QUALITY_TARGET_UNSUPPORTED")
    resolve_secrets(connection)
    base = _local_path(platform, connection.base_path)
    target = assessment.target
    components = [name for name in (target.schema_name, target.table) if name is not None]
    if any(name in (".", "..") or "/" in name or "\\" in name or ":" in name for name in components):
        raise _reject("QUALITY_TARGET_PATH")
    authored_target = base.joinpath(*components)
    root = authored_target.resolve()
    if root != authored_target or not root.is_relative_to(base):
        raise _reject("QUALITY_TARGET_PATH")

    sink = None
    if selection.result_connection is not None:
        resolve_secrets(selection.result_connection)
        sink = _resolved_sink(platform, selection.result_connection, recovery_root)
    log_base = _local_path(platform, log_base_path) if log_base_path is not None else None
    log_root = log_base / "quality_run_log" if log_base is not None else None
    if log_root is not None and log_root.resolve() != log_root:
        raise _reject("QUALITY_LOG_PATH")
    log_paths = tuple(_local_path(platform, path) for path in existing_log_roots)
    state = tuple(_local_path(platform, path) for path in protected_roots)
    if any(_overlaps(path, protected) for path in log_paths for protected in (root, *state)):
        raise _reject("QUALITY_PATH_OVERLAP")
    _check_isolation((log_root,) if log_root is not None else (), (root, *state))
    if sink is not None:
        protected = (root, *state, *log_paths)
        if log_base is not None:
            protected += (log_base,)
        _check_isolation((sink.root, sink.recovery_root), protected)

    context = ResultContext(
        quality_run_id=uuid4().hex, assessment_run_id=uuid4().hex, assessment_name=assessment.name,
        mode="standalone", evaluated_at=started_at, evaluation_scope={"kind": "full"},
        target={
            "workspace_id": binding.workspace_id, "connection_id": connection.connection_id,
            "connection_name": connection.name, "catalog": connection.catalog, "database": connection.database,
            "schema_name": target.schema_name, "table": target.table,
        },
    )
    technical_error = None
    facts = None
    try:
        evaluated = engine.assess_delta_snapshot(root, version, binding.profile, binding.policy)
        facts = evaluated.facts
        context = replace(context, evaluation_scope={
            "kind": "full", "snapshot": {"kind": "delta", "version": evaluated.version, "table_id": evaluated.table_id},
        })
    except DataCoolieError as error:
        technical_error = _reason(error)
    if facts is not None and (
        facts.evaluation_status == "FAILED"
        or any(check.outcome in ("ERROR", "UNSUPPORTED") and not check.monitoring_only for check in facts.checks)
        or (facts.overall_verdict == "UNDETERMINED" and facts.evaluation_status == "PARTIAL"
            and any(check.outcome == "NOT_EVALUATED_DEPENDENCY" and not check.monitoring_only for check in facts.checks))
    ):
        technical_error = "QUALITY_EVALUATION_ERROR"
    context = replace(context, evaluated_at=utc_now(), error_code=technical_error)
    evidence = freeze_evidence(context, facts, profile=binding.profile, policy=binding.policy)
    result = build_bundle(evidence, stage="terminal", action_outcome="REPORT_ONLY" if facts else "NOT_APPLICABLE")

    part_id = None
    if sink is None:
        receipt = build_receipt("off")
    else:
        delivery = sink.publish((result,), started_at)
        receipt, = delivery.receipts
        if receipt["error_code"] not in ("PART_STATE_WRITE", "PART_STATE_CONFLICT"):
            part_id = delivery.part_id

    outcome = StandaloneQualityOutcome(
        context.quality_run_id, context.assessment_run_id, facts.evaluation_status if facts else "FAILED",
        facts.overall_verdict if facts else "UNDETERMINED", result, receipt, part_id, technical_error,
    )
    if log_base is not None:
        try:
            _write_diagnostic(log_base, started_at, context, selection, outcome)
        except (OSError, ConfigurationError):
            return replace(outcome, log_error_code="QUALITY_LOG_WRITE")
    return outcome
