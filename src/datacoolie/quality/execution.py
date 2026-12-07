"""Quality evaluation and decisions through the engine contract."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, TypeVar

from datacoolie.core.exceptions import DataCoolieError
from datacoolie.quality import EvaluationFacts
from datacoolie.quality.results import ResultContext
from datacoolie.quality.results._wire import WIRE_CODE
from datacoolie.utils.time import utc_now

if TYPE_CHECKING:
    from datacoolie.core.models.quality import QualityPolicy, QualityProfile
    from datacoolie.engines.base import BaseEngine
    from datacoolie.engines.contracts.quality import QualityEvaluation

DF = TypeVar("DF")


def evaluate_inline(
    engine: BaseEngine[DF], candidate: DF, profile: QualityProfile, policy: QualityPolicy,
) -> tuple[QualityEvaluation, bool]:
    """Evaluate a staged candidate and determine the observe/block policy outcome."""
    evaluation = engine.evaluate_quality(candidate, profile, policy, mode="inline")
    verdict = evaluation.facts.overall_verdict
    action = policy.actions.inline
    return evaluation, verdict == "PASS" or (verdict == "FAIL" and action is not None and action.action == "observe")


def evaluate_snapshot(
    engine: BaseEngine,
    path: Path,
    version: int,
    profile: QualityProfile,
    policy: QualityPolicy,
    context: ResultContext,
) -> tuple[ResultContext, EvaluationFacts | None]:
    """Attach verified snapshot identity and classify technical evaluation failures."""
    try:
        evaluated = engine.assess_delta_snapshot(path, version, profile, policy)
    except DataCoolieError as error:
        code = error.details.get("reason_code")
        reason = code if isinstance(code, str) and WIRE_CODE.fullmatch(code) else "QUALITY_EVALUATION_ERROR"
        return replace(context, evaluated_at=utc_now(), error_code=reason), None

    facts = evaluated.facts
    required = tuple(check for check in facts.checks if not check.monitoring_only)
    failed = (
        facts.evaluation_status == "FAILED"
        or any(check.outcome in ("ERROR", "UNSUPPORTED") for check in required)
        or (facts.overall_verdict == "UNDETERMINED" and facts.evaluation_status == "PARTIAL"
            and any(check.outcome == "NOT_EVALUATED_DEPENDENCY" for check in required))
    )
    return replace(
        context, evaluated_at=utc_now(), error_code="QUALITY_EVALUATION_ERROR" if failed else None,
        evaluation_scope={
            "kind": "full", "snapshot": {"kind": "delta", "version": evaluated.version, "table_id": evaluated.table_id},
        },
    ), facts
