"""Detached Quality facts and the evaluator's portable decision rules."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from typing import Literal

from datacoolie.core.models.quality import (
    QualityCheck,
    QualityComposition,
    QualityPolicy,
    QualityProfile,
    QualityRowGroup,
)
from datacoolie.engines.data_types import ResolvedDataType


Verdict = Literal["PASS", "FAIL", "UNDETERMINED", "NOT_APPLICABLE"]
CheckOutcome = Literal[
    "PASS", "FAIL", "NOT_APPLICABLE", "ERROR", "UNSUPPORTED", "NOT_EVALUATED_DEPENDENCY"
]
_INCOMPLETE = {"ERROR", "UNSUPPORTED", "NOT_EVALUATED_DEPENDENCY"}


@dataclass(frozen=True, slots=True)
class RowCensus:
    scope_rows: int | None
    valid_rows: int | None = None
    invalid_rows: int | None = None
    not_applicable_rows: int | None = None
    undetermined_rows: int | None = None

    @property
    def applicable_rows(self) -> int | None:
        if self.valid_rows is None or self.invalid_rows is None or self.undetermined_rows is None:
            return None
        return self.valid_rows + self.invalid_rows + self.undetermined_rows

    @property
    def invalid_row_rate(self) -> Fraction | None:
        invalid = self.invalid_rows
        applicable = self.applicable_rows
        if applicable and invalid is not None and self.undetermined_rows == 0:
            return Fraction(invalid, applicable)
        return None

    @classmethod
    def determined(cls, scope_rows: int, invalid_rows: int) -> RowCensus:
        return cls(scope_rows, scope_rows - invalid_rows, invalid_rows, 0, 0)


@dataclass(frozen=True, slots=True)
class CheckFact:
    name: str
    check_type: str
    monitoring_only: bool
    outcome: CheckOutcome
    reason_code: str | None = None
    observed_type: ResolvedDataType | None = None
    observed_count: int | None = None
    census: RowCensus | None = None
    dependencies: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class GroupFact:
    name: str | None
    kind: Literal["row_acceptance", "aggregate"]
    verdict: Verdict
    reason_code: str | None = None
    census: RowCensus | None = None


@dataclass(frozen=True, slots=True)
class EvaluationFacts:
    checks: tuple[CheckFact, ...]
    groups: tuple[GroupFact, ...]
    scope_rows: int | None
    overall_verdict: Literal["PASS", "FAIL", "UNDETERMINED", "NOT_EVALUATED"]
    evaluation_status: Literal["COMPLETED", "PARTIAL", "FAILED"]
    evaluation_complete: bool


def compose_verdict(composition: QualityComposition, leaves: Mapping[str, Verdict]) -> Verdict:
    values = {
        leaves[child] if isinstance(child, str) else compose_verdict(child, leaves)
        for child in composition.children
    }
    values.discard("NOT_APPLICABLE")
    if not values:
        return "NOT_APPLICABLE"
    if "UNDETERMINED" in values:
        return "UNDETERMINED"
    if composition.operator == "all":
        return "FAIL" if "FAIL" in values else "PASS"
    return "PASS" if "PASS" in values else "FAIL"


def count_fact(check: QualityCheck, scope_rows: int) -> CheckFact:
    passed = (check.min is None or scope_rows >= check.min) and (
        check.max is None or scope_rows <= check.max
    )
    return CheckFact(
        check.name, check.type, check.monitoring_only, "PASS" if passed else "FAIL",
        observed_count=scope_rows,
    )


def row_check_fact(check: QualityCheck, scope_rows: int, invalid_rows: int) -> CheckFact:
    outcome = "NOT_APPLICABLE" if scope_rows == 0 else ("FAIL" if invalid_rows else "PASS")
    return CheckFact(
        check.name, check.type, check.monitoring_only, outcome,
        "EMPTY_SELECTION" if scope_rows == 0 else None,
        census=RowCensus.determined(scope_rows, invalid_rows),
    )


def _within_rate(observed: Fraction, maximum: Decimal) -> bool:
    if not observed:
        return True
    # A tiny authored exponent can be compact metadata. Avoid allocating its
    # enormous rational denominator when it is already below 1 / scope.
    if maximum.is_zero() or maximum.adjusted() < -len(str(observed.denominator)):
        return False
    numerator, denominator = maximum.as_integer_ratio()
    return observed.numerator * denominator <= numerator * observed.denominator


def _row_verdict(
    census: RowCensus, group: QualityRowGroup, empty_selection: str,
) -> tuple[Verdict, str | None]:
    if census.scope_rows == 0:
        if empty_selection == "accept":
            return "NOT_APPLICABLE", "EMPTY_SELECTION_ACCEPTED"
        if empty_selection == "reject":
            return "FAIL", "EMPTY_SELECTION_REJECTED"
        return "UNDETERMINED", "EMPTY_SELECTION"
    if census.applicable_rows == 0:
        if group.when_no_applicable == "allow_skip":
            return "NOT_APPLICABLE", "NO_APPLICABLE_ROWS"
        if group.when_no_applicable == "reject":
            return "FAIL", "NO_APPLICABLE_ROWS"
        return "UNDETERMINED", "NO_APPLICABLE_ROWS"
    rate = census.invalid_row_rate
    if rate is None or census.invalid_rows is None:
        return "UNDETERMINED", "INCOMPLETE_CENSUS"
    if group.acceptance is None:
        return ("PASS" if not rate else "FAIL"), None
    maximum_count = group.acceptance.max_invalid_rows
    maximum_rate = group.acceptance.max_invalid_row_rate
    passed = (maximum_count is None or census.invalid_rows <= maximum_count) and (
        maximum_rate is None or _within_rate(rate, maximum_rate)
    )
    return ("PASS" if passed else "FAIL"), None


def _overall_verdict(
    policy: QualityPolicy,
    groups: list[GroupFact],
    required: dict[str, Verdict],
    structural_failures: set[str],
) -> Literal["PASS", "FAIL", "UNDETERMINED", "NOT_EVALUATED"]:
    unresolved = [group for group in groups if group.verdict == "UNDETERMINED"]
    if unresolved:
        # A dependency skip can coexist with Overall FAIL only when its
        # structural evidence survives the actual ALL/ANY tree.
        if (
            any(group.reason_code != "NOT_EVALUATED_DEPENDENCY" for group in unresolved)
            or policy.aggregate is None
            or not _has_structural_failure(policy.aggregate.composition, required, structural_failures)
        ):
            return "UNDETERMINED"
    if any(group.verdict == "FAIL" for group in groups):
        return "FAIL"
    if any(group.verdict == "PASS" or group.reason_code == "EMPTY_SELECTION_ACCEPTED" for group in groups):
        return "PASS"
    return "NOT_EVALUATED"


def _has_structural_failure(
    tree: QualityComposition, required: Mapping[str, Verdict], structural_failures: set[str],
) -> bool:
    if compose_verdict(tree, required) != "FAIL":
        return False
    return any(
        child in structural_failures if isinstance(child, str)
        else _has_structural_failure(child, required, structural_failures)
        for child in tree.children
    )


def evaluate_policy(
    profile: QualityProfile,
    policy: QualityPolicy,
    observations: Mapping[str, CheckFact],
    scope_rows: int | None,
    row_group_census: Mapping[str, RowCensus],
) -> EvaluationFacts:
    checks = tuple(observations[check.name] for check in profile.checks)
    required: dict[str, Verdict] = {
        fact.name: "UNDETERMINED" if fact.outcome in _INCOMPLETE else fact.outcome
        for fact in checks if not fact.monitoring_only
    }
    groups: list[GroupFact] = []
    for group in policy.row_groups:
        if (census := row_group_census.get(group.name)) is not None:
            verdict, reason = _row_verdict(census, group, policy.empty_selection)
        else:
            census = RowCensus(scope_rows)
            unavailable = [
                observations[name] for name in group.composition.check_names()
                if observations[name].outcome in _INCOMPLETE
            ]
            verdict, reason = "UNDETERMINED", "INCOMPLETE_CENSUS"
            if unavailable and all(fact.dependencies for fact in unavailable):
                reason = "NOT_EVALUATED_DEPENDENCY"
        groups.append(GroupFact(group.name, "row_acceptance", verdict, reason, census))
    if policy.aggregate is not None:
        verdict = compose_verdict(policy.aggregate.composition, required)
        groups.append(GroupFact(None, "aggregate", verdict))

    if any(fact.outcome in ("ERROR", "UNSUPPORTED") for fact in checks if not fact.monitoring_only):
        overall = "UNDETERMINED"
    else:
        structural_failures = {
            fact.name for fact in checks
            if not fact.monitoring_only and fact.outcome == "FAIL"
            and fact.check_type in ("required_column", "logical_type")
        }
        overall = _overall_verdict(policy, groups, required, structural_failures)
    incomplete = tuple(fact.outcome in _INCOMPLETE for fact in checks)
    complete = not any(incomplete)
    status = "COMPLETED" if complete else ("FAILED" if all(incomplete) else "PARTIAL")
    if status == "FAILED":
        overall = "UNDETERMINED"
    return EvaluationFacts(checks, tuple(groups), scope_rows, overall, status, complete)
