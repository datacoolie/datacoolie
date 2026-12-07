"""Typed metadata contracts for Quality authoring."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any, ClassVar, Literal

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.core.models.base import CompatModel
from datacoolie.utils.identity import normalize_workspace_id


QualityStrategy = Literal["eager", "lazy", "persist", "stage"]
QualityScalar = bool | int | str | Decimal
QualityBound = int | Decimal | str

_CHECK_FIELDS = {
    "required_column": {"column"},
    "logical_type": {"column", "expected_type", "type_system"},
    "not_null": {"column"},
    "accepted_values": {"column", "values"},
    "range": {"column", "min", "max"},
    "row_count": {"min", "max"},
}
_ROW_CHECKS = {"not_null", "accepted_values", "range"}


def _text(value: object, label: str, *, identifier: bool = False) -> None:
    if not isinstance(value, str) or not value.strip() or (identifier and value != value.strip()):
        raise ConfigurationError(f"{label} must be a non-blank string")


def _choice(value: object, choices: tuple[str, ...], label: str) -> None:
    if value not in choices:
        raise ConfigurationError(f"{label} must be one of {', '.join(choices)}")


def _instance(value: object, cls: type, label: str) -> None:
    if not isinstance(value, cls):
        raise ConfigurationError(f"{label} must be a {cls.__name__} object")


def _list(value: object, item_type: type, label: str, *, nonempty: bool = False) -> None:
    if not isinstance(value, list) or (nonempty and not value):
        raise ConfigurationError(f"{label} must be {'a nonempty' if nonempty else 'a'} list")
    for item in value:
        _instance(item, item_type, label)


def _integer(value: object, label: str) -> None:
    if type(value) is not int or value < 0:
        raise ConfigurationError(f"{label} must be a nonnegative integer")


def _decimal(value: object, label: str) -> Decimal:
    if not isinstance(value, (int, float, Decimal)) or isinstance(value, bool):
        raise ConfigurationError(f"{label} must be a number")
    # Exact authoring decoders can supply Decimal directly. Python float callers
    # supply an already decoded number, whose decimal spelling is str(value).
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    if not number.is_finite():
        raise ConfigurationError(f"{label} must be finite")
    return number


def _range_bound(value: object, label: str) -> QualityBound:
    if isinstance(value, str):
        try:
            if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
                date.fromisoformat(value)
                return value
        except ValueError:
            pass
        raise ConfigurationError(f"{label} must be a quoted ISO calendar date or number")
    if type(value) is int:
        return value
    return _decimal(value, label)


class _QualityModel(CompatModel):
    forbid_unknown_fields: ClassVar[bool] = True

    def __post_init__(self) -> None:
        for name in self.model_fields_set - {"workspace_id"}:
            if getattr(self, name) is None:
                raise ConfigurationError(f"{name} cannot be null")

    def model_dump(self) -> dict[str, Any]:
        return {
            key: value for key, value in super().model_dump().items()
            if value is not None or key in self.model_fields_set
        }


@dataclass(init=False)
class _NamedQualityResource(_QualityModel):
    name: str
    workspace_id: str | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        _text(self.name, "name", identifier=True)
        try:
            self.workspace_id = normalize_workspace_id(self.workspace_id)
        except ValueError as exc:
            raise ConfigurationError(str(exc)) from exc


@dataclass(init=False)
class QualityTarget(_QualityModel):
    connection_name: str
    table: str
    schema_name: str | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        _text(self.connection_name, "connection_name", identifier=True)
        _text(self.table, "table")
        if self.schema_name is not None:
            _text(self.schema_name, "schema_name")


@dataclass(init=False)
class _QualityBinding(_QualityModel):
    profile_ref: str | None = None
    policy_ref: str | None = None
    strategy: QualityStrategy | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        for name in ("profile_ref", "policy_ref"):
            value = getattr(self, name)
            if value is not None:
                _text(value, name, identifier=True)
        if self.strategy is not None:
            _choice(self.strategy, ("eager", "lazy", "persist", "stage"), "strategy")

    def _require_references(self) -> None:
        if self.profile_ref is None or self.policy_ref is None:
            raise ConfigurationError("Quality requires profile_ref and policy_ref")


@dataclass(init=False)
class QualityFlowBinding(_QualityBinding):
    enabled: bool
    quarantine: QualityTarget | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        if type(self.enabled) is not bool:
            raise ConfigurationError("enabled must be a boolean")
        if self.enabled:
            self._require_references()
        if self.quarantine is not None:
            _instance(self.quarantine, QualityTarget, "quarantine")


@dataclass(init=False)
class QualitySelection(_QualityModel):
    kind: Literal["full"]

    def __post_init__(self) -> None:
        super().__post_init__()
        _choice(self.kind, ("full",), "selection.kind")


@dataclass(init=False)
class QualityAssessment(_NamedQualityResource, _QualityBinding):
    target: QualityTarget
    selection: QualitySelection

    def __post_init__(self) -> None:
        super().__post_init__()
        self._require_references()
        _instance(self.target, QualityTarget, "target")
        _instance(self.selection, QualitySelection, "selection")


@dataclass(init=False)
class QualityCheck(_QualityModel):
    name: str
    type: Literal["required_column", "logical_type", "not_null", "accepted_values", "range", "row_count"]
    monitoring_only: bool = False
    column: str | None = None
    expected_type: str | None = None
    type_system: str | None = None
    values: list[QualityScalar] | None = None
    min: QualityBound | None = None
    max: QualityBound | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        _text(self.name, "check.name", identifier=True)
        if not isinstance(self.type, str) or self.type not in _CHECK_FIELDS:
            raise ConfigurationError("Unsupported Quality check type", details={"type": self.type})
        if type(self.monitoring_only) is not bool:
            raise ConfigurationError("monitoring_only must be a boolean")
        extra = self.model_fields_set - {"name", "type", "monitoring_only"} - _CHECK_FIELDS[self.type]
        if extra:
            raise ConfigurationError(f"Unexpected fields for {self.type}: {', '.join(sorted(extra))}")
        if "column" in _CHECK_FIELDS[self.type]:
            _text(self.column, "column")
        if self.type == "logical_type":
            from datacoolie.engines.data_types.resolver import resolve_schema_hint

            _text(self.expected_type, "expected_type")
            self.type_system = "spark_sql" if self.type_system is None else self.type_system
            _text(self.type_system, "type_system")
            resolve_schema_hint(self.expected_type, type_system=self.type_system)
        elif self.type == "accepted_values":
            self._validate_values()
        elif self.type in ("row_count", "range"):
            self._validate_bounds()

    def _validate_values(self) -> None:
        if not isinstance(self.values, list) or not self.values:
            raise ConfigurationError("values must be a nonempty list")
        values = [
            value if type(value) in (str, int, bool) else _decimal(value, "values")
            for value in self.values
        ]
        if len({type(value) for value in values}) != 1:
            raise ConfigurationError("values must have a single scalar type")
        self.values = values

    def _validate_bounds(self) -> None:
        if self.min is None and self.max is None:
            raise ConfigurationError(f"{self.type} requires min or max")
        for name in ("min", "max"):
            value = getattr(self, name)
            if value is None:
                continue
            if self.type == "row_count":
                _integer(value, name)
            else:
                setattr(self, name, _range_bound(value, name))
        if self.min is not None and self.max is not None:
            if isinstance(self.min, str) != isinstance(self.max, str):
                raise ConfigurationError("min and max must both be dates or both numbers")
            if self.min > self.max:
                raise ConfigurationError("min must be less than or equal to max")


@dataclass(init=False)
class QualityProfile(_NamedQualityResource):
    checks: list[QualityCheck]

    def __post_init__(self) -> None:
        super().__post_init__()
        _list(self.checks, QualityCheck, "checks", nonempty=True)
        if len({check.name for check in self.checks}) != len(self.checks):
            raise ConfigurationError("Quality check names must be unique within a profile")


@dataclass(frozen=True)
class QualityComposition(CompatModel):
    operator: Literal["all", "any"]
    children: tuple[str | QualityComposition, ...]

    @classmethod
    def parse(cls, value: Any) -> QualityComposition:
        leaves: set[str] = set()
        active: set[int] = set()

        def visit(node: Any) -> QualityComposition:
            if not isinstance(node, Mapping) or len(node) != 1:
                raise ConfigurationError("composition requires exactly one all or any operator")
            operator, children = next(iter(node.items()))
            _choice(operator, ("all", "any"), "composition operator")
            if not isinstance(children, list) or not children:
                raise ConfigurationError("composition children must be a nonempty list")
            if id(node) in active:
                raise ConfigurationError("composition must not contain a cycle")
            active.add(id(node))
            parsed: list[str | QualityComposition] = []
            for child in children:
                if isinstance(child, str):
                    _text(child, "composition check", identifier=True)
                    if child in leaves:
                        raise ConfigurationError(f"Duplicate check in composition: {child}")
                    leaves.add(child)
                    parsed.append(child)
                else:
                    parsed.append(visit(child))
            active.remove(id(node))
            return cls(operator, tuple(parsed))

        if isinstance(value, cls):
            return value
        return visit(value)

    def model_dump(self) -> dict[str, Any]:
        return {
            self.operator: [
                child if isinstance(child, str) else child.model_dump()
                for child in self.children
            ]
        }

    def check_names(self) -> tuple[str, ...]:
        return tuple(
            name
            for child in self.children
            for name in ((child,) if isinstance(child, str) else child.check_names())
        )


@dataclass(init=False)
class QualityAcceptance(_QualityModel):
    max_invalid_rows: int | None = None
    max_invalid_row_rate: Decimal | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.max_invalid_rows is None and self.max_invalid_row_rate is None:
            raise ConfigurationError("acceptance requires max_invalid_rows or max_invalid_row_rate")
        if self.max_invalid_rows is not None:
            _integer(self.max_invalid_rows, "max_invalid_rows")
        if self.max_invalid_row_rate is not None:
            rate = _decimal(self.max_invalid_row_rate, "max_invalid_row_rate")
            if not 0 <= rate <= 1:
                raise ConfigurationError("max_invalid_row_rate must be between zero and one")
            self.max_invalid_row_rate = rate


@dataclass(init=False)
class QualityAggregate(_QualityModel):
    # Parse the authored tree once with shared cycle and duplicate detection.
    composition: Any

    def __post_init__(self) -> None:
        super().__post_init__()
        self.composition = QualityComposition.parse(self.composition)


@dataclass(init=False)
class QualityRowGroup(QualityAggregate):
    name: str
    acceptance: QualityAcceptance | None = None
    when_no_applicable: Literal["allow_skip", "reject", "undetermined"] = "undetermined"

    def __post_init__(self) -> None:
        super().__post_init__()
        _text(self.name, "row group name", identifier=True)
        if self.acceptance is not None:
            _instance(self.acceptance, QualityAcceptance, "acceptance")
        _choice(self.when_no_applicable, ("allow_skip", "reject", "undetermined"), "when_no_applicable")


@dataclass(init=False)
class QualityOverall(_QualityModel):
    require_all_configured_groups: Literal[True]

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.require_all_configured_groups is not True:
            raise ConfigurationError("require_all_configured_groups must be true")


@dataclass(init=False)
class QualityInlineAction(_QualityModel):
    action: Literal["observe", "block", "reject_rows", "quarantine"]
    on_evaluation_error: Literal["block", "continue_and_report"] = "block"

    def __post_init__(self) -> None:
        super().__post_init__()
        _choice(self.action, ("observe", "block", "reject_rows", "quarantine"), "inline.action")
        _choice(self.on_evaluation_error, ("block", "continue_and_report"), "on_evaluation_error")
        if self.on_evaluation_error == "continue_and_report" and self.action != "observe":
            raise ConfigurationError("continue_and_report requires inline action observe")


@dataclass(init=False)
class QualityStandaloneAction(_QualityModel):
    action: Literal["report"]

    def __post_init__(self) -> None:
        super().__post_init__()
        _choice(self.action, ("report",), "standalone.action")


@dataclass(init=False)
class QualityActions(_QualityModel):
    inline: QualityInlineAction | None = None
    standalone: QualityStandaloneAction | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.inline is None and self.standalone is None:
            raise ConfigurationError("actions requires inline or standalone")
        if self.inline is not None:
            _instance(self.inline, QualityInlineAction, "inline")
        if self.standalone is not None:
            _instance(self.standalone, QualityStandaloneAction, "standalone")


@dataclass(init=False)
class QualityPublication(_QualityModel):
    mode: Literal["off", "best_effort", "require_confirmed"]
    format: Literal["jsonl"] | None = None
    destination_ref: str | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        _choice(self.mode, ("off", "best_effort", "require_confirmed"), "publication.mode")
        if self.format is not None:
            _choice(self.format, ("jsonl",), "publication.format")
        if self.destination_ref is not None:
            _text(self.destination_ref, "destination_ref", identifier=True)
        if self.mode != "off" and (self.format is None or self.destination_ref is None):
            raise ConfigurationError("Enabled publication requires jsonl format and destination_ref")


@dataclass(init=False)
class QualityPolicy(_NamedQualityResource):
    actions: QualityActions
    row_groups: list[QualityRowGroup] = field(default_factory=list)
    aggregate: QualityAggregate | None = None
    overall: QualityOverall | None = None
    empty_selection: Literal["accept", "reject", "undetermined"] = "undetermined"
    publication: QualityPublication | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        _instance(self.actions, QualityActions, "actions")
        _list(self.row_groups, QualityRowGroup, "row_groups")
        if len({group.name for group in self.row_groups}) != len(self.row_groups):
            raise ConfigurationError("Quality row group names must be unique within a policy")
        for name, cls in (
            ("aggregate", QualityAggregate), ("overall", QualityOverall),
            ("publication", QualityPublication),
        ):
            value = getattr(self, name)
            if value is not None:
                _instance(value, cls, name)
        _choice(self.empty_selection, ("accept", "reject", "undetermined"), "empty_selection")

    def validate_profile(self, profile: QualityProfile, *, mode: Literal["inline", "standalone"]) -> None:
        """Validate the selected mode and required leaves against a resolved profile."""
        _choice(mode, ("inline", "standalone"), "mode")
        action = getattr(self.actions, mode)
        if action is None:
            raise ConfigurationError(f"Quality policy requires actions.{mode}")
        if mode == "inline" and action.action in ("reject_rows", "quarantine") and not self.row_groups:
            raise ConfigurationError("Quality row routing requires a row acceptance group")
        checks = {check.name: check for check in profile.checks}
        used: set[str] = set()
        groups = [(group, True) for group in self.row_groups]
        if self.aggregate is not None:
            groups.append((self.aggregate, False))
        for group, row_group in groups:
            for name in group.composition.check_names():
                check = checks.get(name)
                if check is None or check.monitoring_only:
                    raise ConfigurationError(f"Invalid required Quality check reference: {name}")
                if (check.type in _ROW_CHECKS) != row_group:
                    raise ConfigurationError(f"Quality check has the wrong group granularity: {name}")
                used.add(name)
        if unused := {check.name for check in profile.checks if not check.monitoring_only} - used:
            raise ConfigurationError(f"Unreferenced required Quality checks: {', '.join(sorted(unused))}")
