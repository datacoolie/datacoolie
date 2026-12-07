"""Contract cases for M1a Quality metadata models."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest

from datacoolie.core.exceptions import ConfigurationError, MetadataError
from datacoolie.core.models.connection import Connection
from datacoolie.core.models.dataflow import DataFlow
from datacoolie.core.models.destination import Destination
from datacoolie.core.models.quality import (
    QualityAcceptance,
    QualityAssessment,
    QualityCheck,
    QualityFlowBinding,
    QualityPolicy,
    QualityProfile,
    QualityRowGroup,
)
from datacoolie.core.models.source import Source
from datacoolie.metadata.documents.quality import build_quality_metadata


def _flow(**kwargs: object) -> DataFlow:
    connection = Connection(name="local", format="delta")
    name = kwargs.pop("name", "orders")
    return DataFlow(
        name=name,
        source=Source(connection=connection, table="input"),
        destination=Destination(connection=connection, table="output"),
        **kwargs,
    )


def test_legacy_dataflow_dump_omits_quality_and_keeps_field_presence() -> None:
    flow = _flow()
    assert set(flow.model_dump()) == {
        "source", "destination", "dataflow_id", "workspace_id", "name", "description",
        "stage", "group_number", "execution_order", "processing_mode", "is_active",
        "transform", "configure",
    }
    assert "quality" not in json.loads(flow.model_dump_json())
    assert "quality" not in flow.model_copy(deep=True).model_fields_set
    rebuilt = DataFlow(**flow.model_dump())
    assert rebuilt.model_dump() == flow.model_dump()
    changed = replace(flow, stage="bronze")
    assert changed.quality is None and "quality" not in changed.model_fields_set
    assert changed.model_dump() == {**flow.model_dump(), "stage": "bronze"}


def test_disabled_quality_survives_copy_and_reconstruction() -> None:
    binding = {"enabled": False, "policy_ref": "later", "strategy": "stage"}
    flow = _flow(quality=binding)
    assert isinstance(flow.quality, QualityFlowBinding)
    assert "quality" in flow.model_fields_set
    assert flow.model_copy(deep=True).quality is not flow.quality
    assert DataFlow(**flow.model_dump()).model_dump()["quality"] == binding
    assert replace(flow, is_active=False).model_dump()["quality"] == binding


@pytest.mark.parametrize("quality", [False, {"enabled": 1}, {"enabled": True}, {
    "enabled": False, "policy_ref": None,
}, {"enabled": False, "unknown": True}, {"enabled": False, "quarantine": {"table": "bad"}}])
def test_dataflow_rejects_invalid_quality_metadata(quality: object) -> None:
    with pytest.raises(ConfigurationError):
        _flow(quality=quality)


@pytest.mark.parametrize(("fields", "reason"), [
    ({"type": "unique_key", "column": "x"}, "Unsupported Quality check type"),
    ({"type": "not_null", "column": "x", "min": 0}, "Unexpected fields"),
    ({"type": "row_count", "min": True}, "nonnegative integer"),
    ({"type": "row_count", "min": 1.0}, "nonnegative integer"),
    ({"type": "row_count", "min": -1}, "nonnegative integer"),
    ({"type": "row_count", "min": 3, "max": 2}, "less than or equal"),
    ({"type": "range", "column": "x", "min": float("inf")}, "finite"),
    ({"type": "range", "column": "x", "min": float("nan")}, "finite"),
    ({"type": "range", "column": "x", "min": "2026-02-30"}, "ISO calendar date"),
    ({"type": "range", "column": "x", "min": date(2026, 1, 1)}, "number"),
    ({"type": "range", "column": "x", "min": "2026-02-01", "max": 5}, "dates or"),
    ({"type": "accepted_values", "column": "x", "values": [True, 1]}, "single scalar type"),
    ({"type": "accepted_values", "column": "x", "values": ["1", 1]}, "single scalar type"),
])
def test_quality_check_rejects_bad_types_and_bounds(fields: dict, reason: str) -> None:
    with pytest.raises(ConfigurationError, match=reason):
        QualityCheck(name="rule", **fields)


def test_quality_honors_exact_decimal_and_date_bounds() -> None:
    exact = Decimal("0.00000000012345678901234567890123456789")
    assert QualityAcceptance(max_invalid_row_rate=exact).model_dump() == {
        "max_invalid_row_rate": exact,
    }
    assert QualityCheck(name="period", type="range", column="day", min="2024-02-29").min == (
        "2024-02-29"
    )
    assert QualityCheck(name="schema", type="logical_type", column="amount",
                        expected_type="DECIMAL(20,4)").type_system == "spark_sql"


def test_quality_binding_types_and_action_constraints() -> None:
    assessment = QualityAssessment(
        name="orders", profile_ref="p", policy_ref="audit", selection={"kind": "full"},
        target={"connection_name": "local", "table": "orders"},
    )
    assert assessment.model_dump()["selection"] == {"kind": "full"}
    with pytest.raises(ConfigurationError, match="requires inline or standalone"):
        QualityPolicy(name="p", actions={})
    with pytest.raises(ConfigurationError, match="requires inline action observe"):
        QualityPolicy(name="p", actions={"inline": {
            "action": "block", "on_evaluation_error": "continue_and_report",
        }})
    with pytest.raises(ConfigurationError, match="requires jsonl format and destination_ref"):
        QualityPolicy(name="p", actions={"standalone": {"action": "report"}},
                      publication={"mode": "best_effort", "format": "jsonl"})


def test_quality_composition_rejects_cycle_and_repeated_leaf() -> None:
    cycle: dict = {}
    cycle["all"] = [cycle]
    with pytest.raises(ConfigurationError, match="cycle"):
        QualityRowGroup(name="critical", composition=cycle)
    with pytest.raises(ConfigurationError, match="Duplicate check"):
        QualityRowGroup(name="critical", composition={"any": ["x", {"all": ["x", "y"]}]})


def test_quality_policy_rejects_missing_or_wrong_granularity_check() -> None:
    profile = QualityProfile(name="p", checks=[{"name": "count", "type": "row_count", "min": 1}])
    policy = QualityPolicy(name="policy", actions={"inline": {"action": "block"}},
                           row_groups=[{"name": "group", "composition": {"all": ["count"]}}])
    with pytest.raises(ConfigurationError, match="wrong group granularity"):
        policy.validate_profile(profile, mode="inline")
    with pytest.raises(ConfigurationError, match="requires actions.standalone"):
        policy.validate_profile(profile, mode="standalone")


def test_quality_resolver_reports_duplicate_resource_origins() -> None:
    first = {"name": "orders.core", "checks": [
        {"name": "id_required", "type": "not_null", "column": "order_id"},
    ]}
    second = {"name": "orders.core", "checks": [
        {"name": "id_required", "type": "not_null", "column": "order_id"},
    ]}
    with pytest.raises(MetadataError, match="source-a.yaml and source-b.yaml"):
        build_quality_metadata(
            {"quality_profiles": [first, second]},
            connections=[],
            dataflows=[],
            origins={id(first): "source-a.yaml", id(second): "source-b.yaml"},
        )


def test_quality_resolver_keeps_flow_workspace_and_rejects_shared_ambiguous_scope() -> None:
    profile = {"name": "orders.core", "checks": [
        {"name": "id_required", "type": "not_null", "column": "order_id"},
    ]}
    policy = {
        "name": "orders.standard",
        "workspace_id": "workspace-a",
        "actions": {"inline": {"action": "block"}},
        "row_groups": [{"name": "required", "composition": {"all": ["id_required"]}}],
    }
    flow = _flow(
        name="shared",
        dataflow_id="df-shared",
        quality={"enabled": True, "profile_ref": "orders.core", "policy_ref": "orders.standard"},
    )
    named_flow = _flow(
        name="workspace flow",
        dataflow_id="df-workspace",
        workspace_id="workspace-a",
        quality={"enabled": True, "profile_ref": "orders.core", "policy_ref": "orders.standard"},
    )
    with pytest.raises(MetadataError, match="multiple workspaces"):
        build_quality_metadata(
            {"quality_profiles": [profile], "quality_policies": [policy]},
            connections=[flow.source.connection, flow.destination.connection,
                         named_flow.source.connection, named_flow.destination.connection],
            dataflows=[flow, named_flow],
        )


def test_quality_resolver_does_not_resolve_disabled_flow_references() -> None:
    flow = _flow(
        dataflow_id="df-disabled",
        quality={"enabled": False, "profile_ref": "missing"},
    )
    result = build_quality_metadata(
        {"quality_profiles": [], "quality_policies": []},
        connections=[flow.source.connection, flow.destination.connection],
        dataflows=[flow],
    )
    assert result.flows == {}
