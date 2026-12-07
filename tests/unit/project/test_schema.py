"""Contract tests for the project-owned metadata schema registry."""

from __future__ import annotations

from copy import deepcopy

import pytest

from datacoolie import __version__
from datacoolie.project.schema import (
    LATEST_SCHEMA_URL,
    PUBLIC_SCHEMA_BASE_URL,
    MetadataSchemaError,
    resolve_metadata_schema,
    validate_metadata_schema,
)
from datacoolie.project.validation.metadata import validate_metadata_document


def test_default_schema_target_is_the_installed_package_version() -> None:
    assert resolve_metadata_schema().framework_version == __version__


def test_resolver_selects_greatest_schema_not_newer_than_framework() -> None:
    selected = resolve_metadata_schema("0.2.0")

    assert selected.descriptor.version == "0.2.0"
    assert selected.framework_version == "0.2.0"
    assert selected.descriptor.public_url == (
        f"{PUBLIC_SCHEMA_BASE_URL}/0.2.0/metadata.schema.json"
    )


def test_resolver_keeps_older_frameworks_on_older_contract() -> None:
    selected = resolve_metadata_schema("0.1.5")

    assert selected.descriptor.version == "0.1.0"


@pytest.mark.parametrize("version", ["0.1.0", "0.2.0", "0.3.0"])
def test_resolver_honors_exact_compatible_metadata_marker(version: str) -> None:
    marker = f"{PUBLIC_SCHEMA_BASE_URL}/{version}/metadata.schema.json"
    resolved, diagnostics = validate_metadata_schema(
        {"$schema": marker, "connections": [], "dataflows": []},
        framework_version="0.3.0",
    )
    assert resolved.descriptor.version == version
    assert resolved.framework_version == "0.3.0"
    assert diagnostics == ()


def test_quality_schema_is_available_only_in_new_compatible_version() -> None:
    draft_marker = f"{PUBLIC_SCHEMA_BASE_URL}/0.3.0/metadata.schema.json"
    with pytest.raises(MetadataSchemaError, match=r"declares \$schema"):
        resolve_metadata_schema("0.2.0", marker=draft_marker)

    for marker in (None, LATEST_SCHEMA_URL):
        assert resolve_metadata_schema("0.2.0", marker=marker).descriptor.version == "0.2.0"
        assert resolve_metadata_schema("0.3.0", marker=marker).descriptor.version == "0.3.0"


def test_quality_schema_accepts_quality_only_documents() -> None:
    metadata = {
        "quality_profiles": [{"name": "profile", "checks": [
            {"name": "id", "type": "not_null", "column": "id"},
        ]}],
        "quality_policies": [{"name": "policy", "actions": {"standalone": {"action": "report"}},
                              "row_groups": [{"name": "group", "composition": {"all": ["id"]}}]}],
        "quality_assessments": [{"name": "orders", "target": {"connection_name": "local",
                                                            "table": "orders"},
                                 "profile_ref": "profile", "policy_ref": "policy",
                                 "selection": {"kind": "full"}}],
    }
    _, diagnostics = validate_metadata_schema(metadata, framework_version="0.3.0")
    assert diagnostics == ()

    _, historical = validate_metadata_schema(
        {**metadata, "$schema": f"{PUBLIC_SCHEMA_BASE_URL}/0.2.0/metadata.schema.json"},
        framework_version="0.3.0",
    )
    assert historical


@pytest.mark.parametrize(("quality", "valid"), [
    ({"enabled": False}, True),
    ({"enabled": False, "policy_ref": "policy"}, True),
    ({"enabled": True, "profile_ref": "profile", "policy_ref": "policy"}, True),
    (None, False),
    ({"enabled": True, "policy_ref": "policy"}, False),
    ({"enabled": False, "strategy": "automatic"}, False),
    ({"enabled": False, "extra": True}, False),
])
def test_quality_schema_validates_closed_flow_binding(quality: object, valid: bool) -> None:
    metadata = {"dataflows": [{"name": "flow", "source": {"connection_name": "local"},
                               "destination": {"connection_name": "local", "table": "out"},
                               "quality": quality}]}
    _, diagnostics = validate_metadata_schema(metadata, framework_version="0.3.0")
    assert (not diagnostics) == valid
    if diagnostics:
        assert any(issue.path.startswith("/dataflows/0/quality") for issue in diagnostics)

    _, historical = validate_metadata_schema(metadata, framework_version="0.2.0")
    assert historical


def test_resolver_rejects_marker_for_a_different_resolved_schema() -> None:
    with pytest.raises(MetadataSchemaError, match=r"declares \$schema"):
        resolve_metadata_schema(
            "0.1.5",
            marker=f"{PUBLIC_SCHEMA_BASE_URL}/0.2.0/metadata.schema.json",
        )


def test_resolver_accepts_latest_marker_but_keeps_framework_version_selection() -> None:
    selected = resolve_metadata_schema("0.1.5", marker=LATEST_SCHEMA_URL)

    assert selected.descriptor.version == "0.1.0"
    assert selected.descriptor.public_url == (
        f"{PUBLIC_SCHEMA_BASE_URL}/0.1.0/metadata.schema.json"
    )


def test_validation_accepts_latest_marker_without_fetching_public_schema() -> None:
    resolved, diagnostics = validate_metadata_schema(
        {
            "$schema": LATEST_SCHEMA_URL,
            "connections": [],
            "dataflows": [],
            "schema_hints": [],
        },
        framework_version="0.2.0",
    )

    assert resolved.descriptor.version == "0.2.0"
    assert diagnostics == ()


def test_schema_validation_reports_json_pointer_and_does_not_require_resources() -> None:
    resolved, diagnostics = validate_metadata_schema(
        {
            "$schema": f"{PUBLIC_SCHEMA_BASE_URL}/0.2.0/metadata.schema.json",
            "connections": [{"name": "source"}],
            "dataflows": [
                {
                    "name": "orders",
                    "source": {"connection_name": "source"},
                    "destination": {"connection_name": "missing", "table": "orders"},
                }
            ],
            "schema_hints": [],
        },
        framework_version="0.2.0",
    )

    assert resolved.descriptor.version == "0.2.0"
    assert diagnostics == ()


def test_schema_validation_rejects_unknown_top_level_fields() -> None:
    _, diagnostics = validate_metadata_schema(
        {"connections": [], "dataflows": [], "schema_hints": [], "typo": True},
        framework_version="0.2.0",
    )

    assert diagnostics
    assert any(issue.path == "/" for issue in diagnostics)


def test_schema_validation_rejects_both_connection_reference_forms() -> None:
    _, diagnostics = validate_metadata_schema(
        {
            "connections": [{"name": "source"}],
            "dataflows": [
                {
                    "name": "orders",
                    "source": {
                        "connection_name": "source",
                        "connection": "source",
                        "table": "orders",
                    },
                    "destination": {
                        "connection_name": "source",
                        "table": "orders_out",
                    },
                }
            ],
        },
        framework_version="0.2.0",
    )

    assert diagnostics
    assert any("source" in issue.path for issue in diagnostics)


def test_project_validation_does_not_invent_sections_for_an_arbitrary_object() -> None:
    report = validate_metadata_document({"metdata": []})

    assert not report.ok
    assert report.errors[0].code == "metadata.shape"


def test_runtime_metadata_package_does_not_export_authoring_schema_service() -> None:
    import datacoolie.metadata as runtime_metadata

    assert not hasattr(runtime_metadata, "MetadataSchemaError")
    assert not hasattr(runtime_metadata, "resolve_metadata_schema")
    assert not hasattr(runtime_metadata, "validate_metadata_schema")


def _api_metadata(configure: dict) -> dict:
    return {
        "connections": [{"name": "api"}, {"name": "target"}],
        "dataflows": [{
            "name": "orders",
            "source": {"connection_name": "api", "configure": configure},
            "destination": {"connection_name": "target", "table": "orders"},
        }],
    }


@pytest.mark.parametrize("configure", [{}, {"next_link_bound_mode": "opaque"},
                                       {"next_link_bound_mode": "repeat_query_bounds"}])
def test_next_link_metadata_modes_validate_without_mutating_input(configure: dict) -> None:
    document = _api_metadata(configure)
    original = deepcopy(document)

    _, diagnostics = validate_metadata_schema(document, framework_version="0.2.0")

    assert diagnostics == ()
    assert document == original
    assert "_active_query_bounds" not in configure


@pytest.mark.parametrize("value", ["invalid", None, 0, True, {}, []])
def test_next_link_metadata_mode_rejected_at_authored_path(value: object) -> None:
    _, diagnostics = validate_metadata_schema(
        _api_metadata({"next_link_bound_mode": value}), framework_version="0.2.0",
    )

    assert diagnostics
    assert all(issue.path == "/dataflows/0/source/configure/next_link_bound_mode"
               for issue in diagnostics)


@pytest.mark.parametrize("configure", [
    {"range_param_mapping": {"modified_at": {"lower": "since", "upper": "until"}},
     "watermark_range_interval_unit": "day"},
    {"range_param_mapping": {"modified_at": {"lower": "since", "upper": "until",
                                              "watermark_value": "request_end"}},
     "watermark_range_interval_unit": "day", "watermark_range_start": "2026-01-01T00:00:00Z"},
])
def test_split_metadata_keeps_canonical_structural_forms(configure: dict) -> None:
    # Stored lower state and endpoint guarantees are runtime context, not required authoring fields.
    _, diagnostics = validate_metadata_schema(_api_metadata(configure), framework_version="0.2.0")

    assert diagnostics == ()


@pytest.mark.parametrize("key", [
    "watermark_param_mapping", "watermark_to_param", "watermark_param_location",
    "watermark_param_format", "watermark_range_to_exclusive_offset",
])
@pytest.mark.parametrize("value", [None, "", {}, "old"])
@pytest.mark.parametrize("canonical", [False, True])
def test_current_schema_rejects_removed_api_keys_by_presence(key, value, canonical) -> None:
    configure = {key: value}
    if canonical:
        configure["range_param_mapping"] = {"updated_at": {"lower": "since", "upper": "until"}}
    document = _api_metadata(configure)
    before = deepcopy(document)
    _, diagnostics = validate_metadata_schema(document, framework_version="0.2.0")

    assert diagnostics
    assert any(issue.path == f"/dataflows/0/source/configure/{key}" for issue in diagnostics)
    assert document == before


def test_current_schema_keeps_unrelated_extensions_and_canonical_timezone_controls() -> None:
    _, diagnostics = validate_metadata_schema(_api_metadata({
        "custom_plugin_setting": {"enabled": True},
        "range_param_mapping": {"updated_at": {"lower": "since", "upper": "until"}},
        "watermark_to_param_timezone": "+07:00", "watermark_range_interval_unit": "day",
        "watermark_range_start": "2026-01-01T00:00:00+07:00", "watermark_range_max_workers": 2,
    }), framework_version="0.2.0")

    assert diagnostics == ()


def test_current_schema_requires_binding_for_incremental_split() -> None:
    _, diagnostics = validate_metadata_schema(_api_metadata({
        "watermark_range_interval_unit": "day", "watermark_range_start": "2026-01-01",
    }), framework_version="0.2.0")

    assert diagnostics


def test_released_schema_retains_historical_api_configuration() -> None:
    _, diagnostics = validate_metadata_schema(_api_metadata({
        "watermark_param_mapping": {"updated_at": "since"}, "watermark_to_param": "until",
    }), framework_version="0.1.5")

    assert diagnostics == ()
