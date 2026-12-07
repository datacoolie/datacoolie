"""M1b environment overlay contracts for authored Quality metadata."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from datacoolie.project.documents import load_snapshot
from datacoolie.project.errors import ProjectValidationError
from datacoolie.project.overlays import resolve_environment
from datacoolie.project.validation.metadata import validate_metadata_document


SCHEMA = "https://datacoolie.github.io/datacoolie/schema"


def _write(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def test_quality_overlay_preserves_decimal_and_replaces_check_array(tmp_path):
    root = tmp_path / "metadata"
    _write(root / "common.json", {
        "$schema": f"{SCHEMA}/0.3.0/metadata.schema.json",
        "quality_profiles": [{"name": "profile", "workspace_id": "prod", "checks": [
            {"name": "old", "type": "not_null", "column": "amount"},
        ]}],
        "quality_assessments": [],
    })
    overlay = root / "environments" / "prod.json"
    overlay.parent.mkdir()
    overlay.write_text(
        '{"patches":[{"match":{"type":"quality_profiles","where":{"name":"profile"}},'
        '"patch":{"checks":[{"name":"new","type":"range","column":"amount",'
        '"min":0.12345678901234567890123456789}]}}]}',
        encoding="utf-8",
    )
    snapshot = load_snapshot(root)
    resolved, path = resolve_environment(snapshot, "prod")

    assert path == overlay
    assert resolved["quality_profiles"] == [{
        "name": "profile", "workspace_id": "prod", "checks": [
            {"name": "new", "type": "range", "column": "amount",
             "min": Decimal("0.12345678901234567890123456789")},
        ],
    }]
    assert snapshot.merged()["quality_profiles"][0]["checks"][0]["name"] == "old"
    assert resolved["quality_assessments"] == []
    assert "quality_policies" not in resolved


@pytest.mark.parametrize("selector_patch", [False, True])
def test_quality_overlay_replaces_complete_quarantine_binding(tmp_path, selector_patch):
    root = tmp_path / "metadata"
    _write(root / "common.json", {"dataflows": [{
        "name": "orders",
        "source": {"connection_name": "local"},
        "destination": {"connection_name": "local", "table": "out"},
        "quality": {"enabled": False, "quarantine": {
            "connection_name": "old", "schema_name": "previous", "table": "rejected",
        }},
    }]})
    replacement = {"connection_name": "new", "table": "rejects"}
    patch = {"quality": {"quarantine": replacement}}
    overlay = (
        {"patches": [{"match": {"type": "dataflows", "where": {"name": "orders"}}, "patch": patch}]}
        if selector_patch else {"dataflows": [{"name": "orders", **patch}]}
    )
    _write(root / "environments" / "dev.json", overlay)
    resolved, _ = resolve_environment(load_snapshot(root), "dev")

    assert resolved["dataflows"][0]["quality"] == {"enabled": False, "quarantine": replacement}


def test_quality_overlay_rejects_conflicting_historical_marker(tmp_path):
    root = tmp_path / "metadata"
    _write(root / "common.json", {
        "$schema": f"{SCHEMA}/0.2.0/metadata.schema.json",
        "dataflows": [{"name": "orders", "source": {"connection_name": "x"},
                       "destination": {"connection_name": "x", "table": "out"}}],
    })
    _write(root / "environments" / "dev.json", {
        "$schema": f"{SCHEMA}/0.3.0/metadata.schema.json",
        "patches": [{"match": {"type": "dataflows", "where": {"name": "orders"}},
                     "patch": {"quality": {"enabled": False}}}],
    })
    with pytest.raises(ProjectValidationError, match="[Cc]onflicting.*markers"):
        resolve_environment(load_snapshot(root), "dev")


def test_quality_overlay_name_requires_explicit_workspace_on_ambiguity(tmp_path):
    root = tmp_path / "metadata"
    _write(root / "common.json", {"quality_profiles": [
        {"name": "shared", "workspace_id": workspace, "checks": [
            {"name": "id", "type": "not_null", "column": "id"},
        ]}
        for workspace in ("west", "east")
    ]})
    _write(root / "environments" / "dev.json", {"quality_profiles": [
        {"name": "shared", "checks": [{"name": "present", "type": "not_null", "column": "id"}]},
    ]})
    with pytest.raises(ProjectValidationError, match="Ambiguous overlay quality_profiles"):
        resolve_environment(load_snapshot(root), "dev")


def test_quality_overlay_matches_ambient_workspace(tmp_path):
    root = tmp_path / "metadata"
    _write(root / "common.json", {
        "connections": [{"name": "store", "workspace_id": "west"}],
        "quality_profiles": [{"name": "profile", "checks": [
            {"name": "old", "type": "not_null", "column": "id"},
        ]}],
    })
    _write(root / "environments" / "dev.json", {"quality_profiles": [
        {"name": "profile", "workspace_id": "west", "checks": [
            {"name": "new", "type": "not_null", "column": "code"},
        ]},
    ]})
    resolved, _ = resolve_environment(load_snapshot(root), "dev")
    assert len(resolved["quality_profiles"]) == 1
    assert resolved["quality_profiles"][0]["checks"][0]["name"] == "new"


def test_duplicate_quality_resource_reports_both_source_locations(tmp_path):
    profile = {"name": "shared", "checks": [{"name": "id", "type": "not_null", "column": "id"}]}
    for filename in ("first.json", "second.json"):
        _write(tmp_path / filename, {"quality_profiles": [profile]})
    snapshot = load_snapshot(tmp_path)
    report = validate_metadata_document(
        snapshot.merged(), framework_version="0.3.0", authored_documents=snapshot.documents,
        origins=snapshot.origins, origin_paths=snapshot.origin_paths,
    )
    duplicate, = [error for error in report.errors if error.code == "metadata.quality.duplicate"]
    assert "first.json#/quality_profiles/0" in duplicate.message
    assert "second.json#/quality_profiles/0" in duplicate.message


def test_quality_shard_cannot_hide_historical_marker_with_duplicate_key(tmp_path):
    source = tmp_path / "profile.json"
    source.write_text(
        '{"$schema":"' + SCHEMA + '/0.2.0/metadata.schema.json",'
        '"$schema":"' + SCHEMA + '/0.3.0/metadata.schema.json","quality_profiles":[]}',
        encoding="utf-8",
    )
    with pytest.raises(ProjectValidationError, match="Duplicate Quality schema marker"):
        load_snapshot(source)
