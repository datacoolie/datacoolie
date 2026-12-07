"""Tests for scoped exact parsing and encoding of Quality metadata."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from datacoolie.core.exceptions import MetadataError
from datacoolie.metadata.documents.parsers import (
    METADATA_SECTION_KEYS,
    QUALITY_SECTION_KEYS,
    dump_quality_json,
    dump_quality_yaml,
    has_quality_metadata,
    parse_json_document,
    parse_yaml_document,
    validate_document,
)


def test_metadata_sections_include_ordered_quality_sections() -> None:
    assert QUALITY_SECTION_KEYS == (
        "quality_profiles",
        "quality_policies",
        "quality_assessments",
    )
    assert set(QUALITY_SECTION_KEYS).issubset(METADATA_SECTION_KEYS)


def test_json_keeps_quality_decimal_tokens_and_legacy_float_behavior() -> None:
    document = parse_json_document(
        '{"dataflows":[{"name":"flow","ratio":1.25,"quality":'
        '{"enabled":true,"threshold":12345678901234567890.123456789}}],'
        '"quality_profiles":[{"name":"profile","limit":1.0}],'
        '"legacy":1.25}',
        "metadata.json",
    )

    flow = document["dataflows"][0]
    assert flow["ratio"] == 1.25
    assert isinstance(flow["ratio"], float)
    assert isinstance(flow["quality"]["threshold"], Decimal)
    assert str(flow["quality"]["threshold"]) == "12345678901234567890.123456789"
    assert document["quality_profiles"][0]["limit"] == Decimal("1.0")
    assert isinstance(document["legacy"], float)


def test_json_metadata_wrapper_and_overlay_quality_patches_are_exact() -> None:
    wrapped = parse_json_document(
        '{"$schema":"schema-3.0","metadata":{"quality_assessments":'
        '[{"name":"a","threshold":0.125}]}}',
        "manifest.json",
    )
    overlay = parse_json_document(
        '{"patches":[{"match":{"type":"quality_policies","where":{"name":"p"}},'
        '"patch":{"threshold":0.125}},'
        '{"match":{"type":"dataflows","where":{"name":"f"}},'
        '"patch":{"quality":{"threshold":0.375},"legacy":0.5}}]}',
        "overlay.json",
    )

    assert wrapped["metadata"]["quality_assessments"][0]["threshold"] == Decimal("0.125")
    assert overlay["patches"][0]["patch"]["threshold"] == Decimal("0.125")
    dataflow_patch = overlay["patches"][1]["patch"]
    assert dataflow_patch["quality"]["threshold"] == Decimal("0.375")
    assert isinstance(dataflow_patch["legacy"], float)


@pytest.mark.parametrize(
    "raw",
    [
        '{"quality_profiles":[{"name":"a","checks":[],"checks":[]}]}',
        '{"dataflows":[{"quality":{"enabled":true,"enabled":false}}]}',
        '{"patches":[{"match":{"type":"quality_profiles"},'
        '"patch":{"value":1,"value":2}}]}',
    ],
)
def test_json_rejects_duplicate_keys_at_quality_locations(raw: str) -> None:
    with pytest.raises(MetadataError, match="Cannot parse metadata config"):
        parse_json_document(raw, "metadata.json")


def test_json_keeps_legacy_duplicate_key_last_value_behavior() -> None:
    document = parse_json_document(
        '{"connections":[{"name":"first"}],"legacy":{"value":1,"value":2}}',
        "metadata.json",
    )
    assert document["legacy"]["value"] == 2


def test_yaml_keeps_exact_quality_decimals_and_legacy_implicit_scalars() -> None:
    yaml = pytest.importorskip("yaml")
    document = parse_yaml_document(
        """quality_profiles:
  - name: p
    threshold: 12345678901234567890.123456789
    integer_decimal: 7.0
    sexagesimal: 1:20:30.1
dataflows:
  - name: f
    quality:
      enabled: true
      threshold: 0.125
    legacy_ratio: 0.125
legacy_date: 2026-11-28
legacy_number: 0.125
legacy_sexagesimal: 1:20:30.1
""",
        "metadata.yaml",
    )

    profile = document["quality_profiles"][0]
    assert profile["threshold"] == Decimal("12345678901234567890.123456789")
    assert profile["integer_decimal"] == Decimal("7.0")
    assert profile["sexagesimal"] == Decimal("4830.1")
    assert document["dataflows"][0]["quality"]["threshold"] == Decimal("0.125")
    assert isinstance(document["dataflows"][0]["legacy_ratio"], float)
    assert document["legacy_date"] == date(2026, 11, 28)
    assert isinstance(document["legacy_number"], float)
    assert document["legacy_sexagesimal"] == yaml.safe_load(
        "value: 1:20:30.1"
    )["value"]


def test_yaml_quoted_date_is_string_but_unquoted_quality_date_is_rejected() -> None:
    pytest.importorskip("yaml")
    document = parse_yaml_document(
        'quality_assessments:\n  - name: a\n    as_of: "2026-11-28"\n',
        "metadata.yaml",
    )
    assert document["quality_assessments"][0]["as_of"] == "2026-11-28"

    with pytest.raises(MetadataError, match="Cannot parse metadata config"):
        parse_yaml_document(
            "quality_assessments:\n  - name: a\n    as_of: 2026-11-28\n",
            "metadata.yaml",
        )


def test_yaml_duplicate_keys_are_scoped_to_quality() -> None:
    pytest.importorskip("yaml")
    legacy = parse_yaml_document(
        "connections: []\nlegacy:\n  value: 1\n  value: 2\n"
        "legacy_cycle: &cycle [*cycle]\n",
        "metadata.yaml",
    )
    assert legacy["legacy"]["value"] == 2
    assert legacy["legacy_cycle"][0] is legacy["legacy_cycle"]

    with pytest.raises(MetadataError, match="Cannot parse metadata config"):
        parse_yaml_document(
            "quality_profiles:\n  - name: p\n    value: 1\n    value: 2\n",
            "metadata.yaml",
        )


def test_yaml_dataflow_overlay_quality_patch_is_strict() -> None:
    pytest.importorskip("yaml")
    with pytest.raises(MetadataError, match=r"overlay.yaml.*Duplicate Quality key"):
        parse_yaml_document(
            """patches:
  - match:
      type: dataflows
    patch:
      quality:
        enabled: true
        enabled: false
""",
            "overlay.yaml",
        )


def test_yaml_quality_aliases_are_preserved_and_cycles_rejected() -> None:
    pytest.importorskip("yaml")
    document = parse_yaml_document(
        """quality_profiles:
  - name: p
    first: &shared
      threshold: 0.125
    second: *shared
""",
        "metadata.yaml",
    )
    profile = document["quality_profiles"][0]
    assert profile["first"] is profile["second"]
    assert profile["first"]["threshold"] == Decimal("0.125")

    with pytest.raises(MetadataError, match=r"metadata.yaml.*Recursive YAML alias"):
        parse_yaml_document(
            "quality_profiles:\n  - name: p\n    loop: &loop [*loop]\n",
            "metadata.yaml",
        )


def test_quality_json_and_yaml_dumpers_keep_decimal_tokens() -> None:
    value = {"items": [Decimal("12345678901234567890.123456789"), Decimal("7.0"), Decimal("2")]}

    encoded_json = dump_quality_json(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    assert encoded_json == '{"items":[12345678901234567890.123456789,7.0,2.0]}'
    json_round_trip = parse_json_document(
        dump_quality_json({"quality_profiles": [{"items": value["items"]}]}),
        "metadata.json",
    )
    assert json_round_trip["quality_profiles"][0]["items"] == value["items"]
    assert all(
        isinstance(item, Decimal)
        for item in json_round_trip["quality_profiles"][0]["items"]
    )
    pytest.importorskip("yaml")
    yaml_value = {"quality_profiles": [{"items": value["items"]}]}
    yaml_text = dump_quality_yaml(yaml_value)
    decoded_yaml = parse_yaml_document(yaml_text, "metadata.yaml")
    assert decoded_yaml["quality_profiles"][0]["items"] == value["items"]
    assert all(isinstance(item, Decimal) for item in decoded_yaml["quality_profiles"][0]["items"])


def test_quality_metadata_detection_includes_empty_roots_and_null_quality() -> None:
    assert has_quality_metadata({"quality_profiles": []})
    assert has_quality_metadata({"metadata": {"quality_assessments": []}})
    assert has_quality_metadata({"dataflows": [{"quality": None}]})
    assert has_quality_metadata(
        {"patches": [{"match": {"type": "quality_policies"}, "patch": {"x": 1}}]}
    )
    assert has_quality_metadata(
        {"patches": [{"match": {"type": "dataflows"}, "patch": {"quality": None}}]}
    )
    assert not has_quality_metadata({"dataflows": [{"enabled": True}]})


def test_validate_document_preserves_outer_quality_schema_marker() -> None:
    document = {"$schema": "schema-3.0", "metadata": {"quality_profiles": []}}

    assert validate_document(document, "manifest.json") == {
        "quality_profiles": [],
        "$schema": "schema-3.0",
    }


def test_validate_document_rejects_conflicting_quality_schema_markers() -> None:
    document = {
        "$schema": "schema-3.0",
        "metadata": {"$schema": "schema-0.2", "quality_profiles": []},
    }

    with pytest.raises(MetadataError, match=r"Conflicting outer and inner \$schema"):
        validate_document(document, "manifest.json")
