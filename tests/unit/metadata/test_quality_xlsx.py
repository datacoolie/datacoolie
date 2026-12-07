"""Native workbook coverage for the Quality metadata codec."""

from decimal import Decimal
from io import BytesIO

import pytest
from openpyxl import Workbook, load_workbook

from datacoolie.project.documents import decode_bytes, encode_document
from datacoolie.project.errors import ProjectValidationError


SCHEMA = "https://datacoolie.github.io/datacoolie/schema/0.3.0/metadata.schema.json"


def _workbook(sheet, *rows):
    workbook = Workbook()
    workbook.active.title = sheet
    for row in rows:
        workbook.active.append(row)
    output = BytesIO()
    workbook.save(output)
    workbook.close()
    return output.getvalue()


def test_quality_cells_round_trip_exact_values_and_presence():
    profile = {"name": "=Rates", "checks": [{
        "name": "literal", "type": "accepted_values", "column": "id",
        "values": [Decimal("0.123456789012345678901"), 10**25, False, "#N/A", "  a  "],
    }]}
    document = {
        "$schema": SCHEMA,
        "quality_profiles": [profile, {**profile, "name": "#N/A", "workspace_id": None},
                             {**profile, "name": "0004", "workspace_id": "null"}],
        "quality_policies": [{
            "name": "policy", "actions": {"inline": {"action": "block"}}, "row_groups": [],
        }],
        "quality_assessments": [],
    }
    encoded = encode_document(document, "excel")
    workbook = load_workbook(BytesIO(encoded), read_only=True, data_only=False)
    try:
        assert workbook.sheetnames == ["quality_profiles", "quality_policies", "quality_assessments", "_metadata"]
        assert workbook["quality_profiles"]["A2"].data_type == "s"
        assert workbook["quality_profiles"]["B3"].value == "null"
        assert workbook["quality_profiles"]["B4"].value == '"null"'
    finally:
        workbook.close()
    decoded = decode_bytes(encoded, path="quality.xlsx")
    assert decoded == document
    values = decoded["quality_profiles"][0]["checks"][0]["values"]
    assert [type(value) for value in values] == [Decimal, int, bool, str, str]
    assert decode_bytes(_workbook("quality_assessments", ["name"]), path="quality.xlsx") == {
        "quality_assessments": [],
    }


@pytest.mark.parametrize(("sheet", "rows", "diagnostic"), [
    ("quality_profiles", [["name", "name"], ["p", "q"]], r"row 1, column 2.*duplicate header"),
    ("quality_profiles", [["name", "checks"], ["p", '=[1]']], r"row 2, column checks.*formulas"),
    ("quality_profiles", [["name", "checks"], ["p", '[{"a": 1, "a": 2}]']], r"row 2, column checks.*unique keys"),
    ("quality_profiles", [["name", "checks"], ["p", '[{"min": NaN}]']], r"row 2, column checks.*finite"),
    ("quality_profiles", [["name", "workspace_id"], ["p", 15]], r"row 2, column workspace_id.*text cell"),
    ("quality_profiles", [["name", "checks"], ["p", '{}']], r"row 2, column checks.*array"),
    ("dataflows", [["quality"], ['=TRUE()']], r"row 2, column quality.*formulas"),
    ("dataflows", [["quality"], ['false']], r"row 2, column quality.*object"),
    ("dataflows", [["quality", "quality"], [None, None]], r"row 1, column 2.*duplicate header"),
])
def test_quality_xlsx_rejects_malformed_cells_with_coordinates(sheet, rows, diagnostic):
    with pytest.raises(ProjectValidationError, match=rf"quality.xlsx \[{sheet} {diagnostic}"):
        decode_bytes(_workbook(sheet, *rows), path="quality.xlsx")


@pytest.mark.parametrize(("rows", "diagnostic"), [
    ([["key", "value"], ["$schema", SCHEMA], ["$schema", SCHEMA]], r"row 3, column key.*single"),
    ([["key", "value"], ["$schema", "=A2"]], r"row 2, column value.*formulas"),
    ([["key", "value"], ["$schema", SCHEMA.replace("0.3.0", "0.2.0")]], r"requires schema 0.3.0"),
])
def test_quality_xlsx_rejects_invalid_schema_marker(rows, diagnostic):
    workbook = load_workbook(BytesIO(_workbook("quality_assessments", ["name"])))
    metadata = workbook.create_sheet("_metadata")
    for row in rows:
        metadata.append(row)
    output = BytesIO()
    workbook.save(output)
    workbook.close()
    with pytest.raises(ProjectValidationError, match=diagnostic):
        decode_bytes(output.getvalue(), path="quality.xlsx")


def test_legacy_xlsx_ignores_unrelated_metadata_sheet():
    workbook = load_workbook(BytesIO(_workbook(
        "connections", ["name", "connection_type", "format"], ["orders", "file", "parquet"],
    )))
    workbook.create_sheet("_metadata").append(["owner", "reporting"])
    output = BytesIO()
    workbook.save(output)
    workbook.close()

    result = decode_bytes(output.getvalue(), path="legacy.xlsx")
    assert result == {
        "connections": [{"name": "orders", "connection_type": "file", "format": "parquet"}],
    }
