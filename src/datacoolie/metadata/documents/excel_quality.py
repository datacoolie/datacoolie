"""Quality-owned fields in a flat Excel metadata workbook."""

from __future__ import annotations

from itertools import chain
from typing import Any

from datacoolie.core.exceptions import MetadataError

from .quality_codec import dump_quality_json, parse_quality_json_value


METADATA_SHEET = "_metadata"
MAX_EXCEL_CELL_CHARACTERS = 32_767
QUALITY_FIELDS: dict[str, dict[str, type | tuple[type, ...]]] = {
    "quality_profiles": {"name": str, "workspace_id": (str, type(None)), "checks": list},
    "quality_policies": {
        "name": str, "workspace_id": (str, type(None)), "row_groups": list,
        "aggregate": dict, "overall": dict, "empty_selection": str,
        "actions": dict, "publication": dict,
    },
    "quality_assessments": {
        "name": str, "workspace_id": (str, type(None)), "profile_ref": str,
        "policy_ref": str, "strategy": str, "target": dict, "selection": dict,
    },
}


def _location(path: str, sheet: str, row: int, column: str | int) -> str:
    return f"{path} [{sheet} row {row}, column {column}]"


def _error(location: str, message: str) -> MetadataError:
    return MetadataError(f"Invalid Excel Quality metadata at {location}: {message}",
                         details={"quality": True})


def exceeds_excel_text_limit(value: str) -> bool:
    return len(value.encode("utf-16-le")) > 2 * MAX_EXCEL_CELL_CHARACTERS


def _cell_value(cell: Any, location: str) -> Any:
    if cell.data_type == "f":
        raise _error(location, "formulas are unsupported")
    if cell.data_type == "e":
        raise _error(location, "expected a literal cell, found an Excel error")
    value = cell.value
    if isinstance(value, str) and exceeds_excel_text_limit(value):
        raise _error(location, "text exceeds the Excel cell limit")
    return value


def _headers(worksheet: Any, path: str) -> dict[str, int]:
    cells = next(worksheet.iter_rows(min_row=1, max_row=1), ())
    headers: dict[str, int] = {}
    for index, cell in enumerate(cells, 1):
        location = _location(path, worksheet.title, 1, index)
        value = _cell_value(cell, location)
        if value is None:
            continue
        if not isinstance(value, str) or not value.strip():
            raise _error(location, "expected a column name")
        name = value.strip()
        if name in headers:
            raise _error(location, f"duplicate header {name!r}")
        headers[name] = index
    return headers


def _read_value(cell: Any, expected: type | tuple[type, ...], location: str) -> Any:
    value = _cell_value(cell, location)
    if not isinstance(value, str):
        raise _error(location, "expected a text cell")
    if expected is str:
        return value
    try:
        value = parse_quality_json_value(value, location)
    except (ValueError, RecursionError) as exc:
        raise _error(location, "expected valid JSON with unique keys and finite numbers") from exc
    if not isinstance(value, expected):
        description = {list: "an array", dict: "an object"}.get(expected, "a string or null")
        raise _error(location, f"expected {description} as JSON text")
    return value


def read_quality_sheet(worksheet: Any, path: str) -> list[dict[str, Any]]:
    sheet = worksheet.title
    fields = QUALITY_FIELDS[sheet]
    headers = _headers(worksheet, path)
    if not headers:
        raise _error(_location(path, sheet, 1, 1), "expected Quality headers")
    for name, index in headers.items():
        if name not in fields:
            raise _error(_location(path, sheet, 1, index), f"unknown header {name!r}")
    names = {index: name for name, index in headers.items()}
    resources = []
    for row, cells in enumerate(worksheet.iter_rows(min_row=2), 2):
        resource = {}
        for index, cell in enumerate(cells, 1):
            if cell.value is None:
                continue
            name = names.get(index)
            if name is None:
                raise _error(_location(path, sheet, row, index), "missing column header")
            resource[name] = _read_value(cell, fields[name], _location(path, sheet, row, name))
        if resource:
            resources.append(resource)
    return resources


def read_quality_bindings(
    worksheet: Any, cached_worksheet: Any, path: str,
) -> dict[int, dict[str, Any]] | None:
    authored = next(worksheet.iter_rows(min_row=1, max_row=1), ())
    cached = next(cached_worksheet.iter_rows(min_row=1, max_row=1, values_only=True), ())
    cached_labels = {
        index for index, value in enumerate(cached, 1) if isinstance(value, str) and value.strip()
    }
    ambiguous_columns = [
        index for index, cell in enumerate(authored, 1)
        if cell.data_type == "f" and index not in cached_labels
    ]
    # A populated column without a cached label could hide the binding even
    # when the Quality resources are authored in a different document.
    if ambiguous_columns:
        for row in worksheet.iter_rows(min_row=2, values_only=True):
            for index in ambiguous_columns:
                if index <= len(row) and row[index - 1] is not None:
                    raise _error(_location(path, "dataflows", 1, index),
                                 "formulas are unsupported in populated columns without a cached header")

    labels = chain(cached, (cell.value for cell in authored))
    if not any(isinstance(value, str) and value.strip() == "quality" for value in labels):
        return None
    column = _headers(worksheet, path).get("quality")
    if column is None:
        # A formula-backed header is not an authored Quality column.
        raise _error(_location(path, "dataflows", 1, "quality"), "expected a literal header")
    bindings = {}
    for row, (cell,) in enumerate(worksheet.iter_rows(min_row=2, min_col=column, max_col=column), 2):
        if cell.value is not None:
            location = _location(path, "dataflows", row, "quality")
            bindings[row] = _read_value(cell, dict, location)
    return bindings


def has_schema_marker(worksheet: Any) -> bool:
    return any(key == "$schema" for (key,) in worksheet.iter_rows(
        min_row=2, max_col=1, values_only=True,
    ))


def read_schema_marker(worksheet: Any, path: str) -> str:
    if _headers(worksheet, path) != {"key": 1, "value": 2}:
        raise _error(_location(path, METADATA_SHEET, 1, 1), "expected key and value headers")
    marker = None
    max_column = max(2, worksheet.max_column or 0)
    for row, (key, value, *extras) in enumerate(worksheet.iter_rows(min_row=2, max_col=max_column), 2):
        for index, cell in enumerate(extras, 3):
            if cell.value is not None:
                raise _error(_location(path, METADATA_SHEET, row, index), "unexpected metadata cell")
        key_location = _location(path, METADATA_SHEET, row, "key")
        value_location = _location(path, METADATA_SHEET, row, "value")
        if key.value is None and value.value is None:
            continue
        if _cell_value(key, key_location) != "$schema" or marker is not None:
            raise _error(key_location, "expected a single $schema entry")
        marker = _read_value(value, str, value_location)
        if not marker.strip():
            raise _error(value_location, "expected a nonblank $schema")
    if marker is None:
        raise _error(_location(path, METADATA_SHEET, 2, "key"), "expected a $schema entry")
    return marker


def quality_excel_rows(
    section: str, values: list[dict[str, Any]],
) -> tuple[list[str], list[list[Any]]]:
    fields = QUALITY_FIELDS[section]
    present: set[str] = set()
    encoded = []
    for index, resource in enumerate(values, 2):
        row = {}
        for key, value in resource.items():
            row[key] = encode_quality_cell(value, fields.get(key), section, index, key)
        present.update(row)
        encoded.append(row)
    headers = [key for key in fields if key in present] if present else list(fields)
    return headers, [[row.get(header) for header in headers] for row in encoded]


def encode_quality_cell(
    value: Any, expected: type | tuple[type, ...] | None, sheet: str, row: int, column: str,
) -> str:
    location = _location("workbook", sheet, row, column)
    if expected is None or not isinstance(value, expected):
        raise _error(location, "unsupported Quality field or value")
    if expected is str:
        return value
    try:
        return dump_quality_json(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise _error(location, "value cannot be represented as JSON text") from exc
