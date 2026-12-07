"""Deterministic environment overlays for project metadata."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any
from datacoolie.core.exceptions import MetadataError
from datacoolie.metadata.documents.parsers import (
    QUALITY_SECTION_KEYS,
    has_quality_metadata,
    parse_json_document,
)
from datacoolie.metadata.documents.quality import validate_quality_schema_markers
from datacoolie.utils.identity import normalize_workspace_id, is_usable_identifier, normalize_document_workspace

from .documents import SECTION_KEYS, MetadataSnapshot
from .errors import ProjectValidationError


_ALLOWED_KEYS = {"$schema", "patches", *SECTION_KEYS}
_PATCH_TYPES = set(SECTION_KEYS)
_IDENTITY_FIELDS = {
    **{section: {"name", "workspace_id"} for section in QUALITY_SECTION_KEYS},
    "connections": {"name", "connection_id", "workspace_id"},
    "dataflows": {"name", "dataflow_id", "workspace_id"},
    "schema_hints": {
        "connection_name",
        "connection_id",
        "schema_name",
        "table_name",
        "column_name",
    },
}


def _deep_merge(base: dict[str, Any], update: dict[str, Any]) -> dict[str, Any]:
    result = deepcopy(base)
    for key, value in update.items():
        if isinstance(result.get(key), dict) and isinstance(value, dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _selector(value: Any, label: str) -> None:
    if isinstance(value, list):
        raise ProjectValidationError(f"{label} must not contain arrays")
    if isinstance(value, dict):
        if not value:
            raise ProjectValidationError(f"{label} must not contain empty objects")
        for key, nested in value.items():
            if not isinstance(key, str) or not key:
                raise ProjectValidationError(f"{label} keys must be non-empty strings")
            _selector(nested, f"{label}.{key}")


def _matches(candidate: Any, selector: Any) -> bool:
    if isinstance(selector, dict):
        return isinstance(candidate, dict) and all(
            key in candidate and _matches(candidate[key], value)
            for key, value in selector.items()
        )
    return candidate == selector


def _validate_overlay(value: Any, path: Path) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ProjectValidationError(f"Environment overlay must be an object: {path}")
    unknown = sorted(str(key) for key in set(value) - _ALLOWED_KEYS)
    if unknown:
        raise ProjectValidationError(
            f"Unsupported overlay keys in {path}: {', '.join(unknown)}"
        )
    for section in SECTION_KEYS:
        if section in value and not isinstance(value[section], list):
            raise ProjectValidationError(f"Overlay section {section!r} must be an array: {path}")
        for index, item in enumerate(value.get(section, [])):
            if not isinstance(item, dict):
                raise ProjectValidationError(f"Overlay {section}[{index}] must be an object: {path}")
    patches = value.get("patches", [])
    if not isinstance(patches, list):
        raise ProjectValidationError(f"Overlay patches must be an array: {path}")
    for index, item in enumerate(patches):
        label = f"{path} patches[{index}]"
        if not isinstance(item, dict) or set(item) != {"match", "patch"}:
            raise ProjectValidationError(f"{label} must contain only match and patch")
        match = item["match"]
        patch = item["patch"]
        if not isinstance(match, dict) or set(match) != {"type", "where"}:
            raise ProjectValidationError(f"{label}.match must contain type and where")
        if match["type"] not in _PATCH_TYPES:
            raise ProjectValidationError(
                f"{label}.match.type must be one of {sorted(_PATCH_TYPES)}"
            )
        if not isinstance(match["where"], dict) or not match["where"]:
            raise ProjectValidationError(f"{label}.match.where must be a non-empty object")
        _selector(match["where"], f"{label}.match.where")
        if not isinstance(patch, dict) or not patch:
            raise ProjectValidationError(f"{label}.patch must be a non-empty object")
        forbidden = sorted(set(patch) & _IDENTITY_FIELDS[match["type"]])
        if forbidden:
            raise ProjectValidationError(
                f"{label}.patch must not change identity fields: {', '.join(forbidden)}"
            )
    return value


def _item_key(section: str, item: dict[str, Any], index: int) -> Any:
    if section in QUALITY_SECTION_KEYS:
        name = item.get("name")
        if not isinstance(name, str) or not name or name != name.strip():
            raise ProjectValidationError(f"{section}[{index}] requires an exact non-blank name")
        return (normalize_workspace_id(item.get("workspace_id")), name)
    if section in {"connections", "dataflows"}:
        id_field = "connection_id" if section == "connections" else "dataflow_id"
        explicit = item.get(id_field)
        key = explicit if is_usable_identifier(explicit) else item.get("name")
        if not isinstance(key, str) or not key.strip():
            raise ProjectValidationError(f"{section}[{index}] requires a stable name/id")
        return (normalize_workspace_id(item.get("workspace_id")), "id" if is_usable_identifier(explicit) else "name", key)
    connection = item.get("connection_id") or item.get("connection_name")
    table = item.get("table_name")
    schema = item.get("schema_name") or None
    if not connection or not table:
        raise ProjectValidationError(
            f"schema_hints[{index}] requires connection_name/connection_id and table_name"
        )
    return (str(connection), str(schema) if schema else None, str(table))


def _hint_columns(group: dict[str, Any], label: str) -> dict[str, dict[str, Any]]:
    hints = group.get("hints", [])
    if not isinstance(hints, list):
        raise ProjectValidationError(f"{label}.hints must be an array")
    result: dict[str, dict[str, Any]] = {}
    for index, hint in enumerate(hints):
        if not isinstance(hint, dict) or not isinstance(hint.get("column_name"), str):
            raise ProjectValidationError(f"{label}.hints[{index}] requires column_name")
        column = hint["column_name"]
        if column in result:
            raise ProjectValidationError(f"Duplicate schema hint column {column!r} in {label}")
        result[column] = hint
    return result


def _merge_schema_group(base: dict[str, Any], update: dict[str, Any], label: str) -> dict[str, Any]:
    base_columns = _hint_columns(base, f"base {label}")
    update_columns = _hint_columns(update, f"overlay {label}")
    merged = _deep_merge(
        {key: value for key, value in base.items() if key != "hints"},
        {key: value for key, value in update.items() if key != "hints"},
    )
    merged["hints"] = [
        _deep_merge(item, update_columns[column]) if column in update_columns else deepcopy(item)
        for column, item in base_columns.items()
    ]
    merged["hints"].extend(
        deepcopy(item) for column, item in update_columns.items() if column not in base_columns
    )
    return merged


def _merge_local_hints(
    base: list[dict[str, Any]],
    update: list[dict[str, Any]],
    label: str,
) -> list[dict[str, Any]]:
    """Merge a dataflow-local ``transform.schema_hints`` list by column.

    Local hints are a separate scope from global ``schema_hints``.  A selector
    patch targeting a dataflow may change one local column while retaining
    unmentioned columns; other transform arrays continue to use ordinary
    replacement semantics through :func:`_deep_merge`.
    """

    base_columns = _hint_columns({"hints": base}, f"base {label}")
    update_columns = _hint_columns({"hints": update}, f"overlay {label}")
    merged = [
        _deep_merge(item, update_columns[column]) if column in update_columns else deepcopy(item)
        for column, item in base_columns.items()
    ]
    merged.extend(
        deepcopy(item)
        for column, item in update_columns.items()
        if column not in base_columns
    )
    return merged


def _merge_dataflow(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    merged = _deep_merge(base, patch)
    quality = patch.get("quality")
    if isinstance(quality, dict) and "quarantine" in quality:
        merged["quality"]["quarantine"] = deepcopy(quality["quarantine"])
    return merged


def _merge_dataflow_patch(
    base: dict[str, Any],
    patch: dict[str, Any],
    label: str,
) -> dict[str, Any]:
    """Deep-merge one dataflow patch, preserving local hint columns."""

    merged = _merge_dataflow(base, patch)
    patch_transform = patch.get("transform")
    if not isinstance(patch_transform, dict) or "schema_hints" not in patch_transform:
        return merged
    base_transform = base.get("transform", {})
    if not isinstance(base_transform, dict):
        raise ProjectValidationError(f"{label} canonical transform must be an object")
    base_hints = base_transform.get("schema_hints", [])
    patch_hints = patch_transform["schema_hints"]
    if not isinstance(base_hints, list) or not isinstance(patch_hints, list):
        raise ProjectValidationError(f"{label}.transform.schema_hints must be an array")
    if not isinstance(merged.get("transform"), dict):
        raise ProjectValidationError(f"{label}.transform must be an object")
    merged["transform"]["schema_hints"] = _merge_local_hints(
        base_hints,
        patch_hints,
        f"{label}.transform.schema_hints",
    )
    return merged


def _merge_section(base: list[dict[str, Any]], update: list[dict[str, Any]], section: str) -> list[dict[str, Any]]:
    base_map: dict[Any, dict[str, Any]] = {}
    update_map: dict[Any, dict[str, Any]] = {}
    for index, item in enumerate(base):
        key = _item_key(section, item, index)
        if key in base_map:
            raise ProjectValidationError(f"Duplicate {section} identity: {key!r}")
        base_map[key] = item
    for index, item in enumerate(update):
        item = deepcopy(item)
        if section in QUALITY_SECTION_KEYS and normalize_workspace_id(item.get("workspace_id")) is None:
            scopes = {
                normalize_workspace_id(row.get("workspace_id"))
                for row in base if row.get("name") == item.get("name")
            }
            if len(scopes) > 1:
                raise ProjectValidationError(f"Ambiguous overlay {section} name; specify workspace_id")
            if scopes:
                scope = scopes.pop()
                if scope is not None:
                    item["workspace_id"] = scope
        elif section in {"connections", "dataflows"}:
            id_field = "connection_id" if section == "connections" else "dataflow_id"
            field = id_field if is_usable_identifier(item.get(id_field)) else "name"
            scope = normalize_workspace_id(item.get("workspace_id"))
            candidates = [row for row in base if row.get(field) == item.get(field)]
            if scope is not None:
                if field == id_field and any(normalize_workspace_id(row.get("workspace_id")) != scope for row in candidates):
                    raise ProjectValidationError("Overlay must not change workspace identity")
                candidates = [row for row in candidates if normalize_workspace_id(row.get("workspace_id")) == scope]
            if len(candidates) > 1:
                raise ProjectValidationError(f"Ambiguous overlay {section} identity; specify workspace_id and explicit ID")
            if candidates:
                canonical = candidates[0]
                if is_usable_identifier(canonical.get(id_field)) and not is_usable_identifier(item.get(id_field)):
                    item[id_field] = canonical[id_field]
                if "workspace_id" in canonical:
                    item["workspace_id"] = canonical["workspace_id"]
        key = _item_key(section, item, index)
        if key in update_map:
            raise ProjectValidationError(f"Duplicate overlay {section} identity: {key!r}")
        update_map[key] = item
    result: list[dict[str, Any]] = []
    for key, item in base_map.items():
        if key in update_map:
            if section == "schema_hints":
                result.append(_merge_schema_group(item, update_map[key], str(key)))
            elif section == "dataflows":
                result.append(_merge_dataflow(item, update_map[key]))
            else:
                result.append(_deep_merge(item, update_map[key]))
        else:
            result.append(deepcopy(item))
    for key, item in update_map.items():
        if key not in base_map:
            result.append(deepcopy(item))
    return result


def _apply_patches(metadata: dict[str, Any], patches: list[dict[str, Any]]) -> None:
    canonical = deepcopy(metadata)
    for index, item in enumerate(patches):
        kind = item["match"]["type"]
        where = item["match"]["where"]
        patch = item["patch"]
        matches: list[tuple[int, dict[str, Any]]] = []
        if kind == "schema_hints":
            for group_index, group in enumerate(canonical["schema_hints"]):
                for hint_index, hint in enumerate(group.get("hints", [])):
                    candidate = {**{key: value for key, value in group.items() if key != "hints"}, **hint}
                    if _matches(candidate, where):
                        matches.append((group_index, {"hint_index": hint_index}))
            for group_index, marker in matches:
                hint_index = marker["hint_index"]
                metadata["schema_hints"][group_index]["hints"][hint_index] = _deep_merge(
                    metadata["schema_hints"][group_index]["hints"][hint_index], patch
                )
        else:
            for item_index, candidate in enumerate(canonical.get(kind, [])):
                if _matches(candidate, where):
                    matches.append((item_index, {}))
            if "name" in where and len(matches) > 1:
                raise ProjectValidationError(f"patches[{index}] name is ambiguous; specify workspace_id and explicit ID")
            for item_index, _ in matches:
                if kind == "dataflows":
                    metadata[kind][item_index] = _merge_dataflow_patch(
                        metadata[kind][item_index],
                        patch,
                        f"patches[{index}] ({kind})",
                    )
                else:
                    metadata[kind][item_index] = _deep_merge(metadata[kind][item_index], patch)
        if not matches:
            raise ProjectValidationError(
                f"patches[{index}] ({kind}) matched zero canonical entities"
            )


def load_overlay(metadata_root: Path, environment: str) -> tuple[dict[str, Any], Path | None]:
    path = metadata_root / "environments" / f"{environment}.json"
    if not path.is_file():
        return {}, None
    try:
        value = parse_json_document(path.read_text(encoding="utf-8"), str(path))
    except OSError as exc:
        raise ProjectValidationError(f"Cannot read environment overlay: {path}") from exc
    except MetadataError as exc:
        raise ProjectValidationError(f"Cannot read environment overlay: {path}: {exc}") from exc
    return _validate_overlay(value, path), path


def resolve_environment(snapshot: MetadataSnapshot, environment: str) -> tuple[dict[str, Any], Path | None]:
    """Return common metadata with one optional environment overlay applied."""

    try:
        metadata = normalize_document_workspace(snapshot.merged())
    except ValueError as exc:
        raise ProjectValidationError(str(exc)) from exc
    overlay, path = load_overlay(snapshot.root if snapshot.root.is_dir() else snapshot.root.parent, environment)
    if not overlay:
        return metadata, path
    try:
        validate_quality_schema_markers(
            [
                (document["$schema"], str(origin))
                for document, origin in ((metadata, snapshot.root), (overlay, path))
                if "$schema" in document
            ],
            quality_present=has_quality_metadata(metadata) or has_quality_metadata(overlay),
        )
    except MetadataError as exc:
        raise ProjectValidationError(str(exc)) from exc
    _apply_patches(metadata, overlay.get("patches", []))
    for section in SECTION_KEYS:
        if section in QUALITY_SECTION_KEYS and section not in metadata and section not in overlay:
            continue
        metadata[section] = _merge_section(
            metadata.get(section, []),
            overlay.get(section, []),
            section,
        )
    if "$schema" in overlay:
        metadata["$schema"] = overlay["$schema"]
    try:
        return normalize_document_workspace(metadata), path
    except ValueError as exc:
        raise ProjectValidationError(str(exc)) from exc


__all__ = ["load_overlay", "resolve_environment"]
