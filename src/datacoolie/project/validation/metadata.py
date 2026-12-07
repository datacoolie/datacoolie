"""Validation of metadata documents and their semantic model constraints."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any, Mapping, Sequence

from datacoolie.metadata.documents.mapping import (
    build_connections,
    build_dataflows,
    build_grouped_schema_hints,
)
from datacoolie.metadata.documents.parsers import QUALITY_SECTION_KEYS, has_quality_metadata
from datacoolie.project.documents import MetadataDocument, _identity
from datacoolie.project.errors import ProjectDependencyError
from datacoolie.utils.identity import normalize_document_workspace, normalize_workspace_id
from .queries import _validate_queries
from .reports import Diagnostic, ValidationReport, _error, _warning
from .schema_hints import _validate_datatype_hints, _validate_grouped_datatype_hints

def _schema_validator():
    """Load the optional project schema service with an actionable error."""

    try:
        from datacoolie.project.schema import (
            MetadataSchemaError,
            validate_metadata_schema,
        )
    except ModuleNotFoundError as exc:
        if exc.name in {"jsonschema", "packaging"}:
            raise ProjectDependencyError(
                "Metadata JSON Schema validation requires datacoolie[cli]",
                dependency="datacoolie[cli]",
                exit_code=2,
            ) from exc
        raise
    return MetadataSchemaError, validate_metadata_schema

def validate_metadata_document(
    metadata: dict[str, Any],
    *,
    scope: str = "metadata",
    source: str | None = None,
    sql_root: Path | Sequence[Path] | None = None,
    artifact_root: Path | None = None,
    framework_version: str | None = None,
    authored_documents: Sequence[MetadataDocument] | None = None,
    origins: Mapping[tuple[str, str], str] | None = None,
    origin_paths: Mapping[tuple[str, str], Sequence[str]] | None = None,
    root_fragment: bool | None = None,
) -> ValidationReport:
    errors: list[Diagnostic] = []
    warnings: list[Diagnostic] = []
    checks = [
        "document-shape",
        "json-schema",
        "model-constraints",
        "identity-uniqueness",
        "query-references",
    ]
    if not isinstance(metadata, dict):
        _error(errors, "metadata.root", "Metadata document must be an object", source)
        return ValidationReport(scope, errors, warnings, checks, {})

    # Do not manufacture a valid empty document from an arbitrary object.  An
    # initialized project has explicit section wrappers (possibly empty),
    # while a typo such as ``{"metdata": [...]}`` must reach JSON Schema and
    # be reported as an authored-contract error.
    if not any(section in metadata for section in (*("connections", "dataflows", "schema_hints"), *QUALITY_SECTION_KEYS)):
        _error(
            errors,
            "metadata.shape",
            "Metadata document must contain at least one metadata section",
            source,
        )
        return ValidationReport(
            scope,
            errors,
            warnings,
            checks,
            {
                "source": source,
                "framework_version": framework_version,
                "schema_version": None,
                "schema_url": None,
                "metadata_loaded": False,
                "not_checked": [
                    "json-schema",
                    "model-constraints",
                    "identity-uniqueness",
                    "query-references",
                ],
            },
        )

    # Validation must not add default sections to a caller-owned snapshot.  The
    # normalized document is the one representation passed to both JSON Schema
    # and the semantic model builders below.
    if root_fragment is None:
        root_fragment = not any(
            section in metadata for section in ("connections", "dataflows", *QUALITY_SECTION_KEYS)
        )
    metadata = deepcopy(metadata)
    for section in ("connections", "dataflows", "schema_hints"):
        metadata.setdefault(section, [])

    resolved_schema = None
    MetadataSchemaError, validate_metadata_schema = _schema_validator()
    try:
        resolved_schema, schema_diagnostics = validate_metadata_schema(
            metadata,
            framework_version=framework_version,
            source=source,
        )
    except MetadataSchemaError as exc:
        _error(errors, "metadata.schema_resolution", str(exc), source)
        return ValidationReport(
            scope,
            errors,
            warnings,
            checks,
            {
                "source": source,
                "framework_version": framework_version,
                "schema_version": None,
                "schema_url": None,
                "metadata_loaded": False,
                "not_checked": [
                    "model-constraints",
                    "identity-uniqueness",
                    "query-references",
                ],
            },
        )
    if root_fragment:
        schema_diagnostics = tuple(
            issue
            for issue in schema_diagnostics
            if not (issue.validator == "anyOf" and issue.path == "/")
        )
    for issue in schema_diagnostics:
        _error(errors, "metadata.schema", issue.message, issue.path)
    if schema_diagnostics:
        return ValidationReport(
            scope,
            errors,
            warnings,
            checks,
            {
                "source": source,
                "framework_version": resolved_schema.framework_version,
                "schema_version": resolved_schema.descriptor.version,
                "schema_url": resolved_schema.descriptor.public_url,
                "metadata_loaded": False,
                "not_checked": [
                    "model-constraints",
                    "identity-uniqueness",
                    "query-references",
                ],
            },
        )

    # Each authored shard is a fragment of its declared schema, while the
    # merged document below is validated as a complete document.  Root
    # ``anyOf`` requirements do not apply to standalone section shards such as
    # schema_hints-only files.
    fragment_errors = has_quality_metadata(metadata) and _validate_authored_fragments(
        authored_documents or (),
        framework_version=resolved_schema.framework_version,
        default_marker=metadata.get("$schema"),
        errors=errors,
    )
    if fragment_errors:
        return ValidationReport(
            scope,
            errors,
            warnings,
            checks,
            {
                "source": source,
                "framework_version": resolved_schema.framework_version,
                "schema_version": resolved_schema.descriptor.version,
                "schema_url": resolved_schema.descriptor.public_url,
                "metadata_loaded": False,
                "not_checked": [
                    "model-constraints",
                    "identity-uniqueness",
                    "query-references",
                ],
            },
        )

    connections = []
    dataflows = []
    try:
        metadata = normalize_document_workspace(metadata)
    except ValueError as exc:
        _error(errors, "metadata.workspace", str(exc), source)
        return ValidationReport(scope, errors, warnings, checks, {"metadata_loaded": False})
    try:
        connections = build_connections(metadata["connections"])
    except Exception as exc:
        _error(errors, "metadata.connections", str(exc), source)
    try:
        dataflows = build_dataflows(metadata["dataflows"], connections)
    except Exception as exc:
        _error(errors, "metadata.dataflows", str(exc), source)
    grouped_datatype_hints_checked = 0
    try:
        build_grouped_schema_hints(metadata["schema_hints"], connections)
        grouped_datatype_hints_checked = _validate_grouped_datatype_hints(
            metadata["schema_hints"], connections, errors
        )
    except Exception as exc:
        _error(errors, "metadata.schema_hints", str(exc), source)
    quality_duplicate = _validate_quality_duplicates(
        metadata,
        errors,
        origins=origins,
        origin_paths=origin_paths,
    )
    if has_quality_metadata(metadata) and not quality_duplicate:
        try:
            from datacoolie.metadata.resolution.quality import build_quality_metadata

            quality_origins: dict[int, str] = {}
            for section in QUALITY_SECTION_KEYS:
                for index, item in enumerate(metadata.get(section, [])):
                    key = (section, _identity(section, item, index))
                    if key in (origins or {}):
                        quality_origins[id(item)] = str((origins or {})[key])
            for index, item in enumerate(metadata["dataflows"]):
                if isinstance(item, dict) and "quality" in item:
                    key = ("dataflows", _identity("dataflows", item, index))
                    if key in (origins or {}):
                        quality_origins[id(item)] = str((origins or {})[key])
            build_quality_metadata(
                metadata,
                connections=connections,
                dataflows=dataflows,
                origins=quality_origins,
            )
        except Exception as exc:
            _error(errors, "metadata.quality", str(exc), source)
    datatype_hints_checked = _validate_datatype_hints(dataflows, errors)
    query_checked = _validate_queries(
        metadata,
        errors,
        warnings,
        sql_root=sql_root,
        artifact_root=artifact_root,
    )
    if not metadata["dataflows"]:
        _warning(
            warnings, "metadata.empty_dataflows", "No dataflows are defined", source
        )
    details = {
        "source": source,
        "framework_version": resolved_schema.framework_version,
        "schema_version": resolved_schema.descriptor.version,
        "schema_url": resolved_schema.descriptor.public_url,
        "metadata_loaded": not errors,
        "connections": len(metadata["connections"]),
        "dataflows": len(metadata["dataflows"]),
        "schema_hints": len(metadata["schema_hints"]),
        "datatype_hints_checked": (
            datatype_hints_checked + grouped_datatype_hints_checked
        ),
        "grouped_datatype_hints_checked": grouped_datatype_hints_checked,
        "query_files_checked": query_checked,
    }
    for section in QUALITY_SECTION_KEYS:
        if section in metadata:
            details[section] = len(metadata[section])
    if any(isinstance(flow, dict) and "quality" in flow for flow in metadata["dataflows"]):
        details["quality_bindings"] = sum(
            isinstance(flow, dict) and "quality" in flow
            for flow in metadata["dataflows"]
        )
    return ValidationReport(scope, errors, warnings, checks, details)


def _validate_authored_fragments(
    documents: Sequence[MetadataDocument],
    *,
    framework_version: str,
    default_marker: Any,
    errors: list[Diagnostic],
) -> bool:
    if not documents:
        return False
    _, validate_metadata_schema = _schema_validator()
    found_errors = False
    for document in documents:
        payload = deepcopy(document.payload)
        if "$schema" not in payload and isinstance(default_marker, str):
            payload["$schema"] = default_marker
        try:
            _, diagnostics = validate_metadata_schema(
                payload,
                framework_version=framework_version,
                source=document.relative_path,
            )
        except Exception as exc:
            _error(errors, "metadata.shard.schema_resolution", str(exc), document.relative_path)
            found_errors = True
            continue
        # The root anyOf is the only completeness rule removed for fragments.
        # Nested anyOf branches remain intact and continue to validate values.
        for issue in diagnostics:
            if issue.validator == "anyOf" and issue.path == "/":
                continue
            _error(errors, "metadata.shard.schema", issue.message, issue.path)
            found_errors = True
    return found_errors


def _validate_quality_duplicates(
    metadata: dict[str, Any],
    errors: list[Diagnostic],
    *,
    origins: Mapping[tuple[str, str], str] | None,
    origin_paths: Mapping[tuple[str, str], Sequence[str]] | None,
) -> bool:
    found = False
    for section in QUALITY_SECTION_KEYS:
        seen: set[tuple[str | None, str]] = set()
        for index, item in enumerate(metadata.get(section, [])):
            if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                continue
            try:
                workspace = normalize_workspace_id(item.get("workspace_id"))
            except ValueError:
                workspace = repr(item.get("workspace_id"))
            key = (workspace if isinstance(workspace, str) else None, item["name"])
            if key in seen:
                identity = (section, _identity(section, item, index))
                locations = list((origin_paths or {}).get(identity, ()))
                if not locations and identity in (origins or {}):
                    locations = [str((origins or {})[identity])]
                location_text = " and ".join(locations[:2])
                suffix = f"; authored at {location_text}" if location_text else ""
                _error(
                    errors,
                    "metadata.quality.duplicate",
                    f"Duplicate Quality identity in {section}: {key[1]!r} "
                    f"(workspace {key[0]!r}){suffix}",
                    f"/{section}/{index}",
                )
                found = True
            else:
                seen.add(key)
    return found


__all__ = ["validate_metadata_document"]
