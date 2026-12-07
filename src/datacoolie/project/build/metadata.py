"""Project resolved metadata into the exact files that a build will publish."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from datacoolie.metadata.documents.parsers import QUALITY_SECTION_KEYS, has_quality_metadata

from ..documents import (
    SECTION_KEYS, MetadataSnapshot, _identity, canonical_json, decode_bytes,
    encode_document, output_suffix,
)
from ..errors import ProjectValidationError


@dataclass(frozen=True)
class ProjectedMetadataFile:
    relative_path: str
    format: str
    document: dict[str, Any]


def _preserve_layout(
    snapshot: MetadataSnapshot, resolved: dict[str, Any], fmt: str,
) -> list[ProjectedMetadataFile]:
    by_origin: dict[str, dict[str, list[dict[str, Any]]]] = {}
    additions: dict[str, Any] = {}
    for section in SECTION_KEYS:
        for index, item in enumerate(resolved.get(section, [])):
            origin = snapshot.origins.get((section, _identity(section, item, index)))
            if origin is None:
                additions.setdefault(section, []).append(item)
            else:
                by_origin.setdefault(origin, {}).setdefault(section, []).append(item)
    # An overlay can introduce the explicit presence of an empty section.
    for section in QUALITY_SECTION_KEYS:
        if section in resolved and not resolved[section] and section not in snapshot.section_presence:
            additions[section] = []

    projected: list[ProjectedMetadataFile] = []
    quality_marker = resolved.get("$schema") if has_quality_metadata(resolved) else None
    for source in snapshot.documents:
        payload = {key: value for key, value in source.payload.items() if key not in source.sections}
        source_origin = by_origin.get(source.relative_path, {})
        for section in source.sections:
            payload[section] = source_origin.get(section, [])
        if not payload:
            continue
        if quality_marker is not None:
            payload.setdefault("$schema", quality_marker)
        path = Path(source.relative_path)
        output_format = source.format if fmt == "preserve" else fmt
        if fmt != "preserve":
            path = path.with_suffix(output_suffix(fmt))
        projected.append(ProjectedMetadataFile(path.as_posix(), output_format, payload))
    if additions:
        if quality_marker is not None:
            additions["$schema"] = quality_marker
        output_format = "json" if fmt == "preserve" else fmt
        path = f"_generated/environment{output_suffix(output_format)}"
        projected.append(ProjectedMetadataFile(path, output_format, additions))

    paths: set[Path] = set()
    for output in projected:
        key = Path(output.relative_path)
        if key in paths:
            raise ProjectValidationError(f"Metadata output path collision: {output.relative_path}")
        paths.add(key)
    return projected


def project_metadata_files(
    snapshot: MetadataSnapshot, resolved: dict[str, Any], *, layout: str, fmt: str,
) -> list[ProjectedMetadataFile]:
    if layout == "preserve":
        return _preserve_layout(snapshot, resolved, fmt)
    suffix = output_suffix(fmt)
    if layout == "single":
        return [ProjectedMetadataFile(f"metadata{suffix}", fmt, resolved)]
    if layout == "split":
        # Retain top-level attributes and Quality sections in the file with the dataflows.
        separate = ("connections", "schema_hints")
        result = [
            ProjectedMetadataFile(f"{section}{suffix}", fmt, {section: resolved.get(section, [])})
            for section in separate
        ]
        result.append(ProjectedMetadataFile(
            f"metadata{suffix}", fmt,
            {key: value for key, value in resolved.items() if key not in separate},
        ))
        return result
    raise ProjectValidationError(f"Unsupported metadata output layout: {layout}")


def check_excel_projection(output: ProjectedMetadataFile) -> None:
    """Prove that a workbook in a Quality build preserves its projected payload."""

    try:
        decoded = decode_bytes(encode_document(output.document, "excel"), path=output.relative_path)
        if canonical_json(decoded, preserve_nulls=True) != canonical_json(output.document, preserve_nulls=True):
            raise ProjectValidationError("serialization changed semantic content")
    except ProjectValidationError as exc:
        raise ProjectValidationError(
            f"Excel metadata cannot round-trip in {output.relative_path}: {exc}"
        ) from exc
