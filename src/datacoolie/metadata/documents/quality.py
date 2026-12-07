"""Validate Quality schema version markers in authored metadata documents."""

from __future__ import annotations

import re
from collections.abc import Sequence

from datacoolie.core.exceptions import MetadataError
from datacoolie.metadata.resolution.quality import (
    QualityMetadata,
    ResolvedInlineQuality,
    ResolvedQualityAssessment,
    ResolvedQualityBinding,
    build_quality_metadata,
    select_inline_quality,
    select_quality_assessment,
)


_SCHEMA_VERSION_RE = re.compile(
    r"(?:^|/)schema/(\d+)\.(\d+)\.(\d+)/metadata\.schema\.json(?:$|[?#])",
    re.IGNORECASE,
)
_LATEST_SCHEMA_SUFFIX = "/schema/latest/metadata.schema.json"


def validate_quality_schema_markers(
    markers: Sequence[tuple[str, str]],
    *,
    quality_present: bool,
) -> None:
    """Reject old or conflicting explicit schema markers for Quality metadata.

    Each entry is ``(marker, source_path)``. Legacy non-Quality documents keep
    FileProvider's historical marker-ignore behavior.
    """
    if not quality_present or not markers:
        return
    invalid = [(marker, origin) for marker, origin in markers if not isinstance(marker, str)]
    if invalid:
        raise MetadataError(
            f"Quality metadata $schema must be a string (source: {invalid[0][1]})"
        )
    values = {marker.strip() for marker, _origin in markers}
    if len(values) > 1:
        detail = ", ".join(f"{marker!r} ({origin})" for marker, origin in markers)
        raise MetadataError(f"Quality metadata has conflicting explicit $schema markers: {detail}")
    for marker, origin in markers:
        if marker.rstrip("/").casefold().endswith(_LATEST_SCHEMA_SUFFIX):
            continue
        match = _SCHEMA_VERSION_RE.search(marker)
        if match is None:
            # Project validation checks unknown URLs itself. The file provider
            # still rejects an unversioned marker for Quality because it
            # cannot prove that the marker includes the Quality vocabulary.
            raise MetadataError(
                f"Cannot verify that metadata schema marker supports Quality: "
                f"{marker!r} (source: {origin})"
            )
        version = tuple(int(part) for part in match.groups())
        if version < (0, 3, 0):
            raise MetadataError(
                f"Quality metadata requires schema 0.3.0 or newer; found "
                f"{marker!r} (source: {origin})"
            )


__all__ = [
    "QualityMetadata",
    "ResolvedInlineQuality",
    "ResolvedQualityAssessment",
    "ResolvedQualityBinding",
    "build_quality_metadata",
    "select_inline_quality",
    "select_quality_assessment",
    "validate_quality_schema_markers",
]
