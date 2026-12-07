"""Format-neutral metadata document decoding and validation."""

from __future__ import annotations

from typing import Any, Dict, Optional, Set

from datacoolie.core.exceptions import MetadataError

from .quality_codec import (
    QUALITY_SECTION_KEYS,
    _QualityCodecError,
    dump_quality_json,
    dump_quality_yaml,
    has_quality_metadata,
    parse_json_document as _parse_json_document,
    parse_yaml_document as _parse_yaml_document,
)


METADATA_SECTION_KEYS: frozenset[str] = frozenset(
    {"connections", "dataflows", "schema_hints", *QUALITY_SECTION_KEYS}
)
SUPPORTED_METADATA_SUFFIXES: tuple[str, ...] = (".json", ".yaml", ".yml", ".xlsx")


def parse_json_document(raw: str, path: str) -> Any:
    """Decode JSON, retaining exact numbers and strict keys inside Quality."""

    try:
        return _parse_json_document(raw, path)
    except _QualityCodecError as exc:
        raise MetadataError(f"Cannot parse metadata config: {path}: {exc}",
                            details={"quality": True}) from exc
    except (TypeError, ValueError) as exc:
        raise MetadataError(f"Cannot parse metadata config: {path}") from exc


def parse_yaml_document(raw: str, path: str) -> Any:
    """Decode YAML while preserving legacy scalars outside Quality."""

    try:
        __import__("yaml")
    except ImportError as exc:
        raise MetadataError(
            "PyYAML is required for YAML metadata files.  "
            "Install it with:  pip install pyyaml"
        ) from exc
    try:
        return _parse_yaml_document(raw, path)
    except _QualityCodecError as exc:
        raise MetadataError(f"Cannot parse metadata config: {path}: {exc}",
                            details={"quality": True}) from exc
    except Exception as exc:
        raise MetadataError(f"Cannot parse metadata config: {path}") from exc


def validate_document(
    document: Any,
    path: str,
    *,
    section_keys: Optional[Set[str]] = None,
    required_section: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate one metadata document before it is merged.

    Every document must identify at least one known section.  This prevents an
    empty or arbitrary mapping from being silently accepted as a shard whose
    contents are never loaded.  A top-level ``metadata`` wrapper is accepted
    for project manifests, but the wrapper itself must contain the sections.
    """

    section_keys = section_keys or set(METADATA_SECTION_KEYS)
    if not isinstance(document, dict):
        raise MetadataError(
            f"Metadata document must contain a mapping at root level: {path}"
        )
    if "metadata" in document:
        wrapper = document["metadata"]
        if not isinstance(wrapper, dict):
            raise MetadataError(f"Metadata wrapper must contain a mapping: {path}")
        if has_quality_metadata(document):
            outer_has_schema = "$schema" in document
            inner_has_schema = "$schema" in wrapper
            if (
                outer_has_schema
                and inner_has_schema
                and document["$schema"] != wrapper["$schema"]
            ):
                raise MetadataError(
                    f"Conflicting outer and inner $schema markers for Quality metadata: {path}",
                    details={"quality": True},
                )
            if outer_has_schema and not inner_has_schema:
                wrapper = dict(wrapper)
                wrapper["$schema"] = document["$schema"]
        document = wrapper

    present = section_keys.intersection(document)
    if required_section is not None and required_section not in present:
        raise MetadataError(
            f"Explicit {required_section}_path must contain a '{required_section}' "
            f"list: {path}"
        )
    if not present:
        raise MetadataError(
            f"Metadata document must contain one of these sections: "
            f"{', '.join(sorted(section_keys))}: {path}"
        )
    for section in present:
        if not isinstance(document[section], list):
            raise MetadataError(f"Metadata section '{section}' must be a list: {path}")
    return document


__all__ = [
    "METADATA_SECTION_KEYS",
    "QUALITY_SECTION_KEYS",
    "SUPPORTED_METADATA_SUFFIXES",
    "dump_quality_json",
    "dump_quality_yaml",
    "has_quality_metadata",
    "parse_json_document",
    "parse_yaml_document",
    "validate_document",
]
