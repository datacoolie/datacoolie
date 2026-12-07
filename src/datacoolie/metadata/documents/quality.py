"""Typed Quality resource resolution for effective metadata documents."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from datacoolie.core.exceptions import MetadataError
from datacoolie.core.models.connection import Connection
from datacoolie.core.models.dataflow import DataFlow
from datacoolie.core.models.destination import Destination
from datacoolie.core.models.quality import (
    QualityAssessment,
    QualityPolicy,
    QualityProfile,
    QualityTarget,
)
from datacoolie.metadata.documents.mapping import resolve_connection
from datacoolie.utils.identity import normalize_workspace_id


_SCHEMA_VERSION_RE = re.compile(
    r"(?:^|/)schema/(\d+)\.(\d+)\.(\d+)/metadata\.schema\.json(?:$|[?#])",
    re.IGNORECASE,
)
_LATEST_SCHEMA_SUFFIX = "/schema/latest/metadata.schema.json"


def _display_origin(origins: Mapping[Any, str] | None, section: str, raw: Any) -> str:
    if origins is None:
        return "metadata"
    origin = origins.get(id(raw))
    if origin:
        return str(origin)
    if isinstance(raw, Mapping):
        name = raw.get("name")
        for key in ((section, name), f"{section}:{name}"):
            if key in origins:
                return str(origins[key])
    return "metadata"


def _resource_key(workspace_id: str | None, name: str) -> tuple[str | None, str]:
    return normalize_workspace_id(workspace_id), name


def _resource_list(
    document: Mapping[str, Any],
    section: str,
    model: type,
    origins: Mapping[Any, str] | None,
) -> list[tuple[Any, str]]:
    raw_list = document.get(section, [])
    if not isinstance(raw_list, list):
        raise MetadataError(f"'{section}' must be a list")
    result: list[tuple[Any, str]] = []
    for index, raw in enumerate(raw_list):
        origin = _display_origin(origins, section, raw)
        if not isinstance(raw, Mapping):
            raise MetadataError(
                f"Invalid {section} definition at index {index} (source: {origin})"
            )
        try:
            value = model(**copy.deepcopy(dict(raw)))
        except Exception as exc:
            raise MetadataError(
                f"Invalid {section} definition {raw.get('name', '?')!r} "
                f"(source: {origin})"
            ) from exc
        result.append((value, origin))
    return result


def _exact_scope_candidates(resources: Sequence[tuple[Any, str]], name: str) -> set[str | None]:
    return {
        normalize_workspace_id(resource.workspace_id)
        for resource, _origin in resources
        if resource.name == name
    }


def _effective_scope(
    *,
    explicit_scope: str | None,
    profile_ref: str,
    policy_ref: str,
    profiles: Sequence[tuple[QualityProfile, str]],
    policies: Sequence[tuple[QualityPolicy, str]],
    label: str,
    extra_scopes: set[str | None] | None = None,
) -> str | None:
    if explicit_scope is not None:
        return explicit_scope
    candidates = (
        _exact_scope_candidates(profiles, profile_ref)
        | _exact_scope_candidates(policies, policy_ref)
        | (extra_scopes or set())
    )
    if len(candidates) > 1:
        raise MetadataError(
            f"Quality binding {label!r} has ambiguous workspace scope; "
            "set workspace_id explicitly"
        )
    candidate = next(iter(candidates)) if candidates else None
    return candidate if candidate is not None else None


def _unique_resources(
    values: Sequence[tuple[Any, str]],
    *,
    section: str,
) -> dict[tuple[str | None, str], Any]:
    result: dict[tuple[str | None, str], Any] = {}
    first_origin: dict[tuple[str | None, str], str] = {}
    for resource, origin in values:
        key = _resource_key(resource.workspace_id, resource.name)
        if key in result:
            scope, name = key
            raise MetadataError(
                f"Duplicate {section} resource {name!r} in workspace {scope!r} "
                f"(sources: {first_origin[key]} and {origin})"
            )
        result[key] = resource
        first_origin[key] = origin
    return result


def _resolve_named(
    resources: Mapping[tuple[str | None, str], Any],
    *,
    name: str,
    workspace_id: str | None,
    section: str,
    label: str,
) -> Any:
    resolved = resources.get(_resource_key(workspace_id, name))
    if resolved is not None:
        return resolved
    matching = [resource for (_scope, resource_name), resource in resources.items() if resource_name == name]
    if not matching:
        raise MetadataError(
            f"Quality {label} references unknown {section}: {name!r} "
            f"in workspace {workspace_id!r}"
        )
    raise MetadataError(
        f"Quality {label} references {section} {name!r} in a different workspace; "
        "references must resolve within the same workspace"
    )


def _resolve_connection(
    connections: Sequence[Connection],
    *,
    name: str,
    workspace_id: str | None,
    label: str,
) -> Connection:
    by_name: dict[str, list[Connection]] = {}
    for connection in connections:
        by_name.setdefault(connection.name, []).append(connection)
    try:
        resolved = resolve_connection(name, by_name, workspace_id)
    except MetadataError as exc:
        raise MetadataError(f"Quality {label}: {exc}") from exc
    if not resolved.is_active:
        raise MetadataError(
            f"Quality {label} references inactive connection {name!r} "
            f"in workspace {workspace_id!r}"
        )
    return resolved


@dataclass(frozen=True, slots=True)
class ResolvedQualityBinding:
    """A fully resolved enabled inline flow or standalone assessment."""

    kind: Literal["inline", "standalone"]
    name: str
    workspace_id: str | None
    profile_ref: str
    policy_ref: str
    profile: QualityProfile
    policy: QualityPolicy
    dataflow_id: str | None = None
    assessment: QualityAssessment | None = None


@dataclass(frozen=True, slots=True)
class ResolvedQualityAssessment:
    """One assessment and its concrete connections from a single document."""

    binding: ResolvedQualityBinding
    target_connection: Connection
    result_connection: Connection | None


@dataclass(frozen=True, slots=True)
class ResolvedInlineQuality:
    """One enabled flow with its Quality definition from the same document."""

    flow: DataFlow
    binding: ResolvedQualityBinding
    result_connection: Connection | None
    quarantine_destination: Destination | None = None


@dataclass(frozen=True, slots=True)
class QualityMetadata:
    """Typed, workspace-resolved Quality resources for one document generation."""

    profiles: Mapping[tuple[str | None, str], QualityProfile]
    policies: Mapping[tuple[str | None, str], QualityPolicy]
    assessments: Mapping[tuple[str | None, str], QualityAssessment]
    flows: Mapping[str, ResolvedQualityBinding]
    assessment_bindings: Mapping[tuple[str | None, str], ResolvedQualityBinding]


def select_quality_assessment(
    metadata: QualityMetadata, connections: Sequence[Connection], name: str, workspace_id: str | None,
) -> ResolvedQualityAssessment:
    matches = [
        binding for (workspace, candidate), binding in metadata.assessment_bindings.items()
        if candidate == name and (workspace_id is None or workspace == workspace_id)
    ]
    if not matches:
        raise MetadataError("Quality assessment was not found", details={"reason_code": "ASSESSMENT_NOT_FOUND"})
    if len(matches) != 1:
        raise MetadataError("Quality assessment requires a workspace", details={"reason_code": "ASSESSMENT_AMBIGUOUS"})
    binding = matches[0]
    target = _resolve_connection(
        connections, name=binding.assessment.target.connection_name,
        workspace_id=binding.workspace_id, label="assessment target",
    )
    publication = binding.policy.publication
    output = None
    if publication is not None and publication.mode != "off":
        output = _resolve_connection(
            connections, name=publication.destination_ref,
            workspace_id=binding.workspace_id, label="assessment publication",
        )
    return ResolvedQualityAssessment(binding, target, output)


def select_inline_quality(
    metadata: QualityMetadata, connections: Sequence[Connection], dataflows: Sequence[DataFlow], dataflow_id: str,
    *, quarantine_default: QualityTarget | None = None,
) -> ResolvedInlineQuality:
    binding = metadata.flows.get(dataflow_id)
    flow = next((item for item in dataflows if item.dataflow_id == dataflow_id), None)
    if binding is None or flow is None or not flow.is_active:
        raise MetadataError("Active enabled Quality flow was not found", details={"reason_code": "INLINE_FLOW_UNAVAILABLE"})
    publication = binding.policy.publication
    output = None
    if publication is not None and publication.mode != "off":
        output = _resolve_connection(
            connections, name=publication.destination_ref,
            workspace_id=binding.workspace_id, label="inline publication",
        )
    quarantine = None
    if binding.policy.actions.inline.action == "quarantine":
        target = flow.quality.quarantine or quarantine_default
        if target is not None:
            connection = _resolve_connection(
                connections, name=target.connection_name, workspace_id=binding.workspace_id, label="inline quarantine",
            )
            quarantine = Destination(connection=connection, table=target.table, schema_name=target.schema_name,
                                     load_type="append", configure={"write_options": {"mergeSchema": False}})
    return ResolvedInlineQuality(flow, binding, output, quarantine)


def build_quality_metadata(
    document: Mapping[str, Any],
    *,
    connections: Sequence[Connection],
    dataflows: Sequence[DataFlow],
    origins: Mapping[Any, str] | None = None,
) -> QualityMetadata:
    """Build typed Quality resources and resolve enabled bindings only.

    Names are case-sensitive.  An unscoped resource inherits the unique
    workspace of the enabled bindings that reference it; multiple candidate
    workspaces require the resource to be authored separately with explicit
    scopes. Disabled flow bindings are typed but do not resolve references.
    """
    if not isinstance(document, Mapping):
        raise MetadataError("Quality metadata document must be a mapping")
    profiles_list = _resource_list(document, "quality_profiles", QualityProfile, origins)
    policies_list = _resource_list(document, "quality_policies", QualityPolicy, origins)
    assessments_list = _resource_list(document, "quality_assessments", QualityAssessment, origins)

    assessment_scopes: list[str | None] = []
    for assessment, origin in assessments_list:
        scope = normalize_workspace_id(assessment.workspace_id)
        if scope is None:
            target_matches = [
                connection for connection in connections
                if connection.name == assessment.target.connection_name
            ]
            target_scopes = {connection.workspace_id for connection in target_matches}
            if len(target_scopes) > 1:
                scope = _effective_scope(
                    explicit_scope=None,
                    profile_ref=assessment.profile_ref,
                    policy_ref=assessment.policy_ref,
                    profiles=profiles_list,
                    policies=policies_list,
                    label=f"assessment {assessment.name}",
                    extra_scopes=target_scopes,
                )
            elif target_scopes:
                scope = next(iter(target_scopes))
            else:
                scope = _effective_scope(
                    explicit_scope=None,
                    profile_ref=assessment.profile_ref,
                    policy_ref=assessment.policy_ref,
                    profiles=profiles_list,
                    policies=policies_list,
                    label=f"assessment {assessment.name}",
                )
            assessment.workspace_id = scope
        assessment_scopes.append(scope)

    flow_scopes: dict[str, str | None] = {}
    for flow in dataflows:
        binding = flow.quality
        if binding is None or not binding.enabled:
            continue
        if not isinstance(flow.dataflow_id, str) or not flow.dataflow_id:
            raise MetadataError("Enabled Quality dataflow requires dataflow_id")
        flow_scopes[flow.dataflow_id] = normalize_workspace_id(flow.workspace_id)

    profile_scope_candidates: dict[str, set[str | None]] = {}
    policy_scope_candidates: dict[str, set[str | None]] = {}
    for flow in dataflows:
        binding = flow.quality
        if binding is None or not binding.enabled:
            continue
        scope = flow_scopes[flow.dataflow_id]
        profile_scope_candidates.setdefault(binding.profile_ref, set()).add(scope)
        policy_scope_candidates.setdefault(binding.policy_ref, set()).add(scope)
    for (assessment, _origin), scope in zip(assessments_list, assessment_scopes):
        profile_scope_candidates.setdefault(assessment.profile_ref, set()).add(scope)
        policy_scope_candidates.setdefault(assessment.policy_ref, set()).add(scope)

    for resource, _origin in profiles_list:
        if resource.workspace_id is None:
            candidates = profile_scope_candidates.get(resource.name, set())
            if len(candidates) > 1:
                raise MetadataError(
                    f"Unscoped Quality profile {resource.name!r} is referenced from "
                    "multiple workspaces; set workspace_id explicitly"
                )
            if candidates:
                resource.workspace_id = next(iter(candidates))
    for resource, _origin in policies_list:
        if resource.workspace_id is None:
            candidates = policy_scope_candidates.get(resource.name, set())
            if len(candidates) > 1:
                raise MetadataError(
                    f"Unscoped Quality policy {resource.name!r} is referenced from "
                    "multiple workspaces; set workspace_id explicitly"
                )
            if candidates:
                resource.workspace_id = next(iter(candidates))

    profiles = _unique_resources(profiles_list, section="Quality profile")
    policies = _unique_resources(policies_list, section="Quality policy")
    assessments = _unique_resources(assessments_list, section="Quality assessment")

    enabled_flows: dict[str, ResolvedQualityBinding] = {}
    for flow in dataflows:
        flow_binding = flow.quality
        if flow_binding is None or not flow_binding.enabled:
            continue
        workspace_id = flow_scopes[flow.dataflow_id]
        profile = _resolve_named(
            profiles,
            name=flow_binding.profile_ref,
            workspace_id=workspace_id,
            section="profile",
            label=f"dataflow {flow.dataflow_id}",
        )
        policy = _resolve_named(
            policies,
            name=flow_binding.policy_ref,
            workspace_id=workspace_id,
            section="policy",
            label=f"dataflow {flow.dataflow_id}",
        )
        try:
            policy.validate_profile(profile, mode="inline")
        except Exception as exc:
            raise MetadataError(
                f"Invalid Quality inline pair for dataflow {flow.dataflow_id!r}: {exc}"
            ) from exc
        if (
            flow_binding.quarantine is not None
            and policy.actions.inline is not None
            and policy.actions.inline.action == "quarantine"
        ):
            _resolve_connection(
                connections,
                name=flow_binding.quarantine.connection_name,
                workspace_id=workspace_id,
                label=f"dataflow {flow.dataflow_id} quarantine",
            )
        if policy.publication is not None and policy.publication.mode != "off":
            _resolve_connection(
                connections,
                name=policy.publication.destination_ref,
                workspace_id=workspace_id,
                label=f"policy {policy.name} publication",
            )
        enabled_flows[flow.dataflow_id] = ResolvedQualityBinding(
            kind="inline",
            name=flow.dataflow_id,
            workspace_id=workspace_id,
            profile_ref=flow_binding.profile_ref,
            policy_ref=flow_binding.policy_ref,
            profile=profile,
            policy=policy,
            dataflow_id=flow.dataflow_id,
        )

    assessment_bindings: dict[tuple[str | None, str], ResolvedQualityBinding] = {}
    for assessment, origin in assessments_list:
        workspace_id = normalize_workspace_id(assessment.workspace_id)
        profile = _resolve_named(
            profiles,
            name=assessment.profile_ref,
            workspace_id=workspace_id,
            section="profile",
            label=f"assessment {assessment.name}",
        )
        policy = _resolve_named(
            policies,
            name=assessment.policy_ref,
            workspace_id=workspace_id,
            section="policy",
            label=f"assessment {assessment.name}",
        )
        try:
            policy.validate_profile(profile, mode="standalone")
        except Exception as exc:
            raise MetadataError(
                f"Invalid Quality standalone pair for assessment {assessment.name!r} "
                f"(source: {origin}): {exc}"
            ) from exc
        if policy.publication is not None and policy.publication.mode != "off":
            _resolve_connection(
                connections,
                name=policy.publication.destination_ref,
                workspace_id=workspace_id,
                label=f"policy {policy.name} publication",
            )
        _resolve_connection(
            connections,
            name=assessment.target.connection_name,
            workspace_id=workspace_id,
            label=f"assessment {assessment.name}",
        )
        key = _resource_key(workspace_id, assessment.name)
        assessment_bindings[key] = ResolvedQualityBinding(
            kind="standalone",
            name=assessment.name,
            workspace_id=workspace_id,
            profile_ref=assessment.profile_ref,
            policy_ref=assessment.policy_ref,
            profile=profile,
            policy=policy,
            assessment=assessment,
        )

    return QualityMetadata(
        profiles=profiles,
        policies=policies,
        assessments=assessments,
        flows=enabled_flows,
        assessment_bindings=assessment_bindings,
    )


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
    "ResolvedQualityBinding",
    "build_quality_metadata",
    "validate_quality_schema_markers",
]
