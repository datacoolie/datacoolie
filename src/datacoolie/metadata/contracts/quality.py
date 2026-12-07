"""Optional metadata capability for resolving Quality resources."""

from __future__ import annotations

from typing import Protocol, TYPE_CHECKING

if TYPE_CHECKING:
    from datacoolie.core.models.quality import QualityTarget
    from datacoolie.metadata.resolution.quality import ResolvedInlineQuality, ResolvedQualityAssessment


class QualityMetadataProvider(Protocol):
    """Resolve detached Quality selections and their protected input paths."""

    def get_quality_assessment(
        self, name: str, *, workspace_id: str | None = None,
    ) -> ResolvedQualityAssessment: ...

    def get_inline_quality(
        self, dataflow_id: str, *, quarantine_default: QualityTarget | None = None,
    ) -> ResolvedInlineQuality: ...

    def quality_protected_paths(self) -> tuple[str, ...]: ...
