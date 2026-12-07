"""Public Quality engine contracts without dataframe or storage backend imports."""

from __future__ import annotations

from contextlib import AbstractContextManager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Generic, Literal, Protocol, TypeVar

from datacoolie.quality import EvaluationFacts

DF = TypeVar("DF")
QualityMode = Literal["inline", "standalone"]


class QualityCapability(StrEnum):
    """Native engine operations that can be qualified by an execution profile."""

    EVALUATION = "evaluation"
    ROW_ROUTING = "row_routing"
    PINNED_DELTA_SNAPSHOT = "pinned_delta_snapshot"
    INLINE_C2 = "inline_c2"
    DELTA_TABLE_HEAD = "delta_table_head"


@dataclass(frozen=True, slots=True)
class QualityEvaluation:
    """Detached facts and optional opaque routing evidence.

    Routing evidence belongs to the producing engine and candidate lifetime.
    Callers can retain facts for reporting and pass evidence back to that engine
    while the same candidate is alive.
    """

    facts: EvaluationFacts
    routing_evidence: object | None = None


@dataclass(frozen=True, slots=True)
class QualityRowSplit(Generic[DF]):
    """Complementary native frames with the original schema and multiplicity."""

    accepted: DF
    rejected: DF
    accepted_rows: int


class QualitySnapshotEvaluation(Protocol):
    """Facts and physical identity verified against the requested Delta version."""

    @property
    def table_id(self) -> str: ...

    @property
    def version(self) -> int: ...

    @property
    def facts(self) -> EvaluationFacts: ...


class InlineDeltaSnapshot(Protocol):
    """Opaque pinned identity with the existing Inline ledger projection.

    Adapter equality covers the full snapshot, including schema, protocol and
    active files. The ledger identity preserves the durable record format.
    """

    @property
    def ledger_identity(self) -> tuple[int, int, int, str, int]:
        """Project device, directory inode, log inode, table ID and version in order."""
        ...


class InlineQualityStorage(Protocol[DF]):
    """Physical operations for the qualified local fixed-schema append profile."""

    def inspect_delta_snapshot(self, path: Path, *, version: int | None = None) -> InlineDeltaSnapshot:
        """Inspect an exact source version or qualify the current append target if omitted."""
        ...

    def stage_candidate(self, frame: DF, root: Path) -> AbstractContextManager[tuple[DF, int]]:
        """Stage a bounded writer-shaped frame and hold it alive through Writer use."""
        ...

    def prepare_fixed_append(
        self, frame: DF, path: Path, expected: InlineDeltaSnapshot,
    ) -> AbstractContextManager[None]:
        """Validate target and schema eagerly, then return the Writer guard.

        Validation runs at the call boundary without writing. Callers can
        validate both targets before entering either guard.
        """
        ...

    def verify_fixed_append(self, path: Path, before: InlineDeltaSnapshot) -> int:
        """Return the new version only after proving the exact expected append."""
        ...
