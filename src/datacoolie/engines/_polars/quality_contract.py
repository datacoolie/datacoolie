"""BaseEngine Quality contract adapter for native Polars operations.

The evaluator is available with Polars alone. Routing and fixed-schema Inline
storage are exposed only when this installation can make the qualified native
Delta append.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from importlib.util import find_spec
from pathlib import Path
from threading import RLock
from typing import TYPE_CHECKING, Iterator
import weakref

import polars as pl

from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines._polars import delta as delta_ops
from datacoolie.engines._polars.quality import PolarsEvaluation, evaluate_quality, route_rows
from datacoolie.engines.contracts.quality import (
    InlineDeltaSnapshot,
    InlineQualityStorage,
    QualityCapability,
    QualityEvaluation,
    QualityMode,
    QualityRowSplit,
)
from datacoolie.quality import EvaluationFacts

if TYPE_CHECKING:
    from datacoolie.engines.polars_engine import PolarsEngine


def _has_delta_rs() -> bool:
    try:
        return find_spec("deltalake") is not None
    except (ImportError, ValueError):
        return False


@dataclass(frozen=True, slots=True)
class PolarsInlineSnapshot:
    """Full physical qualification projection plus its durable ledger identity."""

    projection: tuple

    @property
    def ledger_identity(self) -> tuple[int, int, int, str, int]:
        return self.projection[:5]

    @property
    def version(self) -> int:
        return self.projection[4]

    @property
    def table_id(self) -> str:
        return self.projection[3]

    @property
    def schema(self):
        return self.projection[5]


@dataclass(slots=True, eq=False, weakref_slot=True)
class _StageLease:
    candidate: pl.LazyFrame
    row_count: int
    active: bool = True


@dataclass(frozen=True, slots=True)
class _RoutingEvidence:
    engine: weakref.ReferenceType[PolarsEngine]
    candidate: weakref.ReferenceType[pl.LazyFrame]
    lease: weakref.ReferenceType[_StageLease]
    facts: EvaluationFacts
    evaluation: PolarsEvaluation


class PolarsQualityAdapter:
    """Own the instance-scoped routing evidence and native Inline storage."""

    def __init__(self, engine: PolarsEngine) -> None:
        self._engine = engine
        self._lock = RLock()
        # Keep the actual frame alongside its id for the bounded lease only.
        # The entry is removed when the stage closes, so recycled ids cannot
        # confer evidence on a different LazyFrame.
        self._stages: dict[int, _StageLease] = {}

    def capabilities(self) -> frozenset[QualityCapability]:
        capabilities = {QualityCapability.EVALUATION}
        if _has_delta_rs():
            capabilities.update((QualityCapability.PINNED_DELTA_SNAPSHOT, QualityCapability.DELTA_TABLE_HEAD))
            if delta_ops._SINK_DELTA_AVAILABLE:
                capabilities.update((QualityCapability.ROW_ROUTING, QualityCapability.INLINE_C2))
        return frozenset(capabilities)

    def evaluate(
        self,
        frame: pl.LazyFrame,
        profile: QualityProfile,
        policy: QualityPolicy,
        *,
        mode: QualityMode,
    ) -> QualityEvaluation:
        native = evaluate_quality(frame, profile, policy, mode=mode)
        evidence = None
        if mode == "inline" and QualityCapability.ROW_ROUTING in self.capabilities():
            with self._lock:
                lease = self._stages.get(id(frame))
                if lease is not None and lease.candidate is frame and lease.active:
                    evidence = _RoutingEvidence(
                        weakref.ref(self._engine), weakref.ref(frame), weakref.ref(lease),
                        native.facts, native,
                    )
        return QualityEvaluation(native.facts, evidence)

    def route(self, frame: pl.LazyFrame, evaluation: QualityEvaluation) -> QualityRowSplit[pl.LazyFrame]:
        if QualityCapability.ROW_ROUTING not in self.capabilities():
            raise self._engine._unsupported_quality(QualityCapability.ROW_ROUTING)
        evidence = evaluation.routing_evidence
        if not isinstance(evidence, _RoutingEvidence):
            raise self._invalid_routing_evidence()
        lease = evidence.lease()
        if (
            evidence.engine() is not self._engine
            or evidence.candidate() is not frame
            or lease is None
            or not lease.active
            or lease.candidate is not frame
            or evaluation.facts is not evidence.facts
        ):
            raise self._invalid_routing_evidence()
        with self._lock:
            if self._stages.get(id(frame)) is not lease:
                raise self._invalid_routing_evidence()
            # The lock pins the stage lease through the bounded native count
            # action; the context cannot close and delete its staged file in
            # the interval between evidence validation and collection.
            try:
                accepted, rejected, accepted_rows = route_rows(frame, lease.row_count, evidence.evaluation)
            except pl.exceptions.PolarsError as exc:
                raise EngineError("Inline row routing failed", details={"reason_code": "INLINE_CANDIDATE_ERROR"}) from exc
        return QualityRowSplit(accepted, rejected, accepted_rows)

    @staticmethod
    def _invalid_routing_evidence() -> EngineError:
        return EngineError(
            "Polars Quality routing requires active evidence from this engine and candidate",
            details={"reason_code": "QUALITY_ROUTING_EVIDENCE"},
        )

    def storage(self) -> InlineQualityStorage[pl.LazyFrame]:
        if QualityCapability.INLINE_C2 not in self.capabilities():
            raise self._engine._unsupported_quality(QualityCapability.INLINE_C2)
        return _PolarsInlineQualityStorage(self)

    def assert_candidate_is_staged(self, candidate: pl.LazyFrame, lease: _StageLease) -> None:
        with self._lock:
            existing = self._stages.get(id(candidate))
            if existing is not None:
                raise EngineError(
                    "Polars Quality candidate is already registered to an active stage",
                    details={"reason_code": "INLINE_STAGE_REUSED"},
                )
            self._stages[id(candidate)] = lease

    def forget_candidate(self, candidate: pl.LazyFrame, lease: _StageLease) -> None:
        with self._lock:
            if self._stages.get(id(candidate)) is lease:
                del self._stages[id(candidate)]
            lease.active = False

    @contextmanager
    def stage_candidate(self, frame: pl.LazyFrame, root: Path) -> Iterator[tuple[pl.LazyFrame, int]]:
        if QualityCapability.INLINE_C2 not in self.capabilities():
            raise self._engine._unsupported_quality(QualityCapability.INLINE_C2)
        from datacoolie.engines._polars.quality_stage import stage_candidate as stage_polars_candidate

        with stage_polars_candidate(frame, root) as (candidate, count):
            lease = _StageLease(candidate, count)
            self.assert_candidate_is_staged(candidate, lease)
            try:
                yield candidate, count
            finally:
                self.forget_candidate(candidate, lease)

    def delta_table_head(self, path: Path) -> tuple[str, int]:
        if QualityCapability.DELTA_TABLE_HEAD not in self.capabilities():
            raise self._engine._unsupported_quality(QualityCapability.DELTA_TABLE_HEAD)
        from deltalake.exceptions import DeltaError

        try:
            table = self._engine.delta(str(path), without_files=True)
            return table.metadata().id, table.version()
        except (DeltaError, OSError) as exc:
            raise EngineError("Inline Delta table head is unavailable",
                              details={"reason_code": "INLINE_TARGET_UNAVAILABLE"}) from exc


class _PolarsInlineQualityStorage(InlineQualityStorage[pl.LazyFrame]):
    """Delta-rs snapshot and guarded append adapter bound to one engine."""

    def __init__(self, adapter: PolarsQualityAdapter) -> None:
        self._adapter = adapter
        self._engine = adapter._engine

    @staticmethod
    def _require_snapshot(snapshot: InlineDeltaSnapshot) -> PolarsInlineSnapshot:
        if not isinstance(snapshot, PolarsInlineSnapshot):
            raise ConfigurationError(
                "Inline Delta snapshot was not produced by the Polars adapter",
                details={"reason_code": "INLINE_SNAPSHOT_IDENTITY"},
            )
        return snapshot

    def inspect_delta_snapshot(self, path: Path, *, version: int | None = None) -> PolarsInlineSnapshot:
        if QualityCapability.INLINE_C2 not in self._adapter.capabilities():
            raise self._engine._unsupported_quality(QualityCapability.INLINE_C2)
        from datacoolie.engines._polars.quality_stage import qualification_snapshot

        return PolarsInlineSnapshot(
            qualification_snapshot(self._engine.delta, path, version=version)
        )

    @contextmanager
    def stage_candidate(self, frame: pl.LazyFrame, root: Path) -> Iterator[tuple[pl.LazyFrame, int]]:
        with self._adapter.stage_candidate(frame, root) as staged:
            yield staged

    def prepare_fixed_append(
        self,
        frame: pl.LazyFrame,
        path: Path,
        expected: InlineDeltaSnapshot,
    ):
        """Eagerly qualify target identity and schema before returning its guard."""
        pinned = self._require_snapshot(expected)
        if QualityCapability.INLINE_C2 not in self._adapter.capabilities():
            raise self._engine._unsupported_quality(QualityCapability.INLINE_C2)

        try:
            table = self._engine.delta(str(path), version=pinned.version)
            if table.version() != pinned.version or table.metadata().id != pinned.table_id:
                raise ConfigurationError(
                    "Inline Delta target identity changed before append preparation",
                    details={"reason_code": "INLINE_TARGET_CHANGED"},
                )
            candidate_schema = frame.collect_schema()
            target_schema = pl.scan_delta(table).collect_schema()
            if list(candidate_schema.items()) != list(target_schema.items()):
                raise ConfigurationError(
                    "Inline candidate does not match the fixed Delta schema",
                    details={"reason_code": "INLINE_FIXED_SCHEMA_MISMATCH"},
                )
            if self.inspect_delta_snapshot(path) != pinned:
                raise ConfigurationError(
                    "Inline Delta target changed before append preparation",
                    details={"reason_code": "INLINE_TARGET_CHANGED"},
                )
        except (ConfigurationError, EngineError):
            raise
        except Exception as exc:  # noqa: BLE001
            raise ConfigurationError(
                "Inline fixed-schema Delta append could not be prepared",
                details={"reason_code": "INLINE_TARGET_UNAVAILABLE"},
            ) from exc

        return delta_ops.fixed_append(str(path), table)

    def verify_fixed_append(self, path: Path, before: InlineDeltaSnapshot) -> int:
        pinned = self._require_snapshot(before)
        after = self.inspect_delta_snapshot(path)
        old = pinned.projection
        new = after.projection
        if (
            new[:4] != old[:4]
            or new[4] != old[4] + 1
            or new[5:7] != old[5:7]
            or not set(old[7]).issubset(new[7])
        ):
            raise EngineError(
                "Inline Delta append needs reconciliation",
                details={"reason_code": "INLINE_COMMIT_UNVERIFIED"},
            )
        return new[4]
