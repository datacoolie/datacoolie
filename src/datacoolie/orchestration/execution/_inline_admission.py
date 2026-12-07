"""Bind one durable claim to the native Writer inside the Inline worker."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Callable, Literal

import polars as pl

from datacoolie.core.exceptions import EngineError
from datacoolie.core.models.quality import QualityTarget
from datacoolie.engines._polars import delta
from datacoolie.engines._polars.quality_stage import qualification_snapshot
from datacoolie.orchestration.execution._inline_branches import branch_identity
from datacoolie.orchestration.execution._inline_claims import (
    MAX_RECORD, Deployment, digest, ext4_directory, read_bytes, record,
)
from datacoolie.orchestration.execution._quality_paths import check_quality_isolation, local_quality_path
from datacoolie.quality.results import validate_bundle

if TYPE_CHECKING:
    from datacoolie.core.models.dataflow import DataFlow
    from datacoolie.destinations.base import BaseDestinationWriter
    from datacoolie.metadata.documents.quality import ResolvedInlineQuality
    from datacoolie.orchestration.execution.inline_quality import InlineQualification
    from datacoolie.quality.results import ResultBundle


class InlineWriterAdmission:
    effect: Literal["NOT_INVOKED", "INVOKED_UNKNOWN", "ACKNOWLEDGED"]

    def __init__(
        self, deployment: Deployment, directory: Path, descriptors: tuple[int, ...], claim: dict,
        writer_factory: Callable[[str], BaseDestinationWriter],
    ) -> None:
        self.deployment = deployment
        self.directory = directory
        self.descriptors = descriptors
        self.claim = claim
        self.claim_sha256 = digest(read_bytes(directory / "claim.json", MAX_RECORD))
        self.writer_factory = writer_factory
        self.effect = "NOT_INVOKED"

    @property
    def quarantine_default(self) -> QualityTarget | None:
        authored = self.deployment.settings.get("quarantine_default")
        return QualityTarget(**authored) if authored is not None else None

    def _check_claim(self) -> None:
        self.deployment.check_lease(self.descriptors)
        if digest(read_bytes(self.directory / "claim.json", MAX_RECORD)) != self.claim_sha256:
            raise OSError("Inline Writer claim changed")

    def validate(self, qualification: InlineQualification, selection: ResolvedInlineQuality) -> None:
        self._check_claim()
        ext4_directory(qualification.source)
        check_quality_isolation(
            (self.deployment.root,), (qualification.source, qualification.target, qualification.stage_root),
        )
        if (selection.binding.workspace_id != self.deployment.settings["workspace"]
                or selection.flow.dataflow_id != self.deployment.settings["flow"]
                or qualification.target != self.deployment.target
                or list(qualification.target_identity[:5]) != self.claim["target_snapshot"]
                or not delta._SINK_DELTA_AVAILABLE):
            raise EngineError("Inline Writer claim does not match the prepared flow",
                              details={"reason_code": "INLINE_CLAIM_MISMATCH"})
        inputs = {
            "invocation_id": self.claim["invocation_id"], "claim_sha256": self.claim_sha256,
            "source_table_id": qualification.source_identity[3], "source_version": qualification.source_version,
        }
        if qualification.sink is not None and qualification.action in ("observe", "block"):
            inputs.update(selected_action=qualification.action, publication_mode="best_effort")
        record(self.directory / "input.json", inputs)
        self.qualification = qualification
        if (qualification.action == "quarantine") != (self.claim["version"] == 2):
            raise EngineError("Inline quarantine requires a paired deployment",
                              details={"reason_code": "INLINE_CLAIM_MISMATCH"})
        if qualification.action == "quarantine":
            destination = selection.quarantine_destination
            if (destination is None or not destination.connection.is_active or destination.namespace
                    or destination.connection.format != "delta" or destination.connection.connection_type != "lakehouse"
                    or destination.connection.secrets_ref or destination.table in (".", "..")
                    or any(token in destination.table for token in ("/", "\\", ":"))
                    or destination.write_options != {"mergeSchema": False} or destination.merge_options
                    or destination.replace_by_watermark):
                raise EngineError("Inline quarantine destination is unsupported",
                                  details={"reason_code": "INLINE_QUARANTINE_TARGET"})
            self.quarantine = local_quality_path(qualification.engine.platform, destination.path)
            if (self.quarantine != self.deployment.targets[1] or self.quarantine != Path(destination.path)):
                raise EngineError("Inline quarantine target differs from the claim",
                                  details={"reason_code": "INLINE_CLAIM_MISMATCH"})
            self.quarantine_identity = qualification_snapshot(qualification.engine.delta, self.quarantine)
            if list(self.quarantine_identity[:5]) != self.claim["target_snapshots"]["quarantine"]:
                raise EngineError("Inline quarantine target changed",
                                  details={"reason_code": "INLINE_TARGET_CHANGED"})
            self.quarantine_destination = destination

    def validate_target(self, candidate: pl.LazyFrame):
        qualification = self.qualification
        return self._validate_target(candidate, self.deployment.target, qualification.target_identity)

    def _validate_target(self, candidate: pl.LazyFrame, target: Path, original: tuple):
        self._check_claim()
        qualification = self.qualification
        table = qualification.engine.delta(str(target), version=original[4])
        target_schema = pl.scan_delta(table).collect_schema()
        if list(candidate.collect_schema().items()) != list(target_schema.items()):
            raise EngineError("Inline candidate does not match the fixed Delta schema",
                              details={"reason_code": "INLINE_FIXED_SCHEMA_MISMATCH"})
        if qualification_snapshot(qualification.engine.delta, target) != original:
            raise EngineError("Inline Delta target changed before write",
                              details={"reason_code": "INLINE_TARGET_CHANGED"})
        return table

    def write(self, candidate: pl.LazyFrame, flow: DataFlow, decision: ResultBundle):
        if self.effect != "NOT_INVOKED" or self.claim["version"] != 1:
            raise EngineError("Inline Writer already entered or requires routing")
        qualification = self.qualification
        target = self.deployment.target
        original = qualification.target_identity
        table = self.validate_target(candidate)
        run, *_ = validate_bundle(decision.payload)
        invoked = {
            "invocation_id": self.claim["invocation_id"], "claim_sha256": self.claim_sha256,
            "quality_run_id": run["quality_run_id"], "dataflow_run_id": run["dataflow_run_id"],
        }
        destination = self._append(candidate, flow, target, original, table, invoked)
        self.effect = "ACKNOWLEDGED"
        return destination

    def _append(self, candidate, flow, target, original, table, identity, *, prefix=""):
        writer = self.writer_factory("delta")
        # Set the conservative in-process effect before publishing the marker.
        self.effect = "INVOKED_UNKNOWN"
        record(self.directory / f"{prefix}invoked.json", {**identity, "writer_effect": "INVOKED_UNKNOWN"})
        with delta.fixed_append(str(target), table):
            destination = writer.write(candidate, flow)
        current = qualification_snapshot(self.qualification.engine.delta, target)
        if (current[:4] != original[:4] or current[4] != original[4] + 1 or current[5:7] != original[5:7]
                or not set(original[7]).issubset(current[7])):
            raise EngineError("Inline Delta append needs reconciliation",
                              details={"reason_code": "INLINE_COMMIT_UNVERIFIED"})
        record(self.directory / f"{prefix}acknowledged.json", {
            **identity, "writer_effect": "ACKNOWLEDGED", "delta_version": current[4],
        })
        return destination

    def write_pair(self, accepted, rejected, candidate_rows: int, accepted_rows: int, flow: DataFlow, decision: ResultBundle):
        if self.effect != "NOT_INVOKED" or self.claim["version"] != 2:
            raise EngineError("Inline quarantine requires a fresh paired claim")
        # Both branches must pass fixed-schema admission before the first Writer.
        self.validate_target(accepted)
        self._validate_target(rejected, self.quarantine, self.quarantine_identity)
        run, *_ = validate_bundle(decision.payload)
        route = {
            "invocation_id": self.claim["invocation_id"], "claim_sha256": self.claim_sha256,
            "quality_run_id": run["quality_run_id"], "dataflow_run_id": run["dataflow_run_id"],
            "candidate_rows": candidate_rows, "accepted_rows": accepted_rows,
            "rejected_rows": candidate_rows - accepted_rows,
        }
        record(self.directory / "routing.json", route)
        quarantine_flow = flow.model_copy(deep=True)
        quarantine_flow.destination = self.quarantine_destination.model_copy(deep=True)
        self._branch("quarantine", rejected, quarantine_flow, self.quarantine, self.quarantine_identity, route)
        main = self._branch("main", accepted, flow, self.deployment.target, self.qualification.target_identity, route)
        self.effect = "ACKNOWLEDGED"
        return main

    def _branch(self, branch, candidate, flow, path, original, route):
        identity = branch_identity(self.claim, self.claim_sha256, route, branch)
        table = self._validate_target(candidate, path, original)
        if identity["expected_rows"] == 0:
            record(self.directory / f"{branch}-skipped.json", {**identity, "empty_skip": True})
            return None
        return self._append(candidate, flow, path, original, table, identity, prefix=f"{branch}-")
