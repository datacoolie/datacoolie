"""Evaluate one staged C2 candidate before the supervised Writer or observer."""

from __future__ import annotations

import sys
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Generic, Literal, TypeVar
from uuid import uuid4

from datacoolie.core.constants import DataFlowStatus
from datacoolie.core.exceptions import ConfigurationError, DataCoolieError
from datacoolie.core.models.dataflow import DataFlow
from datacoolie.engines.contracts.quality import QualityCapability
from datacoolie.metadata.documents.quality import ResolvedInlineQuality
from datacoolie.orchestration.execution._quality_paths import check_quality_isolation, local_quality_path
from datacoolie.orchestration.execution.runtime import AttemptRuntimeInfo
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.quality.execution import evaluate_inline
from datacoolie.quality.results import ResultBundle, ResultContext, build_bundle, build_receipt, freeze_evidence
from datacoolie.quality.results._records import ReceiptRecord
from datacoolie.quality.results._wire import WIRE_CODE
from datacoolie.quality.results.jsonl import JsonlResultSink
from datacoolie.utils.time import utc_now

if TYPE_CHECKING:
    from datacoolie.engines.base import BaseEngine
    from datacoolie.orchestration.execution._inline_admission import InlineWriterAdmission

DF = TypeVar("DF")


@dataclass(frozen=True, slots=True)
class InlineRowCounts:
    candidate_rows: int | None = None
    accepted_rows: int | None = None
    rejected_rows: int | None = None
    discarded_rows: int | None = None


@dataclass(frozen=True, slots=True)
class InlineQualificationOutcome:
    decision: ResultBundle
    result: ResultBundle
    receipt: ReceiptRecord
    observer_status: Literal["NOT_INVOKED", "COMPLETED", "FAILED"]
    actual_writer_effect: Literal["NOT_INVOKED", "INVOKED_UNKNOWN", "ACKNOWLEDGED"] = "NOT_INVOKED"
    part_id: str | None = None
    selected_action: str | None = None
    row_counts: InlineRowCounts | None = None


def _reject(code: str) -> ConfigurationError:
    return ConfigurationError("Inline Quality qualification refused", details={"reason_code": code})


class InlineQualification(Generic[DF]):
    """Own one attempt's staged frame through its Inline handoff."""

    def __init__(
        self,
        engine: BaseEngine[DF],
        platform: LocalPlatform,
        selection: ResolvedInlineQuality,
        stage_root: Path,
        observe_candidate: Callable[[DF], None] | None,
        *,
        protected_paths: tuple[str, ...],
        sink: JsonlResultSink | None,
        writer_admission: InlineWriterAdmission[DF] | None = None,
    ) -> None:
        self.engine = engine
        self.binding = selection.binding
        action = self.binding.policy.actions.inline
        flow = selection.flow
        assert flow.quality is not None
        if flow.processing_mode != "batch":
            raise _reject("INLINE_PROCESSING_MODE")
        supported = ("observe", "block", "reject_rows", "quarantine") if writer_admission is not None else ("observe", "block")
        if (action is None or action.action not in supported or action.on_evaluation_error != "block"
                or flow.quality.strategy not in (None, "stage")):
            raise _reject("INLINE_POLICY_UNSUPPORTED")
        self.action = action.action
        required = {QualityCapability.EVALUATION, QualityCapability.INLINE_C2}
        if self.action in ("reject_rows", "quarantine"):
            required.add(QualityCapability.ROW_ROUTING)
        if not required.issubset(engine.quality_capabilities()):
            raise _reject("QUALITY_ENGINE_UNSUPPORTED")
        self.storage = engine.inline_quality_storage()
        source, destination, transform = flow.source, flow.destination, flow.transform
        if any(endpoint.connection.format != "delta" or endpoint.connection.connection_type != "lakehouse"
               or endpoint.namespace or endpoint.connection.secrets_ref for endpoint in (source, destination)):
            raise _reject("INLINE_DELTA_PATH")
        if source.has_watermark_state or destination.replace_by_watermark:
            raise _reject("INLINE_WATERMARK_UNSUPPORTED")
        if source.query or source.python_function or source.filter_expression:
            raise _reject("INLINE_SOURCE_UNSUPPORTED")
        read_options = source.read_options
        version = read_options.get("version")
        if set(read_options) != {"version"} or type(version) is not int or version < 0:
            raise _reject("INLINE_SOURCE_VERSION")
        if (destination.load_type != "append" or destination.partition_columns or destination.merge_keys_extended
                or destination.merge_options or set(destination.write_options) != {"mergeSchema"}
                or destination.write_options["mergeSchema"] is not False):
            raise _reject("INLINE_APPEND_OPTIONS")
        if (transform.additional_columns or transform.deduplicate_columns or transform.latest_data_columns
                or transform.schema_hints or transform.value_rules or transform.masking_rules or transform.hash_columns
                or transform.configure or transform.filter_expression not in (None, "1 = 0", "1 = 1")):
            raise _reject("INLINE_TRANSFORM_UNSUPPORTED")
        for endpoint in (source, destination):
            table = endpoint.table
            if not table or table in (".", "..") or any(token in table for token in ("/", "\\", ":")):
                raise _reject("INLINE_DELTA_PATH")
        self.source = local_quality_path(platform, source.path)
        self.target = local_quality_path(platform, destination.path)
        if any(Path(endpoint.path).absolute() != path
               for endpoint, path in ((source, self.source), (destination, self.target))):
            raise _reject("INLINE_DELTA_PATH")
        self.stage_root = local_quality_path(platform, str(stage_root))
        if not self.stage_root.is_dir() or stage_root.absolute() != self.stage_root:
            raise _reject("INLINE_STAGE_ROOT")
        protected = tuple(local_quality_path(platform, path) for path in protected_paths)
        check_quality_isolation((self.target,), (self.source, *protected))
        outputs = (self.stage_root,)
        publication = self.binding.policy.publication
        mode = publication.mode if publication else "off"
        if mode == "require_confirmed" or (mode == "best_effort") != (sink is not None):
            raise _reject("INLINE_QUALIFICATION_SINK")
        if sink is not None:
            if sys.platform != "linux":
                raise _reject("PART_BACKEND_UNSUPPORTED")
            connection = selection.result_connection
            if (connection is None or connection.format != "jsonl" or connection.connection_type != "file"
                    or local_quality_path(platform, connection.base_path) != sink.root
                    or connection.configure.get("partition_by_date", True) is not sink.partition_by_date):
                raise _reject("INLINE_QUALIFICATION_SINK")
            outputs += (sink.root, sink.recovery_root)
        check_quality_isolation(outputs, (self.source, self.target, *protected))
        self.source_version = version
        self.source_identity = self.storage.inspect_delta_snapshot(self.source, version=version)
        self.target_identity = self.storage.inspect_delta_snapshot(self.target)
        self.sink = sink
        self.observe_candidate = observe_candidate
        self.writer_admission = writer_admission
        if writer_admission is not None:
            if observe_candidate is not None:
                raise _reject("INLINE_WRITER_OBSERVER")
            writer_admission.validate(self, selection)
        elif observe_candidate is None:
            raise _reject("INLINE_QUALIFICATION_OBSERVER")
        self.started_at = utc_now()

    def complete(
        self, frame: DF, flow: DataFlow, dataflow_run_id: str, attempt: AttemptRuntimeInfo, job_id: str,
    ) -> AttemptRuntimeInfo:
        binding = self.binding
        connection = flow.destination.connection
        context = ResultContext(
            quality_run_id=uuid4().hex, mode="inline", evaluated_at=utc_now(),
            target={
                "connection_name": connection.name, "connection_id": connection.connection_id,
                "workspace_id": binding.workspace_id, "table": flow.destination.table,
            },
            evaluation_scope={"kind": "transformed_candidate"}, dataflow_id=flow.dataflow_id,
            dataflow_run_id=dataflow_run_id, attempt_number=attempt.attempt_number, job_id=job_id,
        )
        facts = None
        observer_status: Literal["NOT_INVOKED", "COMPLETED", "FAILED"] = "NOT_INVOKED"
        requested: Literal["ALLOWED", "BLOCKED"] = "BLOCKED"
        error_code = None
        evidence = None
        decision = None
        counts = InlineRowCounts() if self.action in ("reject_rows", "quarantine") else None
        all_rejected = False
        try:
            with self.storage.stage_candidate(frame, self.stage_root) as (candidate, count):
                if self.source_identity != self.storage.inspect_delta_snapshot(self.source, version=self.source_version):
                    raise _reject("INLINE_SOURCE_CHANGED")
                evaluation, policy_allows = evaluate_inline(self.engine, candidate, binding.profile, binding.policy)
                facts = evaluation.facts
                writer_frame = candidate
                rejected_frame = None
                if counts is not None:
                    counts = InlineRowCounts(candidate_rows=count, discarded_rows=0)
                    if count:
                        split = self.engine.route_quality_rows(candidate, evaluation)
                        writer_frame, rejected_frame, kept = split.accepted, split.rejected, split.accepted_rows
                        counts = InlineRowCounts(count, kept, count - kept, 0)
                        requested = "ALLOWED"
                elif policy_allows:
                    requested = "ALLOWED"
                if count == 0:
                    error_code = "INLINE_EMPTY_CANDIDATE"
                elif requested == "ALLOWED":
                    if self.target_identity != self.storage.inspect_delta_snapshot(self.target):
                        raise _reject("INLINE_TARGET_CHANGED")
                    context = replace(context, evaluated_at=utc_now())
                    evidence = freeze_evidence(context, facts, profile=binding.profile, policy=binding.policy)
                    decision = build_bundle(
                        evidence, stage="decision", action_outcome="NOT_APPLICABLE", requested_action=requested,
                    )
                    if self.writer_admission is not None:
                        if self.action == "quarantine":
                            assert rejected_frame is not None
                            attempt.destination = self.writer_admission.write_pair(writer_frame, rejected_frame,
                                                                                  count, kept, flow, decision)
                        elif counts is not None and counts.accepted_rows == 0:
                            self.writer_admission.validate_target(candidate)
                            all_rejected = True
                        else:
                            attempt.destination = self.writer_admission.write(writer_frame, flow, decision)
                    else:
                        assert self.observe_candidate is not None
                        # Both consumers borrow the candidate only while it exists.
                        try:
                            self.observe_candidate(candidate)
                        except Exception:
                            observer_status = "FAILED"
                        else:
                            observer_status = "COMPLETED"
                elif facts.overall_verdict == "FAIL":
                    error_code = "INLINE_POLICY_BLOCK"
                else:
                    error_code = "INLINE_VERDICT_UNRESOLVED"
        except (DataCoolieError, OSError) as error:
            code = error.details.get("reason_code") if isinstance(error, DataCoolieError) else None
            error_code = code if isinstance(code, str) and WIRE_CODE.fullmatch(code) else "INLINE_CANDIDATE_ERROR"
        if decision is None:
            context = replace(context, evaluated_at=utc_now(), error_code=error_code)
            evidence = freeze_evidence(context, facts, profile=binding.profile, policy=binding.policy)
            decision = build_bundle(
                evidence, stage="decision", action_outcome="NOT_APPLICABLE", requested_action=requested,
            )
        writer_effect = self.writer_admission.effect if self.writer_admission else "NOT_INVOKED"
        all_rejected = all_rejected and error_code is None
        if counts is not None and self.action == "reject_rows":
            if writer_effect == "INVOKED_UNKNOWN":
                counts = replace(counts, discarded_rows=None)
            elif writer_effect == "ACKNOWLEDGED" or all_rejected:
                counts = replace(counts, discarded_rows=counts.rejected_rows)
        action_outcome = "BLOCKED"
        if writer_effect == "ACKNOWLEDGED" or all_rejected:
            action_outcome = "ALLOWED"
        elif writer_effect == "INVOKED_UNKNOWN" or observer_status != "NOT_INVOKED":
            action_outcome = "NOT_APPLICABLE"
        result = build_bundle(evidence, stage="terminal", action_outcome=action_outcome)
        receipt = build_receipt("off")
        part_id = None
        if self.sink is not None and self.writer_admission is None:
            try:
                delivery = self.sink.publish((result,), self.started_at)
                receipt, = delivery.receipts
                if receipt["error_code"] not in ("PART_STATE_WRITE", "PART_STATE_CONFLICT"):
                    part_id = delivery.part_id
            except (DataCoolieError, OSError):
                receipt = build_receipt("best_effort", bundle=result, status="UNKNOWN", error_code="INLINE_DELIVERY_ERROR")
        attempt.quality = InlineQualificationOutcome(
            decision, result, receipt, observer_status, writer_effect, part_id, self.action, counts,
        )
        if all_rejected:
            attempt.status = DataFlowStatus.SKIPPED.value
            attempt.message = "INLINE_ALL_REJECTED"
        elif (observer_status == "COMPLETED" or writer_effect == "ACKNOWLEDGED") and error_code is None:
            attempt.status = DataFlowStatus.SUCCEEDED.value
        else:
            attempt.status = DataFlowStatus.FAILED.value
            attempt.message = error_code or "INLINE_OBSERVER_ERROR"
        return attempt
