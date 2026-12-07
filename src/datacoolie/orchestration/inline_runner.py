"""Run one managed Inline C2 batch on a provisioned Linux/ext4 deployment."""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from datacoolie.core.exceptions import ConfigurationError, DataCoolieError
from datacoolie.core.models.quality import QualityTarget
from datacoolie.engines.contracts.quality import QualityCapability
from datacoolie.metadata import FileProvider, MetadataProviderStartupContext
from datacoolie.orchestration.execution._inline_admission import InlineWriterAdmission
from datacoolie.orchestration.execution._inline_branches import branch_evidence
from datacoolie.orchestration.execution._inline_claims import (
    BATCH, KEY, MAX_METADATA, MAX_RECORD, TOKEN, Deployment, completed, digest, ext4_directory, read_bytes,
    read_record, record, require_native_writer, target_leases, target_settings,
)
from datacoolie.orchestration.execution._inline_delivery import (
    deliver_result, delivery_observation, prepare_result, resolve_sink, root_evidence, store_receipt,
)
from datacoolie.orchestration.execution._quality_paths import check_quality_isolation, local_quality_path
from datacoolie.quality.results import validate_bundle, validate_stage_pair
from datacoolie.platforms.local_durable_io import PartConflict
from datacoolie.quality.results._wire import WIRE_CODE, utc
from datacoolie.utils.identity import normalize_workspace_id
from datacoolie.utils.time import utc_now

if TYPE_CHECKING:
    from datacoolie.engines.base import BaseEngine
    from datacoolie.platforms.base import BasePlatform


_STATE_ERRORS = (OSError, ValueError, KeyError, TypeError, PartConflict)
_WORKER_MODULE = "datacoolie.orchestration.inline_runner"


def _local_engine(platform: BasePlatform | None = None) -> BaseEngine:
    try:
        from datacoolie.engines.polars_engine import PolarsEngine
    except ImportError as exc:
        raise ConfigurationError("Inline Quality requires the local Polars adapter",
                                 details={"reason_code": "QUALITY_ENGINE_UNSUPPORTED"}) from exc

    return PolarsEngine(platform=platform)


def _require_inline_c2(engine: BaseEngine, *, routed: bool = False) -> None:
    required = {QualityCapability.EVALUATION, QualityCapability.INLINE_C2}
    if routed:
        required.add(QualityCapability.ROW_ROUTING)
    if not required.issubset(engine.quality_capabilities()):
        raise ConfigurationError("Inline C2 engine capabilities are unavailable",
                                 details={"reason_code": "QUALITY_ENGINE_UNSUPPORTED"})


class _FrozenFileProvider(FileProvider):
    def __init__(self, path: Path, contents: bytes, platform) -> None:
        super().__init__(config_path=str(path), platform=platform)
        self._frozen_path = str(path)
        self._frozen_text = contents.decode("utf-8-sig")

    def _read_metadata_text(self, path: str, *, base_path: str | None = None) -> str:
        if path != self._frozen_path or base_path is not None:
            raise ValueError("Inline Writer accepts one prepared JSON metadata file")
        return self._frozen_text


def provision(
    root: Path, target: Path, flow: str, workspace: str | None = None, *,
    fresh_targets: bool = False, quarantine_target: Path | None = None, quarantine_default: QualityTarget | None = None,
) -> str:
    """Provision known unassigned targets and return the ID to pin in deployment configuration."""
    require_native_writer()
    engine = _local_engine()
    _require_inline_c2(engine)
    storage = engine.inline_quality_storage()
    targets = (target,) if quarantine_target is None else (target, quarantine_target)
    check_quality_isolation(targets, (root,))
    if quarantine_default is not None and quarantine_target is None:
        raise ValueError("A quarantine default requires a paired deployment")
    snapshot = storage.inspect_delta_snapshot(target).ledger_identity
    quarantine = None
    if quarantine_target is not None:
        other = storage.inspect_delta_snapshot(quarantine_target).ledger_identity
        if snapshot[3] == other[3]:
            raise ValueError("Inline quarantine and main must have distinct Delta table identities")
        quarantine = target_settings(quarantine_target, other[3])
    return Deployment.provision(root, target, snapshot[3], flow, normalize_workspace_id(workspace),
                                fresh_targets=fresh_targets, quarantine=quarantine,
                                quarantine_default=quarantine_default.model_dump() if quarantine_default else None)


def _acknowledged_versions(final: dict) -> dict:
    if final["version"] == 3:
        return {name: branch["delta_version"] for name, branch in final["branches"].items()
                if branch["delta_version"] is not None}
    return {"main": final["delta_version"]} if final["delta_version"] is not None else {}


def _prior_outcome(deployment: Deployment, directory: Path, metadata_hash: str) -> dict:
    try:
        claim = read_record(directory / "claim.json")
        if claim["metadata_sha256"] != metadata_hash:
            return {"disposition": "BATCH_CONFLICT"}
        final = completed(directory, deployment.state_id)
        acknowledged = _acknowledged_versions(final)
        if acknowledged:
            engine = _local_engine()
            for name, version in acknowledged.items():
                binding = deployment.target_bindings[name]
                table_id, head_version = engine.quality_delta_table_head(Path(binding["target"]))
                if table_id != binding["table_id"] or head_version < version:
                    return {"disposition": "RECONCILE_REQUIRED"}
    except (*_STATE_ERRORS, DataCoolieError):
        return {"disposition": "RECONCILE_REQUIRED"}
    return _submission_outcome(directory, final, "ALREADY_FINAL")


def _submission_outcome(directory: Path, final: dict, disposition: str) -> dict:
    outcome = {"disposition": disposition, "final": final}
    if final["version"] in (2, 3, 4):
        outcome["delivery"] = delivery_observation(directory, final)
    return outcome


def _launch_worker(
    deployment: Deployment, key: str, descriptors: tuple[int, ...], metadata: Path, stage: Path,
    contents: bytes, timeout: float, log_root: Path | None, recovery_root: Path | None,
) -> int:
    command = [
        sys.executable, "-m", _WORKER_MODULE, "_worker", str(deployment.root), deployment.state_id,
        key, ",".join(map(str, descriptors)), str(metadata), str(stage),
    ]
    if log_root is not None:
        command.extend(("--log-root", str(log_root)))
    if recovery_root is not None:
        command.extend(("--recovery-root", str(recovery_root)))
    with subprocess.Popen(command, stdin=subprocess.PIPE, pass_fds=descriptors, start_new_session=True) as child:
        try:
            child.communicate(contents, timeout=timeout)
        except BaseException:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait()
            raise
        return child.returncode


def submit(
    root: Path, state_id: str, batch_id: str, metadata: Path, stage: Path,
    *, timeout: float = 300, log_root: Path | None = None, recovery_root: Path | None = None,
) -> dict:
    """Reserve before launching Source and return a disposition with bounded evidence."""
    if not BATCH.fullmatch(batch_id) or metadata.suffix.lower() != ".json" or not 0 < timeout < float("inf"):
        return {"disposition": "REFUSED", "reason": "INLINE_SUBMISSION_OPTIONS"}
    leases = ExitStack()
    try:
        deployment = Deployment.open(root, state_id)
        ext4_directory(stage)
        if metadata.resolve(strict=True) != metadata:
            raise OSError("Inline Writer requires a canonical metadata path")
        outputs = (root, stage, *deployment.targets)
        if log_root is not None:
            ext4_directory(log_root)
            outputs += (log_root,)
        check_quality_isolation(outputs, (metadata,))
        descriptors = leases.enter_context(target_leases(deployment.targets))
        contents = read_bytes(metadata, MAX_METADATA)
        metadata_hash = digest(contents)
        key = digest(batch_id.encode())
        directory = deployment.batches / key
        if os.path.lexists(directory):
            return _prior_outcome(deployment, directory, metadata_hash)
        deployment.check_lease(descriptors)
        # Every pre-existing claim must have terminal evidence before a new batch may start.
        highest_ack = {}
        for previous in deployment.batches.iterdir():
            if not KEY.fullmatch(previous.name):
                raise ValueError("Invalid Inline Writer ledger entry")
            final = completed(previous, state_id)
            for branch, version in _acknowledged_versions(final).items():
                highest_ack[branch] = max(highest_ack.get(branch, 0), version)

        require_native_writer()
        engine = _local_engine()
        _require_inline_c2(engine)
        storage = engine.inline_quality_storage()
        snapshots = {}
        for branch, binding in deployment.target_bindings.items():
            if target_settings(Path(binding["target"]), binding["table_id"]) != binding:
                raise OSError("Inline Delta target identity changed")
            snapshot = storage.inspect_delta_snapshot(Path(binding["target"])).ledger_identity
            if snapshot[3] != binding["table_id"] or snapshot[4] < highest_ack.get(branch, 0):
                raise OSError("Inline Delta table identity changed")
            snapshots[branch] = list(snapshot)
        claim = {
            "version": deployment.settings["version"], "state_id": state_id, "batch_key": key,
            "invocation_id": uuid4().hex, "metadata_sha256": metadata_hash, "target_snapshot": snapshots["main"],
            "target_version": snapshots["main"][4], "started_at": utc(utc_now()),
        }
        if claim["version"] == 2:
            claim["target_snapshots"] = snapshots
        deployment.reserve(key, claim)
        try:
            exit_code = _launch_worker(deployment, key, descriptors, metadata, stage, contents,
                                       timeout, log_root, recovery_root)
        except subprocess.TimeoutExpired:
            # The worker may have timed out during delivery after the business final.
            exit_code = -signal.SIGKILL
        outcome = _submission_outcome(directory, completed(directory, state_id), "FINAL")
        return {**outcome, "child_exit_code": exit_code}
    except BlockingIOError:
        return {"disposition": "BUSY"}
    except (*_STATE_ERRORS, DataCoolieError):
        return {"disposition": "RECONCILE_REQUIRED"}
    finally:
        # Inherited open file descriptions still own their leases if the child survives.
        leases.close()


def retry_result(root: Path, state_id: str, batch_id: str) -> dict:
    """Retry reporting from a finalized claim without starting an ETL worker."""
    if not BATCH.fullmatch(batch_id):
        return {"disposition": "REFUSED", "reason": "INLINE_SUBMISSION_OPTIONS"}
    try:
        deployment = Deployment.open(root, state_id)
        directory = deployment.batches / digest(batch_id.encode())
    except _STATE_ERRORS:
        return {"disposition": "RECONCILE_REQUIRED"}
    try:
        delivery = deliver_result(directory, state_id)
    except (*_STATE_ERRORS, DataCoolieError):
        delivery = {"status": "UNKNOWN", "error_code": "INLINE_RECEIPT_WRITE"}
    if delivery is None:
        return {"disposition": "RECONCILE_REQUIRED"}
    return {"disposition": "DELIVERY", "delivery": delivery}


def inspect_batch(root: Path, state_id: str, batch_id: str) -> dict:
    """Read durable branch effects without starting a worker or delivering results."""
    if not BATCH.fullmatch(batch_id):
        return {"disposition": "REFUSED", "reason": "INLINE_SUBMISSION_OPTIONS"}
    try:
        deployment = Deployment.open(root, state_id)
        key = digest(batch_id.encode())
        directory = deployment.batches / key
        claim = read_record(directory / "claim.json")
        if (claim["state_id"] != state_id or claim["batch_key"] != key or not TOKEN.fullmatch(claim["invocation_id"])
                or claim["version"] != deployment.settings["version"]):
            raise ValueError("Inline claim does not match the requested batch")
        try:
            final = completed(directory, state_id)
        except _STATE_ERRORS:
            if claim["version"] == 2:
                claim_sha256 = digest(read_bytes(directory / "claim.json", MAX_RECORD))
                for branch, binding in deployment.target_bindings.items():
                    snapshot = claim["target_snapshots"][branch]
                    if (snapshot[:2] != binding["target_inode"]
                            or snapshot[2:4] != [binding["log_inode"][1], binding["table_id"]]):
                        raise ValueError("Inline claim target differs from its deployment")
                branches = branch_evidence(directory, claim, claim_sha256)
                details = {"disposition": "RECONCILE_REQUIRED", "invocation_id": claim["invocation_id"],
                           "branches": branches}
                if branches["main"]["expected_rows"] is not None:
                    route = read_record(directory / "routing.json")
                    details.update(quality_run_id=route["quality_run_id"], dataflow_run_id=route["dataflow_run_id"])
                return details
            raise
        return _submission_outcome(directory, final, "FINAL")
    except (*_STATE_ERRORS, DataCoolieError):
        return {"disposition": "RECONCILE_REQUIRED"}


def _worker(
    root: Path, state_id: str, key: str, descriptors: tuple[int, ...], metadata: Path, stage: Path, log_root: Path | None,
    recovery_root: Path | None,
) -> None:
    from datacoolie.core.models.run_config import DataCoolieRunConfig
    from datacoolie.orchestration import DataCoolieDriver
    from datacoolie.platforms.local_platform import LocalPlatform

    if not KEY.fullmatch(key):
        raise ValueError("Invalid Inline batch key")
    require_native_writer()
    deployment = Deployment.open(root, state_id)
    deployment.check_lease(descriptors)
    directory = deployment.batches / key
    claim = read_record(directory / "claim.json")
    contents = sys.stdin.buffer.read(MAX_METADATA + 1)
    if (len(contents) > MAX_METADATA or digest(contents) != claim["metadata_sha256"]
            or claim["version"] != deployment.settings["version"] or claim["batch_key"] != key
            or claim["state_id"] != state_id):
        raise ValueError("Inline Worker input does not match its claim")
    # Never re-enter a durable claim, even through a restarted child entry point.
    record(directory / "started.json", {"worker_id": uuid4().hex, "invocation_id": claim["invocation_id"]})
    ext4_directory(stage)
    platform = LocalPlatform()
    engine = _local_engine(platform)
    provider = _FrozenFileProvider(metadata, contents, platform)
    log_base_path = str(log_root) if log_root is not None else None
    if log_base_path is not None:
        # Bind Driver defaults before the lookup initializes the provider.
        # Logger activation still follows source and output isolation checks.
        provider.configure_context(MetadataProviderStartupContext(platform=platform, log_base_path=log_base_path))
    authored = deployment.settings.get("quarantine_default")
    quality_provider = provider.quality_metadata_provider()
    if quality_provider is None:
        raise ConfigurationError("Inline metadata provider does not support Quality selections",
                                 details={"reason_code": "QUALITY_PROVIDER_UNSUPPORTED"})
    selection = quality_provider.get_inline_quality(
        deployment.settings["flow"],
        quarantine_default=QualityTarget(**authored) if authored is not None else None,
    )
    action = selection.binding.policy.actions.inline
    selected_action = action.action if action is not None else None
    paired = claim["version"] == 2
    if paired != (selected_action == "quarantine"):
        raise ValueError("Inline quarantine requires its own paired deployment")
    routed = selected_action in ("reject_rows", "quarantine")
    _require_inline_c2(engine, routed=routed)
    source_path = local_quality_path(platform, selection.flow.source.path)
    if log_root is not None:
        check_quality_isolation((log_root,), (source_path,))
    check_quality_isolation(deployment.targets, (source_path,))
    protected = (deployment.root, *deployment.targets, stage, metadata, source_path)
    if log_root is not None:
        protected += (log_root,)
    sink = resolve_sink(selection, platform, recovery_root, protected)
    roots = root_evidence(sink) if sink is not None else None
    has_delivery_projection = routed or sink is not None
    with DataCoolieDriver(
        engine=engine, platform=platform, metadata_provider=provider,
        config=DataCoolieRunConfig(retry_count=0), log_base_path=log_base_path,
    ) as driver:
        admission = InlineWriterAdmission(deployment, directory, descriptors, claim, driver._create_destination_writer)
        runtime = driver._qualify_inline_quality(
            deployment.settings["flow"], stage_root=stage, writer_admission=admission, sink=sink,
            resolved_selection=selection,
        )
    if admission.effect == "INVOKED_UNKNOWN":
        return
    if admission.effect == "ACKNOWLEDGED" and runtime.status != "succeeded":
        return
    admission._check_claim()
    attempt = runtime.final_attempt
    outcome = attempt.quality if attempt is not None else None
    final_version = {"reject_rows": 2, "quarantine": 3}.get(selected_action, 4 if sink is not None else 1)
    final = {
        "version": final_version, "invocation_id": claim["invocation_id"],
        "claim_sha256": admission.claim_sha256,
        "writer_effect": admission.effect, "status": runtime.status, "dataflow_run_id": runtime.dataflow_run_id,
        "quality_run_id": None, "automatic_business_retry_allowed": False,
        "delta_version": claim["target_version"] + 1 if admission.effect == "ACKNOWLEDGED" else None,
    }
    if paired:
        branches = branch_evidence(directory, claim, admission.claim_sha256)
        final.update(branches=branches, delta_version=branches["main"]["delta_version"])
    if outcome is not None:
        validate_stage_pair(outcome.decision.payload, outcome.result.payload)
        run, *_ = validate_bundle(outcome.result.payload)
        final.update(
            quality_run_id=run["quality_run_id"], verdict=run["overall_verdict"], action_outcome=run["action_outcome"],
            decision_sha256=digest(outcome.decision.payload), terminal_sha256=digest(outcome.result.payload),
        )
        if not has_delivery_projection:
            final["receipt_status"] = outcome.receipt["status"]
        if isinstance(attempt.message, str) and WIRE_CODE.fullmatch(attempt.message):
            final["reason"] = attempt.message
    receipt = None
    if has_delivery_projection:
        delivery = {"state": "OFF" if sink is None else "NO_RESULT"}
        if sink is not None and outcome is not None:
            delivery, receipt = prepare_result(sink, roots, outcome.result, claim["started_at"], claim["invocation_id"])
        final.update(selected_action=selected_action, delivery=delivery)
        if routed:
            final["row_counts"] = asdict(outcome.row_counts) if outcome is not None else None
    record(directory / "final.json", final)
    if has_delivery_projection and final["delivery"]["state"] == "PREPARED":
        deliver_result(directory, state_id, initial=True)
    elif receipt is not None:
        store_receipt(directory / "receipt.json", final, receipt)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="operation", required=True)
    setup = modes.add_parser("provision")
    setup.add_argument("root", type=Path)
    setup.add_argument("target", type=Path)
    setup.add_argument("flow")
    setup.add_argument("--workspace")
    setup.add_argument("--fresh-targets", action="store_true",
                       help="Confirm the target paths have no prior Inline ledger or claim history")
    setup.add_argument("--quarantine-target", type=Path)
    setup.add_argument("--quarantine-default-connection")
    setup.add_argument("--quarantine-default-table")
    for operation in ("retry-result", "inspect-batch"):
        operation_parser = modes.add_parser(operation)
        operation_parser.add_argument("root", type=Path)
        operation_parser.add_argument("state_id")
        operation_parser.add_argument("batch_id")
    for operation in ("submit", "_worker"):
        entry = modes.add_parser(operation)
        entry.add_argument("root", type=Path)
        entry.add_argument("state_id")
        if operation == "submit":
            entry.add_argument("batch_id")
            entry.add_argument("--timeout", type=float, default=300)
        else:
            entry.add_argument("key")
            entry.add_argument("descriptors", type=lambda value: tuple(map(int, value.split(","))))
        entry.add_argument("metadata", type=Path)
        entry.add_argument("stage", type=Path)
        entry.add_argument("--log-root", type=Path)
        entry.add_argument("--recovery-root", type=Path)
    options = vars(parser.parse_args(argv))
    operation = options.pop("operation")
    if operation == "_worker":
        try:
            _worker(**options)
        except (*_STATE_ERRORS, DataCoolieError):
            return 2
        return 0
    if operation == "provision":
        try:
            connection = options.pop("quarantine_default_connection")
            table = options.pop("quarantine_default_table")
            if connection is not None or table is not None:
                if not connection or not table:
                    raise ValueError("Incomplete quarantine default")
                options["quarantine_default"] = QualityTarget(connection_name=connection, table=table)
            outcome = {"state_id": provision(**options)}
        except (*_STATE_ERRORS, DataCoolieError):
            outcome = {"disposition": "REFUSED", "reason": "INLINE_PROVISIONING"}
    elif operation == "retry-result":
        outcome = retry_result(**options)
    elif operation == "inspect-batch":
        outcome = inspect_batch(**options)
    else:
        outcome = submit(**options)
    print(json.dumps(outcome, sort_keys=True))
    if operation == "provision":
        return 0 if "state_id" in outcome else 2
    if operation == "retry-result":
        return 0 if outcome.get("delivery", {}).get("status") == "CONFIRMED" else 2
    if operation == "inspect-batch":
        return 0 if "final" in outcome or "branches" in outcome else 2
    return 0 if outcome.get("final", {}).get("status") in ("succeeded", "skipped") else 2


if __name__ == "__main__":
    raise SystemExit(main())
