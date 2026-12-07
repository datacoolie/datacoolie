"""Manage Inline reporting separately from the finalized Delta outcome."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from uuid import uuid4

from datacoolie.core.exceptions import ConfigurationError, DataCoolieError
from datacoolie.core.models.connection import Connection
from datacoolie.metadata.resolution.quality import ResolvedInlineQuality
from datacoolie.orchestration.execution._inline_claims import completed, ext4_directory, inode, read_record, record
from datacoolie.orchestration.execution._quality_paths import check_quality_isolation, local_quality_path
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.quality.results import ReceiptRecord, ResultBundle, build_receipt, terminal_publication_id, validate_receipt
from datacoolie.platforms.local_durable_io import PartConflict, sync_directory
from datacoolie.quality.results.jsonl import JsonlResultSink, ManagedResultRef, PartDelivery, VerifiedManagedResult


def resolve_sink(
    selection: ResolvedInlineQuality, platform: LocalPlatform, recovery_root: Path | None,
    protected: tuple[Path, ...],
) -> JsonlResultSink | None:
    publication = selection.binding.policy.publication
    if publication is None or publication.mode == "off":
        return None
    connection = selection.result_connection
    action = selection.binding.policy.actions.inline
    if publication.mode != "best_effort" or action is None or connection is None or recovery_root is None:
        raise ConfigurationError("Unsupported supervised Inline publication")
    result_root = local_quality_path(platform, connection.base_path)
    if result_root != Path(connection.base_path):
        raise ConfigurationError("Inline Result path must be canonical")
    ext4_directory(result_root)
    ext4_directory(recovery_root)
    check_quality_isolation((result_root, recovery_root), protected)
    return JsonlResultSink(connection, recovery_root)


def root_evidence(sink: JsonlResultSink) -> dict:
    report, recovery = sink.root, sink.recovery_root
    ext4_directory(report)
    ext4_directory(recovery)
    return {
        "result_root": str(report), "result_inode": inode(report.stat()),
        "recovery_root": str(recovery), "recovery_inode": inode(recovery.stat()),
    }


def prepare_result(
    sink: JsonlResultSink, roots: dict, bundle: ResultBundle, started_at: str, part_id: str,
) -> tuple[dict, ReceiptRecord | None]:
    try:
        if root_evidence(sink) != roots:
            raise OSError("Inline publication storage changed")
        prepared = sink.prepare_managed(bundle, datetime.fromisoformat(started_at), part_id)
    except (DataCoolieError, OSError, ValueError):
        receipt = build_receipt("best_effort", bundle=bundle, status="FAILED", error_code="INLINE_PART_PREPARE")
    else:
        if isinstance(prepared, ManagedResultRef):
            return {
                "state": "PREPARED", "part_id": prepared.part_id, "envelope_sha256": prepared.envelope_digest,
                "publication_id": prepared.publication_id, "roots": roots,
            }, None
        assert isinstance(prepared, PartDelivery)
        receipt, = prepared.receipts
    return {"state": "FAILED", "error_code": receipt["error_code"]}, receipt


def store_receipt(path: Path, final: dict, receipt: ReceiptRecord) -> None:
    record(path, {"invocation_id": final["invocation_id"], "part_id": final["delivery"].get("part_id"),
                  "receipt": receipt})


def deliver_result(directory: Path, state_id: str, *, initial: bool = False) -> dict | None:
    """Verify the business final once and deliver only its exact envelope."""
    try:
        final = completed(directory, state_id)
        if not initial:
            sync_directory(directory)
    except (OSError, ValueError, KeyError, TypeError, PartConflict):
        return None
    if final["version"] == 1:
        return {"status": "NOT_RETRYABLE"}
    delivery = final["delivery"]
    if delivery["state"] != "PREPARED":
        return {"status": "NOT_RETRYABLE"}
    part_id = delivery["part_id"]
    try:
        roots = delivery["roots"]
        connection = Connection(name="inline-result", connection_type="file", format="jsonl",
                                configure={"base_path": roots["result_root"]})
        sink = JsonlResultSink(connection, Path(roots["recovery_root"]))
        if root_evidence(sink) != roots:
            raise OSError("Inline publication storage changed")
        expected_run = None
        if final["version"] == 4:
            expected_run = {
                "quality_run_id": final["quality_run_id"], "dataflow_run_id": final["dataflow_run_id"],
                "overall_verdict": final["verdict"], "action_outcome": final["action_outcome"],
            }
        reference = ManagedResultRef(
            part_id, delivery["envelope_sha256"], delivery["publication_id"], f"sha256:{final['terminal_sha256']}",
        )
        result = sink.deliver_managed(resolve_verified_final=lambda: VerifiedManagedResult(reference, expected_run))
    except (DataCoolieError, OSError, ValueError, KeyError, TypeError):
        return {"status": "UNKNOWN", "part_id": part_id, "error_code": "INLINE_PART_UNAVAILABLE"}
    receipt, = result.receipts
    if receipt["status"] == "CONFIRMED":
        path = directory / "confirmed.json"
        try:
            store_receipt(path, final, receipt)
        except PartConflict:
            # Another delivery verified the same immutable part first.
            return _receipt_observation(path, final)
    else:
        store_receipt(directory / ("receipt.json" if initial else f"receipt-{uuid4().hex}.json"), final, receipt)
    return {"status": receipt["status"], "part_id": part_id, "receipt": receipt}


def _receipt_observation(path: Path, final: dict) -> dict:
    delivery = final["delivery"]
    saved = read_record(path)
    receipt = saved["receipt"]
    validate_receipt(receipt)
    if (saved["invocation_id"] != final["invocation_id"] or saved["part_id"] != delivery.get("part_id")
            or receipt["mode"] != "best_effort" or receipt["stage"] != "terminal"
            or receipt["publication_id"] != terminal_publication_id(final["quality_run_id"])
            or (delivery["state"] == "FAILED" and (receipt["status"] != "FAILED"
                or receipt["error_code"] != delivery["error_code"]))
            or (path.name == "confirmed.json" and receipt["status"] != "CONFIRMED")
            or (receipt["status"] == "CONFIRMED" and receipt["payload_digest"] != f"sha256:{final['terminal_sha256']}")):
        raise ValueError("Inline delivery receipt is not correlated")
    return {"status": receipt["status"], "part_id": saved["part_id"], "receipt": receipt}


def delivery_observation(directory: Path, final: dict) -> dict:
    delivery = final["delivery"]
    if delivery["state"] in ("OFF", "NO_RESULT"):
        return {"status": delivery["state"]}
    for name in ("confirmed.json", "receipt.json"):
        try:
            return _receipt_observation(directory / name, final)
        except (DataCoolieError, OSError, ValueError, KeyError, TypeError):
            continue
    if delivery["state"] == "PREPARED":
        return {"status": "UNKNOWN", "part_id": delivery["part_id"]}
    if delivery["state"] == "FAILED":
        return {"status": "FAILED", "error_code": delivery["error_code"]}
    return {"status": delivery["state"]}
