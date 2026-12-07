"""Build receipts from explicit evidence supplied by the publication boundary."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from datacoolie.quality.results._build import ResultBundle, _publication_records
from datacoolie.quality.results._records import ReceiptMode, ReceiptRecord
from datacoolie.quality.results._validate import validate_receipt
from datacoolie.quality.results._wire import SCHEMA_VERSION, require, utc


@dataclass(frozen=True, slots=True)
class ConfirmationEvidence:
    """Verified readback for one complete publication in a committed manifest."""

    publication_id: str
    payload_digest: str
    manifest_digest: str
    record_count: int
    acknowledged_at: datetime


def build_receipt(
    mode: ReceiptMode,
    *,
    bundle: ResultBundle | None = None,
    status: Literal["NOT_REQUESTED", "CONFIRMED", "FAILED", "UNKNOWN"] = "NOT_REQUESTED",
    error_code: str | None = None,
    confirmation: ConfirmationEvidence | None = None,
) -> ReceiptRecord:
    """Build a wire receipt with verification separated from storage I/O."""
    if bundle is not None:
        _publication_records(bundle)
    if status == "CONFIRMED":
        require(bundle is not None and confirmation is not None, "CONFIRMATION_REQUIRED")
        require(
            (confirmation.publication_id, confirmation.record_count, confirmation.payload_digest)
            == (bundle.publication_id, bundle.record_count, bundle.payload_digest),
            "CONFIRMATION_BUNDLE_MISMATCH",
        )
    else:
        require(confirmation is None, "UNEXPECTED_CONFIRMATION")

    receipt: ReceiptRecord = {
        "publication_receipt_schema_version": SCHEMA_VERSION,
        "mode": mode,
        "status": status,
        "stage": bundle.stage if bundle is not None else "none",
        "publication_id": bundle.publication_id if bundle is not None else None,
        "acknowledged_at": utc(confirmation.acknowledged_at) if confirmation is not None else None,
        "record_count": bundle.record_count if bundle is not None else None,
        "error_code": error_code,
    }
    if confirmation is not None:
        receipt["manifest_digest"] = confirmation.manifest_digest
        receipt["payload_digest"] = confirmation.payload_digest
    validate_receipt(receipt)
    return receipt
