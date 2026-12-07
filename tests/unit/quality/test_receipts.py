from dataclasses import replace
from datetime import datetime, timezone

import pytest

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.quality.results import (
    ConfirmationEvidence,
    ResultContext,
    build_bundle,
    build_receipt,
    freeze_evidence,
    validate_receipt,
)


_TIME = datetime(2026, 11, 28, 1, tzinfo=timezone.utc)
_DIGEST = "sha256:" + "a" * 64


def _bundle(stage="terminal"):
    evidence = freeze_evidence(ResultContext(
        quality_run_id="qr", mode="inline", dataflow_run_id="etl", attempt_number=1,
        evaluated_at=_TIME, error_code="NO_SCOPE",
    ), None)
    return build_bundle(
        evidence, stage=stage, action_outcome="BLOCKED",
        requested_action="BLOCKED" if stage == "decision" else None,
    )


def _confirmation(bundle):
    return ConfirmationEvidence(
        bundle.publication_id, bundle.payload_digest, _DIGEST, bundle.record_count, _TIME,
    )


def test_off_receipt_has_no_stage_or_publication_evidence():
    assert build_receipt("off") == {
        "publication_receipt_schema_version": "1.1",
        "mode": "off",
        "status": "NOT_REQUESTED",
        "stage": "none",
        "publication_id": None,
        "acknowledged_at": None,
        "record_count": None,
        "error_code": None,
    }


@pytest.mark.parametrize("status", ["FAILED", "UNKNOWN"])
def test_failed_receipts_do_not_claim_confirmation(status):
    bundle = _bundle()
    receipt = build_receipt("best_effort", bundle=bundle, status=status, error_code="PUBLISH_ERROR")
    assert receipt["acknowledged_at"] is None
    assert "manifest_digest" not in receipt
    assert "payload_digest" not in receipt
    assert receipt["publication_id"] == "publication:qr:terminal"
    assert receipt["record_count"] == 1
    assert receipt["stage"] == "terminal"


def test_confirmed_receipt_is_correlated_to_exact_bundle():
    bundle = _bundle("decision")
    receipt = build_receipt(
        "require_confirmed", bundle=bundle, status="CONFIRMED", confirmation=_confirmation(bundle),
    )
    assert receipt["stage"] == "decision"
    assert receipt["publication_id"] == "publication:qr:decision"
    assert receipt["manifest_digest"] == _DIGEST
    assert receipt["payload_digest"] == bundle.payload_digest
    assert receipt["record_count"] == bundle.record_count
    assert receipt["acknowledged_at"] == "2026-11-28T01:00:00Z"


@pytest.mark.parametrize("change", [
    {"record_count": 2}, {"publication_id": "wrong"}, {"payload_digest": _DIGEST},
])
def test_confirmation_mismatch_fails_closed(change):
    bundle = _bundle()
    with pytest.raises(ConfigurationError) as failed:
        build_receipt("best_effort", bundle=bundle, status="CONFIRMED",
                      confirmation=replace(_confirmation(bundle), **change))
    assert failed.value.details["reason_code"] == "CONFIRMATION_BUNDLE_MISMATCH"


def test_decision_confirmation_cannot_be_reused_for_terminal():
    with pytest.raises(ConfigurationError) as failed:
        build_receipt("require_confirmed", bundle=_bundle(), status="CONFIRMED",
                      confirmation=_confirmation(_bundle("decision")))
    assert failed.value.details["reason_code"] == "CONFIRMATION_BUNDLE_MISMATCH"


@pytest.mark.parametrize(("change", "expected"), [
    ({"mode": "off"}, "ATTEMPTED_RECEIPT_STATE"),
    ({"stage": "none"}, "ATTEMPTED_RECEIPT_STATE"),
    ({"status": "PARTIAL"}, "PARTIAL_PUBLICATION_UNSUPPORTED"),
    ({"status": "NOT_REQUESTED"}, "NOT_REQUESTED_STATE"),
    ({"acknowledged_at": None}, "WIRE_SCHEMA"),
    ({"manifest_digest": None}, "WIRE_SCHEMA"),
    ({"payload_digest": None}, "WIRE_SCHEMA"),
    ({"record_count": 0}, "CONFIRMATION_EVIDENCE"),
    ({"error_code": "NON_NULL_ERROR"}, "CONFIRMATION_EVIDENCE"),
])
def test_receipt_validator_rejects_contradictory_state(change, expected):
    bundle = _bundle()
    receipt = build_receipt("require_confirmed", bundle=bundle, status="CONFIRMED", confirmation=_confirmation(bundle))
    with pytest.raises(ConfigurationError) as failed:
        validate_receipt(receipt | change)
    assert failed.value.details["reason_code"] == expected


def test_legacy_confirmation_still_validates():
    bundle = _bundle()
    receipt = build_receipt("best_effort", bundle=bundle, status="CONFIRMED", confirmation=_confirmation(bundle))
    del receipt["payload_digest"]
    receipt["publication_receipt_schema_version"] = "1.0"
    validate_receipt(receipt)


@pytest.mark.parametrize(("status", "error_code", "expected"), [
    ("CONFIRMED", None, "CONFIRMATION_REQUIRED"),
    ("FAILED", None, "FAILED_RECEIPT_EVIDENCE"),
])
def test_receipt_builder_requires_evidence_or_controlled_error(status, error_code, expected):
    with pytest.raises(ConfigurationError) as failed:
        build_receipt("best_effort", bundle=_bundle(), status=status, error_code=error_code)
    assert failed.value.details["reason_code"] == expected
