"""Pure Quality Result, reporting projection and Receipt construction."""

from datacoolie.quality.results._build import (
    ReportingRows,
    ResultBundle,
    ResultContext,
    ResultEvidence,
    build_bundle,
    freeze_evidence,
    project_reporting_rows,
)
from datacoolie.quality.results._records import ScopeRecord, SnapshotRecord, TargetRecord
from datacoolie.quality.results._receipt import ConfirmationEvidence, build_receipt
from datacoolie.quality.results._validate import validate_bundle, validate_receipt, validate_stage_pair

__all__ = [
    "ConfirmationEvidence",
    "ReportingRows",
    "ResultBundle",
    "ResultContext",
    "ResultEvidence",
    "ScopeRecord",
    "SnapshotRecord",
    "TargetRecord",
    "build_bundle",
    "build_receipt",
    "freeze_evidence",
    "project_reporting_rows",
    "validate_bundle",
    "validate_receipt",
    "validate_stage_pair",
]
