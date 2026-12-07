"""Native supervised best-effort terminal delivery for observe and block."""

from __future__ import annotations

import json
import os
import signal
import subprocess
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable
from jsonschema import Draft202012Validator, FormatChecker

from datacoolie.core.models.connection import Connection
from datacoolie.logging.configuration.constants import LogCategory, LogType
from datacoolie.orchestration import inline_runner
from datacoolie.orchestration.execution import _inline_claims as claims
from datacoolie.quality.results import validate_bundle
from datacoolie.quality.results.jsonl import JsonlResultSink

from tests.integration.runtime.test_quality_inline_step1 import _metadata
from tests.integration.runtime.test_quality_inline_writer import (
    RUNNER, _batch, _wait_for, probe as probe, writer_case as writer_case,
)


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]


def _configure(case, action, *, version=0, mode="best_effort"):
    root, _, _, _, _, _ = case
    _metadata(root.parent, action=action, version=version, mode=mode)
    result, recovery = root.parent / "results", root.parent / "recovery"
    result.mkdir()
    recovery.mkdir()
    connection = Connection(name="reports", connection_type="file", format="jsonl", configure={"base_path": str(result)})
    return JsonlResultSink(connection, recovery)


def _submit(case, sink, batch="batch-1"):
    root, state_id, metadata, stage, *_ = case
    return inline_runner.submit(root, state_id, batch, metadata, stage, timeout=35,
                                recovery_root=sink.recovery_root if sink is not None else None)


def _assert_business(case, probe, final, action, version=0):
    root, _, _, _, target, _ = case
    approved = action == "observe" or version == 1
    assert final["version"] == 4
    assert final["selected_action"] == action
    assert final["verdict"] == ("PASS" if version == 1 else "FAIL")
    assert final["writer_effect"] == ("ACKNOWLEDGED" if approved else "NOT_INVOKED")
    assert final["status"] == ("succeeded" if approved else "failed")
    assert final["action_outcome"] == ("ALLOWED" if approved else "BLOCKED")
    batch = _batch(root)
    assert (batch / "acknowledged.json").is_file() is approved
    assert (batch / "invoked.json").is_file() is approved
    expected = [7, 90] if version == 1 else [3, 3, 90] if approved else [90]
    assert DeltaTable(target).version() == int(approved)
    assert sorted(pl.read_delta(target)["id"].to_list()) == expected
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    if approved:
        assert (probe / "writer-calls").read_text().splitlines() == ["destination"]
    else:
        assert not (probe / "writer-calls").exists()
    assert not (root.parent / "watermarks").exists()


@pytest.mark.parametrize(("action", "version"), [("observe", 0), ("block", 0), ("block", 1)])
def test_inline_observe_block_best_effort_confirms_terminal(writer_case, probe, action, version):
    sink = _configure(writer_case, action, version=version)
    reply = _submit(writer_case, sink)
    assert reply["disposition"] == "FINAL"
    assert reply["delivery"]["status"] == "CONFIRMED"
    final = reply["final"]
    _assert_business(writer_case, probe, final, action, version)
    part = sink.read(reply["delivery"]["part_id"])
    bundle, = part.bundles
    run, *_ = validate_bundle(bundle.payload)
    assert run["result_stage"] == "terminal"
    assert run["quality_run_id"] == final["quality_run_id"]
    assert run["overall_verdict"] == final["verdict"]
    assert run["action_outcome"] == final["action_outcome"]
    assert bundle.payload_digest == reply["delivery"]["receipt"]["payload_digest"]


def test_inline_best_effort_with_v7_logging(writer_case, probe):
    root, state_id, metadata, stage, _, _ = writer_case
    sink = _configure(writer_case, "observe")
    log_root = root.parent / "logs"
    log_root.mkdir()

    reply = inline_runner.submit(root, state_id, "batch-1", metadata, stage, timeout=35,
                                 recovery_root=sink.recovery_root, log_root=log_root)
    assert reply["disposition"] == "FINAL"
    assert reply["child_exit_code"] == 0
    final = reply["final"]
    _assert_business(writer_case, probe, final, "observe")
    delivery = reply["delivery"]
    assert delivery["status"] == delivery["receipt"]["status"] == "CONFIRMED"
    execution_logs = log_root / LogCategory.EXECUTION.value
    dataflow_log, = (execution_logs / LogType.DATAFLOW_RUN_LOG.value).rglob("*.json")
    record = json.loads(dataflow_log.read_bytes())
    schema = Path(__file__).parents[2] / "fixtures/logging/v7/schema.json"
    Draft202012Validator(json.loads(schema.read_bytes()), format_checker=FormatChecker()).validate(record)
    assert record["log_schema_version"] == 7
    assert record["dataflow_run_id"] == final["dataflow_run_id"]
    assert not (probe / "v7-flush-failures").exists()


def test_inline_best_effort_survives_v7_log_flush_failure(writer_case, probe, monkeypatch):
    root, state_id, metadata, stage, _, _ = writer_case
    sink = _configure(writer_case, "observe")
    log_root = root.parent / "logs"
    log_root.mkdir()
    monkeypatch.setenv("C2_FAIL_V7_LOG_ROOT", str(log_root))

    def submit():
        return inline_runner.submit(root, state_id, "batch-1", metadata, stage, timeout=35,
                                    recovery_root=sink.recovery_root, log_root=log_root)

    reply = submit()
    assert reply["disposition"] == "FINAL"
    assert reply["child_exit_code"] == 0
    assert (probe / "v7-flush-failures").read_text().splitlines()
    dataflow_logs = log_root / LogCategory.EXECUTION.value / LogType.DATAFLOW_RUN_LOG.value
    assert not list(dataflow_logs.rglob("*.json"))
    schema = Path(__file__).parents[2] / "fixtures/logging/v7/schema.json"
    validator = Draft202012Validator(json.loads(schema.read_bytes()), format_checker=FormatChecker())
    records = [json.loads(line) for path in log_root.rglob("*.json") for line in path.read_bytes().splitlines()]
    assert any(record["_type"] == "job_run_log" for record in records)
    for record in records:
        validator.validate(record)
        assert record["log_schema_version"] == 7

    final = reply["final"]
    batch = _batch(root)
    _assert_business(writer_case, probe, final, "observe")
    assert json.loads((batch / "final.json").read_bytes()) == final
    assert inline_runner.inspect_batch(root, state_id, "batch-1")["final"] == final
    delivery = reply["delivery"]
    assert delivery["status"] == delivery["receipt"]["status"] == "CONFIRMED"
    bundle, = sink.read(delivery["part_id"]).bundles
    run, *_ = validate_bundle(bundle.payload)
    assert run["quality_run_id"] == final["quality_run_id"]
    assert run["overall_verdict"] == final["verdict"] == "FAIL"
    assert bundle.payload_digest == delivery["receipt"]["payload_digest"]

    assert submit() == {"disposition": "ALREADY_FINAL", "final": final, "delivery": delivery}
    _assert_business(writer_case, probe, final, "observe")


@pytest.mark.parametrize("action", ["observe", "block"])
@pytest.mark.parametrize(("fault", "code"), [("prepare_error", "PART_STATE_WRITE"), ("dataset_error", "PART_DATASET_WRITE")])
def test_inline_observe_block_delivery_failure_preserves_business(writer_case, probe, monkeypatch, action, fault, code):
    root, state_id, _, _, _, _ = writer_case
    sink = _configure(writer_case, action)
    monkeypatch.setenv("C2_DELIVERY_FAULT", fault)
    reply = _submit(writer_case, sink)
    assert reply["disposition"] == "FINAL"
    assert reply["delivery"]["status"] == "FAILED"
    assert reply["delivery"]["receipt"]["error_code"] == code
    _assert_business(writer_case, probe, reply["final"], action)
    assert not (sink.root / "manifests").exists()
    recovered = inline_runner.retry_result(root, state_id, "batch-1")
    if fault == "dataset_error":
        assert recovered["delivery"]["status"] == "CONFIRMED"
        assert recovered["delivery"]["part_id"] == reply["delivery"]["part_id"]
    else:
        assert recovered["delivery"]["status"] == "NOT_RETRYABLE"
    duplicate = _submit(writer_case, sink)
    assert duplicate["disposition"] == "ALREADY_FINAL"
    assert duplicate["final"] == reply["final"]
    _assert_business(writer_case, probe, duplicate["final"], action)


@pytest.mark.parametrize("action", ["observe", "block"])
def test_inline_observe_block_manifest_loss_recovers_same_part(writer_case, probe, monkeypatch, action):
    root, state_id, metadata, stage, _, _ = writer_case
    sink = _configure(writer_case, action)
    monkeypatch.setenv("C2_DELIVERY_FAULT", "after_manifest")
    command = [*RUNNER, "submit", str(root), state_id, "batch-1", str(metadata), str(stage),
               "--recovery-root", str(sink.recovery_root), "--timeout", "35"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as supervisor:
        worker = _wait_for(probe / "delivery-fault", supervisor)
        try:
            assert (_batch(root) / "final.json").is_file()
            assert not (_batch(root) / "confirmed.json").exists()
            manifest_path, = (sink.root / "manifests").glob("*.json")
            manifest = manifest_path.read_bytes()
        finally:
            os.kill(worker, signal.SIGKILL)
        stdout, stderr = supervisor.communicate(timeout=12)
    assert supervisor.returncode == (0 if action == "observe" else 2), stderr
    reply = json.loads(stdout.splitlines()[-1])
    assert reply["disposition"] == "FINAL"
    assert reply["delivery"] == {"status": "UNKNOWN", "part_id": manifest_path.stem}
    final = reply["final"]
    _assert_business(writer_case, probe, final, action)
    retried = inline_runner.retry_result(root, state_id, "batch-1")
    assert retried["delivery"]["status"] == "CONFIRMED"
    assert retried["delivery"]["part_id"] == manifest_path.stem
    assert manifest_path.read_bytes() == manifest
    assert _submit(writer_case, sink)["delivery"] == retried["delivery"]
    _assert_business(writer_case, probe, final, action)


def test_inline_observe_writer_loss_has_no_eligible_part(writer_case, probe, monkeypatch):
    root, state_id, metadata, stage, target, _ = writer_case
    sink = _configure(writer_case, "observe")
    monkeypatch.setenv("C2_PAUSE_AFTER_COMMIT", "1")
    command = [*RUNNER, "submit", str(root), state_id, "batch-1", str(metadata), str(stage),
               "--recovery-root", str(sink.recovery_root), "--timeout", "35"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as supervisor:
        worker = _wait_for(probe / "committed", supervisor)
        try:
            assert DeltaTable(target).version() == 1
            assert (_batch(root) / "invoked.json").exists()
            assert not (_batch(root) / "final.json").exists()
        finally:
            os.kill(worker, signal.SIGKILL)
        stdout, stderr = supervisor.communicate(timeout=12)
    reply = json.loads(stdout.splitlines()[-1])
    assert reply == {"disposition": "RECONCILE_REQUIRED"}, stderr
    assert inline_runner.retry_result(root, state_id, "batch-1") == reply
    assert _submit(writer_case, sink) == reply
    assert not list(sink.root.iterdir()) and not list(sink.recovery_root.iterdir())
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert DeltaTable(target).version() == 1


def test_inline_v1_off_and_v4_best_effort_share_ledger(writer_case, probe):
    root, state_id, _, _, target, _ = writer_case
    old = _submit(writer_case, None, "first-off")
    assert old["final"]["version"] == 1 and "delivery" not in old
    sink = _configure(writer_case, "block")
    new = _submit(writer_case, sink)
    assert new["final"]["version"] == 4 and new["delivery"]["status"] == "CONFIRMED"
    another = _submit(writer_case, sink, "later-best-effort")
    assert another["final"]["version"] == 4 and another["delivery"]["status"] == "CONFIRMED"
    assert inline_runner.inspect_batch(root, state_id, "first-off")["final"] == old["final"]
    assert inline_runner.inspect_batch(root, state_id, "batch-1")["final"] == new["final"]
    assert DeltaTable(target).version() == 1
    assert (probe / "writer-calls").read_text().splitlines() == ["destination"]


@pytest.mark.parametrize(("action", "version", "changes", "error"), [
    ("block", 1, {"verdict": "FAIL"}, "violates the policy action"),
    ("observe", 0, {"selected_action": "block", "verdict": "PASS"}, "differs from prepared input"),
])
def test_inline_v4_rejects_contradictory_writer_final(writer_case, probe, action, version, changes, error):
    root, state_id, _, _, target, _ = writer_case
    sink = _configure(writer_case, action, version=version)
    first = _submit(writer_case, sink)
    _assert_business(writer_case, probe, first["final"], action, version)
    final_path = _batch(root) / "final.json"
    final_path.write_text(json.dumps({**first["final"], **changes}), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        claims.completed(_batch(root), state_id)
    assert inline_runner.retry_result(root, state_id, "batch-1") == {"disposition": "RECONCILE_REQUIRED"}
    assert _submit(writer_case, sink) == {"disposition": "RECONCILE_REQUIRED"}
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert DeltaTable(target).version() == 1


def test_inline_v4_refuses_delivery_when_final_verdict_differs_from_bundle(writer_case, probe, monkeypatch):
    root, state_id, _, _, target, _ = writer_case
    sink = _configure(writer_case, "block")
    monkeypatch.setenv("C2_DELIVERY_FAULT", "dataset_error")
    first = _submit(writer_case, sink)
    assert first["delivery"]["status"] == "FAILED"
    _assert_business(writer_case, probe, first["final"], "block")
    final_path = _batch(root) / "final.json"
    original = final_path.read_bytes()
    final_path.write_text(json.dumps({**first["final"], "verdict": "PASS"}), encoding="utf-8")
    result = inline_runner.retry_result(root, state_id, "batch-1")
    assert result["delivery"]["status"] == "UNKNOWN"
    assert result["delivery"]["error_code"] == "INLINE_PART_UNAVAILABLE"
    assert not (sink.root / "manifests").exists()
    final_path.write_bytes(original)
    assert inline_runner.retry_result(root, state_id, "batch-1")["delivery"]["status"] == "CONFIRMED"
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert DeltaTable(target).version() == 0


def test_inline_best_effort_empty_source_has_no_delivery(writer_case, probe):
    root, state_id, _, _, target, _ = writer_case
    sink = _configure(writer_case, "block", version=2)
    reply = _submit(writer_case, sink)
    assert reply["final"]["status"] == "skipped"
    assert reply["final"]["quality_run_id"] is None
    assert reply["delivery"] == {"status": "NO_RESULT"}
    assert inline_runner.retry_result(root, state_id, "batch-1")["delivery"]["status"] == "NOT_RETRYABLE"
    assert not list(sink.root.iterdir()) and not list(sink.recovery_root.iterdir())
    assert not (probe / "writer-calls").exists()
    assert DeltaTable(target).version() == 0


@pytest.mark.parametrize("mode", ["best_effort", "require_confirmed"])
def test_inline_observe_invalid_publication_refuses_before_source(writer_case, probe, mode):
    _, _, _, _, target, _ = writer_case
    sink = _configure(writer_case, "observe", mode=mode)
    assert _submit(writer_case, None if mode == "best_effort" else sink) == {"disposition": "RECONCILE_REQUIRED"}
    assert not (probe / "source-calls").exists()
    assert DeltaTable(target).version() == 0
