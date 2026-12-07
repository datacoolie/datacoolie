"""Native verification for Inline C2 quarantine and paired Writer recovery."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable

from datacoolie.core.models.quality import QualityTarget
from datacoolie.engines._polars.transforms import add_system_columns
from datacoolie.orchestration import inline_runner
from datacoolie.orchestration.execution import _inline_claims as claims
from datacoolie.quality.results import validate_bundle
from tests.integration.runtime.test_quality_inline_reject import _routing_case
from tests.integration.runtime.test_quality_inline_step1 import _metadata
from tests.integration.runtime.test_quality_inline_writer import (
    RUNNER, _batch, _wait_for, probe as probe, writer_case as writer_case,
)


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]


@pytest.fixture
def paired_case(tmp_path):
    try:
        claims.ext4_directory(tmp_path)
    except OSError:
        pytest.skip("requires native Linux ext4")

    def create(*, all_rejected=False, all_accepted=False, default=False, best_effort=False):
        source = tmp_path / "source" / "orders"
        main = tmp_path / "destination" / "orders"
        quarantine = tmp_path / "quarantine" / "orders"
        pl.DataFrame({"id": [1]}).write_delta(source)
        old = add_system_columns(pl.LazyFrame({"id": [90]}), "original", "original").collect()
        old.write_delta(main)
        root, stage = tmp_path / "state", tmp_path / "stage"
        stage.mkdir()
        metadata = _metadata(tmp_path)
        sink = _routing_case((root, "", metadata, stage, main, old), all_rejected=all_rejected,
                             mode="best_effort" if best_effort else "off")
        pl.read_delta(main).head(0).write_delta(quarantine)
        document = json.loads(metadata.read_text())
        document["connections"].append({
            "name": "quarantine", "connection_type": "lakehouse", "format": "delta",
            "configure": {"base_path": str(quarantine.parent)},
        })
        flow = document["dataflows"][0]
        policy = document["quality_policies"][0]
        policy["actions"]["inline"]["action"] = "quarantine"
        if not default:
            flow["quality"]["quarantine"] = {"connection_name": "quarantine", "table": "orders"}
        if all_accepted:
            pl.DataFrame({"id": [1, 1, 3, 3], "amount": [10, 10, 20, 20]}).write_delta(source, mode="overwrite")
            flow["source"]["configure"]["read_options"]["version"] = DeltaTable(source).version()
        metadata.write_text(json.dumps(document), encoding="utf-8")
        fallback = QualityTarget(connection_name="quarantine", table="orders" if default else "unused")
        state_id = inline_runner.provision(root, main, "orders-flow", fresh_targets=True, quarantine_target=quarantine,
                                           quarantine_default=fallback)
        return root, state_id, metadata, stage, main, quarantine, sink

    return create


def _submit(case, batch="batch-1", timeout=40):
    root, state_id, metadata, stage, _, _, sink = case
    return inline_runner.submit(root, state_id, batch, metadata, stage, timeout=timeout, recovery_root=sink.recovery_root)


def _row_ids(target: Path):
    return sorted(pl.read_delta(target)["id"].to_list())


def _effects(view):
    return tuple(view["branches"][name]["writer_effect"] for name in ("quarantine", "main"))


def _writer_calls(probe):
    path = probe / "writer-calls"
    return path.read_text().splitlines() if path.exists() else []


def _wait_marker(probe, path, submitted):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        marker = probe / path
        if marker.exists() and (value := marker.read_text()):
            return int(value)
        assert not submitted.done(), submitted.result()
        time.sleep(0.05)
    pytest.fail(f"worker did not reach {path}")


@pytest.mark.parametrize(("case_type", "effects", "calls", "quarantine_ids", "main_ids"), [
    ("partial", ("ACKNOWLEDGED", "ACKNOWLEDGED"), ["quarantine", "destination"], [2, 2], [1, 3, 90]),
    ("all_rejected", ("ACKNOWLEDGED", "NOT_INVOKED"), ["quarantine"], [2, 2, 2, 2], [90]),
    ("all_accepted", ("NOT_INVOKED", "ACKNOWLEDGED"), ["destination"], [], [1, 1, 3, 3, 90]),
])
def test_inline_quarantine_writes_exactly_in_order(paired_case, probe, case_type, effects, calls, quarantine_ids, main_ids):
    case = paired_case(all_rejected=case_type == "all_rejected", all_accepted=case_type == "all_accepted",
                       default=case_type == "all_accepted", best_effort=True)
    root, state_id, _, _, main, quarantine, sink = case
    reply = _submit(case)
    assert reply["disposition"] == "FINAL", reply
    final = reply["final"]
    assert final["status"] == "succeeded" and final["writer_effect"] == "ACKNOWLEDGED"
    assert _effects(final) == effects
    for name, target in (("main", main), ("quarantine", quarantine)):
        branch = final["branches"][name]
        assert branch["empty_skip"] is (branch["writer_effect"] == "NOT_INVOKED")
        assert DeltaTable(target).version() == branch["before_version"] + int(not branch["empty_skip"])
    assert _writer_calls(probe) == calls
    amounts = {1: 10, 2: -1, 3: 20, 90: 900}
    for target, ids in ((quarantine, quarantine_ids), (main, main_ids)):
        assert sorted(pl.read_delta(target).select("id", "amount").iter_rows()) == [(row, amounts[row]) for row in ids]
    assert pl.read_delta(quarantine).columns == pl.read_delta(main).columns
    assert final["row_counts"]["discarded_rows"] == 0
    assert final["row_counts"]["rejected_rows"] == len(quarantine_ids)
    for target in (main, quarantine):
        assert set(pl.read_delta(target).filter(pl.col("id") != 90)["__dataflow_run_id"]) <= {final["dataflow_run_id"]}
    assert reply["delivery"]["status"] == "CONFIRMED"
    part = sink.read(reply["delivery"]["part_id"])
    quality_run, *_ = validate_bundle(part.bundles[0].payload)
    assert quality_run["overall_verdict"] == ("FAIL" if case_type == "all_rejected" else "PASS")
    assert quality_run["dataflow_run_id"] == final["dataflow_run_id"]
    assert inline_runner.inspect_batch(root, state_id, "batch-1")["final"] == final
    assert _submit(case)["disposition"] == "ALREADY_FINAL"


@pytest.mark.parametrize("bad_branch", ["main", "quarantine"])
def test_inline_quarantine_validates_both_schemas_before_first_writer(paired_case, probe, bad_branch):
    case = paired_case()
    _, _, _, _, main, quarantine, _ = case
    target = main if bad_branch == "main" else quarantine
    pl.DataFrame({"id": [99]}).write_delta(target, mode="overwrite", delta_write_options={"schema_mode": "overwrite"})
    before = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    result = _submit(case)
    assert result["final"]["reason"] == "INLINE_FIXED_SCHEMA_MISMATCH"
    assert _effects(result["final"]) == ("NOT_INVOKED", "NOT_INVOKED")
    assert _writer_calls(probe) == []
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == before


@pytest.mark.parametrize("source_empty", [True, False])
def test_inline_quarantine_keeps_empty_source_and_transform_distinct(paired_case, probe, source_empty):
    case = paired_case(best_effort=True)
    _, _, metadata, _, main, quarantine, sink = case
    document = json.loads(metadata.read_text())
    flow = document["dataflows"][0]
    if source_empty:
        source = metadata.parent / "source" / "orders"
        pl.DataFrame(schema={"id": pl.Int64, "amount": pl.Int64}).write_delta(source, mode="overwrite")
        flow["source"]["configure"]["read_options"]["version"] = DeltaTable(source).version()
    else:
        flow["transform"] = {"filter_expression": "1 = 0"}
    metadata.write_text(json.dumps(document), encoding="utf-8")
    before = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    reply = _submit(case)
    final = reply["final"]
    assert _effects(final) == ("NOT_INVOKED", "NOT_INVOKED")
    assert not any(branch["empty_skip"] for branch in final["branches"].values())
    if source_empty:
        assert final["status"] == "skipped" and final["quality_run_id"] is None
        assert reply["delivery"]["status"] == "NO_RESULT"
        assert not list(sink.root.iterdir())
    else:
        assert final["status"] == "failed" and final["reason"] == "INLINE_EMPTY_CANDIDATE"
        assert final["action_outcome"] == "BLOCKED"
        assert reply["delivery"]["status"] == "CONFIRMED"
    assert _writer_calls(probe) == []
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == before


@pytest.mark.parametrize(("fault", "main_effect", "main_ids"), [
    ("main_pre_entry_error", "NOT_INVOKED", [90]),
    ("main_post_commit_error", "INVOKED_UNKNOWN", [1, 3, 90]),
])
def test_inline_quarantine_main_fault_preserves_both_branch_effects(paired_case, probe, monkeypatch, fault, main_effect, main_ids):
    case = paired_case(best_effort=True)
    root, state_id, _, _, main, quarantine, sink = case
    monkeypatch.setenv("C2_PAIR_FAULT", fault)
    reply = _submit(case)
    assert reply == {"disposition": "RECONCILE_REQUIRED"}
    assert inline_runner.retry_result(root, state_id, "batch-1") == reply
    inspection = inline_runner.inspect_batch(root, state_id, "batch-1")
    assert _effects(inspection) == ("ACKNOWLEDGED", main_effect)
    assert set(pl.read_delta(quarantine)["__dataflow_run_id"]) == {inspection["dataflow_run_id"]}
    assert _row_ids(quarantine) == [2, 2]
    assert _row_ids(main) == main_ids
    versions = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    assert _submit(case) == _submit(case, "another") == reply
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == versions
    assert not list(sink.root.iterdir())
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    for destination, other in ((main, quarantine), (quarantine, main)):
        with pytest.raises(OSError, match="already assigned"):
            inline_runner.provision(root.with_name("competing"), destination, "orders-flow",
                                    fresh_targets=True, quarantine_target=other)
        with pytest.raises(OSError, match="already assigned"):
            inline_runner.provision(root.with_name("competing-single"), destination, "orders-flow", fresh_targets=True)
    third = root.parent / "another" / "orders"
    pl.read_delta(main).head(0).write_delta(third)
    with pytest.raises(OSError, match="already assigned"):
        inline_runner.provision(root.with_name("overlapping"), third, "orders-flow", fresh_targets=True,
                                quarantine_target=quarantine)
    assert not (third / ".datacoolie-inline-owner.json").exists()


def test_inline_quarantine_failure_before_commit_never_calls_main(paired_case, probe, monkeypatch):
    case = paired_case()
    root, state_id, _, _, main, quarantine, _ = case
    before = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    monkeypatch.setenv("C2_PAIR_FAULT", "quarantine_pre_commit_error")
    assert _submit(case) == {"disposition": "RECONCILE_REQUIRED"}
    assert _effects(inline_runner.inspect_batch(root, state_id, "batch-1")) == ("INVOKED_UNKNOWN", "NOT_INVOKED")
    assert _writer_calls(probe) == ["quarantine"]
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == before


@pytest.mark.parametrize(("phase", "effects", "calls"), [
    ("quarantine_post_commit", ("INVOKED_UNKNOWN", "NOT_INVOKED"), ["quarantine"]),
    ("before_final", ("ACKNOWLEDGED", "ACKNOWLEDGED"), ["quarantine", "destination"]),
])
def test_inline_quarantine_kill_prevents_duplicate_writes(paired_case, probe, monkeypatch, phase, effects, calls):
    case = paired_case(best_effort=True)
    root, state_id, _, _, main, quarantine, sink = case
    monkeypatch.setenv("C2_PAIR_FAULT", phase)
    with ThreadPoolExecutor(max_workers=1) as executor:
        submitted = executor.submit(_submit, case)
        pid = _wait_marker(probe, "pair-fault", submitted)
        try:
            assert _effects(inline_runner.inspect_batch(root, state_id, "batch-1")) == effects
            assert _submit(case, "concurrent") == {"disposition": "BUSY"}
            for target in (main, quarantine):
                with pytest.raises(BlockingIOError):
                    with claims.target_leases((target,)):
                        pytest.fail("the worker lost a target lease")
        finally:
            os.kill(pid, signal.SIGKILL)
        reply = submitted.result(timeout=15)
    assert reply == {"disposition": "RECONCILE_REQUIRED"}
    versions = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    assert _submit(case) == _submit(case, "another") == reply
    assert inline_runner.retry_result(root, state_id, "batch-1") == reply
    assert _effects(inline_runner.inspect_batch(root, state_id, "batch-1")) == effects
    assert _writer_calls(probe) == calls
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == versions
    assert _row_ids(quarantine) == [2, 2]
    assert _row_ids(main) == ([90] if phase == "quarantine_post_commit" else [1, 3, 90])
    assert not list(sink.root.iterdir())


def test_inline_quarantine_jsonl_retry_after_valid_pair_final(paired_case, probe, monkeypatch):
    case = paired_case(best_effort=True)
    root, state_id, _, _, main, quarantine, sink = case
    monkeypatch.setenv("C2_DELIVERY_FAULT", "after_manifest")
    with ThreadPoolExecutor(max_workers=1) as executor:
        submitted = executor.submit(_submit, case)
        pid = _wait_marker(probe, "delivery-fault", submitted)
        try:
            assert (_batch(root) / "final.json").exists()
            part_path, = (sink.root / "manifests").glob("*.json")
            manifest = part_path.read_bytes()
        finally:
            os.kill(pid, signal.SIGKILL)
        reply = submitted.result(timeout=15)
    assert reply["disposition"] == "FINAL"
    assert _effects(reply["final"]) == ("ACKNOWLEDGED", "ACKNOWLEDGED")
    assert reply["delivery"]["status"] == "UNKNOWN"
    before = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    retried = inline_runner.retry_result(root, state_id, "batch-1")
    assert retried["delivery"]["status"] == "CONFIRMED"
    assert retried["delivery"]["part_id"] == part_path.stem
    assert part_path.read_bytes() == manifest
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == before
    assert _writer_calls(probe) == ["quarantine", "destination"]
    assert len((probe / "source-calls").read_text().splitlines()) == 1


def test_inline_quarantine_child_keeps_both_leases_after_supervisor_dies(paired_case, probe, monkeypatch):
    case = paired_case()
    root, state_id, metadata, stage, main, quarantine, _ = case
    monkeypatch.setenv("C2_PAIR_FAULT", "quarantine_post_commit")
    command = [*RUNNER, "submit", str(root), state_id, "batch-1", str(metadata), str(stage), "--timeout", "40"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as supervisor:
        worker = _wait_for(probe / "pair-fault", supervisor)
        try:
            supervisor.kill()
            supervisor.wait(timeout=5)
            assert _submit(case, "other-batch") == {"disposition": "BUSY"}
            for target in (main, quarantine):
                with pytest.raises(BlockingIOError):
                    with claims.target_leases((target,)):
                        pytest.fail("the worker lost a target lease")
        finally:
            os.kill(worker, signal.SIGKILL)
    deadline = time.monotonic() + 5
    while (reply := _submit(case))["disposition"] == "BUSY" and time.monotonic() < deadline:
        time.sleep(0.05)
    assert reply == {"disposition": "RECONCILE_REQUIRED"}
    assert _effects(inline_runner.inspect_batch(root, state_id, "batch-1")) == ("INVOKED_UNKNOWN", "NOT_INVOKED")
    assert _writer_calls(probe) == ["quarantine"]


def test_inline_quarantine_override_does_not_fall_back_after_mismatch(paired_case, probe):
    case = paired_case(default=True)
    _, _, metadata, _, main, quarantine, _ = case
    document = json.loads(metadata.read_text())
    document["dataflows"][0]["quality"]["quarantine"] = {"connection_name": "quarantine", "table": "elsewhere"}
    metadata.write_text(json.dumps(document), encoding="utf-8")
    before = (DeltaTable(main).version(), DeltaTable(quarantine).version())
    assert _submit(case) == {"disposition": "RECONCILE_REQUIRED"}
    assert not (probe / "source-calls").exists()
    assert (DeltaTable(main).version(), DeltaTable(quarantine).version()) == before


def test_inline_quarantine_legacy_markerless_history_is_not_fresh(writer_case, probe):
    root, state_id, metadata, stage, main, old_rows = writer_case
    first = inline_runner.submit(root, state_id, "batch-1", metadata, stage)
    assert first["disposition"] == "FINAL"
    deployment_path = root / "deployment.json"
    legacy = claims.read_record(deployment_path)
    legacy.pop("owner_markers")
    deployment_path.write_text(json.dumps(legacy), encoding="utf-8")
    (main / ".datacoolie-inline-owner.json").unlink()
    assert inline_runner.inspect_batch(root, state_id, "batch-1")["final"] == first["final"]
    assert inline_runner.submit(root, state_id, "batch-1", metadata, stage)["disposition"] == "ALREADY_FINAL"
    (_batch(root) / "final.json").unlink()
    quarantine = root.parent / "quarantine" / "orders"
    old_rows.head(0).write_delta(quarantine)
    with pytest.raises(ValueError, match="confirmed fresh target ownership"):
        inline_runner.provision(root.with_name("new"), main, "orders-flow", quarantine_target=quarantine)
    assert inline_runner.submit(root, state_id, "batch-2", metadata, stage) == {"disposition": "RECONCILE_REQUIRED"}
    assert len((probe / "source-calls").read_text().splitlines()) == 1
