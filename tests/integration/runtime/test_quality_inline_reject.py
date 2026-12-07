"""Native C2 routing and delivery-only recovery of its finalized terminal part."""

from __future__ import annotations

import json
import os
import signal
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import polars as pl
import pytest
from deltalake import DeltaTable
from tests.integration.runtime.test_quality_inline_writer import _batch, probe as probe, writer_case as writer_case

from datacoolie.core.models.connection import Connection
from datacoolie.engines._polars.transforms import add_system_columns
from datacoolie.orchestration import inline_runner
from datacoolie.orchestration.execution import _inline_claims as claims
from datacoolie.quality.results import validate_bundle
from datacoolie.quality.results.jsonl import JsonlResultSink


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]


def _routing_case(case, *, tolerate=True, monitoring=False, all_rejected=False, mode="best_effort"):
    _, _, metadata, _, target, _ = case
    root = metadata.parent
    source = root / "source" / "orders"
    ids, amounts = ([2, 2, 2, 2], [-1] * 4) if all_rejected else ([1, 2, 2, 3], [10, -1, -1, 20])
    pl.DataFrame({"id": ids, "amount": amounts}).write_delta(
        source, mode="overwrite", delta_write_options={"schema_mode": "overwrite"},
    )
    old = add_system_columns(pl.LazyFrame({"id": [90], "amount": [900]}), "original", "original").collect()
    old.write_delta(target, mode="overwrite", delta_write_options={"schema_mode": "overwrite"})
    document = json.loads(metadata.read_text())
    flow = document["dataflows"][0]
    flow["source"]["configure"]["read_options"]["version"] = DeltaTable(source).version()
    profile = document["quality_profiles"][0]
    profile["checks"] = [
        {"name": "count", "type": "row_count", "min": 4},
        {"name": "normal_amount", "type": "range", "column": "amount", "min": 0, "max": 10},
        {"name": "exception_id", "type": "accepted_values", "column": "id", "values": [3]},
        {"name": "exception_amount", "type": "range", "column": "amount", "min": 0},
        {"name": "allowed_id", "type": "accepted_values", "column": "id", "values": [1, 3]},
    ]
    if monitoring:
        profile["checks"].append({"name": "optional", "type": "not_null", "column": "missing", "monitoring_only": True})
    policy = document["quality_policies"][0]
    policy["actions"]["inline"]["action"] = "reject_rows"
    policy["row_groups"] = [
        {"name": "amounts", "composition": {"any": ["normal_amount", {"all": ["exception_id", "exception_amount"]}]}},
        {"name": "ids", "composition": {"all": ["allowed_id"]}},
    ]
    if tolerate:
        for group in policy["row_groups"]:
            group["acceptance"] = {"max_invalid_row_rate": 0.5}
    if mode == "best_effort":
        policy["publication"] = {"mode": mode, "format": "jsonl", "destination_ref": "reports"}
    metadata.write_text(json.dumps(document), encoding="utf-8")
    result = root / "results"
    result.mkdir()
    recovery = root / "recovery"
    recovery.mkdir()
    connection = Connection(name="reports", connection_type="file", format="jsonl", configure={"base_path": str(result)})
    return JsonlResultSink(connection, recovery)


def _submit(case, sink, *, timeout=35):
    root, state_id, metadata, stage, *_ = case
    return inline_runner.submit(root, state_id, "batch-1", metadata, stage, recovery_root=sink.recovery_root,
                                timeout=timeout)


def _assert_written(target, probe, final, *, verdict):
    assert (final["verdict"], final["action_outcome"], final["writer_effect"]) == (verdict, "ALLOWED", "ACKNOWLEDGED")
    assert final["row_counts"] == {"candidate_rows": 4, "accepted_rows": 2, "rejected_rows": 2, "discarded_rows": 2}
    rows = pl.read_delta(target)
    assert sorted(rows.select("id", "amount").iter_rows()) == [(1, 10), (3, 20), (90, 900)]
    appended = rows.filter(pl.col("__dataflow_run_id") == final["dataflow_run_id"])
    actual = Counter(tuple(sorted(row.items())) for row in json.loads(appended.write_json()))
    expected = Counter(tuple(sorted(row.items())) for row in json.loads((probe / "candidate.json").read_text()))
    assert actual == expected
    assert rows.columns == ["id", "amount", "__created_at", "__updated_at", "__updated_by", "__dataflow_run_id"]
    assert len((probe / "source-calls").read_text().splitlines()) == 1


@pytest.mark.parametrize(("tolerate", "expected"), [(True, "PASS"), (False, "FAIL")])
def test_inline_reject_rows_routes_final_masks_including_tolerated_pass(writer_case, probe, tolerate, expected):
    root, _, _, _, target, _ = writer_case
    sink = _routing_case(writer_case, tolerate=tolerate, monitoring=True)
    reply = _submit(writer_case, sink)
    assert reply["disposition"] == "FINAL"
    assert reply["delivery"]["status"] == "CONFIRMED"
    final = reply["final"]
    _assert_written(target, probe, final, verdict=expected)
    part = sink.read(reply["delivery"]["part_id"])
    run, *children = validate_bundle(part.bundles[0].payload)
    assert run["overall_verdict"] == expected
    assert run["evaluation_status"] == "PARTIAL"
    assert run["quality_run_id"] == final["quality_run_id"]
    assert {row["invalid_rows"] for row in children if row.get("group_kind") == "row_acceptance"} == {2}
    assert not (root.parent / "watermarks").exists()


@pytest.mark.parametrize("schema_mismatch", [False, True])
def test_inline_reject_rows_all_rejected_requires_qualified_noop(writer_case, probe, schema_mismatch):
    root, _, _, _, target, _ = writer_case
    sink = _routing_case(writer_case, all_rejected=True, mode="off")
    if schema_mismatch:
        pl.DataFrame({"id": [90]}).write_delta(
            target, mode="overwrite", delta_write_options={"schema_mode": "overwrite"},
        )
    before = DeltaTable(target).version()
    final = _submit(writer_case, sink)["final"]
    assert final["writer_effect"] == "NOT_INVOKED"
    assert final["status"] == ("failed" if schema_mismatch else "skipped")
    assert final["reason"] == ("INLINE_FIXED_SCHEMA_MISMATCH" if schema_mismatch else "INLINE_ALL_REJECTED")
    assert final["row_counts"] == {
        "candidate_rows": 4, "accepted_rows": 0, "rejected_rows": 4, "discarded_rows": 0 if schema_mismatch else 4,
    }
    assert DeltaTable(target).version() == before
    assert not (_batch(root) / "invoked.json").exists()
    assert not (probe / "candidate.json").exists()
    assert list(sink.root.iterdir()) == list(sink.recovery_root.iterdir()) == []


@pytest.mark.parametrize(("veto", "reason"), [
    ("aggregate", "INLINE_ROUTING_AGGREGATE"), ("structural", "INLINE_ROUTING_CHECKS"),
    ("transform_empty", "INLINE_EMPTY_CANDIDATE"), ("source_empty", None),
])
def test_inline_reject_rows_unqualified_candidates_never_enter_writer(writer_case, probe, veto, reason):
    root, _, metadata, _, target, _ = writer_case
    sink = _routing_case(writer_case, mode="off")
    document = json.loads(metadata.read_text())
    flow = document["dataflows"][0]
    checks = document["quality_profiles"][0]["checks"]
    if veto == "aggregate":
        checks[0]["min"] = 5
    elif veto == "structural":
        checks.append({"name": "required", "type": "required_column", "column": "missing"})
        document["quality_policies"][0]["aggregate"]["composition"] = {"any": ["count", "required"]}
    elif veto == "transform_empty":
        flow["transform"] = {"filter_expression": "1 = 0"}
    else:
        flow["source"]["configure"]["read_options"]["version"] = 2
    metadata.write_text(json.dumps(document), encoding="utf-8")
    before = DeltaTable(target).version()
    final = _submit(writer_case, sink)["final"]
    assert final["writer_effect"] == "NOT_INVOKED"
    if veto == "source_empty":
        assert final["status"] == "skipped" and final["quality_run_id"] is None
    else:
        assert final["status"] == "failed" and final["action_outcome"] == "BLOCKED"
        assert final["reason"] == reason
        assert final["row_counts"]["discarded_rows"] == 0
    assert DeltaTable(target).version() == before
    assert not (_batch(root) / "invoked.json").exists()
    assert not (probe / "candidate.json").exists()


@pytest.mark.parametrize("all_accepted", [False, True])
def test_inline_reject_rows_uses_every_required_group_and_preserves_kept_copies(writer_case, probe, all_accepted):
    _, _, metadata, _, target, _ = writer_case
    sink = _routing_case(writer_case, mode="off")
    ids, amounts = ([1, 1, 3, 3], [10, 10, 20, 20]) if all_accepted else ([1, 2, 2, 3, 4], [10, -1, -1, 20, 5])
    source = metadata.parent / "source" / "orders"
    pl.DataFrame({"id": ids, "amount": amounts}).write_delta(source, mode="overwrite")
    document = json.loads(metadata.read_text())
    document["dataflows"][0]["source"]["configure"]["read_options"]["version"] = DeltaTable(source).version()
    document["quality_policies"][0]["row_groups"][1]["acceptance"] = {"max_invalid_rows": 3}
    metadata.write_text(json.dumps(document), encoding="utf-8")
    final = _submit(writer_case, sink)["final"]
    kept = [(1, 10), (1, 10), (3, 20), (3, 20)] if all_accepted else [(1, 10), (3, 20)]
    rows = pl.read_delta(target).filter(pl.col("__dataflow_run_id") == final["dataflow_run_id"])
    assert sorted(rows.select("id", "amount").iter_rows()) == kept
    assert final["row_counts"] == {
        "candidate_rows": len(ids), "accepted_rows": len(kept),
        "rejected_rows": len(ids) - len(kept), "discarded_rows": len(ids) - len(kept),
    }
    assert final["verdict"] == "PASS"


def test_inline_reject_rows_prepare_failure_preserves_business_final(writer_case, probe, monkeypatch):
    root, state_id, _, _, target, _ = writer_case
    sink = _routing_case(writer_case)
    monkeypatch.setenv("C2_DELIVERY_FAULT", "prepare_error")
    reply = _submit(writer_case, sink)
    assert reply["disposition"] == "FINAL"
    assert reply["delivery"]["status"] == "FAILED"
    assert reply["delivery"]["receipt"]["error_code"] == "PART_STATE_WRITE"
    _assert_written(target, probe, reply["final"], verdict="PASS")
    assert inline_runner.retry_result(root, state_id, "batch-1")["delivery"]["status"] == "NOT_RETRYABLE"
    assert _submit(writer_case, sink)["disposition"] == "ALREADY_FINAL"


def test_inline_reject_rows_corrupt_envelope_keeps_final_and_never_reopens_source(writer_case, probe):
    root, state_id, _, _, target, _ = writer_case
    sink = _routing_case(writer_case)
    submitted = _submit(writer_case, sink)
    assert submitted["delivery"]["status"] == "CONFIRMED"
    part_id = submitted["delivery"]["part_id"]
    (sink.recovery_root / f"{part_id}.managed").write_bytes(b"damaged")
    before = DeltaTable(target).version()
    assert inline_runner.retry_result(root, state_id, "batch-1") == {
        "disposition": "DELIVERY", "delivery": {
            "status": "UNKNOWN", "part_id": part_id, "error_code": "INLINE_PART_UNAVAILABLE",
        },
    }
    assert _submit(writer_case, sink)["final"] == submitted["final"]
    assert DeltaTable(target).version() == before
    assert len((probe / "source-calls").read_text().splitlines()) == 1


def test_inline_reject_rows_overlapping_recovery_is_refused_before_source(writer_case, probe):
    root, state_id, metadata, stage, target, _ = writer_case
    sink = _routing_case(writer_case)
    before = DeltaTable(target).version()
    reply = inline_runner.submit(root, state_id, "batch-1", metadata, stage, recovery_root=stage)
    assert reply == {"disposition": "RECONCILE_REQUIRED"}
    assert not (probe / "source-calls").exists()
    assert not list(sink.root.iterdir())
    assert DeltaTable(target).version() == before


def _wait_fault(probe, submitted):
    deadline = time.monotonic() + 25
    marker = probe / "delivery-fault"
    while time.monotonic() < deadline:
        if marker.exists() and (value := marker.read_text()):
            return int(value)
        assert not submitted.done(), submitted.result()
        time.sleep(0.05)
    pytest.fail("Inline worker did not reach the delivery fault point")


@pytest.mark.parametrize(("phase", "timeout"), [("after_manifest", 35), ("after_prepare", 35), ("after_manifest", 10)],
                         ids=["kill-after-manifest", "kill-before-final", "timeout-after-manifest"])
def test_inline_reject_rows_kill_at_delivery_and_retry_across_utc(writer_case, probe, monkeypatch, phase, timeout):
    root, state_id, _, _, target, _ = writer_case
    sink = _routing_case(writer_case)
    started = datetime(2026, 12, 7, 23, 59, 59, tzinfo=timezone.utc)
    retry_at = datetime(2026, 12, 8, 0, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(inline_runner, "utc_now", lambda: started)
    monkeypatch.setenv("C2_DELIVERY_FAULT", phase)
    with ThreadPoolExecutor(max_workers=1) as executor:
        submitted = executor.submit(_submit, writer_case, sink, timeout=timeout)
        pid = _wait_fault(probe, submitted)
        try:
            batch = _batch(root)
            claim = claims.read_record(batch / "claim.json")
            part_id = claim["invocation_id"]
            assert (batch / "acknowledged.json").is_file()
            assert not (batch / "receipt.json").exists()
            assert not (batch / "confirmed.json").exists()
            assert sink.recovery_part_ids() == ()
            with pytest.raises(FileNotFoundError):
                sink.retry(part_id)
            visible = (sink.root / "manifests" / f"{part_id}.json").exists()
            assert visible is (phase == "after_manifest")
            assert (batch / "final.json").exists() is visible
            before_delta = DeltaTable(target).version()
            before_state = {p.relative_to(sink.recovery_root): p.read_bytes()
                            for p in sink.recovery_root.iterdir() if p.suffix == ".managed"}
            before_files = {p.relative_to(sink.root): p.read_bytes() for p in sink.root.rglob("*") if p.is_file()}
        finally:
            if timeout == 35:
                os.kill(pid, signal.SIGKILL)
        reply = submitted.result(timeout=15)

    original_init = JsonlResultSink.__init__

    def use_retry_clock(self, *args, **kwargs):
        original_init(self, *args, **{**kwargs, "clock": lambda: retry_at})

    monkeypatch.setattr(JsonlResultSink, "__init__", use_retry_clock)
    retry = inline_runner.retry_result(root, state_id, "batch-1")
    if phase == "after_manifest":
        assert reply["disposition"] == "FINAL"
        assert reply["child_exit_code"] == -signal.SIGKILL
        assert reply["delivery"] == {"status": "UNKNOWN", "part_id": part_id}
        assert _submit(writer_case, sink)["disposition"] == "ALREADY_FINAL"
        assert retry["delivery"]["status"] == "CONFIRMED"
        assert retry["delivery"]["part_id"] == part_id
        assert retry["delivery"]["receipt"]["acknowledged_at"].startswith("2026-12-08")
        assert _submit(writer_case, sink)["delivery"] == retry["delivery"]
        assert all("__run_date=2026-12-07" in str(path) for path in before_files if path.parts[0] != "manifests")
        assert sink.read(part_id).bundles[0].payload_digest == retry["delivery"]["receipt"]["payload_digest"]
        _assert_written(target, probe, reply["final"], verdict="PASS")
    else:
        assert reply == retry == _submit(writer_case, sink) == {"disposition": "RECONCILE_REQUIRED"}
        assert not before_files
    assert before_state == {p.relative_to(sink.recovery_root): p.read_bytes()
                            for p in sink.recovery_root.iterdir() if p.suffix == ".managed"}
    assert before_files == {p.relative_to(sink.root): p.read_bytes() for p in sink.root.rglob("*") if p.is_file()}
    assert DeltaTable(target).version() == before_delta
    assert len((probe / "source-calls").read_text().splitlines()) == 1
