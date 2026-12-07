import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier

import pytest

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.core.models.connection import Connection
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.quality._semantics import RowCensus, evaluate_policy, row_check_fact
from datacoolie.quality.results import ResultContext, build_bundle, freeze_evidence, project_reporting_rows
from datacoolie.platforms import local_durable_io
from datacoolie.quality.results import jsonl


START = datetime(2026, 12, 6, 23, 59, 59, tzinfo=timezone.utc)
RETRY = datetime(2026, 12, 7, 0, 0, 1, tzinfo=timezone.utc)
linux = pytest.mark.skipif(sys.platform != "linux", reason="requires the native Linux sink")


def _connection(root, **configure):
    return Connection(name="results", connection_type="file", format="jsonl",
                      configure={"base_path": str(root), **configure})


def _sink(tmp_path, **configure):
    return jsonl.JsonlResultSink(_connection(tmp_path / "results", **configure), tmp_path / "recovery")


def _bundle(run_id, job="job", table="orders", *, detail=True, invalid=0):
    context = ResultContext(
        quality_run_id=run_id, mode="inline", evaluated_at=START,
        target={"connection_name": "silver", "table": table},
        evaluation_scope={"kind": "transformed_candidate"}, dataflow_id=f"load-{table}",
        dataflow_run_id=f"{job}-{table}", job_id=job, attempt_number=1,
        error_code=None if detail else "TARGET_UNAVAILABLE",
    )
    if not detail:
        return build_bundle(freeze_evidence(context, None), stage="terminal", action_outcome="BLOCKED")
    profile = QualityProfile(name="p", checks=[{"type": "not_null", "name": "id", "column": "id"}])
    policy = QualityPolicy(
        name="q", actions={"inline": {"action": "block"}},
        row_groups=[{"name": "required", "composition": {"all": ["id"]}, "acceptance": {"max_invalid_rows": 0}}],
    )
    check = row_check_fact(profile.checks[0], 2, invalid)
    facts = evaluate_policy(profile, policy, {"id": check}, 2, {"required": RowCensus.determined(2, invalid)})
    evidence = freeze_evidence(context, facts, profile=profile, policy=policy)
    return build_bundle(evidence, stage="terminal", action_outcome="BLOCKED" if invalid else "ALLOWED")


@linux
def test_two_concurrent_jobs_each_publish_two_targets(tmp_path):
    sink = _sink(tmp_path)
    barrier = Barrier(2)

    def write_job(job):
        bundles = tuple(_bundle(f"{job}-{table}", job, table) for table in ("orders", "customers"))
        barrier.wait(timeout=10)
        return sink.publish(bundles, START), bundles

    with ThreadPoolExecutor(max_workers=2) as pool:
        output = list(pool.map(write_job, ("A", "B")))

    assert len(list((sink.root / "manifests").glob("*.json"))) == 2
    for name in ("runs", "groups", "checks"):
        files = list((sink.root / name / "__run_date=2026-12-06").glob("*.jsonl"))
        assert len(files) == 2
        assert all(len(path.read_bytes().splitlines()) == 2 for path in files)
    assert len({delivery.part_id for delivery, _ in output}) == 2
    for delivery, bundles in output:
        result = sink.read(delivery.part_id)
        assert result.bundles == bundles
        assert {receipt["status"] for receipt in delivery.receipts} == {"CONFIRMED"}
        assert len({receipt["manifest_digest"] for receipt in delivery.receipts}) == 1
        assert [receipt["payload_digest"] for receipt in delivery.receipts] == [b.payload_digest for b in bundles]
        assert len({project_reporting_rows(bundle).run["job_id"] for bundle in result.bundles}) == 1


@linux
def test_dataset_failure_hides_the_part_until_exact_retry(tmp_path, monkeypatch):
    sink = _sink(tmp_path)
    bundle = _bundle("write-error")
    put = jsonl.put_immutable

    def fail_checks(path, contents):
        if "checks" in path.parts:
            raise OSError("injected write failure")
        put(path, contents)

    with monkeypatch.context() as patch:
        patch.setattr(jsonl, "put_immutable", fail_checks)
        failed = sink.publish((bundle,), START)
        assert failed.receipts[0]["status"] == "FAILED"
        assert failed.receipts[0]["error_code"] == "PART_DATASET_WRITE"
        assert list((sink.root / "runs").rglob("*.jsonl"))
        with pytest.raises(FileNotFoundError):
            sink.read(failed.part_id)
    assert sink.recovery_part_ids() == (failed.part_id,)
    confirmed = sink.retry(failed.part_id)
    assert confirmed.receipts[0]["status"] == "CONFIRMED"
    assert sink.read(failed.part_id).bundles == (bundle,)


@linux
def test_lost_ack_process_exit_recovers_frozen_part_across_utc_day(tmp_path):
    probe = """
import os
import runpy
import sys
from pathlib import Path

test = runpy.run_path(sys.argv[1])
jsonl = test["jsonl"]
sink = test["_sink"](Path(sys.argv[2]))
put = jsonl.put_immutable

def publish_and_exit(path, content):
    put(path, content)
    if path.parent.name == "manifests":
        os._exit(77)

jsonl.put_immutable = publish_and_exit
sink.publish((test["_bundle"]("lost-ack"),), test["START"])
"""
    result = subprocess.run(
        [sys.executable, "-c", probe, __file__, str(tmp_path)], capture_output=True, timeout=25, check=False,
    )
    assert result.returncode == 77, result.stderr.decode()
    restarted = jsonl.JsonlResultSink(
        _connection(tmp_path / "other-results", partition_by_date=False),
        tmp_path / "recovery", clock=lambda: RETRY,
    )
    part_id, = restarted.recovery_part_ids()
    receipt, = restarted.retry(part_id).receipts
    original_sink = _sink(tmp_path)
    recovered = original_sink.read(part_id)
    assert receipt["status"] == "CONFIRMED"
    assert receipt["acknowledged_at"] == "2026-12-07T00:00:01Z"
    assert receipt["payload_digest"] == _bundle("lost-ack").payload_digest
    assert recovered.partition_date == "2026-12-06"
    assert all("__run_date=2026-12-06" in relative for relative, _ in recovered.files())
    assert len(list(original_sink.root.rglob("*.jsonl"))) == 3
    assert not restarted.root.exists()


@linux
def test_visible_manifest_with_failed_sync_needs_retry(tmp_path, monkeypatch):
    sink = _sink(tmp_path)
    real_sync = local_durable_io.sync_directory

    def fail_after_link(path):
        if path.name == "manifests" and list(path.glob("*.json")):
            raise OSError("injected directory sync failure")
        real_sync(path)

    with monkeypatch.context() as patch:
        patch.setattr(local_durable_io, "sync_directory", fail_after_link)
        unknown = sink.publish((_bundle("manifest-unsynced"),), START)
        assert unknown.receipts[0]["status"] == "UNKNOWN"
        assert sink.read(unknown.part_id).bundles
        assert sink.retry(unknown.part_id).receipts[0]["status"] == "UNKNOWN"
    assert sink.retry(unknown.part_id).receipts[0]["status"] == "CONFIRMED"


@linux
def test_retry_rechecks_newly_visible_ancestors_above_configured_root(tmp_path, monkeypatch):
    sink = _sink(tmp_path / "new-parent" / "child")
    sync = local_durable_io.sync_directory

    def fail_ancestor(path):
        if path == tmp_path and list((sink.root / "manifests").glob("*.json")):
            raise OSError("injected ancestor sync failure")
        sync(path)

    with monkeypatch.context() as patch:
        patch.setattr(local_durable_io, "sync_directory", fail_ancestor)
        outcome = sink.publish((_bundle("ancestor"),), START)
        assert outcome.receipts[0]["status"] == "UNKNOWN"
        assert sink.retry(outcome.part_id).receipts[0]["status"] == "UNKNOWN"
    assert sink.retry(outcome.part_id).receipts[0]["status"] == "CONFIRMED"


@linux
def test_committed_part_with_corrupt_data_remains_unconfirmed_on_retry(tmp_path):
    sink = _sink(tmp_path)
    delivered = sink.publish((_bundle("corrupt"),), START)
    path = next((sink.root / "checks").rglob("*.jsonl"))
    path.write_bytes(b"corrupt\n")
    with pytest.raises(ConfigurationError):
        sink.read(delivered.part_id)
    receipt, = sink.retry(delivered.part_id).receipts
    assert receipt["status"] == "UNKNOWN"
    assert receipt["error_code"] == "PART_READBACK"
    assert path.read_bytes() == b"corrupt\n"


@linux
@pytest.mark.parametrize("different", [False, True])
def test_racing_same_part_with_independent_recovery_roots(tmp_path, monkeypatch, different):
    primary = _sink(tmp_path)
    other = jsonl.JsonlResultSink(_connection(primary.root), tmp_path / "other-recovery")
    part_id = "a" * 32
    barrier = Barrier(2)
    put = jsonl.put_immutable

    def synchronize_manifest(path, contents):
        if path.parent.name == "manifests":
            barrier.wait(timeout=10)
        put(path, contents)

    monkeypatch.setattr(jsonl, "put_immutable", synchronize_manifest)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(sink.publish, (_bundle("same-id", invalid=invalid),), START, part_id=part_id)
            for sink, invalid in ((primary, 0), (other, int(different)))
        ]
        receipts = [future.result().receipts[0] for future in futures]
    assert sorted(receipt["status"] for receipt in receipts) == (
        ["CONFIRMED", "FAILED"] if different else ["CONFIRMED", "CONFIRMED"]
    )
    committed = primary.read(part_id).bundles[0]
    assert all(receipt["payload_digest"] == committed.payload_digest
               for receipt in receipts if receipt["status"] == "CONFIRMED")
    assert len(list((primary.root / "manifests").glob("*.json"))) == 1


@linux
def test_partition_off_empty_details(tmp_path):
    sink = _sink(tmp_path, partition_by_date=False)
    bundle = _bundle("no-details", detail=False)
    result = sink.publish((bundle,), START)
    part = sink.read(result.part_id)
    assert part.partition_date is None
    assert len(list((sink.root / "runs").glob("*.jsonl"))) == 1
    assert not (sink.root / "groups").exists()
    assert json.loads(part.manifest)["files"]["groups"] == {"path": None, "size": 0, "count": 0, "digest": None}
    assert part.bundles == (bundle,)


@linux
def test_publishers_expose_whole_publication_digest_across_parts(tmp_path):
    sink = _sink(tmp_path)
    outputs = [sink.publish((_bundle("repeat", invalid=invalid),), START) for invalid in (0, 0, 1)]
    bundles = [sink.read(output.part_id).bundles[0] for output in outputs]
    assert len({bundle.publication_id for bundle in bundles}) == 1
    assert bundles[0].payload_digest == bundles[1].payload_digest != bundles[2].payload_digest


@linux
def test_recovery_store_failure_prevents_any_sink_write(tmp_path, monkeypatch):
    sink = _sink(tmp_path)

    def fail_state(path, _content):
        assert path.parent == sink.recovery_root
        raise OSError("injected recovery write failure")

    monkeypatch.setattr(jsonl, "put_immutable", fail_state)
    failed = sink.publish((_bundle("state-error"),), START)
    assert failed.receipts[0]["status"] == "FAILED"
    assert failed.receipts[0]["error_code"] == "PART_STATE_WRITE"
    assert sink.recovery_part_ids() == ()
    assert not sink.root.exists()


def test_partition_option_requires_a_boolean(tmp_path):
    with pytest.raises(ConfigurationError) as error:
        _sink(tmp_path, partition_by_date="false")
    assert error.value.details["reason_code"] == "PART_PARTITION_FLAG"


@linux
def test_managed_delivery_requires_verified_final_before_envelope_read(tmp_path, monkeypatch):
    sink = _sink(tmp_path)
    bundle = _bundle("managed")
    part_id = "a" * 32
    reference = sink.prepare_managed(bundle, START, part_id)
    assert isinstance(reference, jsonl.ManagedResultRef)
    assert sink.recovery_part_ids() == ()
    with pytest.raises(FileNotFoundError):
        sink.retry(part_id)

    def unexpected_read(*args):
        pytest.fail("An envelope was read before final authorization")

    with monkeypatch.context() as patch:
        patch.setattr(jsonl, "read_bytes", unexpected_read)
        with pytest.raises(ConfigurationError) as refused:
            sink.deliver_managed(resolve_verified_final=lambda: reference)
        assert refused.value.details["reason_code"] == "PART_FINAL_REQUIRED"

        def refused_final():
            raise OSError("Business final is unavailable")

        with pytest.raises(OSError, match="Business final is unavailable"):
            sink.deliver_managed(resolve_verified_final=refused_final)
    assert not sink.root.exists()
    delivery = sink.deliver_managed(resolve_verified_final=lambda: jsonl.VerifiedManagedResult(reference))
    assert delivery.receipts[0]["status"] == "CONFIRMED"
    assert sink.read(part_id).bundles == (bundle,)


@linux
def test_local_durable_io_distinguishes_conflict_from_invalid_files(tmp_path):
    import os

    file = tmp_path / "regular"
    local_durable_io.put_immutable(file, b"longer")
    local_durable_io.put_immutable(file, b"longer")
    with pytest.raises(local_durable_io.PartConflict):
        local_durable_io.put_immutable(file, b"short")
    with pytest.raises(OSError, match="file size|size bound"):
        local_durable_io.read_bytes(file, 5)
    assert local_durable_io.read_bytes(file, 6) == b"longer"
    with pytest.raises(FileNotFoundError):
        local_durable_io.read_bytes(tmp_path / "absent", 6)

    symbolic = tmp_path / "symlink"
    symbolic.symlink_to(file)
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    for special in (symbolic, fifo):
        with pytest.raises(OSError):
            local_durable_io.put_immutable(special, b"longer")
        with pytest.raises(OSError):
            local_durable_io.read_bytes(special, 6)
