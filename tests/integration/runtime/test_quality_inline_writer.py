"""Native Writer admission and recovery on a caller-owned Linux ext4 mount."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time

import polars as pl
import pytest
from deltalake import DeltaTable
from tests.integration.runtime.test_quality_inline_step1 import _metadata

from datacoolie.engines._polars.transforms import add_system_columns
from datacoolie.engines.contracts.quality import QualityCapability
from datacoolie.orchestration import inline_runner
from datacoolie.orchestration.execution import _inline_claims as claims


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]
RUNNER = [sys.executable, "-m", "datacoolie.orchestration.inline_runner"]


@pytest.mark.parametrize(("paired", "interrupted_at"), [
    (False, "before-intent"), (False, "intent"), (False, "final"),
    (True, "first-marker"), (True, "second-marker"), (True, "final"),
])
def test_provision_resumes_after_process_loss(tmp_path, paired, interrupted_at):
    try:
        claims.ext4_directory(tmp_path)
    except OSError:
        pytest.skip("requires a native Linux ext4 test directory")
    root, main, quarantine = (tmp_path / name for name in ("state", "main", "quarantine"))
    for table in (main, quarantine) if paired else (main,):
        (table / "_delta_log").mkdir(parents=True)
    code = """
import os
import signal
import sys
from pathlib import Path
from datacoolie.orchestration.execution import _inline_claims as claims

root, main, other = map(Path, sys.argv[1:4])
interrupted_at = sys.argv[4]
record = claims.record
owner = ".datacoolie-inline-owner.json"
def interrupt(path, value):
    if interrupted_at == "before-intent" and path.name == "provision-intent.json":
        os.kill(os.getpid(), signal.SIGKILL)
    record(path, value)
    if path == {
        "intent": root / "provision-intent.json",
        "first-marker": main / owner,
        "second-marker": other / owner,
        "final": root / "deployment.json",
    }.get(interrupted_at):
        os.kill(os.getpid(), signal.SIGKILL)

claims.record = interrupt
claims.Deployment.provision(root, main, "table-main", "orders", None, fresh_targets=True,
                           quarantine=claims.target_settings(other, "table-other") if other.exists() else None)
"""
    child = subprocess.run([sys.executable, "-c", code, str(root), str(main), str(quarantine), interrupted_at],
                           capture_output=True, text=True, timeout=20)
    assert child.returncode == -signal.SIGKILL, child.stderr
    kwargs = {"fresh_targets": True}
    if paired:
        kwargs["quarantine"] = claims.target_settings(quarantine, "table-other")
    if interrupted_at == "before-intent":
        with pytest.raises(OSError, match="no provisioning intent"):
            claims.Deployment.provision(root, main, "table-main", "orders", None, **kwargs)
        assert not (main / ".datacoolie-inline-owner.json").exists()
        root = tmp_path / "replacement"
        intended = None
    else:
        intended = claims.read_record(root / "provision-intent.json")["state_id"]
        with pytest.raises(OSError, match="intent changed"):
            claims.Deployment.provision(root, main, "table-main", "different", None, **kwargs)
    state_id = claims.Deployment.provision(root, main, "table-main", "orders", None, **kwargs)
    if intended is not None:
        assert state_id == intended
    deployment = claims.Deployment.open(root, state_id)
    assert len(deployment.targets) == (2 if paired else 1)
    (deployment.batches / "reservation").mkdir()
    with pytest.raises(OSError, match="no longer eligible"):
        claims.Deployment.provision(root, main, "table-main", "orders", None, **kwargs)


def test_provision_rechecks_all_markers_and_syncs_visible_intent(tmp_path, monkeypatch):
    from datacoolie.platforms import local_durable_io

    try:
        claims.ext4_directory(tmp_path)
    except OSError:
        pytest.skip("requires a native Linux ext4 test directory")
    root, main, quarantine = (tmp_path / name for name in ("state", "main", "quarantine"))
    for table in (main, quarantine):
        (table / "_delta_log").mkdir(parents=True)
    arguments = (root, main, "table-main", "orders", None)
    options = {"fresh_targets": True, "quarantine": claims.target_settings(quarantine, "table-other")}
    intent = root / "provision-intent.json"
    sync = local_durable_io.sync_directory

    def fail_after_link(path):
        if path == root and intent.is_file():
            raise OSError("injected fsync failure after linking intent")
        sync(path)

    with monkeypatch.context() as patch:
        patch.setattr(local_durable_io, "sync_directory", fail_after_link)
        with pytest.raises(OSError, match="injected fsync failure"):
            claims.Deployment.provision(*arguments, **options)
    original_id = claims.read_record(intent)["state_id"]
    assert not (main / ".datacoolie-inline-owner.json").exists()
    assert claims.Deployment.provision(*arguments, **options) == original_id

    # A separate pair loses the first marker write, then the second target
    # is acquired by another deployment before retry.
    extra = tmp_path / "extra"
    (extra / "_delta_log").mkdir(parents=True)
    other = tmp_path / "other"
    (other / "_delta_log").mkdir(parents=True)
    arguments = (tmp_path / "other-state", extra, "extra", "orders", None)
    options["quarantine"] = claims.target_settings(other, "other")
    marker = ".datacoolie-inline-owner.json"
    record = claims.record

    def fail_first_marker(path, value):
        if path == extra / marker:
            raise OSError("injected marker failure")
        record(path, value)

    with monkeypatch.context() as patch:
        patch.setattr(claims, "record", fail_first_marker)
        with pytest.raises(OSError, match="injected marker failure"):
            claims.Deployment.provision(*arguments, **options)
    competing_id = claims.Deployment.provision(tmp_path / "competing", other, "other", "orders", None,
                                               fresh_targets=True)
    with pytest.raises(OSError, match="target already assigned"):
        claims.Deployment.provision(*arguments, **options)
    assert not (extra / marker).exists()
    assert claims.read_record(other / marker)["state_id"] == competing_id


@pytest.fixture
def writer_case(tmp_path):
    try:
        claims.ext4_directory(tmp_path)
    except OSError:
        pytest.skip("requires a native Linux ext4 test directory")
    source = tmp_path / "source" / "orders"
    target = tmp_path / "destination" / "orders"
    pl.DataFrame({"id": [3, 3]}).write_delta(source)
    pl.DataFrame({"id": [7]}).write_delta(source, mode="overwrite")
    pl.DataFrame(schema={"id": pl.Int64}).write_delta(source, mode="overwrite")
    old_rows = add_system_columns(pl.LazyFrame({"id": [90]}), "original", "original").collect()
    old_rows.write_delta(target)
    metadata = _metadata(tmp_path)
    stage = tmp_path / "stage"
    stage.mkdir()
    root = tmp_path / "state"
    state_id = inline_runner.provision(root, target, "orders-flow", fresh_targets=True)
    return root, state_id, metadata, stage, target, old_rows


@pytest.fixture
def probe(tmp_path, monkeypatch):
    """Observe the real child at Source and immediately after native commit."""
    module = tmp_path / "instrumentation"
    module.mkdir()
    (module / "sitecustomize.py").write_text(
        """
import os
import sys
import time
from pathlib import Path

if "_worker" in sys.argv:
    import polars as pl
    from datacoolie.engines._polars import delta
    from datacoolie.orchestration import DataCoolieDriver

    probe = Path(os.environ["C2_WRITER_PROBE"])
    original_source = DataCoolieDriver._create_source_reader
    original_sink = pl.LazyFrame.sink_delta

    def source(self, *args, **kwargs):
        root = Path(sys.argv[2])
        key = sys.argv[4]
        assert (root / "batches" / key / "claim.json").is_file()
        assert (root / "batches" / key / "started.json").is_file()
        assert (root / "batches" / key / "input.json").is_file()
        with (probe / "source-calls").open("a", encoding="utf-8") as stream:
            print(os.getpid(), file=stream)
        return original_source(self, *args, **kwargs)

    def sink(self, target, **kwargs):
        from deltalake import DeltaTable
        assert isinstance(target, DeltaTable)
        assert kwargs["mode"] == "append"
        assert kwargs["delta_write_options"]["schema_mode"] is None
        candidate = self.collect()
        (probe / "candidate.json").write_text(candidate.write_json(), encoding="utf-8")
        branch = Path(target.table_uri).parent.name
        with (probe / "writer-calls").open("a", encoding="utf-8") as stream:
            print(branch, file=stream)
        pair_fault = os.environ.get("C2_PAIR_FAULT")
        if pair_fault == "quarantine_pre_commit_error" and branch == "quarantine":
            raise OSError("injected quarantine error before the native commit")
        result = original_sink(self, target, **kwargs)
        if os.environ.get("C2_CPU_LIMIT_AFTER_COMMIT"):
            import math
            import resource
            import signal

            _, hard_limit = resource.getrlimit(resource.RLIMIT_CPU)
            signal.signal(signal.SIGXCPU, signal.SIG_DFL)
            resource.setrlimit(resource.RLIMIT_CPU, (math.ceil(time.process_time()) + 1, hard_limit))
            (probe / "cpu-limit-armed").touch()
            while True:
                pass
        if pair_fault == "main_post_commit_error" and branch == "destination":
            raise OSError("injected main error after the native commit")
        if pair_fault == "quarantine_post_commit" and branch == "quarantine":
            (probe / "pair-fault").write_text(str(os.getpid()), encoding="utf-8")
            while True:
                time.sleep(0.05)
        if os.environ.get("C2_PAUSE_AFTER_COMMIT"):
            (probe / "committed").write_text(str(os.getpid()), encoding="utf-8")
            while True:
                time.sleep(0.05)
        return result

    def forbidden_maintenance(*args, **kwargs):
        raise AssertionError("unexpected Delta maintenance")

    DataCoolieDriver._create_source_reader = source
    pl.LazyFrame.sink_delta = sink
    delta.post_commit = forbidden_maintenance
    if os.environ.get("C2_EVALUATOR_ONLY"):
        from datacoolie.engines import PolarsEngine
        from datacoolie.engines.contracts.quality import QualityCapability

        PolarsEngine.quality_capabilities = lambda self: frozenset({QualityCapability.EVALUATION})
    if os.environ.get("C2_FAIL_STAGE"):
        def fail_stage(*args, **kwargs):
            raise pl.exceptions.ComputeError("injected Parquet stage failure")

        pl.LazyFrame.sink_parquet = fail_stage
    pair_fault = os.environ.get("C2_PAIR_FAULT")
    if pair_fault == "main_pre_entry_error":
        from datacoolie.orchestration.execution._inline_admission import InlineWriterAdmission

        original_branch = InlineWriterAdmission._branch

        def branch(self, name, *args, **kwargs):
            if name == "main":
                raise OSError("injected main error before Writer entry")
            return original_branch(self, name, *args, **kwargs)

        InlineWriterAdmission._branch = branch
    if pair_fault == "before_final":
        from datacoolie.orchestration.execution import _inline_claims

        original_record = _inline_claims.record

        def record(path, value):
            if path.name == "final.json":
                (probe / "pair-fault").write_text(str(os.getpid()), encoding="utf-8")
                while True:
                    time.sleep(0.05)
            return original_record(path, value)

        _inline_claims.record = record
    if os.environ.get("C2_DELIVERY_FAULT"):
        from datacoolie.quality.results import jsonl

        fault = os.environ["C2_DELIVERY_FAULT"]
        original_put = jsonl.put_immutable

        def put(path, contents):
            if fault == "prepare_error" and path.suffix == ".managed":
                raise OSError("injected delivery prepare error")
            if fault == "dataset_error" and "runs" in path.parts:
                raise OSError("injected delivery dataset write error")
            original_put(path, contents)
            if ((fault == "after_prepare" and path.suffix == ".managed")
                    or (fault == "after_manifest" and path.parent.name == "manifests")):
                (probe / "delivery-fault").write_text(str(os.getpid()), encoding="utf-8")
                while True:
                    time.sleep(0.05)

        jsonl.put_immutable = put
    if log_root := os.environ.get("C2_FAIL_V7_LOG_ROOT"):
        from datacoolie.core.exceptions import PlatformError
        from datacoolie.logging.configuration.constants import LogCategory, LogType
        from datacoolie.platforms.local_platform import LocalPlatform

        dataflow_logs = Path(log_root) / LogCategory.EXECUTION.value / LogType.DATAFLOW_RUN_LOG.value
        original_upload = LocalPlatform.upload_file

        def upload(self, local_path, dest, *, overwrite=False):
            if Path(dest).is_relative_to(dataflow_logs):
                with (probe / "v7-flush-failures").open("a", encoding="utf-8") as stream:
                    print(dest, file=stream)
                raise PlatformError("injected v7 dataflow log upload failure")
            return original_upload(self, local_path, dest, overwrite=overwrite)

        LocalPlatform.upload_file = upload
    if os.environ.get("C2_UNSIGNED_SOURCE"):
        from datacoolie.transformers.base import TransformerPipeline

        original_transform = TransformerPipeline.transform

        def unsigned(self, *args, **kwargs):
            return original_transform(self, *args, **kwargs).with_columns(pl.col("id").cast(pl.UInt64))

        TransformerPipeline.transform = unsigned
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("C2_WRITER_PROBE", str(module))
    existing_path = os.environ.get("PYTHONPATH")
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(filter(None, (str(module), existing_path))))
    return module


def _submit(case, batch="batch-1"):
    root, state_id, metadata, stage, *_ = case
    return inline_runner.submit(root, state_id, batch, metadata, stage, timeout=35)


def _batch(root, batch="batch-1"):
    return root / "batches" / claims.digest(batch.encode())


def test_inline_writer_fixed_schema_appends_normalized_candidate_exactly_once(writer_case, probe):
    root, _, metadata, _, target, old_rows = writer_case
    # Use the checkpoint boundary to exercise the disabled Delta post-commit hooks.
    for _ in range(9):
        old_rows.write_delta(target, mode="overwrite")
    before = DeltaTable(target)
    reply = _submit(writer_case)
    assert reply["disposition"] == "FINAL"
    final = reply["final"]
    assert (final["writer_effect"], final["verdict"], final["action_outcome"], final["receipt_status"]) == (
        "ACKNOWLEDGED", "FAIL", "ALLOWED", "NOT_REQUESTED",
    )
    table = DeltaTable(target)
    assert table.version() == 10
    assert table.schema() == before.schema()
    assert table.metadata().id == before.metadata().id
    assert table.protocol() == before.protocol()
    assert not list((target / "_delta_log").glob("*.checkpoint.*"))
    rows = pl.read_delta(target)
    assert rows.filter(pl.col("__dataflow_run_id") == "original").equals(old_rows)
    appended = rows.filter(pl.col("__dataflow_run_id") == final["dataflow_run_id"])
    assert appended.write_json() == (probe / "candidate.json").read_text()
    assert appended["id"].to_list() == [3, 3]
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert _submit(writer_case) == {"disposition": "ALREADY_FINAL", "final": final}
    metadata.write_bytes(metadata.read_bytes() + b" ")
    assert _submit(writer_case) == {"disposition": "BATCH_CONFLICT"}
    assert DeltaTable(target).version() == 10
    assert "metadata_sha256" not in final
    assert not (_batch(root) / "metadata.json").exists()


def test_inline_writer_schema_mismatch_is_blocked_before_writer(writer_case, probe):
    root, _, _, _, target, _ = writer_case
    pl.DataFrame({"id": [90]}).write_delta(target, mode="overwrite", delta_write_options={"schema_mode": "overwrite"})
    reply = _submit(writer_case)
    assert reply["disposition"] == "FINAL"
    assert reply["final"]["reason"] == "INLINE_FIXED_SCHEMA_MISMATCH"
    assert reply["final"]["writer_effect"] == "NOT_INVOKED"
    assert reply["final"]["action_outcome"] == "BLOCKED"
    assert DeltaTable(target).version() == 1
    assert not (_batch(root) / "invoked.json").exists()
    assert not (probe / "candidate.json").exists()


def test_inline_writer_compares_normalized_types_before_append(writer_case, probe, monkeypatch):
    _, _, _, _, target, old_rows = writer_case
    monkeypatch.setenv("C2_UNSIGNED_SOURCE", "1")
    old_rows.with_columns(pl.col("id").cast(pl.Decimal(20, 0))).write_delta(
        target, mode="overwrite", delta_write_options={"schema_mode": "overwrite"},
    )
    reply = _submit(writer_case)
    assert reply["final"]["writer_effect"] == "ACKNOWLEDGED"
    rows = pl.read_delta(target)
    assert rows.schema["id"] == pl.Decimal(20, 0)
    assert sorted(rows["id"].to_list()) == [3, 3, 90]


@pytest.mark.parametrize(("action", "version", "expected"), [("block", 0, "failed"), ("observe", 2, "skipped")])
def test_inline_writer_block_and_empty_source_never_invoke_writer(writer_case, probe, action, version, expected):
    root, _, metadata, _, target, _ = writer_case
    _metadata(metadata.parent, action=action, version=version)
    reply = _submit(writer_case)
    assert reply["disposition"] == "FINAL"
    assert reply["final"]["status"] == expected
    assert reply["final"]["writer_effect"] == "NOT_INVOKED"
    assert DeltaTable(target).version() == 0
    assert not (_batch(root) / "invoked.json").exists()


def test_inline_writer_claim_failure_and_missing_ledger_stop_before_source(writer_case, probe, monkeypatch):
    root, _, _, _, target, _ = writer_case
    real_record = claims.record

    def fail_claim(path, value):
        if path.name == "claim.json":
            raise OSError("injected durable claim failure")
        return real_record(path, value)

    monkeypatch.setattr(claims, "record", fail_claim)
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert not (_batch(root) / "started.json").exists()
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert _submit(writer_case, "another-batch") == {"disposition": "RECONCILE_REQUIRED"}
    relocated = root.with_name("relocated")
    root.rename(relocated)
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    root.mkdir()
    (root / "deployment.json").write_bytes((relocated / "deployment.json").read_bytes())
    (root / "batches").mkdir()
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert DeltaTable(target).version() == 0
    assert not (probe / "source-calls").exists()


@pytest.mark.parametrize("phase", ["supervisor", "worker"])
def test_inline_c2_missing_capability_stops_before_source(writer_case, probe, monkeypatch, phase):
    from datacoolie.engines import PolarsEngine

    root, _, _, _, target, _ = writer_case
    if phase == "supervisor":
        monkeypatch.setattr(PolarsEngine, "quality_capabilities",
                            lambda self: frozenset({QualityCapability.EVALUATION}))
    else:
        monkeypatch.setenv("C2_EVALUATOR_ONLY", "1")

    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert (_batch(root) / "claim.json").exists() is (phase == "worker")
    assert not (probe / "source-calls").exists()
    assert not (probe / "writer-calls").exists()
    assert DeltaTable(target).version() == 0


def test_inline_native_stage_failure_never_invokes_writer(writer_case, probe, monkeypatch):
    root, _, _, _, target, _ = writer_case
    monkeypatch.setenv("C2_FAIL_STAGE", "1")

    reply = _submit(writer_case)
    assert reply["disposition"] == "FINAL"
    assert reply["final"]["writer_effect"] == "NOT_INVOKED"
    assert reply["final"]["reason"] == "INLINE_CANDIDATE_ERROR"
    assert not (_batch(root) / "invoked.json").exists()
    assert not (probe / "writer-calls").exists()
    assert DeltaTable(target).version() == 0


def test_inline_writer_uncorrelated_final_stops_resubmission_before_source(writer_case, probe):
    root, _, _, _, target, _ = writer_case
    reply = _submit(writer_case)
    assert reply["final"]["writer_effect"] == "ACKNOWLEDGED"
    final_path = _batch(root) / "final.json"
    final = claims.read_record(final_path)
    final_path.write_text(json.dumps({**final, "invocation_id": "0" * 32}), encoding="utf-8")
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert _submit(writer_case, "another-batch") == {"disposition": "RECONCILE_REQUIRED"}
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert DeltaTable(target).version() == 1


def test_inline_writer_log_root_cannot_overlap_pinned_source(writer_case, probe):
    root, state_id, metadata, stage, target, _ = writer_case
    source = metadata.parent / "source" / "orders"
    before = sorted(source.rglob("*"))
    reply = inline_runner.submit(root, state_id, "batch-1", metadata, stage, log_root=source)
    assert reply == {"disposition": "RECONCILE_REQUIRED"}
    assert sorted(source.rglob("*")) == before
    assert not (probe / "source-calls").exists()
    assert DeltaTable(target).version() == 0


def test_inline_writer_replaced_delta_log_cannot_reconfirm_old_ack(writer_case, probe):
    _, _, _, _, target, old_rows = writer_case
    assert _submit(writer_case)["final"]["writer_effect"] == "ACKNOWLEDGED"
    (target / "_delta_log").rename(target / "old_delta_log")
    old_rows.write_delta(target)
    assert DeltaTable(target).version() == 0
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert len((probe / "source-calls").read_text().splitlines()) == 1


def _wait_for(path, process):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if path.exists() and (value := path.read_text()):
            return int(value)
        assert process.poll() is None, process.communicate(timeout=2)
        time.sleep(0.05)
    pytest.fail("native writer did not reach the post-commit fault point")


def test_inline_writer_resource_limit_after_commit_requires_reconciliation(writer_case, probe, monkeypatch):
    root, state_id, _, _, target, _ = writer_case
    monkeypatch.setenv("C2_CPU_LIMIT_AFTER_COMMIT", "1")
    launch_worker = inline_runner._launch_worker
    exit_codes = []

    def record_exit(*args, **kwargs):
        exit_code = launch_worker(*args, **kwargs)
        exit_codes.append(exit_code)
        return exit_code

    monkeypatch.setattr(inline_runner, "_launch_worker", record_exit)
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert (probe / "cpu-limit-armed").is_file()
    assert exit_codes == [-signal.SIGXCPU]

    batch = _batch(root)
    assert (batch / "invoked.json").is_file()
    assert not (batch / "acknowledged.json").exists()
    assert not (batch / "final.json").exists()
    assert DeltaTable(target).version() == 1
    assert _submit(writer_case) == {"disposition": "RECONCILE_REQUIRED"}
    assert inline_runner.retry_result(root, state_id, "batch-1") == {"disposition": "RECONCILE_REQUIRED"}
    assert exit_codes == [-signal.SIGXCPU]
    assert len((probe / "source-calls").read_text().splitlines()) == 1
    assert (probe / "writer-calls").read_text().splitlines() == ["destination"]
    assert DeltaTable(target).version() == 1
    assert sorted(pl.read_delta(target)["id"].to_list()) == [3, 3, 90]


@pytest.mark.parametrize("kill_supervisor", [False, True])
def test_inline_writer_sigkill_after_commit_never_reopens_source(writer_case, probe, monkeypatch, kill_supervisor):
    root, state_id, metadata, stage, target, _ = writer_case
    monkeypatch.setenv("C2_PAUSE_AFTER_COMMIT", "1")
    command = [*RUNNER, "submit", str(root), state_id, "batch-1", str(metadata), str(stage), "--timeout", "40"]
    child = None
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as supervisor:
        try:
            child = _wait_for(probe / "committed", supervisor)
            assert DeltaTable(target).version() == 1
            batch = _batch(root)
            assert (batch / "invoked.json").exists()
            assert not (batch / "acknowledged.json").exists()
            assert not (batch / "final.json").exists()
            assert _submit(writer_case, "other-batch") == {"disposition": "BUSY"}
            if kill_supervisor:
                supervisor.kill()
                supervisor.wait(timeout=5)
                assert _submit(writer_case) == {"disposition": "BUSY"}
            os.kill(child, signal.SIGKILL)
            child = None
            if not kill_supervisor:
                stdout, stderr = supervisor.communicate(timeout=10)
                assert json.loads(stdout.splitlines()[-1]) == {"disposition": "RECONCILE_REQUIRED"}, stderr
            deadline = time.monotonic() + 5
            reply = _submit(writer_case)
            while reply["disposition"] == "BUSY" and time.monotonic() < deadline:
                time.sleep(0.05)
                reply = _submit(writer_case)
            assert reply == {"disposition": "RECONCILE_REQUIRED"}
            assert _submit(writer_case, "other-batch") == {"disposition": "RECONCILE_REQUIRED"}
            assert len((probe / "source-calls").read_text().splitlines()) == 1
            assert DeltaTable(target).version() == 1
            assert sorted(pl.read_delta(target)["id"].to_list()) == [3, 3, 90]
        finally:
            if child is not None:
                try:
                    os.kill(child, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            if supervisor.poll() is None:
                supervisor.kill()
