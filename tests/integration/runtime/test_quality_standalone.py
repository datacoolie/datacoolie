"""Standalone Quality on real retained Delta snapshots and the M4b sink."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.engines import PolarsEngine
from datacoolie.engines.contracts.quality import QualityCapability
from datacoolie.metadata import FileProvider
from datacoolie.orchestration import DataCoolieDriver
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.quality.results import project_reporting_rows
from datacoolie.quality.results.jsonl import JsonlResultSink


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]
ROOT = Path(__file__).resolve().parents[3]
LINUX = pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux JSONL storage")


@pytest.fixture
def case(tmp_path):
    import polars as pl

    table = tmp_path / "data" / "orders"
    pl.DataFrame({"id": [1, None]}, schema={"id": pl.Int64}).write_delta(table)
    pl.DataFrame({"id": [2]}, schema={"id": pl.Int64}).write_delta(table, mode="overwrite")
    return table


def _metadata(table, *, mode="off", checks=None, result_root=None):
    root = table.parents[1]
    result_root = result_root or root / "results"
    policy = {
        "name": "policy", "actions": {"standalone": {"action": "report"}},
        "aggregate": {"composition": {"all": ["required"]}}, "empty_selection": "reject",
    }
    if checks and all(check.get("monitoring_only") for check in checks):
        del policy["aggregate"]
    if mode != "off":
        policy["publication"] = {"mode": mode, "format": "jsonl", "destination_ref": "results"}
    document = {
        "$schema": "https://datacoolie.github.io/datacoolie/schema/0.3.0/metadata.schema.json",
        "connections": [
            {"name": "data", "connection_type": "lakehouse", "format": "delta",
             "configure": {"base_path": str(table.parent)}},
            {"name": "results", "connection_type": "file", "format": "jsonl",
             "configure": {"base_path": str(result_root)}},
        ],
        "quality_profiles": [{"name": "profile", "checks": checks or [
            {"name": "required", "type": "row_count", "min": 1, "max": 1},
        ]}],
        "quality_policies": [policy],
        "quality_assessments": [{
            "name": "audit", "profile_ref": "profile", "policy_ref": "policy",
            "target": {"connection_name": "data", "table": table.name}, "selection": {"kind": "full"},
        }],
    }
    path = root / "metadata.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _driver(metadata):
    platform = LocalPlatform()
    provider = FileProvider(config_path=str(metadata), watermark_base_path=str(metadata.parent / "watermarks"))
    return DataCoolieDriver(engine=PolarsEngine(platform=platform), metadata_provider=provider, platform=platform)


def _contents(root):
    return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_run_quality_keeps_pinned_snapshot_and_does_not_enter_etl(case, monkeypatch):
    metadata = _metadata(case)
    state = metadata.parent / "watermarks"
    state.mkdir()
    (state / "state").write_bytes(b"existing watermark evidence")
    before = _contents(case), _contents(state)

    def forbidden(*args, **kwargs):
        pytest.fail("Standalone entered an ETL path")

    for name in ("_create_source_reader", "_create_destination_writer", "_validate_watermark_storage",
                 "_create_transformer_pipeline", "_run_single_pipeline"):
        monkeypatch.setattr(DataCoolieDriver, name, forbidden)
    with _driver(metadata) as driver:
        v0 = driver.run_quality("audit", version=0)
        v1 = driver.run_quality("audit", version=1)
    assert (v0.verdict, v1.verdict) == ("FAIL", "PASS")
    assert v0.evaluation_status == v1.evaluation_status == "COMPLETED"
    assert v0.receipt["status"] == v1.receipt["status"] == "NOT_REQUESTED"
    assert v0.quality_run_id != v1.quality_run_id
    assert v0.assessment_run_id != v1.assessment_run_id
    from deltalake import DeltaTable

    for version, outcome in enumerate((v0, v1)):
        run = project_reporting_rows(outcome.result).run
        assert run["assessment_run_id"] == outcome.assessment_run_id
        assert "dataflow_run_id" not in run
        assert run["evaluation_scope"] == {
            "kind": "full", "snapshot": {"kind": "delta", "version": version, "table_id": DeltaTable(case).metadata().id},
        }
    assert before == (_contents(case), _contents(state))
    assert not (metadata.parent / "results").exists()


def test_schema_only_assessment_reports_missing_snapshot_file(case):
    from deltalake import DeltaTable

    metadata = _metadata(case, checks=[{"name": "required", "type": "required_column", "column": "id"}])
    Path(DeltaTable(case, version=0).file_uris()[0]).unlink()
    with _driver(metadata) as driver:
        missing_file = driver.run_quality("audit", version=0)
        missing_version = driver.run_quality("audit", version=99)
    assert missing_file.technical_error_code == "SNAPSHOT_FILE_MISSING"
    assert missing_version.technical_error_code == "SNAPSHOT_VERSION_UNAVAILABLE"
    for outcome in (missing_file, missing_version):
        assert outcome.evaluation_status == "FAILED"
        assert project_reporting_rows(outcome.result).run["evaluation_scope"] == {"kind": "full"}


def test_missing_target_is_distinct_from_confirmed_empty_delta(case):
    import polars as pl

    metadata = _metadata(case.parent / "empty")
    with _driver(metadata) as driver:
        absent = driver.run_quality("audit", version=0)
        pl.DataFrame(schema={"id": pl.Int64}).write_delta(case.parent / "empty")
        empty = driver.run_quality("audit", version=0)
    assert absent.technical_error_code == "TARGET_NOT_FOUND"
    assert empty.technical_error_code is None
    assert empty.verdict == "FAIL"
    assert project_reporting_rows(empty.result).checks[0]["observed_metrics"][0]["value"] == 0


@pytest.mark.parametrize(("empty_policy", "verdict"), [("accept", "PASS"), ("reject", "FAIL")])
def test_confirmed_empty_snapshot_applies_row_group_policy(case, empty_policy, verdict):
    import polars as pl

    table = case.parent / "empty"
    pl.DataFrame(schema={"id": pl.Int64}).write_delta(table)
    metadata = _metadata(table, checks=[{"name": "required", "type": "not_null", "column": "id"}])
    document = json.loads(metadata.read_text(encoding="utf-8"))
    policy = document["quality_policies"][0]
    del policy["aggregate"]
    policy["row_groups"] = [{
        "name": "rows", "composition": {"all": ["required"]}, "acceptance": {"max_invalid_rows": 0},
    }]
    policy["empty_selection"] = empty_policy
    metadata.write_text(json.dumps(document), encoding="utf-8")
    with _driver(metadata) as driver:
        outcome = driver.run_quality("audit", version=0)
    assert outcome.technical_error_code is None
    assert outcome.verdict == verdict
    assert project_reporting_rows(outcome.result).groups[0]["scope_rows"] == 0


def test_path_replacement_never_reports_a_successful_snapshot(case, monkeypatch):
    import polars as pl

    metadata = _metadata(case)
    evaluate = PolarsEngine.evaluate_quality

    def replace_after_evaluation(*args, **kwargs):
        outcome = evaluate(*args, **kwargs)
        case.rename(case.with_name("previous"))
        pl.DataFrame({"id": [5]}).write_delta(case)
        return outcome

    monkeypatch.setattr(PolarsEngine, "evaluate_quality", replace_after_evaluation)
    with _driver(metadata) as driver:
        outcome = driver.run_quality("audit", version=0)
    assert outcome.technical_error_code == "SNAPSHOT_CHANGED"
    assert outcome.verdict == "UNDETERMINED"


def test_new_commit_during_evaluation_retains_the_admitted_version(case, monkeypatch):
    import polars as pl

    metadata = _metadata(case)
    evaluate = PolarsEngine.evaluate_quality
    modes = []

    def advance_head(*args, mode):
        modes.append(mode)
        pl.DataFrame({"id": [7]}).write_delta(case, mode="append")
        return evaluate(*args, mode=mode)

    monkeypatch.setattr(PolarsEngine, "evaluate_quality", advance_head)
    with _driver(metadata) as driver:
        outcome = driver.run_quality("audit", version=0)
    assert outcome.technical_error_code is None
    assert outcome.verdict == "FAIL"
    assert modes == ["standalone"]
    assert project_reporting_rows(outcome.result).checks[0]["observed_metrics"][0]["value"] == 2


def test_evaluator_only_engine_is_refused_before_standalone_snapshot(case, monkeypatch):
    metadata = _metadata(case)

    def forbidden(*args, **kwargs):
        pytest.fail("Standalone tried to open a snapshot without the capability")

    monkeypatch.setattr(PolarsEngine, "quality_capabilities", lambda self: frozenset({QualityCapability.EVALUATION}))
    monkeypatch.setattr(PolarsEngine, "assess_delta_snapshot", forbidden)
    with _driver(metadata) as driver, pytest.raises(ConfigurationError) as rejected:
        driver.run_quality("audit", version=0)
    assert rejected.value.details["reason_code"] == "QUALITY_ENGINE_UNSUPPORTED"


@pytest.mark.parametrize(("mode", "receipt_status"), [
    ("off", "NOT_REQUESTED"), pytest.param("best_effort", "CONFIRMED", marks=LINUX),
])
def test_all_monitoring_checks_incomplete_returns_result_and_receipt(case, mode, receipt_status):
    metadata = _metadata(case, mode=mode, checks=[
        {"name": "monitor", "type": "not_null", "column": "removed", "monitoring_only": True},
    ])
    options = {"recovery_root": metadata.parent / "recovery"} if mode == "best_effort" else {}
    with _driver(metadata) as driver:
        outcome = driver.run_quality("audit", version=0, **options)
    assert (outcome.evaluation_status, outcome.verdict) == ("FAILED", "UNDETERMINED")
    assert outcome.technical_error_code == "QUALITY_EVALUATION_ERROR"
    rows = project_reporting_rows(outcome.result)
    check, = rows.checks
    assert check["outcome"] == "ERROR"
    assert check["reason_code"] == "COLUMN_MISSING"
    assert outcome.receipt["status"] == receipt_status


def test_monitoring_partial_preserves_policy_verdict_and_safe_log(case, monkeypatch):
    import polars as pl
    from datacoolie.engines._polars import quality

    metadata = _metadata(case, checks=[
        {"name": "required", "type": "row_count", "max": 1},
        {"name": "monitor", "type": "accepted_values", "column": "id", "values": [987654], "monitoring_only": True},
    ])

    def fail_monitoring(*args, **kwargs):
        raise pl.exceptions.ComputeError("sensitive native error")

    monkeypatch.setattr(quality, "_measure_batch", fail_monitoring)
    with _driver(metadata) as driver:
        outcome = driver.run_quality("audit", version=0, log_base_path=metadata.parent / "logs")
    assert (outcome.evaluation_status, outcome.verdict, outcome.technical_error_code) == ("PARTIAL", "FAIL", None)
    assert outcome.log_error_code is None
    log, = (metadata.parent / "logs").rglob("*.jsonl")
    diagnostic = log.read_text(encoding="utf-8")
    assert "987654" not in diagnostic
    assert "sensitive native error" not in diagnostic
    assert json.loads(diagnostic)["checks"][1]["values"] == "[redacted]"


@LINUX
def test_read_only_target_and_state_across_runner_startup_and_close(case):
    if os.geteuid() == 0:
        pytest.fail("Run this qualification as an unprivileged user")
    metadata = _metadata(case, mode="best_effort")
    state = metadata.parent / "watermarks"
    state.mkdir()
    (state / "marker").write_bytes(b"untouched")
    paths = [case, *case.rglob("*"), state, *state.rglob("*")]
    modes = {path: path.stat().st_mode for path in paths}
    before = _contents(case), _contents(state)
    try:
        for path in paths:
            path.chmod(0o555 if path.is_dir() else 0o444)
        for path in (case, state):
            with pytest.raises(PermissionError):
                (path / "probe").write_bytes(b"")
        run, outcome = _runner(metadata, version=0, fail=True)
        assert run.returncode == 4, run.stderr
        assert outcome["verdict"] == "FAIL"
        assert outcome["receipt"]["status"] == "CONFIRMED"
        assert outcome["part_id"]
        assert before == (_contents(case), _contents(state))
        log, = (metadata.parent / "logs" / "quality_run_log").rglob("*.jsonl")
        assert json.loads(log.read_bytes())["quality_run_id"] == outcome["quality_run_id"]
    finally:
        for path, mode in modes.items():
            path.chmod(mode)


@LINUX
def test_schema_only_assessment_opens_files_under_unprivileged_principal(case):
    if os.geteuid() == 0:
        pytest.fail("Run this qualification as an unprivileged user")
    from deltalake import DeltaTable

    file = Path(DeltaTable(case, version=0).file_uris()[0])
    metadata = _metadata(case, checks=[{"name": "required", "type": "required_column", "column": "id"}])
    mode = file.stat().st_mode
    try:
        file.chmod(0)
        with _driver(metadata) as driver:
            outcome = driver.run_quality("audit", version=0)
        assert outcome.technical_error_code == "SNAPSHOT_ACCESS_DENIED"
    finally:
        file.chmod(mode)


@LINUX
@pytest.mark.parametrize("failure", ["manifest", "state"])
def test_delivery_failure_preserves_verdict_and_only_durable_parts_can_retry(case, monkeypatch, failure):
    from datacoolie.quality.results import jsonl

    metadata = _metadata(case, mode="best_effort")
    recovery = metadata.parent / "recovery"
    put = jsonl.put_immutable

    def fail(path, content):
        if path.parent.name == ("manifests" if failure == "manifest" else "recovery"):
            if failure == "manifest":
                put(path, content)
            raise OSError("injected delivery failure")
        put(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(jsonl, "put_immutable", fail)
        with _driver(metadata) as driver:
            outcome = driver.run_quality("audit", version=0, recovery_root=recovery)
    assert (outcome.verdict, outcome.evaluation_status, outcome.technical_error_code) == ("FAIL", "COMPLETED", None)
    if failure == "state":
        assert outcome.part_id is None
        assert outcome.receipt["status"] == "FAILED"
        return
    assert outcome.receipt["status"] == "UNKNOWN"
    with _driver(metadata) as driver:
        provider = driver._metadata_provider
        sink = JsonlResultSink(provider.get_quality_assessment("audit").result_connection, recovery)
    case.rename(case.with_name("unavailable"))
    recovered, = sink.retry(outcome.part_id).receipts
    assert recovered["status"] == "CONFIRMED"
    assert sink.read(outcome.part_id).bundles == (outcome.result,)


@LINUX
def test_invalid_publication_and_output_overlap_fail_before_engine_read(case, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Preflight reached the reader")

    monkeypatch.setattr(PolarsEngine, "assess_delta_snapshot", forbidden)
    recovery = case.parents[1] / "recovery"
    for mode, output, kwargs, code in (
        ("best_effort", case / "reports", {"recovery_root": recovery}, "QUALITY_PATH_OVERLAP"),
        ("best_effort", None, {}, "QUALITY_RECOVERY_ROOT_REQUIRED"),
        ("require_confirmed", None, {}, "QUALITY_STRICT_PUBLICATION_UNSUPPORTED"),
        ("off", None, {"log_base_path": case}, "QUALITY_PATH_OVERLAP"),
    ):
        with _driver(_metadata(case, mode=mode, result_root=output)) as driver:
            with pytest.raises(ConfigurationError) as error:
                driver.run_quality("audit", version=0, **kwargs)
        assert error.value.details["reason_code"] == code
    assert not recovery.exists()
    assert not (case / "reports").exists()


def _runner(metadata, *, version, fail=False, log_path=None):
    root = metadata.parent
    args = [
        sys.executable, str(ROOT / "usecase-sim/runner/run.py"), "--engine", "polars", "--platform", "local",
        "--metadata-source", "file", "--metadata-path", str(metadata), "--quality-assessment", "audit",
        "--quality-version", str(version), "--quality-recovery-root", str(root / "recovery"),
        "--log-path", str(log_path or root / "logs"), "--watermark-path", str(root / "watermarks"),
    ]
    if fail:
        args.append("--fail-on-quality-fail")
    result = subprocess.run(args, capture_output=True, text=True, timeout=45, check=False)
    lines = [line for line in result.stdout.splitlines() if not line.startswith("SIM_RUNTIME_TIMING=")]
    assert len(lines) == 1, (result.stdout, result.stderr)
    return result, json.loads(lines[0])


def test_runner_exit_codes_and_log_preflight(case):
    metadata = _metadata(case)
    for version, opt_in, expected in ((0, False, 0), (0, True, 4), (1, True, 0), (99, True, 2)):
        proc, outcome = _runner(metadata, version=version, fail=opt_in)
        assert proc.returncode == expected, proc.stderr
        assert outcome["receipt"]["status"] == "NOT_REQUESTED"
    proc, outcome = _runner(metadata, version=0, log_path=case)
    assert proc.returncode == 2
    assert outcome["technical_error_code"] == "QUALITY_PATH_OVERLAP"
    assert not (case / "quality_run_log").exists()
    strict = _metadata(case, mode="require_confirmed")
    proc, outcome = _runner(strict, version=0, fail=True)
    assert proc.returncode == 2, proc.stderr
    assert outcome == {"technical_error_code": "QUALITY_STRICT_PUBLICATION_UNSUPPORTED"}
    assert not (strict.parent / "recovery").exists()
    assert not (strict.parent / "results").exists()


@LINUX
@pytest.mark.parametrize(("opt_in", "expected_exit"), [(False, 0), (True, 4)], ids=["default", "opt-in"])
def test_runner_best_effort_delivery_failure_preserves_policy_exit(case, monkeypatch, opt_in, expected_exit):
    metadata = _metadata(case, mode="best_effort")
    root = metadata.parent
    state = root / "watermarks"
    state.mkdir()
    (state / "marker").write_bytes(b"unchanged")
    before = _contents(case), _contents(state)

    instrumentation = root / "instrumentation"
    instrumentation.mkdir()
    fault_marker = instrumentation / "envelope-failed"
    (instrumentation / "sitecustomize.py").write_text(
        f"""
from pathlib import Path
from datacoolie.quality.results import jsonl

put_immutable = jsonl.put_immutable

def fail_envelope(path, contents):
    if path.parent == Path({str(root / 'recovery')!r}) and path.suffix == ".part":
        Path({str(fault_marker)!r}).touch()
        raise OSError("injected Standalone recovery envelope write failure")
    return put_immutable(path, contents)

jsonl.put_immutable = fail_envelope
""",
        encoding="utf-8",
    )
    paths = (str(instrumentation), os.environ.get("PYTHONPATH"))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(filter(None, paths)))

    proc, outcome = _runner(metadata, version=0, fail=opt_in)
    assert proc.returncode == expected_exit, proc.stderr
    assert fault_marker.is_file()
    assert outcome["evaluation_status"] == "COMPLETED"
    assert outcome["verdict"] == outcome["result"][0]["overall_verdict"] == "FAIL"
    assert outcome["technical_error_code"] is None
    assert outcome["receipt"]["status"] == "FAILED"
    assert outcome["receipt"]["error_code"] == "PART_STATE_WRITE"
    assert outcome["part_id"] is None
    assert not list((root / "recovery").glob("*.part"))
    assert not list((root / "results" / "manifests").glob("*.json"))
    assert before == (_contents(case), _contents(state))
