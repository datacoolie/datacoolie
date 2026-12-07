"""Native C2 qualification through ETL Source and Transform with an observer."""

import json
import sys

import pytest

from datacoolie.core.constants import DataFlowStatus
from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.core.models.run_config import DataCoolieRunConfig
from datacoolie.engines import PolarsEngine
from datacoolie.metadata import FileProvider
from datacoolie.orchestration import DataCoolieDriver
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.quality.results import project_reporting_rows, validate_bundle, validate_stage_pair
from datacoolie.quality.results.jsonl import JsonlResultSink


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]
LINUX = pytest.mark.skipif(sys.platform != "linux", reason="requires native M4b Linux storage")


@pytest.fixture
def case(tmp_path):
    import polars as pl

    source = tmp_path / "source" / "orders"
    target = tmp_path / "destination" / "orders"
    pl.DataFrame({"id": [3, 3]}).write_delta(source)
    pl.DataFrame({"id": [7]}).write_delta(source, mode="overwrite")
    pl.DataFrame(schema={"id": pl.Int64}).write_delta(source, mode="overwrite")
    pl.DataFrame({"id": [90]}).write_delta(target)
    (tmp_path / "stage").mkdir()
    return tmp_path, target


def _metadata(root, *, action="observe", version=0, mode="off", **overrides):
    policy = {"name": "quality-policy", "actions": {"inline": {"action": action}},
              "aggregate": {"composition": {"all": ["count"]}}}
    if mode != "off":
        policy["publication"] = {"mode": mode, "format": "jsonl", "destination_ref": "reports"}
    flow = {
        "dataflow_id": "orders-flow", "name": "orders", "stage": "inline",
        "source": {"table": "orders", "connection_name": "data", "configure": {"read_options": {"version": version}}},
        "destination": {"table": "orders", "connection_name": "dest", "load_type": "append",
                        "configure": {"write_options": {"mergeSchema": False}}},
        "quality": {"enabled": True, "strategy": "stage", "policy_ref": "quality-policy", "profile_ref": "quality-profile"},
    }
    flow.update(overrides)
    doc = {
        "$schema": "https://datacoolie.github.io/datacoolie/schema/0.3.0/metadata.schema.json",
        "connections": [
            {"name": "data", "connection_type": "lakehouse", "format": "delta",
             "configure": {"base_path": str(root / "source")}},
            {"name": "dest", "connection_type": "lakehouse", "format": "delta",
             "configure": {"base_path": str(root / "destination")}},
            {"name": "reports", "connection_type": "file", "format": "jsonl",
             "configure": {"base_path": str(root / "results")}},
        ],
        "dataflows": [flow],
        "quality_profiles": [{"name": "quality-profile", "checks": [{"name": "count", "type": "row_count", "min": 1, "max": 1}]}],
        "quality_policies": [policy],
    }
    path = root / "metadata.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return path


def _forbidden(*args, **kwargs):
    pytest.fail("Qualification crossed the forbidden ETL boundary")


def _driver(metadata, monkeypatch):
    monkeypatch.setattr(DataCoolieDriver, "_create_destination_writer", _forbidden)
    platform = LocalPlatform()
    provider = FileProvider(config_path=str(metadata), watermark_base_path=str(metadata.parent / "watermarks"))
    return DataCoolieDriver(
        engine=PolarsEngine(platform=platform), platform=platform, metadata_provider=provider,
        config=DataCoolieRunConfig(retry_count=3, retry_delay=0),
    )


def _files(root):
    return {path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()}


@pytest.mark.parametrize(("action", "version", "verdict", "observed"), [
    ("observe", 0, "FAIL", [3, 3]),
    ("block", 0, "FAIL", []),
    ("block", 1, "PASS", [7]),
])
def test_inline_observe_and_block_share_one_staged_pinned_candidate(case, monkeypatch, action, version, verdict, observed):
    from datacoolie.orchestration.execution import inline_quality

    root, target = case
    before = _files(target)
    ids = []
    candidates = []
    sequence = []
    real_evaluate = inline_quality.evaluate_quality
    real_build = inline_quality.build_bundle

    def build(*args, **kwargs):
        bundle = real_build(*args, **kwargs)
        sequence.append(bundle.stage)
        return bundle

    def evaluate(candidate, *args, **kwargs):
        candidates.append(candidate)
        return real_evaluate(candidate, *args, **kwargs)

    def observer(candidate):
        sequence.append("observe")
        assert candidate is candidates[0]
        persisted = candidate.collect()
        ids.extend(persisted["id"].to_list())
        assert {"__created_at", "__dataflow_run_id"} <= set(persisted.columns)

    monkeypatch.setattr(inline_quality, "evaluate_quality", evaluate)
    monkeypatch.setattr(inline_quality, "build_bundle", build)
    with _driver(_metadata(root, action=action, version=version), monkeypatch) as driver:
        runtime = driver._qualify_inline_quality("orders-flow", stage_root=root / "stage", observe_candidate=observer)
    assert len(candidates) == len(runtime.attempts) == 1
    assert runtime.status == (DataFlowStatus.SUCCEEDED if observed else DataFlowStatus.FAILED)
    assert runtime.final_attempt.destination is None
    outcome = runtime.final_attempt.quality
    assert outcome.actual_writer_effect == "NOT_INVOKED"
    assert outcome.observer_status == ("COMPLETED" if observed else "NOT_INVOKED")
    assert ids == observed
    assert sequence == (["decision", "observe", "terminal"] if observed else ["decision", "terminal"])
    run = project_reporting_rows(outcome.result).run
    assert run["overall_verdict"] == verdict
    assert run["action_outcome"] == ("NOT_APPLICABLE" if observed else "BLOCKED")
    assert run["dataflow_run_id"] == runtime.dataflow_run_id
    assert "assessment_run_id" not in run
    assert run["evaluation_scope"] == {"kind": "transformed_candidate"}
    assert validate_bundle(outcome.decision.payload)[0]["requested_action"] == ("ALLOWED" if observed else "BLOCKED")
    validate_stage_pair(outcome.decision.payload, outcome.result.payload)
    assert outcome.receipt["status"] == "NOT_REQUESTED"
    assert _files(target) == before and list((root / "stage").iterdir()) == []
    assert not (root / "watermarks").exists()


@pytest.mark.parametrize("source_empty", [True, False])
def test_source_empty_skips_and_transform_empty_is_evaluated(case, monkeypatch, source_empty):
    root, target = case
    before = _files(target)
    transform = {} if source_empty else {"filter_expression": "1 = 0"}
    metadata = _metadata(root, version=2 if source_empty else 0, transform=transform)
    with _driver(metadata, monkeypatch) as driver:
        runtime = driver._qualify_inline_quality("orders-flow", stage_root=root / "stage", observe_candidate=_forbidden)
    assert runtime.final_attempt.destination is None
    if source_empty:
        assert runtime.status == DataFlowStatus.SKIPPED
        assert runtime.final_attempt.quality is None
    else:
        assert runtime.status == DataFlowStatus.FAILED
        result = project_reporting_rows(runtime.final_attempt.quality.result)
        assert result.run["error_code"] == "INLINE_EMPTY_CANDIDATE"
        assert result.checks[0]["observed_metrics"][0]["value"] == 0
    assert _files(target) == before


def test_inline_probe_normalizes_delta_types_and_never_retries_observer_failure(case, monkeypatch):
    import polars as pl
    from datacoolie.transformers.base import TransformerPipeline

    root, target = case
    before = _files(target)
    transform = TransformerPipeline.transform

    def cast_unsigned(self, *args, **kwargs):
        return transform(self, *args, **kwargs).with_columns(pl.col("id").cast(pl.UInt64))

    calls = []

    def observer(candidate):
        calls.append(candidate.collect_schema()["id"])
        raise OSError("qualification observer failed")

    monkeypatch.setattr(TransformerPipeline, "transform", cast_unsigned)
    with _driver(_metadata(root), monkeypatch) as driver:
        runtime = driver._qualify_inline_quality("orders-flow", stage_root=root / "stage", observe_candidate=observer)
    assert calls == [pl.Decimal(20, 0)]
    assert runtime.status == DataFlowStatus.FAILED and len(runtime.attempts) == 1
    assert runtime.final_attempt.destination is None
    assert runtime.final_attempt.quality.observer_status == "FAILED"
    assert project_reporting_rows(runtime.final_attempt.quality.result).run["overall_verdict"] == "FAIL"
    assert _files(target) == before and list((root / "stage").iterdir()) == []


def test_c2_row_cap_never_delivers_a_truncated_candidate(case, monkeypatch):
    from datacoolie.engines._polars import quality_stage

    root, _ = case
    monkeypatch.setattr(quality_stage, "MAX_ROWS", 1)
    with _driver(_metadata(root), monkeypatch) as driver:
        runtime = driver._qualify_inline_quality("orders-flow", stage_root=root / "stage", observe_candidate=_forbidden)
    assert runtime.status == DataFlowStatus.FAILED
    assert project_reporting_rows(runtime.final_attempt.quality.result).run["error_code"] == "INLINE_STAGE_ROWS"
    assert list((root / "stage").iterdir()) == []


def test_target_replacement_blocks_simulated_admission_after_quality_pass(case, monkeypatch):
    import polars as pl
    from datacoolie.orchestration.execution import inline_quality

    root, target = case
    before = _files(target)
    evaluate = inline_quality.evaluate_quality
    renamed = target.with_name("previous")

    def replace_after_check(*args, **kwargs):
        facts = evaluate(*args, **kwargs)
        target.rename(renamed)
        pl.DataFrame({"id": [51]}).write_delta(target)
        return facts

    monkeypatch.setattr(inline_quality, "evaluate_quality", replace_after_check)
    with _driver(_metadata(root, action="block", version=1), monkeypatch) as driver:
        runtime = driver._qualify_inline_quality("orders-flow", stage_root=root / "stage", observe_candidate=_forbidden)
    assert runtime.status == DataFlowStatus.FAILED and runtime.final_attempt.destination is None
    outcome = runtime.final_attempt.quality
    run = project_reporting_rows(outcome.result).run
    assert (run["overall_verdict"], run["action_outcome"], run["error_code"]) == (
        "PASS", "BLOCKED", "INLINE_TARGET_CHANGED",
    )
    assert validate_bundle(outcome.decision.payload)[0]["requested_action"] == "ALLOWED"
    assert _files(renamed) == before
    assert pl.read_delta(target)["id"].to_list() == [51]


@pytest.mark.parametrize(("mode", "version", "alias", "reason"), [
    ("require_confirmed", 0, False, "INLINE_QUALIFICATION_SINK"),
    ("best_effort", 0, False, "INLINE_QUALIFICATION_SINK"),
    ("off", True, False, "INLINE_SOURCE_VERSION"),
    ("off", 0, True, "QUALITY_PATH_OVERLAP"),
])
def test_inline_preflight_rejects_before_source(case, monkeypatch, mode, version, alias, reason):
    root, target = case
    monkeypatch.setattr(DataCoolieDriver, "_create_source_reader", _forbidden)
    with _driver(_metadata(root, mode=mode, version=version), monkeypatch) as driver:
        with pytest.raises(ConfigurationError) as error:
            driver._qualify_inline_quality(
                "orders-flow", stage_root=target if alias else root / "stage", observe_candidate=_forbidden,
            )
    assert error.value.details["reason_code"] == reason


@LINUX
def test_inline_preflight_rejects_a_pinned_file_outside_source_root(case, monkeypatch):
    from pathlib import Path

    from deltalake import DeltaTable

    root, _ = case
    path, = DeltaTable(root / "source" / "orders", version=0).file_uris()
    active = Path(path)
    outside = active.rename(root / "redirected.parquet")
    active.symlink_to(outside)
    monkeypatch.setattr(DataCoolieDriver, "_create_source_reader", _forbidden)
    with _driver(_metadata(root), monkeypatch) as driver:
        with pytest.raises(EngineError) as error:
            driver._qualify_inline_quality("orders-flow", stage_root=root / "stage", observe_candidate=_forbidden)
    assert error.value.details["reason_code"] == "SNAPSHOT_FILE_OUTSIDE_TARGET"


@LINUX
def test_inline_terminal_result_reaches_m4b_without_writer(case, monkeypatch):
    root, target = case
    before = _files(target)
    with _driver(_metadata(root, action="block", mode="best_effort"), monkeypatch) as driver:
        connection = driver._metadata_provider.get_inline_quality("orders-flow").result_connection
        sink = JsonlResultSink(connection, root / "recovery")
        runtime = driver._qualify_inline_quality(
            "orders-flow", stage_root=root / "stage", observe_candidate=_forbidden, sink=sink,
        )
    outcome = runtime.final_attempt.quality
    assert outcome.receipt["status"] == "CONFIRMED"
    assert sink.read(outcome.part_id).bundles == (outcome.result,)
    assert outcome.decision.stage == "decision"
    assert runtime.status == DataFlowStatus.FAILED and runtime.final_attempt.destination is None
    assert before == _files(target)


@LINUX
def test_inline_delivery_failure_does_not_retry_or_change_qualification(case, monkeypatch):
    from datacoolie.quality.results import jsonl

    root, target = case
    before = _files(target)
    put = jsonl.put_immutable
    results = root / "results"
    calls = []

    def lose_manifest_ack(path, contents):
        put(path, contents)
        if path.parent == results / "manifests":
            raise OSError("injected lost acknowledgement")

    with _driver(_metadata(root, action="block", version=1, mode="best_effort"), monkeypatch) as driver:
        connection = driver._metadata_provider.get_inline_quality("orders-flow").result_connection
        sink = JsonlResultSink(connection, root / "recovery")
        with monkeypatch.context() as patch:
            patch.setattr(jsonl, "put_immutable", lose_manifest_ack)
            runtime = driver._qualify_inline_quality(
                "orders-flow", stage_root=root / "stage", observe_candidate=lambda frame: calls.append(frame.collect()),
                sink=sink,
            )
    assert runtime.status == DataFlowStatus.SUCCEEDED and len(runtime.attempts) == len(calls) == 1
    assert runtime.final_attempt.destination is None
    outcome = runtime.final_attempt.quality
    assert outcome.receipt["status"] == "UNKNOWN"
    assert outcome.part_id
    assert sink.retry(outcome.part_id).receipts[0]["status"] == "CONFIRMED"
    assert sink.read(outcome.part_id).bundles == (outcome.result,)
    assert _files(target) == before
