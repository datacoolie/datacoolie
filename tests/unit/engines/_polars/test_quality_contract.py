from __future__ import annotations

from dataclasses import replace
import os
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.core.models.quality import (
    QualityActions,
    QualityCheck,
    QualityInlineAction,
    QualityPolicy,
    QualityProfile,
    QualityRowGroup,
    QualityStandaloneAction,
)
from datacoolie.engines._polars import quality_contract
from datacoolie.engines.contracts.quality import QualityCapability, QualityEvaluation
from datacoolie.engines.polars_engine import PolarsEngine


def _models():
    profile = QualityProfile(
        name="profile",
        checks=[QualityCheck(name="valid_status", type="accepted_values", column="status", values=["ok"])],
    )
    policy = QualityPolicy(
        name="policy",
        actions=QualityActions(
            inline=QualityInlineAction(action="quarantine"),
            standalone=QualityStandaloneAction(action="report"),
        ),
        row_groups=[QualityRowGroup(name="accepted", composition={"all": ["valid_status"]})],
    )
    return profile, policy


def _candidate():
    return pl.DataFrame(
        {"id": [1, 2, 2], "status": ["ok", "bad", "bad"]},
        schema={"id": pl.Int64, "status": pl.String},
    ).lazy()


def _reason(error):
    return error.value.details.get("reason_code")


def test_polars_evaluator_is_advertised_without_delta_rust(monkeypatch):
    monkeypatch.setattr(quality_contract, "_has_delta_rs", lambda: False)
    engine = PolarsEngine()

    assert engine.quality_capabilities() == frozenset({QualityCapability.EVALUATION})
    profile, policy = _models()
    result = engine.evaluate_quality(
        pl.DataFrame({"status": ["ok"]}).lazy(), profile, policy, mode="standalone",
    )
    assert result.facts.scope_rows == 1
    assert result.routing_evidence is None

    with pytest.raises(EngineError) as error:
        engine.route_quality_rows(pl.DataFrame({"status": ["ok"]}).lazy(), result)
    assert _reason(error) == "QUALITY_ENGINE_UNSUPPORTED"


def test_quality_adapter_import_does_not_require_delta_rust():
    source = (
        "import builtins\n"
        "original_import = builtins.__import__\n"
        "def blocked_import(name, *args, **kwargs):\n"
        "    if name == 'deltalake' or name.startswith('deltalake.'):\n"
        "        raise ModuleNotFoundError('deltalake intentionally blocked')\n"
        "    return original_import(name, *args, **kwargs)\n"
        "builtins.__import__ = blocked_import\n"
        "import datacoolie.engines._polars.quality_contract\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", source], capture_output=True, text=True, check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_routing_preserves_exact_duplicate_split_and_rejects_invalid_evidence_before_collect(
    tmp_path, monkeypatch,
):
    engine = PolarsEngine()
    other_engine = PolarsEngine()
    storage = engine.inline_quality_storage()
    profile, policy = _models()
    assert QualityCapability.PINNED_DELTA_SNAPSHOT in engine.quality_capabilities()
    calls = []
    native_route = quality_contract.route_rows
    unstaged = engine.evaluate_quality(_candidate(), profile, policy, mode="inline")
    assert unstaged.routing_evidence is None

    with storage.stage_candidate(_candidate(), tmp_path) as (candidate, count):
        standalone = engine.evaluate_quality(candidate, profile, policy, mode="standalone")
        assert standalone.routing_evidence is None
        evaluation = engine.evaluate_quality(candidate, profile, policy, mode="inline")
        assert count == 3
        assert evaluation.routing_evidence is not None

        monkeypatch.setattr(
            quality_contract,
            "route_rows",
            lambda *args, **kwargs: calls.append((args, kwargs)) or native_route(*args, **kwargs),
        )
        with pytest.raises(EngineError) as error:
            other_engine.route_quality_rows(candidate, evaluation)
        assert _reason(error) == "QUALITY_ROUTING_EVIDENCE"

        different_frame = _candidate()
        assert different_frame.select(pl.len()).collect().item() == count
        with pytest.raises(EngineError) as error:
            engine.route_quality_rows(different_frame, evaluation)
        assert _reason(error) == "QUALITY_ROUTING_EVIDENCE"

        spliced = QualityEvaluation(replace(evaluation.facts, scope_rows=count + 1), evaluation.routing_evidence)
        with pytest.raises(EngineError) as error:
            engine.route_quality_rows(candidate, spliced)
        assert _reason(error) == "QUALITY_ROUTING_EVIDENCE"
        assert calls == []

        split = engine.route_quality_rows(candidate, evaluation)
        assert split.accepted_rows == 1
        assert split.accepted.collect().to_dicts() == [{"id": 1, "status": "ok"}]
        assert split.rejected.collect().to_dicts() == [
            {"id": 2, "status": "bad"}, {"id": 2, "status": "bad"},
        ]
        assert calls

    calls.clear()
    with pytest.raises(EngineError) as error:
        engine.route_quality_rows(candidate, evaluation)
    assert _reason(error) == "QUALITY_ROUTING_EVIDENCE"
    assert calls == []


def test_staging_rejects_candidate_above_row_bound_before_registration(tmp_path):
    pytest.importorskip("deltalake")
    from datacoolie.engines._polars.quality_stage import MAX_ROWS

    engine = PolarsEngine()
    storage = engine.inline_quality_storage()
    frame = pl.DataFrame({"id": range(MAX_ROWS + 1)}).lazy()

    with pytest.raises(EngineError) as error:
        with storage.stage_candidate(frame, tmp_path):
            pytest.fail("oversize candidate must not be yielded")
    assert _reason(error) == "INLINE_STAGE_ROWS"


def test_routing_rejects_facts_that_disagree_with_stage_census(tmp_path, monkeypatch):
    engine = PolarsEngine()
    storage = engine.inline_quality_storage()
    profile, policy = _models()
    evaluate = quality_contract.evaluate_quality

    def wrong_scope(*args, **kwargs):
        evaluation = evaluate(*args, **kwargs)
        return replace(evaluation, facts=replace(evaluation.facts, scope_rows=2))

    monkeypatch.setattr(quality_contract, "evaluate_quality", wrong_scope)
    with storage.stage_candidate(_candidate(), tmp_path) as (candidate, count):
        assert count == 3
        evaluation = engine.evaluate_quality(candidate, profile, policy, mode="inline")
        with pytest.raises(EngineError) as error:
            engine.route_quality_rows(candidate, evaluation)
    assert _reason(error) == "INLINE_ROUTING_MASKS"


def test_table_head_reads_metadata_without_c2_write_support_or_files(tmp_path, monkeypatch):
    from deltalake import DeltaTable

    target = tmp_path / "target"
    pl.DataFrame({"id": [1]}).write_delta(target)
    table = DeltaTable(target)
    Path(table.file_uris()[0]).unlink()
    monkeypatch.setattr(quality_contract.delta_ops, "_SINK_DELTA_AVAILABLE", False)
    engine = PolarsEngine()

    assert QualityCapability.INLINE_C2 not in engine.quality_capabilities()
    assert QualityCapability.DELTA_TABLE_HEAD in engine.quality_capabilities()
    assert engine.quality_delta_table_head(target) == (table.metadata().id, table.version())


def test_fixed_append_preflights_both_targets_and_writes_only_after_both_match(tmp_path):
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable

    engine = PolarsEngine()
    storage = engine.inline_quality_storage()
    main = tmp_path / "main"
    quarantine = tmp_path / "quarantine"
    pl.DataFrame({"id": [1]}, schema={"id": pl.Int64}).write_delta(main)
    pl.DataFrame({"id": ["existing"]}, schema={"id": pl.String}).write_delta(quarantine)
    candidate = pl.DataFrame({"id": [2]}, schema={"id": pl.Int64}).lazy()
    main_before = storage.inspect_delta_snapshot(main)
    quarantine_before = storage.inspect_delta_snapshot(quarantine)

    main_guard = storage.prepare_fixed_append(candidate, main, main_before)
    with pytest.raises(ConfigurationError) as error:
        storage.prepare_fixed_append(candidate, quarantine, quarantine_before)
    assert _reason(error) == "INLINE_FIXED_SCHEMA_MISMATCH"
    assert DeltaTable(str(main)).version() == main_before.version
    assert DeltaTable(str(quarantine)).version() == quarantine_before.version

    stale = tmp_path / "stale"
    pl.DataFrame({"id": [10]}, schema={"id": pl.Int64}).write_delta(stale)
    stale_before = storage.inspect_delta_snapshot(stale)
    pl.DataFrame({"id": [11]}, schema={"id": pl.Int64}).write_delta(stale, mode="append")
    stale_current_version = DeltaTable(str(stale)).version()
    with pytest.raises(ConfigurationError) as error:
        storage.prepare_fixed_append(candidate, stale, stale_before)
    assert _reason(error) == "INLINE_TARGET_CHANGED"
    assert DeltaTable(str(stale)).version() == stale_current_version

    with main_guard:
        engine.write_to_path(
            candidate, str(main), mode="append", fmt="delta", options={"mergeSchema": False},
        )
    assert storage.verify_fixed_append(main, main_before) == main_before.version + 1
    assert pl.read_delta(main).sort("id").get_column("id").to_list() == [1, 2]


def test_pinned_snapshot_calls_public_evaluator_once(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable

    root = tmp_path / "snapshot"
    pl.DataFrame({"status": ["bad"]}).write_delta(root)
    table = DeltaTable(str(root))
    version = table.version()
    pl.DataFrame({"status": ["ok"]}).write_delta(root, mode="append")
    profile, policy = _models()
    observed = []
    engine = PolarsEngine()
    evaluate = engine.evaluate_quality

    def injected_evaluator(candidate, actual_profile, actual_policy, *, mode):
        observed.append(candidate.collect().to_dicts())
        return evaluate(candidate, actual_profile, actual_policy, mode=mode)

    monkeypatch.setattr(engine, "evaluate_quality", injected_evaluator)
    result = engine.assess_delta_snapshot(root, version, profile, policy)

    assert result.table_id == table.metadata().id
    assert result.version == version
    assert result.facts.scope_rows == 1
    assert result.facts.checks[0].outcome == "FAIL"
    assert observed == [[{"status": "bad"}]]


def test_pinned_snapshot_rejects_file_changed_during_evaluation(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable

    root = tmp_path / "snapshot"
    pl.DataFrame({"status": ["bad"]}).write_delta(root)
    table = DeltaTable(str(root))
    profile, policy = _models()
    engine = PolarsEngine()
    evaluate = engine.evaluate_quality
    data_file = Path(table.file_uris()[0])

    def mutate_after_evaluation(candidate, actual_profile, actual_policy, *, mode):
        evaluation = evaluate(candidate, actual_profile, actual_policy, mode=mode)
        identity = data_file.stat()
        with data_file.open("r+b") as stream:
            first = stream.read(1)
            stream.seek(0)
            stream.write(b"X" if first != b"X" else b"Y")
            stream.flush()
        os.utime(data_file, ns=(identity.st_atime_ns, identity.st_mtime_ns + 1_000_000_000))
        return evaluation

    monkeypatch.setattr(engine, "evaluate_quality", mutate_after_evaluation)
    with pytest.raises(EngineError) as error:
        engine.assess_delta_snapshot(root, table.version(), profile, policy)
    assert _reason(error) == "SNAPSHOT_CHANGED"
