"""Tests for datacoolie.engines.base — ABC contract tests."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
import subprocess
import sys
from typing import Optional
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from datacoolie.core.exceptions import EngineError, TransformError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines.base import BaseEngine
from datacoolie.engines.contracts.quality import QualityCapability, QualityEvaluation, QualityMode
from datacoolie.engines.contracts.windows import WindowSpec
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.platforms.fabric_platform import FabricPlatform
from datacoolie.quality import CheckFact, EvaluationFacts, GroupFact


class StubEngine(BaseEngine[dict]):
    """Minimal concrete subclass for testing the ABC contract."""

    # --- Read ---
    def read_parquet(self, path, options=None):
        raise NotImplementedError

    def read_delta(self, path, options=None):
        raise NotImplementedError

    def read_iceberg(self, path, options=None):
        raise NotImplementedError

    def read_csv(self, path, options=None):
        raise NotImplementedError

    def read_json(self, path, options=None):
        raise NotImplementedError

    def read_jsonl(self, path, options=None):
        raise NotImplementedError

    def read_avro(self, path, options=None):
        raise NotImplementedError

    def read_excel(self, path, options=None):
        raise NotImplementedError

    def read_path(self, path, fmt, options=None):
        raise NotImplementedError

    def read_database(self, *, table=None, query=None, options=None):
        raise NotImplementedError

    def create_dataframe(self, records):
        raise NotImplementedError

    def execute_sql(self, sql, parameters=None):
        raise NotImplementedError

    def read_table(self, table_name, fmt="delta", options=None):
        raise NotImplementedError

    # --- Write ---
    def write_to_path(self, df, path, mode, fmt, partition_columns=None, options=None):
        raise NotImplementedError

    def merge_to_path(
        self, df, path, merge_keys, fmt="delta", partition_columns=None, options=None
    ):
        raise NotImplementedError

    def merge_overwrite_to_path(
        self, df, path, merge_keys, fmt="delta", partition_columns=None, options=None
    ):
        raise NotImplementedError

    def write_to_table(
        self, df, table_name, mode, fmt, partition_columns=None, options=None
    ):
        raise NotImplementedError

    def merge_to_table(
        self, df, table_name, merge_keys, fmt, partition_columns=None, options=None
    ):
        raise NotImplementedError

    def merge_overwrite_to_table(
        self,
        df,
        table_name,
        merge_keys,
        fmt="delta",
        partition_columns=None,
        options=None,
    ):
        raise NotImplementedError

    def delete_by_window_path(self, path, window, fmt="delta"):
        raise NotImplementedError

    def delete_by_window_table(self, table_name, window, fmt="delta"):
        raise NotImplementedError

    # --- Transform ---
    def add_column(self, df, column_name, expression):
        raise NotImplementedError

    def drop_columns(self, df, columns):
        return {k: v for k, v in df.items() if k not in columns}

    def select_columns(self, df, columns):
        return {c: df[c] for c in columns if c in df}

    def rename_column(self, df, old_name, new_name):
        result = dict(df)
        result[new_name] = result.pop(old_name)
        return result

    def filter_rows(self, df, condition):
        raise NotImplementedError

    def apply_watermark_filter(
        self,
        df,
        watermark_columns,
        watermark_start,
        *,
        start_operator=">",
        watermark_end=None,
        end_operator="<",
    ):
        raise NotImplementedError

    def deduplicate(self, df, partition_columns, order_columns=None, keep="first"):
        raise NotImplementedError

    def deduplicate_by_rank(self, df, partition_columns, order_columns, keep="first"):
        raise NotImplementedError

    def cast_column(self, df, column_name, target_type, fmt=None):
        raise NotImplementedError

    # --- System ---
    def add_system_columns(self, df, author=None, dataflow_run_id=None):
        raise NotImplementedError

    def add_file_info_columns(self, df):
        raise NotImplementedError

    def convert_timestamp_ntz_to_timestamp(self, df, timezone=None):
        return df

    def generate_symlink_manifest(self, path):
        pass

    # --- Metrics ---
    def count_rows(self, df):
        raise NotImplementedError

    def is_empty(self, df):
        raise NotImplementedError

    def get_columns(self, df):
        return list(df.keys())

    def get_schema(self, df):
        raise NotImplementedError

    def get_hive_schema(self, df):
        raise NotImplementedError

    def get_max_values(self, df, columns):
        raise NotImplementedError

    def get_count_and_max_values(self, df, columns):
        raise NotImplementedError

    # --- Table ops ---
    def table_exists_by_path(self, path, *, fmt="delta"):
        raise NotImplementedError

    def table_exists_by_name(self, table_name, *, fmt="delta"):
        raise NotImplementedError

    def get_history_by_path(
        self, path, limit=1, start_time=None, end_time=None, *, fmt="delta"
    ):
        raise NotImplementedError

    def compact_by_path(self, path, *, fmt="delta", options=None):
        raise NotImplementedError

    def cleanup_by_path(self, path, retention_hours=168, *, fmt="delta", options=None):
        raise NotImplementedError

    # --- Table ops by name ---
    def get_history_by_name(
        self, table_name, limit=1, start_time=None, end_time=None, *, fmt="delta"
    ):
        raise NotImplementedError

    def compact_by_name(self, table_name, *, fmt="delta", options=None):
        raise NotImplementedError

    def cleanup_by_name(
        self, table_name, retention_hours=168, *, fmt="delta", options=None
    ):
        raise NotImplementedError


class TestBaseEngineContract:
    def test_cannot_instantiate_directly(self) -> None:
        with pytest.raises(TypeError):
            BaseEngine()  # type: ignore[abstract]

    def test_stub_instantiates(self) -> None:
        engine = StubEngine()
        assert isinstance(engine, BaseEngine)

    def test_abstract_method_count(self) -> None:
        # 33 abstract methods remaining after metrics moved to writers
        abstracts = getattr(BaseEngine, "__abstractmethods__", frozenset())
        assert len(abstracts) >= 31


class TestBaseEngineQualityContract:
    def test_legacy_plugin_has_no_quality_capabilities(self):
        engine = StubEngine()
        assert engine.quality_capabilities() == frozenset()

    @pytest.mark.parametrize(("method", "capability", "args", "kwargs"), [
        ("evaluate_quality", QualityCapability.EVALUATION, (None, None, None), {"mode": "inline"}),
        ("route_quality_rows", QualityCapability.ROW_ROUTING, (None, None), {}),
        ("assess_delta_snapshot", QualityCapability.PINNED_DELTA_SNAPSHOT, (None, 0, None, None), {}),
        ("inline_quality_storage", QualityCapability.INLINE_C2, (), {}),
        ("quality_delta_table_head", QualityCapability.DELTA_TABLE_HEAD, (None,), {}),
    ])
    def test_default_operations_refuse_before_touching_inputs(self, method, capability, args, kwargs):
        engine = StubEngine()
        with pytest.raises(EngineError) as error:
            getattr(engine, method)(*args, **kwargs)
        assert error.value.details == {
            "reason_code": "QUALITY_ENGINE_UNSUPPORTED", "capability": capability.value,
        }

    @pytest.mark.parametrize("mode", ["inline", "standalone"])
    def test_plugin_can_opt_into_evaluation_without_writer_capabilities(self, mode):
        profile = QualityProfile(name="profile", checks=[{"name": "minimum", "type": "row_count", "min": 2}])
        policy = QualityPolicy(
            name="policy", actions={"inline": {"action": "block"}, "standalone": {"action": "report"}},
            aggregate={"composition": {"all": ["minimum"]}},
        )
        facts = EvaluationFacts(
            checks=(CheckFact("minimum", "row_count", False, "FAIL", observed_count=1),),
            groups=(GroupFact(None, "aggregate", "FAIL"),),
            scope_rows=1, overall_verdict="FAIL", evaluation_status="COMPLETED", evaluation_complete=True,
        )

        class EvaluatingPlugin(StubEngine):
            def quality_capabilities(self) -> frozenset[QualityCapability]:
                return frozenset({QualityCapability.EVALUATION})

            def evaluate_quality(self, frame, profile, policy, *, mode: QualityMode) -> QualityEvaluation:
                policy.validate_profile(profile, mode=mode)
                return QualityEvaluation(facts)

        engine: BaseEngine[dict] = EvaluatingPlugin()
        assert engine.quality_capabilities() == frozenset({QualityCapability.EVALUATION})
        evaluation = engine.evaluate_quality({"id": [1]}, profile, policy, mode=mode)
        assert evaluation.facts is facts and evaluation.facts.overall_verdict == "FAIL"
        assert evaluation.routing_evidence is None

    def test_quality_contract_imports_without_native_backends(self):
        product_root = Path(__file__).parents[3]
        environment = os.environ.copy()
        environment["PYTHONPATH"] = str(product_root / "src")
        script = """
import sys
from importlib.abc import MetaPathFinder
from typing import get_type_hints

class BlockNativeBackends(MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'polars', 'pyspark', 'deltalake'}:
            raise AssertionError(f'Unexpected native backend import: {fullname}')

sys.meta_path.insert(0, BlockNativeBackends())
from datacoolie.engines import BaseEngine
from datacoolie.engines.contracts.quality import QualityEvaluation
from datacoolie.quality import CheckFact, EvaluationFacts, RowCensus, semantics

assert get_type_hints(BaseEngine.evaluate_quality)['return'] is QualityEvaluation
assert get_type_hints(QualityEvaluation)['facts'] is EvaluationFacts
assert semantics.CheckFact is CheckFact
assert semantics.EvaluationFacts is EvaluationFacts
assert semantics.RowCensus is RowCensus
assert set(semantics.__all__) == {
    'CheckFact', 'EvaluationFacts', 'RowCensus', 'RowCheck',
    'bind_checks', 'count_fact', 'evaluate_policy', 'row_check_fact',
}
assert all(callable(getattr(semantics, name)) for name in semantics.__all__)
"""
        result = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=product_root, env=environment,
            capture_output=True, text=True, timeout=30,
        )
        assert result.returncode == 0, result.stdout + result.stderr


class TestConcreteDefaultMethods:
    """Test the concrete methods on BaseEngine (remove_system_columns, convert_timestamp_ntz)."""

    def test_format_extensions_excel_maps_to_xlsx(self) -> None:
        engine = StubEngine()
        assert engine.FORMAT_EXTENSIONS["excel"] == ".xlsx"

    def test_format_extensions_fallback(self) -> None:
        engine = StubEngine()
        assert engine.FORMAT_EXTENSIONS.get("parquet", ".parquet") == ".parquet"

    def test_json_discovery_deduplicates_explicit_directory_overlap(self, tmp_path):
        engine = StubEngine(platform=LocalPlatform())
        path = tmp_path / "one.json"
        path.write_text("{}", encoding="utf-8")
        (tmp_path / "directory.json").mkdir()
        resolved = engine._resolve_file_paths([str(tmp_path), str(path)], ".json")
        assert len(resolved) == 1
        assert resolved[0].replace("\\", "/") == str(path).replace("\\", "/")

    def test_format_discovery_defaults_and_authoritative_overrides(self):
        engine = StubEngine()
        assert engine.file_extensions("jsonl") == (".jsonl", ".json")
        assert engine.file_extensions("json") == (".json",)
        assert engine.file_extensions("excel") == (".xlsx",)
        engine.FORMAT_EXTENSIONS = {"jsonl": ".custom", "csv": ".text"}
        assert engine.file_extensions("jsonl") == (".custom",)
        assert engine.file_extensions("csv") == (".text",)

    def test_json_discovery_handles_fabric_exists_including_directories(self):
        platform = FabricPlatform()
        platform._fs = MagicMock()
        platform._fs.exists.return_value = True
        files = [SimpleNamespace(name=name, path="Files/events/" + name, size=1, isDir=False, modifyTime=1735689600000) for name in ["one.json", "two.jsonl"]]
        folders = [SimpleNamespace(name=name, path="Files/" + name, size=0, isDir=True, modifyTime=None) for name in ["events", "empty"]]
        platform._fs.ls.side_effect = lambda path: folders if path == "Files" else [] if path == "Files/empty" else files if path == "Files/events" else [next(f for f in files if f.path == path)]
        engine = StubEngine(platform=platform)
        assert [fi.path for fi in engine.list_format_files("Files/events", "jsonl")] == [f.path for f in files]
        assert engine._resolve_file_paths("Files/events", ".json") == [files[0].path]
        assert engine._resolve_file_paths(files[1].path, ".json") == [files[1].path]
        assert engine.list_format_files(files[1].path, "json") == [platform.get_file_info(files[1].path)]
        assert engine.list_format_files("Files/empty", "jsonl") == []

    def test_json_explicit_file_with_platform_relative_path(self, tmp_path):
        (tmp_path / "explicit.jsonl").write_text("{}", encoding="utf-8")
        engine = StubEngine(platform=LocalPlatform(base_path=str(tmp_path)))
        assert engine._resolve_file_paths("explicit.jsonl", ".json") == ["explicit.jsonl"]
        assert engine.list_format_files("explicit.jsonl", "json")[0].name == "explicit.jsonl"

    def test_remove_system_columns_drops_existing(self) -> None:
        engine = StubEngine()
        df = {
            "id": 1,
            "name": "test",
            "__created_at": "2026-01-01",
            "__updated_at": "2026-01-01",
            "__updated_by": "bot",
        }
        result = engine.remove_system_columns(df)
        assert "__created_at" not in result
        assert "__updated_at" not in result
        assert "__updated_by" not in result
        assert result["id"] == 1

    def test_remove_system_columns_noop_when_absent(self) -> None:
        engine = StubEngine()
        df = {"id": 1, "name": "test"}
        result = engine.remove_system_columns(df)
        assert result == df

    def test_convert_timestamp_ntz_default_noop(self) -> None:
        engine = StubEngine()
        df = {"col": "value"}
        assert engine.convert_timestamp_ntz_to_timestamp(df) is df

    def test_rename_columns_falls_back_to_single_rename(self) -> None:
        engine = StubEngine()
        result = engine.rename_columns(
            {"first": 1, "second": 2},
            {"first": "primary", "second": "secondary"},
        )
        assert result == {"primary": 1, "secondary": 2}


@pytest.mark.parametrize(
    ("value", "kind", "kwargs", "expected"),
    [
        ("text", "string", {}, "text"),
        (True, "boolean", {}, True),
        (127, "integer", {"minimum": -128, "maximum": 127}, 127),
        (3, "float", {}, 3.0),
        ("12.30", "decimal", {"precision": 4, "scale": 2}, Decimal("12.30")),
        ("2026-08-02", "date", {}, date(2026, 8, 2)),
        (
            "2026-08-02T12:30:00+00:00",
            "timestamp",
            {"timezone_aware": True},
            datetime(2026, 8, 2, 12, 30, tzinfo=timezone.utc),
        ),
    ],
)
def test_strict_scalar_coercion_contract(
    value: object,
    kind: str,
    kwargs: dict[str, object],
    expected: object,
) -> None:
    assert (
        BaseEngine._coerce_scalar_literal(
            value,
            kind=kind,
            field_path="value_rules.value",
            column="target",
            **kwargs,
        )
        == expected
    )


@pytest.mark.parametrize(
    ("value", "kind", "kwargs"),
    [
        (1, "string", {}),
        (1, "boolean", {}),
        (True, "integer", {"minimum": -128, "maximum": 127}),
        (128, "integer", {"minimum": -128, "maximum": 127}),
        (float("nan"), "float", {}),
        ("1.234", "decimal", {"precision": 4, "scale": 2}),
        (datetime(2026, 8, 2), "date", {}),
        ("2026-08-02T12:30:00", "timestamp", {"timezone_aware": True}),
    ],
)
def test_strict_scalar_coercion_rejects_ambiguous_values(
    value: object,
    kind: str,
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(TransformError):
        BaseEngine._coerce_scalar_literal(
            value,
            kind=kind,
            field_path="value_rules.value",
            column="target",
            **kwargs,
        )


class TestNavigationMethods:
    """Test the concrete navigation dispatchers on BaseEngine."""

    class _Nav(StubEngine):
        """StubEngine that records which primitive was called last."""

        last_route: Optional[str] = None

        def read_table(self, table_name, fmt="delta", options=None):
            self.last_route = "read_table"
            return {}

        def read_iceberg(self, path, options=None):
            self.last_route = "read_iceberg"
            return {}

        def read_path(self, path, fmt, options=None):
            self.last_route = "read_path"
            return {}

        def read_delta(self, path, options=None):
            self.last_route = "read_delta"
            return {}

        def read_parquet(self, path, options=None):
            self.last_route = "read_parquet"
            return {}

        def read_avro(self, path, options=None):
            self.last_route = "read_avro"
            return {}

        def read_excel(self, path, options=None):
            self.last_route = "read_excel"
            return {}

        def write_to_table(
            self, df, table_name, mode, fmt, partition_columns=None, options=None
        ):
            self.last_route = "write_to_table"

        def write_to_path(
            self, df, path, mode, fmt, partition_columns=None, options=None
        ):
            self.last_route = "write_to_path"

        def merge_to_table(
            self, df, table_name, merge_keys, fmt, partition_columns=None, options=None
        ):
            self.last_route = "merge_to_table"

        def merge_to_path(
            self,
            df,
            path,
            merge_keys,
            fmt="delta",
            partition_columns=None,
            options=None,
        ):
            self.last_route = "merge_to_path"

        def merge_overwrite_to_table(
            self,
            df,
            table_name,
            merge_keys,
            fmt="delta",
            partition_columns=None,
            options=None,
        ):
            self.last_route = "merge_overwrite_to_table"

        def merge_overwrite_to_path(
            self,
            df,
            path,
            merge_keys,
            fmt="delta",
            partition_columns=None,
            options=None,
        ):
            self.last_route = "merge_overwrite_to_path"

        def table_exists_by_name(self, table_name, *, fmt="delta"):
            return True

        def table_exists_by_path(self, path, *, fmt="delta"):
            return False

        def get_history_by_path(
            self, path, limit=1, start_time=None, end_time=None, *, fmt="delta"
        ):
            self.last_route = "get_table_history"
            return []

        def get_history_by_name(
            self, table_name, limit=1, start_time=None, end_time=None, *, fmt="delta"
        ):
            self.last_route = "get_table_history_by_name"
            return []

        def compact_by_path(self, path, *, fmt="delta", options=None):
            self.last_route = "compact_table"

        def compact_by_name(self, table_name, *, fmt="delta", options=None):
            self.last_route = "compact_table_by_name"

        def cleanup_by_path(
            self, path, retention_hours=168, *, fmt="delta", options=None
        ):
            self.last_route = "cleanup_table"

        def cleanup_by_name(
            self, table_name, retention_hours=168, *, fmt="delta", options=None
        ):
            self.last_route = "cleanup_table_by_name"

    # --- write() ---

    def test_write_prefers_table_name(self) -> None:
        e = self._Nav()
        e.write(
            {},
            table_name="cat.db.tbl",
            path="/some/path",
            mode="overwrite",
            fmt="delta",
        )
        assert e.last_route == "write_to_table"

    def test_write_falls_back_to_path(self) -> None:
        e = self._Nav()
        e.write({}, path="/some/path", mode="overwrite", fmt="delta")
        assert e.last_route == "write_to_path"

    def test_write_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"write\(\) requires"):
            e.write({}, mode="overwrite", fmt="delta")

    # --- merge() ---

    def test_merge_prefers_table_name(self) -> None:
        e = self._Nav()
        e.merge({}, table_name="cat.db.tbl", merge_keys=["id"])
        assert e.last_route == "merge_to_table"

    def test_merge_falls_back_to_path(self) -> None:
        e = self._Nav()
        e.merge({}, path="/some/path", merge_keys=["id"])
        assert e.last_route == "merge_to_path"

    def test_merge_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"merge\(\) requires"):
            e.merge({}, merge_keys=["id"])

    # --- merge_overwrite() ---

    def test_merge_overwrite_prefers_table_name(self) -> None:
        e = self._Nav()
        e.merge_overwrite({}, table_name="cat.db.tbl", merge_keys=["id"])
        assert e.last_route == "merge_overwrite_to_table"

    def test_merge_overwrite_falls_back_to_path(self) -> None:
        e = self._Nav()
        e.merge_overwrite({}, path="/some/path", merge_keys=["id"])
        assert e.last_route == "merge_overwrite_to_path"

    def test_merge_overwrite_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"merge_overwrite\(\) requires"):
            e.merge_overwrite({}, merge_keys=["id"])

    # --- exists() ---

    def test_exists_by_table_name(self) -> None:
        e = self._Nav()
        assert e.exists(table_name="cat.db.tbl") is True

    def test_exists_by_path_returns_false(self) -> None:
        e = self._Nav()
        # stub table_exists(path) returns False
        assert e.exists(path="/some/path") is False

    def test_exists_no_args_returns_false(self) -> None:
        e = self._Nav()
        assert e.exists() is False

    # --- read() ---

    def test_read_prefers_table_name(self) -> None:
        e = self._Nav()
        e.read("delta", table_name="cat.db.tbl")
        assert e.last_route == "read_table"

    def test_read_known_format_uses_specific_reader(self) -> None:
        e = self._Nav()
        e.read("delta", path="/some/path")
        assert e.last_route == "read_delta"


    def test_read_parquet_format_uses_specific_reader(self) -> None:
        e = self._Nav()
        e.read("parquet", path="/some/path")
        assert e.last_route == "read_parquet"

    def test_read_excel_format_uses_specific_reader(self) -> None:
        e = self._Nav()
        e.read("excel", path="/some/path")
        assert e.last_route == "read_excel"

    def test_read_unknown_format_falls_back_to_read_path(self) -> None:
        e = self._Nav()
        e.read("xml", path="/some/path")
        assert e.last_route == "read_path"

    def test_read_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"read\(\) requires"):
            e.read("delta")

    # --- get_history() ---

    def test_get_history_prefers_table_name(self) -> None:
        e = self._Nav()
        e.get_history(table_name="cat.db.tbl", path="/some/path")
        assert e.last_route == "get_table_history_by_name"

    def test_get_history_falls_back_to_path(self) -> None:
        e = self._Nav()
        e.get_history(path="/some/path")
        assert e.last_route == "get_table_history"

    def test_get_history_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"get_history\(\) requires"):
            e.get_history()

    # --- compact() ---

    def test_compact_prefers_table_name(self) -> None:
        e = self._Nav()
        e.compact(table_name="cat.db.tbl", path="/some/path")
        assert e.last_route == "compact_table_by_name"

    def test_compact_falls_back_to_path(self) -> None:
        e = self._Nav()
        e.compact(path="/some/path")
        assert e.last_route == "compact_table"

    def test_compact_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"compact\(\) requires"):
            e.compact()

    # --- cleanup() ---

    def test_cleanup_prefers_table_name(self) -> None:
        e = self._Nav()
        e.cleanup(table_name="cat.db.tbl", path="/some/path")
        assert e.last_route == "cleanup_table_by_name"

    def test_cleanup_falls_back_to_path(self) -> None:
        e = self._Nav()
        e.cleanup(path="/some/path")
        assert e.last_route == "cleanup_table"

    def test_cleanup_raises_without_target(self) -> None:
        e = self._Nav()
        with pytest.raises(EngineError, match=r"cleanup\(\) requires"):
            e.cleanup()


class TestReplaceWindow:
    class _ReplaceEngine(StubEngine):
        def __init__(self) -> None:
            self.deleted: list[object] = []
            self.written: list[object] = []

        def is_empty(self, df):
            return not bool(df)

        def get_columns(self, df):
            return ["modified_at"] if not df else super().get_columns(df)

        def delete_by_window_path(self, path, window, fmt="delta"):
            self.deleted.append((path, window, fmt))

        def write_to_path(self, df, path, mode, fmt, partition_columns=None, options=None):
            self.written.append((df, path, mode, fmt))

    def test_valid_window_deletes_then_appends_inside_engine(self) -> None:
        engine = self._ReplaceEngine()
        engine.replace_window(
            {"modified_at": "2026-09-01"},
            path="/tmp/orders",
            window=WindowSpec(bounds={"modified_at": ("2026-09-01", "2026-09-02")}),
            fmt="delta",
        )
        assert len(engine.deleted) == 1
        assert len(engine.written) == 1
        assert engine.written[0][2] == "append"

    def test_empty_window_does_not_append(self) -> None:
        engine = self._ReplaceEngine()
        engine.replace_window(
            {},
            path="/tmp/orders",
            window=WindowSpec(bounds={"modified_at": ("2026-09-01", "2026-09-02")}),
            fmt="delta",
        )
        assert len(engine.deleted) == 1
        assert engine.written == []

    def test_invalid_input_fails_before_delete(self) -> None:
        engine = self._ReplaceEngine()
        with pytest.raises(EngineError, match="missing watermark column"):
            engine.replace_window(
                {"id": 1},
                path="/tmp/orders",
                window=WindowSpec(bounds={"modified_at": ("2026-09-01", "2026-09-02")}),
                fmt="delta",
            )
        assert engine.deleted == []

    def test_replace_window_releases_engine_owned_staging(self) -> None:
        engine = self._ReplaceEngine()
        released: list[object] = []

        def prepare(df):
            return {"modified_at": "stable"}

        def release(stable_df, *, original):
            released.append((stable_df, original))

        engine._prepare_replace_window_input = prepare  # type: ignore[method-assign]
        engine._release_replace_window_input = release  # type: ignore[method-assign]
        engine.replace_window(
            {"modified_at": "source"},
            path="/tmp/orders",
            window=WindowSpec(bounds={"modified_at": (1, 2)}),
            fmt="delta",
        )

        assert released == [({"modified_at": "stable"}, {"modified_at": "source"})]

    def test_cleanup_failure_does_not_hide_replace_failure(self) -> None:
        engine = self._ReplaceEngine()

        def delete(*args, **kwargs):
            raise RuntimeError("replace failed")

        def release(*args, **kwargs):
            raise RuntimeError("cleanup failed")

        engine.delete_by_window_path = delete  # type: ignore[method-assign]
        engine._release_replace_window_input = release  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="replace failed"):
            engine.replace_window(
                {"modified_at": "source"},
                path="/tmp/orders",
                window=WindowSpec(bounds={"modified_at": (1, 2)}),
            )

    def test_cleanup_failure_is_reported_when_replace_succeeds(self) -> None:
        engine = self._ReplaceEngine()

        def release(*args, **kwargs):
            raise RuntimeError("cleanup failed")

        engine._release_replace_window_input = release  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="cleanup failed"):
            engine.replace_window(
                {"modified_at": "source"},
                path="/tmp/orders",
                window=WindowSpec(bounds={"modified_at": (1, 2)}),
            )


class TestEnginesInitLazyImport:
    def test_public_exports_are_engine_contracts_only(self) -> None:
        import datacoolie.engines as eng_mod

        assert eng_mod.__all__ == ["BaseEngine", "PolarsEngine", "SparkEngine"]
        with pytest.raises(AttributeError):
            eng_mod.__getattr__("get_or_create_spark_session")

    def test_polars_engine_lazy_import(self) -> None:
        import datacoolie.engines as eng_mod

        cls = eng_mod.__getattr__("PolarsEngine")
        from datacoolie.engines.polars_engine import PolarsEngine

        assert cls is PolarsEngine

    @pytest.mark.spark
    def test_spark_engine_lazy_import(self) -> None:
        import datacoolie.engines as eng_mod

        cls = eng_mod.__getattr__("SparkEngine")
        from datacoolie.engines.spark_engine import SparkEngine

        assert cls is SparkEngine

    def test_unknown_attr_raises_attribute_error(self) -> None:
        import datacoolie.engines as eng_mod

        with pytest.raises(AttributeError):
            eng_mod.__getattr__("NoSuchEngine")


class TestBaseEngineUncoveredBranches:
    """Cover uncovered branches in base engine (lines 147-151, 922-925, 1073, 1085, 1102-1106)."""

    def testresolve_column_name_not_found_raises(self) -> None:
        """Lines 147-151: raise EngineError when column not found."""
        engine = StubEngine()
        with pytest.raises(EngineError, match="Column 'missing' not found"):
            engine.resolve_column_name(["col1", "col2"], "missing")

    def test_delete_by_window_no_args_raises(self) -> None:
        """Lines 922-925: delete_by_window raises when neither table_name nor path given."""
        engine = StubEngine()
        with pytest.raises(EngineError, match="requires table_name or path"):
            engine.delete_by_window(table_name=None, window=WindowSpec(bounds={"col": (1, 10)}))

    def test_scd2_to_path_raises_not_implemented(self) -> None:
        """Line 1073: scd2_to_path raises NotImplementedError by default."""
        engine = StubEngine()
        with pytest.raises(NotImplementedError):
            engine.scd2_to_path({}, "path", merge_keys=["id"])

    def test_scd2_to_table_raises_not_implemented(self) -> None:
        """Line 1085: scd2_to_table raises NotImplementedError by default."""
        engine = StubEngine()
        with pytest.raises(NotImplementedError):
            engine.scd2_to_table({}, "tbl", merge_keys=["id"])

    def test_scd2_dispatcher_no_args_raises(self) -> None:
        """Lines 1102-1106: scd2() raises when neither table_name nor path given."""
        engine = StubEngine()
        with pytest.raises(EngineError, match="requires table_name or path"):
            engine.scd2({}, merge_keys=["id"])


class TestBaseEngineRemainingLines:
    """Cover lines 150, 923, 1103 in base.py."""

    def _make_engine(self):
        return StubEngine()

    def testresolve_column_name_raises_when_not_found(self) -> None:
        """Line 150: resolve_column_name raises EngineError when column missing."""
        engine = self._make_engine()
        with pytest.raises(EngineError, match="not found"):
            engine.resolve_column_name(["col_a", "col_b"], "missing_col")

    def test_delete_by_window_no_table_or_path_raises(self) -> None:
        """Line 923: delete_by_window raises when both table_name and path are None."""
        engine = self._make_engine()
        with pytest.raises(EngineError, match="requires table_name or path"):
            engine.delete_by_window(table_name=None, path=None, window=WindowSpec(bounds={"col": (1, 10)}))

    def test_scd2_no_table_or_path_raises(self) -> None:
        """Line 1103: scd2() raises when both table_name and path are None."""
        import polars as pl

        engine = self._make_engine()
        df = pl.DataFrame({"id": [1], "val": ["a"]})
        with pytest.raises(EngineError, match="requires table_name or path"):
            engine.scd2(df, table_name=None, path=None, merge_keys=["id"])

@pytest.mark.parametrize('actual, requested, expected', [
    (['ID', 'id'], 'id', 'id'),
    (['ID', 'id'], 'Id', 'ID'),
    (['id', 'ID'], 'Id', 'id'),
    (['Alpha'], 'alpha', 'Alpha'),
])
def test_public_column_resolution_retains_exact_and_first_lower_match(actual, requested, expected):
    assert StubEngine().resolve_column_name(actual, requested) == expected
    assert BaseEngine.resolve_column_name(actual, requested) == expected


def test_public_column_list_retains_order_duplicates_and_static_default_dispatch():
    class Override(StubEngine):
        @staticmethod
        def resolve_column_name(actual, requested):
            return 'override'
    engine = Override()
    assert engine.resolve_column_name(['ID'], 'Id') == 'override'
    assert engine.resolve_column_names(['ID', 'id'], ['Id', 'id', 'Id']) == ['ID', 'id', 'ID']
    assert engine.resolve_column_names(['ID'], []) == []
    with pytest.raises(EngineError, match="Column 'missing' not found") as caught:
        engine.resolve_column_names(['ID'], ['missing'])
    assert caught.value.details == {'available_columns': ['ID']}
    assert 'resolve_column_name' not in BaseEngine.__abstractmethods__
    assert 'resolve_column_names' not in BaseEngine.__abstractmethods__
