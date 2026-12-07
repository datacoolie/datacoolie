"""Abstract base class for DataFrame engines.

``BaseEngine[DF]`` is a generic ABC parameterised by DataFrame type.
Concrete implementations bind ``DF`` to their native frame type (Spark
``DataFrame`` or Polars ``LazyFrame``).

Section layout
--------------
- **Construction** — ``__init__``, ``platform``, ``set_platform``
- **Read** — ``read_parquet``, ``read_delta``, ``read_iceberg``, ``read_csv``,
  ``read_json``, ``read_jsonl``, ``read_avro``, ``read_excel``, ``read_path``, ``read_database``,
  ``create_dataframe``, ``execute_sql``, ``read_table``
- **Write** — ``write_to_path``, ``write_to_table``
- **Merge** — ``merge_to_path``, ``merge_overwrite_to_path``,
  ``merge_to_table``, ``merge_overwrite_to_table``
- **Transform** — ``add_column``, ``drop_columns``, ``select_columns``,
  ``rename_column``, ``filter_rows``, ``apply_watermark_filter``,
  ``deduplicate``, ``deduplicate_by_rank``, ``cast_column``
- **System columns** — ``add_system_columns``, ``add_file_info_columns``,
  ``remove_system_columns``, ``convert_timestamp_ntz_to_timestamp``
- **Metrics** — ``count_rows``, ``is_empty``, ``get_columns``,
  ``get_schema``, ``get_max_values``, ``get_count_and_max_values``
- **Quality** — optional evaluation, row routing, pinned snapshot and Inline C2 storage
- **Maintenance** — ``table_exists_by_path``, ``table_exists_by_name``,
  ``get_history_by_path``, ``get_history_by_name``,
  ``compact_by_path``, ``compact_by_name``,
  ``cleanup_by_path``, ``cleanup_by_name``
- **Navigation** (concrete dispatchers) — ``read``, ``write``, ``merge``,
  ``merge_overwrite``, ``replace_window``, ``exists``, ``get_history``,
  ``compact``, ``cleanup``
- **SCD Type 2** — ``scd2_to_path``, ``scd2_to_table``, ``scd2``
"""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
import sys
from typing import Any, Dict, Generic, List, Literal, Optional, Tuple, TypeVar

from datacoolie.core.constants import SystemColumn, Format
from datacoolie.core.exceptions import ConfigurationError, EngineError, TransformError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines.contracts.quality import (
    InlineQualityStorage,
    QualityCapability,
    QualityEvaluation,
    QualityMode,
    QualityRowSplit,
    QualitySnapshotEvaluation,
)
from datacoolie.engines.contracts.windows import WindowSpec, normalize_window
from datacoolie.platforms.base import BasePlatform, FileInfo
from datacoolie.utils.path_utils import normalize_path

# DataFrame type variable — bound to nothing so any DF library can be used.
DF = TypeVar("DF")


class BaseEngine(ABC, Generic[DF]):
    """Engine abstraction for DataFrame-based read / write / transform.

    Type parameter *DF* is the concrete DataFrame class
    (e.g. ``pyspark.sql.DataFrame`` or ``polars.LazyFrame``).
    """

    # ==================================================================
    # Construction
    # ==================================================================

    def __init__(self, platform: Optional[BasePlatform] = None) -> None:
        self._platform = platform

    @property
    def platform(self) -> Optional[BasePlatform]:
        """The platform attached to this engine, if any."""
        return self._platform

    def set_platform(self, platform: BasePlatform) -> None:
        """Attach a platform once; replacement would split execution state."""
        if platform is None:
            raise ConfigurationError("Engine platform must be a non-null instance")
        if self._platform is None:
            self._platform = platform
            return
        if self._platform is not platform:
            raise ConfigurationError(
                "Engine platform is already bound to a different instance"
            )

    # ------------------------------------------------------------------
    # Format → file extension mapping (only exceptions to f".{fmt}")
    # ------------------------------------------------------------------

    FORMAT_EXTENSIONS: Dict[str, str] = {
        Format.EXCEL.value: ".xlsx",
    }

    # ------------------------------------------------------------------
    # Driver-specific connection keys
    # ------------------------------------------------------------------
    # Keys that are specific to JDBC or native database drivers and should
    # not leak into higher-level connection APIs (e.g. connectorx).
    # Spark embeds these into the JDBC URL; Polars strips them.
    # Extend this set when adding new driver-specific options.

    DRIVER_CONNECTION_KEYS: frozenset[str] = frozenset(
        {
            "encrypt",
            "trustServerCertificate",
            "hostNameInCertificate",
        }
    )

    # ------------------------------------------------------------------
    # File path helpers
    # ------------------------------------------------------------------

    def _resolve_file_paths(
        self,
        path: str | list[str],
        extension: str | tuple[str, ...],
    ) -> list[str]:
        """Resolve directory paths to concrete file paths with the given extension.

        When a path already ends with *extension* it is returned as-is.
        Otherwise :attr:`platform` is used to list all files matching
        *extension* under that directory path.
        """
        extensions = (extension,) if isinstance(extension, str) else extension
        json_format = any(ext in {".json", ".jsonl"} for ext in extensions)
        resolved: list[str] = []
        inputs = path if isinstance(path, list) else [path]
        if json_format:
            inputs = list({normalize_path(p): p for p in inputs}.values())
        for p in inputs:
            if p.endswith(extensions) or (
                json_format and self._platform is not None
                and self._existing_json_file_info(p) is not None
            ):
                resolved.append(p)
            else:
                resolved.extend(
                    fi.path
                    for fi in sorted(
                        self._platform.list_files(
                            p, extension=extensions[0] if len(extensions) == 1 else None
                        ),
                        key=lambda fi: fi.path,
                    )
                    if (not json_format or not fi.is_dir)
                    and (len(extensions) == 1 or fi.path.endswith(extensions))
                )
        return list({normalize_path(p): p for p in resolved}.values()) if json_format else resolved

    def file_extensions(self, fmt: str) -> tuple[str, ...]:
        """Suffixes for framework discovery; subclass overrides are authoritative."""
        if fmt in self.FORMAT_EXTENSIONS:
            return (self.FORMAT_EXTENSIONS[fmt],)
        return (".jsonl", ".json") if fmt == "jsonl" else (f".{fmt}",)

    def list_format_files(self, path: str, fmt: str, *, recursive: bool = False) -> list[FileInfo]:
        """Discover one directory, or honor an explicit JSON file with its metadata."""
        if fmt in {"json", "jsonl"}:
            explicit_file = self._existing_json_file_info(path)
            if explicit_file is not None:
                return [explicit_file]
        extensions = self.file_extensions(fmt)
        files = self.platform.list_files(
            path, extension=extensions[0] if len(extensions) == 1 else None,
            recursive=recursive,
        )
        return [
            fi for fi in files
            if not fi.is_dir and (len(extensions) == 1 or fi.path.endswith(extensions))
        ]

    def _existing_json_file_info(self, path: str) -> FileInfo | None:
        """Honor platform-relative file paths and their canonical metadata."""
        if not self.platform.file_exists(path):
            return None
        return self.platform.get_file_info(path)

    # ==================================================================
    # Column resolution
    # ==================================================================

    @staticmethod
    def resolve_column_name(actual_columns: List[str], column: str) -> str:
        """Return the actual column name matching *column* case-insensitively.

        If *column* already matches an element of *actual_columns* exactly it
        is returned as-is (fast path).  Otherwise a case-insensitive scan is
        performed using ``lower()`` against *actual_columns*, selecting the
        first match in supplied order when several spellings match.

        Args:
            actual_columns: Column names present in the DataFrame schema.
            column: User-supplied column name (potentially wrong case).

        Returns:
            The exact column name from *actual_columns*.

        Raises:
            EngineError: If no case-insensitive match is found.
        """
        if column in actual_columns:
            return column
        lower = column.lower()
        for actual in actual_columns:
            if actual.lower() == lower:
                return actual
        raise EngineError(
            f"Column {column!r} not found",
            details={"available_columns": actual_columns},
        )

    @staticmethod
    def resolve_column_names(
        actual_columns: List[str], columns: List[str]
    ) -> List[str]:
        """Resolve a list of column names case-insensitively.

        Delegates to the concrete :meth:`BaseEngine.resolve_column_name` for
        each entry, preserving requested order and duplicates. Subclass overrides
        of the singular helper do not change this static default dispatch.

        Args:
            actual_columns: Column names present in the DataFrame schema.
            columns: User-supplied column names.

        Returns:
            List of exact column names from *actual_columns*.

        Raises:
            EngineError: If any column is not found.
        """
        return [BaseEngine.resolve_column_name(actual_columns, c) for c in columns]

    # ==================================================================
    # Read
    # ==================================================================

    @abstractmethod
    def read_parquet(
        self,
        path: str | list[str],
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read Parquet file(s) into a DataFrame."""

    @abstractmethod
    def read_delta(
        self,
        path: str,
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read a Delta Lake table into a DataFrame."""

    @abstractmethod
    def read_iceberg(
        self,
        path: str,
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read an Iceberg table into a DataFrame."""

    @abstractmethod
    def read_csv(
        self,
        path: str | list[str],
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read CSV file(s) into a DataFrame."""

    @abstractmethod
    def read_json(
        self,
        path: str | list[str],
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read JSON file(s) into a DataFrame."""

    @abstractmethod
    def read_jsonl(
        self,
        path: str | list[str],
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read JSONL (newline-delimited JSON) file(s) into a DataFrame."""

    @abstractmethod
    def read_avro(
        self,
        path: str | list[str],
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read Avro file(s) into a DataFrame."""

    @abstractmethod
    def read_excel(
        self,
        path: str | list[str],
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read Excel file(s) into a DataFrame."""

    @abstractmethod
    def read_path(
        self,
        path: str | list[str],
        fmt: str,
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read a file or directory at *path* using the given format.

        This is the unified path-based reader.  Implementations should
        dispatch to the appropriate format reader (``read_delta``,
        ``read_parquet``, etc.) based on *fmt*.

        Args:
            path: File or directory path (scalar or list for multi-path reads).
            fmt: Format string — ``"delta"``, ``"iceberg"``, ``"parquet"``,
                ``"csv"``, or ``"json"``.
            options: Additional reader options.

        Raises:
            EngineError: If the format is not supported.
        """

    @abstractmethod
    def read_database(
        self,
        *,
        table: Optional[str] = None,
        query: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> DF:
        """Read from an external database.

        Exactly one of ``table`` or ``query`` must be provided.

        Args:
            table: Plain table or view name (e.g. ``"schema.orders"``).
            query: Full SQL query (e.g. ``"SELECT * FROM orders WHERE id > 100"``).
            options: All connection and reader settings in one flat dict.
                Must include at minimum ``url`` and ``driver``.
                May also carry JDBC tuning keys such as ``fetchsize``,
                ``numPartitions``, ``partitionColumn``, etc.

        In Spark this maps to ``spark.read.format("jdbc").option(...).load()``.
        Use this for reading from *external* databases.  For running
        queries in the engine's own SQL context, use :meth:`execute_sql`.
        """

    @abstractmethod
    def create_dataframe(
        self,
        records: List[Dict[str, Any]],
    ) -> DF:
        """Create a DataFrame from a list of dicts.

        Records may have different keys (heterogeneous schema).  Missing
        fields are filled with ``null`` so that the resulting DataFrame
        has the union of all keys as its columns.

        Args:
            records: List of flat dicts.  Values may be ``None``.

        Returns:
            A DataFrame with one row per record and one column per
            distinct key across all records.
        """

    @abstractmethod
    def execute_sql(
        self,
        sql: str,
        parameters: Optional[Dict[Any, Any]] = None,
    ) -> DF:
        """Execute a SQL query and return a DataFrame."""

    @abstractmethod
    def read_table(
        self,
        table_name: str,
        fmt: str = "delta",
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read a named table and return a DataFrame.

        Args:
            table_name: Fully qualified table name
                (e.g. ``"`catalog`.`db`.`schema`.`table`"``).
            fmt: Table format (``"delta"``, ``"iceberg"``, etc.).
            options: Additional read options.
        """

    # ==================================================================
    # Write
    # ==================================================================

    @abstractmethod
    def write_to_path(
        self,
        df: DF,
        path: str,
        mode: str,
        fmt: str,
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Write a DataFrame to a path."""

    @abstractmethod
    def write_to_table(
        self,
        df: DF,
        table_name: str,
        mode: str,
        fmt: str,
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Write a DataFrame to a named table using DataFrameWriterV2.

        Args:
            df: DataFrame to write.
            table_name: Fully qualified table name (e.g. ``catalog.db.schema.table``).
            mode: Write mode — ``LoadType.OVERWRITE`` (``"overwrite"``),
                ``LoadType.APPEND`` (``"append"``), or ``LoadType.FULL_LOAD`` (``"full_load"``).
            fmt: Table format (``"delta"``, ``"iceberg"``).
            partition_columns: Optional partition column names.
            options: Additional writer options.
        """

    # ==================================================================
    # Merge
    # ==================================================================

    @abstractmethod
    def merge_to_path(
        self,
        df: DF,
        path: str,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Merge (upsert) a DataFrame into a table at *path*."""

    @abstractmethod
    def merge_overwrite_to_path(
        self,
        df: DF,
        path: str,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
        write_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Merge with full-row overwrite (rolling overwrite / SCD1-style).

        Existing rows matching merge keys are *deleted* and re-inserted
        from the source DataFrame.
        """

    @abstractmethod
    def merge_to_table(
        self,
        df: DF,
        table_name: str,
        merge_keys: List[str],
        fmt: str,
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Merge (upsert) a DataFrame into a named table via SQL MERGE.

        Args:
            df: Source DataFrame.
            table_name: Fully qualified target table name.
            merge_keys: Join columns for the merge condition.
            fmt: Table format.
            partition_columns: Optional partition column names.
            options: Additional options.
        """

    @abstractmethod
    def merge_overwrite_to_table(
        self,
        df: DF,
        table_name: str,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
        write_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Merge-overwrite (delete + append) a named table via SQL MERGE + WriterV2.

        Args:
            df: Source DataFrame.
            table_name: Fully qualified target table name.
            merge_keys: Join columns for the delete condition.
            fmt: Table format.
            partition_columns: Optional partition column names.
            options: Additional options.
        """

    # ==================================================================
    # Transform
    # ==================================================================

    @abstractmethod
    def add_column(self, df: DF, column_name: str, expression: str) -> DF:
        """Add (or replace) a column using a SQL expression."""

    @abstractmethod
    def drop_columns(self, df: DF, columns: List[str]) -> DF:
        """Drop one or more columns from a DataFrame."""

    @abstractmethod
    def select_columns(self, df: DF, columns: List[str]) -> DF:
        """Return *df* with only the given *columns*, in the specified order."""

    @abstractmethod
    def rename_column(self, df: DF, old_name: str, new_name: str) -> DF:
        """Rename a column."""

    def rename_columns(self, df: DF, mapping: Dict[str, str]) -> DF:
        """Rename multiple columns.

        Engines can override this compatibility fallback with a native batch
        operation. Keeping the default concrete avoids breaking third-party
        engines that only implement :meth:`rename_column`.
        """
        for old_name, new_name in mapping.items():
            df = self.rename_column(df, old_name, new_name)
        return df

    @staticmethod
    def _coerce_scalar_literal(
        value: Any,
        *,
        kind: str,
        field_path: str,
        column: str,
        minimum: int | None = None,
        maximum: int | None = None,
        precision: int | None = None,
        scale: int | None = None,
        timezone_aware: bool | None = None,
    ) -> Any:
        """Strictly coerce a scalar before an adapter builds a native literal."""
        details = {"field": field_path, "column": column, "target_type": kind}

        if kind == "string":
            if isinstance(value, str):
                return value
            BaseEngine._raise_literal_error(details, value)

        if kind == "boolean":
            if isinstance(value, bool):
                return value
            BaseEngine._raise_literal_error(details, value)

        if kind == "integer":
            if not isinstance(value, int) or isinstance(value, bool):
                BaseEngine._raise_literal_error(details, value)
            if (minimum is not None and value < minimum) or (
                maximum is not None and value > maximum
            ):
                raise TransformError(
                    "Transformer literal is outside the target integer range",
                    details={**details, "minimum": minimum, "maximum": maximum},
                )
            return value

        if kind == "float":
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                BaseEngine._raise_literal_error(details, value)
            result = float(value)
            if not math.isfinite(result):
                raise TransformError(
                    "Transformer float literal must be finite",
                    details=details,
                )
            return result

        if kind == "decimal":
            if not isinstance(value, (int, str)) or isinstance(value, bool):
                BaseEngine._raise_literal_error(details, value)
            try:
                result = Decimal(value)
            except (InvalidOperation, ValueError) as exc:
                raise TransformError(
                    "Invalid transformer decimal literal",
                    details=details,
                ) from exc
            if not result.is_finite():
                raise TransformError(
                    "Transformer decimal literal must be finite",
                    details=details,
                )
            BaseEngine._validate_decimal_literal(
                result,
                precision,
                scale,
                details,
            )
            return result

        if kind == "date":
            if isinstance(value, datetime):
                BaseEngine._raise_literal_error(details, value)
            if isinstance(value, date):
                return value
            if isinstance(value, str):
                try:
                    return date.fromisoformat(value)
                except ValueError as exc:
                    raise TransformError(
                        "Invalid ISO date transformer literal",
                        details=details,
                    ) from exc
            BaseEngine._raise_literal_error(details, value)

        if kind == "timestamp":
            if isinstance(value, datetime):
                result = value
            elif isinstance(value, str):
                try:
                    result = datetime.fromisoformat(value)
                except ValueError as exc:
                    raise TransformError(
                        "Invalid ISO timestamp transformer literal",
                        details=details,
                    ) from exc
            else:
                BaseEngine._raise_literal_error(details, value)
            is_aware = result.utcoffset() is not None
            if timezone_aware is not None and is_aware != timezone_aware:
                expected = "timezone-aware" if timezone_aware else "timezone-naive"
                raise TransformError(
                    f"Transformer timestamp literal must be {expected}",
                    details=details,
                )
            return result

        raise TransformError(
            "Transformer literal target type is unsupported",
            details=details,
        )

    @staticmethod
    def _raise_literal_error(details: Dict[str, Any], value: Any) -> None:
        raise TransformError(
            "Transformer literal is incompatible with the target column",
            details={**details, "value_type": type(value).__name__},
        )

    @staticmethod
    def _validate_decimal_literal(
        value: Decimal,
        precision: int | None,
        scale: int | None,
        details: Dict[str, Any],
    ) -> None:
        if precision is None or scale is None:
            return
        _, digits, exponent = value.as_tuple()
        fractional_digits = max(-exponent, 0)
        integer_digits = max(len(digits) + exponent, 0)
        if fractional_digits > scale or integer_digits > precision - scale:
            raise TransformError(
                "Transformer decimal literal exceeds target precision or scale",
                details={**details, "precision": precision, "scale": scale},
            )

    def apply_value_rule(
        self, df: DF, rule: Any, *, missing_column_policy: str = "error"
    ) -> DF:
        """Apply one typed value rule using engine-native expressions.

        Built-in engines preflight all targets and add at most one native
        projection for the rule, regardless of the number of target columns.
        """
        raise EngineError(f"{type(self).__name__} does not support value_rules")

    def apply_masking_rule(
        self, df: DF, rule: Any, *, missing_column_policy: str = "error"
    ) -> DF:
        """Apply one typed masking rule in one engine-native projection."""
        raise EngineError(f"{type(self).__name__} does not support masking_rules")

    def add_hash_column(self, df: DF, definition: Any) -> DF:
        """Add a stable hash column using an engine-native expression."""
        raise EngineError(f"{type(self).__name__} does not support hash_columns")

    @abstractmethod
    def filter_rows(self, df: DF, condition: str) -> DF:
        """Filter rows using a SQL expression."""

    @abstractmethod
    def apply_watermark_filter(
        self,
        df: DF,
        watermark_columns: List[str],
        watermark_start: Dict[str, Any],
        *,
        start_operator: str = ">",
        watermark_end: Optional[Dict[str, Any]] = None,
        end_operator: str = "<",
    ) -> DF:
        """Filter rows by watermark bounds (lower, upper, or both).

        Builds an OR condition across watermark columns. When only lower
        bound is provided: ``col1 {op} val1 OR col2 {op} val2 ...``

        When *watermark_end* is provided, builds per-column windowed
        conditions OR'd across columns:
        ``(col1 > lower1 AND col1 < upper1) OR (col2 > lower2 AND col2 < upper2)``

        Per-column edge cases when watermark_end is set:
        - lower has col, upper has col → ``col > lower AND col < upper``
        - lower has col, upper missing → ``col > lower`` (no ceiling)
        - lower missing, upper has col → ``col < upper`` (no floor)
        - both missing → skip column

        Args:
            df: Input DataFrame.
            watermark_columns: Column names to compare.
            watermark_start: ``{column: threshold_value}`` lower-bound mapping.
            start_operator: Comparison operator for lower bound, ``">"``
                (exclusive, default) or ``">="`` (inclusive, replay).
            watermark_end: Optional upper-bound mapping. When provided,
                builds a [lower, upper) window per column.
            end_operator: Comparison operator for upper bound, ``"<"``
                (exclusive, default) or ``"<="`` (inclusive).

        Returns:
            Filtered DataFrame.
        """

    @abstractmethod
    def deduplicate(
        self,
        df: DF,
        partition_columns: List[str],
        order_columns: Optional[List[str]] = None,
        order: str = "desc",
    ) -> DF:
        """Remove duplicate rows.

        Uses ``ROW_NUMBER()`` window partitioned by *partition_columns*
        and ordered by *order_columns*.
        """

    @abstractmethod
    def deduplicate_by_rank(
        self,
        df: DF,
        partition_columns: List[str],
        order_columns: List[str],
        order: str = "desc",
    ) -> DF:
        """Deduplicate using ``RANK()``, keeping ties."""

    @abstractmethod
    def cast_column(
        self,
        df: DF,
        column_name: str,
        target_type: str,
        fmt: Optional[str] = None,
        *,
        type_system: Optional[str] = None,
        precision: Optional[int] = None,
        scale: Optional[int] = None,
    ) -> DF:
        """Cast a column using an authored source datatype declaration.

        ``target_type`` is retained as the positional parameter name for the
        public engine contract, but it is interpreted as the source
        declaration by the concrete adapter.  The adapter resolves it once
        using ``type_system`` and then constructs its native datatype.
        """

    # ==================================================================
    # System columns
    # ==================================================================

    @abstractmethod
    def add_system_columns(
        self,
        df: DF,
        author: Optional[str] = None,
        dataflow_run_id: Optional[str] = None,
    ) -> DF:
        """Add framework audit columns and an optional dataflow run ID."""

    @abstractmethod
    def add_file_info_columns(
        self,
        df: DF,
        file_infos: Optional[List[FileInfo]] = None,
    ) -> DF:
        """Add ``__file_name``, ``__file_path``, ``__file_modification_time``.

        Engines that embed the source path at scan time (e.g. Polars via
        ``include_file_paths``) map *file_infos* onto the already-present
        ``__file_path`` column to inject ``__file_name`` and
        ``__file_modification_time``.  Engines with native metadata support
        (e.g. Spark ``_metadata``) ignore *file_infos* entirely.

        Args:
            df: Input DataFrame — for Polars this must already contain the
                ``__file_path`` column added by the scan reader.
            file_infos: Ordered list of :class:`~datacoolie.platforms.base.FileInfo`
                objects used to resolve name / modification-time per path, or
                ``None`` when only the path itself is available.
        """

    def remove_system_columns(self, df: DF) -> DF:
        """Drop system columns (``__created_at``, etc.).

        This is a **concrete** convenience method that delegates to
        :meth:`drop_columns`.
        """
        sys_cols = list(SystemColumn)
        existing = self.get_columns(df)
        to_drop = [c for c in sys_cols if c in existing]
        return self.drop_columns(df, to_drop) if to_drop else df

    @abstractmethod
    def convert_timestamp_ntz_to_timestamp(
        self, df: DF, timezone: Optional[str] = None
    ) -> DF:
        """Convert NTZ columns to UTC using an explicit source timezone.

        Implementations must raise when an NTZ column is present but
        ``timezone`` is missing. A wall-clock value must never be silently
        treated as UTC.
        """

    # ==================================================================
    # Symlink manifest
    # ==================================================================

    @abstractmethod
    def generate_symlink_manifest(self, path: str) -> None:
        """Generate a symlink-format manifest for the Delta table at *path*.

        Creates the ``_symlink_format_manifest/`` directory alongside the
        Delta log, enabling query engines that don't natively support Delta
        (e.g. Redshift Spectrum) to read the table via
        ``SymlinkTextInputFormat``.

        Args:
            path: Root path of the Delta table.
        """

    # ==================================================================
    # Metrics
    # ==================================================================

    @abstractmethod
    def count_rows(self, df: DF) -> int:
        """Return the number of rows in *df*."""

    @abstractmethod
    def is_empty(self, df: DF) -> bool:
        """Return ``True`` if the DataFrame has zero rows."""

    @abstractmethod
    def get_columns(self, df: DF) -> List[str]:
        """Return the column names of *df*."""

    @abstractmethod
    def get_schema(self, df: DF) -> Dict[str, str]:
        """Return ``{column_name: data_type_string}``."""

    @abstractmethod
    def get_hive_schema(self, df: DF) -> Dict[str, str]:
        """Return ``{column_name: hive_type_string}`` using native type objects.

        Each engine inspects its native DataFrame schema (e.g.
        ``pyspark.sql.types``, ``polars.datatypes``) to produce
        Hive/Athena-compatible DDL type strings directly — no string
        parsing required.
        """

    @abstractmethod
    def get_max_values(
        self,
        df: DF,
        columns: List[str],
    ) -> Dict[str, Any]:
        """Return the maximum value for each of *columns*."""

    @abstractmethod
    def get_count_and_max_values(
        self,
        df: DF,
        columns: List[str],
    ) -> Tuple[int, Dict[str, Any]]:
        """Return ``(row_count, {column: max_value})`` in one pass."""

    # ==================================================================
    # Quality
    # ==================================================================

    def quality_capabilities(self) -> frozenset[QualityCapability]:
        """Return opt-in native Quality operations without reading or writing data."""
        return frozenset()

    def _unsupported_quality(self, capability: QualityCapability) -> EngineError:
        return EngineError(
            f"{type(self).__name__} does not support Quality {capability.value}",
            details={"reason_code": "QUALITY_ENGINE_UNSUPPORTED", "capability": capability.value},
        )

    def evaluate_quality(
        self, frame: DF, profile: QualityProfile, policy: QualityPolicy, *, mode: QualityMode,
    ) -> QualityEvaluation:
        """Evaluate one stable candidate using the shared Quality semantics.

        A policy failure is returned in the evaluation facts. Use
        ``quality_capabilities`` during preflight before opening the input.
        """
        raise self._unsupported_quality(QualityCapability.EVALUATION)

    def route_quality_rows(self, frame: DF, evaluation: QualityEvaluation) -> QualityRowSplit[DF]:
        """Split a candidate with complete evidence from its own evaluation.

        Implementations reject missing evidence, evidence from a different
        engine or candidate, and evidence whose stage lifetime has ended.
        """
        raise self._unsupported_quality(QualityCapability.ROW_ROUTING)

    def assess_delta_snapshot(
        self, path: Path, version: int, profile: QualityProfile, policy: QualityPolicy,
    ) -> QualitySnapshotEvaluation:
        """Run Standalone evaluation while verifying the pinned snapshot's identity."""
        raise self._unsupported_quality(QualityCapability.PINNED_DELTA_SNAPSHOT)

    def inline_quality_storage(self) -> InlineQualityStorage[DF]:
        """Return the physical adapter for a qualified Inline C2 profile."""
        raise self._unsupported_quality(QualityCapability.INLINE_C2)

    def quality_delta_table_head(self, path: Path) -> tuple[str, int]:
        """Read the Delta table ID and head version for prior ACK verification."""
        raise self._unsupported_quality(QualityCapability.DELTA_TABLE_HEAD)

    # ==================================================================
    # Maintenance
    # ==================================================================

    @abstractmethod
    def table_exists_by_path(self, path: str, *, fmt: str = "delta") -> bool:
        """Return ``True`` if a table exists at *path*."""

    @abstractmethod
    def table_exists_by_name(self, table_name: str, *, fmt: str = "delta") -> bool:
        """Return ``True`` if a named table exists in the catalog."""

    @abstractmethod
    def get_history_by_path(
        self,
        path: str,
        limit: int = 1,
        start_time: Optional[datetime] = None,
        *,
        end_time: Optional[datetime] = None,
        fmt: str = "delta",
    ) -> List[Dict[str, Any]]:
        """Return audit history entries for the table at *path*.

        Args:
            path: Table location.
            limit: Maximum number of history entries to return.
            start_time: If provided, only return entries whose
                ``timestamp`` is >= *start_time*.
            end_time: If provided, only return entries whose
                ``timestamp`` is <= *end_time*.
            fmt: Table format (``"delta"`` or ``"iceberg"``).
        """

    @abstractmethod
    def get_history_by_name(
        self,
        table_name: str,
        limit: int = 1,
        start_time: Optional[datetime] = None,
        *,
        end_time: Optional[datetime] = None,
        fmt: str = "delta",
    ) -> List[Dict[str, Any]]:
        """Return audit history entries for a named table.

        Args:
            table_name: Fully qualified table name.
            limit: Maximum number of history entries to return.
            start_time: If provided, only return entries whose
                ``timestamp`` / ``made_current_at`` is >= *start_time*.
            end_time: If provided, only return entries whose
                ``timestamp`` / ``made_current_at`` is <= *end_time*.
            fmt: Table format (``"delta"`` or ``"iceberg"``).
        """

    @abstractmethod
    def compact_by_path(
        self, path: str, *, fmt: str = "delta", options: Optional[Dict[str, Any]] = None
    ) -> None:
        """Run compaction (``OPTIMIZE`` or equivalent) on the table at *path*."""

    @abstractmethod
    def compact_by_name(
        self,
        table_name: str,
        *,
        fmt: str = "delta",
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Run compaction (``OPTIMIZE`` or equivalent) on a named table."""

    @abstractmethod
    def cleanup_by_path(
        self,
        path: str,
        retention_hours: int = 168,
        *,
        fmt: str = "delta",
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Run cleanup (``VACUUM`` or equivalent) on the table at *path*."""

    @abstractmethod
    def cleanup_by_name(
        self,
        table_name: str,
        retention_hours: int = 168,
        *,
        fmt: str = "delta",
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Run cleanup (``VACUUM`` or equivalent) on a named table."""

    # ==================================================================
    # Navigation
    # ==================================================================

    def read(
        self,
        fmt: str,
        *,
        table_name: Optional[str] = None,
        path: Optional[str | list[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> DF:
        """Read data by table name (preferred) or by path.

        Args:
            fmt: Format string — ``"delta"``, ``"parquet"``, ``"csv"``, or ``"json"``.
            table_name: Fully qualified table name.  Takes precedence over *path*.
            path: File or directory path (used when *table_name* is not given).
            options: Additional reader options.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided, or if
                the format has no path reader.
        """
        if table_name:
            return self.read_table(table_name, fmt=fmt, options=options)
        if path:
            _format_readers = {
                Format.DELTA.value: self.read_delta,
                Format.ICEBERG.value: self.read_iceberg,
                Format.PARQUET.value: self.read_parquet,
                Format.CSV.value: self.read_csv,
                Format.JSON.value: self.read_json,
                Format.JSONL.value: self.read_jsonl,
                Format.AVRO.value: self.read_avro,
                Format.EXCEL.value: self.read_excel,
            }
            reader = _format_readers.get(fmt.lower())
            if reader is not None:
                return reader(path, options)  # type: ignore[arg-type]
            return self.read_path(path, fmt, options)
        raise EngineError("read() requires table_name or path")

    def preferred_target_addressing(
        self, *, fmt: str, table_name: Optional[str], path: Optional[str]
    ) -> Optional[Literal["table", "path"]]:
        """Pure target preference matching this engine's table-first dispatch."""
        return "table" if table_name else "path" if path else None

    def target_name_identity(self, *, fmt: str, table_name: str) -> Optional[Tuple[str, str]]:
        """Return qualified (backend scope, native name), or None if unknown.

        This concrete extension hook adds no abstract requirement to plugins.
        Implementations may inspect borrowed loaded resources, never load them.
        """
        return None

    def write(
        self,
        df: DF,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        mode: str,
        fmt: str,
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Write *df* to a table name (preferred) or to a path.

        Args:
            df: DataFrame to write.
            table_name: Target table name.  Takes precedence over *path*.
            path: Target file path (used when *table_name* is not given).
            mode: Write mode (``"overwrite"``, ``"append"``, …).
            fmt: Table / file format.
            partition_columns: Optional partition column names.
            options: Additional writer options.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        if table_name:
            self.write_to_table(
                df,
                table_name,
                mode=mode,
                fmt=fmt,
                partition_columns=partition_columns,
                options=options,
            )
        elif path:
            self.write_to_path(
                df,
                path,
                mode=mode,
                fmt=fmt,
                partition_columns=partition_columns,
                options=options,
            )
        else:
            raise EngineError("write() requires table_name or path")

    def merge(
        self,
        df: DF,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Merge (upsert) *df* into a table name (preferred) or a path.

        Args:
            df: Source DataFrame.
            table_name: Target table name.  Takes precedence over *path*.
            path: Target file path (used when *table_name* is not given).
            merge_keys: Join columns for the merge condition.
            fmt: Table / file format.
            partition_columns: Optional partition column names.
            options: Additional options.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        if table_name:
            self.merge_to_table(
                df,
                table_name,
                merge_keys=merge_keys,
                fmt=fmt,
                partition_columns=partition_columns,
                options=options,
            )
        elif path:
            self.merge_to_path(
                df,
                path,
                merge_keys=merge_keys,
                fmt=fmt,
                partition_columns=partition_columns,
                options=options,
            )
        else:
            raise EngineError("merge() requires table_name or path")

    def merge_overwrite(
        self,
        df: DF,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
        write_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Merge-overwrite (delete + append) into a table name (preferred) or a path.

        Args:
            df: Source DataFrame.
            table_name: Target table name.  Takes precedence over *path*.
            path: Target file path (used when *table_name* is not given).
            merge_keys: Join columns for the delete condition.
            fmt: Table / file format.
            partition_columns: Optional partition column names.
            options: Additional options.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        if table_name:
            kwargs = {
                "merge_keys": merge_keys,
                "fmt": fmt,
                "partition_columns": partition_columns,
                "options": options,
            }
            if write_options is not None:
                kwargs["write_options"] = write_options
            self.merge_overwrite_to_table(df, table_name, **kwargs)
        elif path:
            kwargs = {
                "merge_keys": merge_keys,
                "fmt": fmt,
                "partition_columns": partition_columns,
                "options": options,
            }
            if write_options is not None:
                kwargs["write_options"] = write_options
            self.merge_overwrite_to_path(df, path, **kwargs)
        else:
            raise EngineError("merge_overwrite() requires table_name or path")

    def delete_by_window(
        self,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        window: WindowSpec,
        fmt: str = "delta",
    ) -> None:
        """Delete all rows within the given column value window.

        Used by ``replace_by_watermark`` to remove the target scope before
        re-inserting fresh source data.

        Args:
            table_name: Target table name.  Takes precedence over *path*.
            path: Target file path (used when *table_name* is not given).
            window: Explicit immutable :class:`WindowSpec`.
            fmt: Table / file format.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        normalized = normalize_window(window)
        if table_name:
            self.delete_by_window_table(table_name, window=normalized, fmt=fmt)
        elif path:
            self.delete_by_window_path(path, window=normalized, fmt=fmt)
        else:
            raise EngineError("delete_by_window() requires table_name or path")

    def replace_window(
        self,
        df: DF,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        window: WindowSpec,
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
    ) -> None:
        """Replace rows in a bounded window with *df*.

        This is the engine-owned replacement boundary.  Backends may override
        it with a native transaction or merge implementation.  The default
        keeps the accepted portable behavior (delete then append) inside the
        engine rather than exposing two mutating calls to load strategies.
        The operation is intentionally not advertised as atomic.
        """

        normalized = normalize_window(window)
        if not normalized.bounds:
            raise EngineError("replace_window() requires at least one bound")
        if not table_name and not path:
            raise EngineError("replace_window() requires table_name or path")
        actual_columns = self.get_columns(df)
        for column, (lower, upper) in normalized.items():
            try:
                self.resolve_column_name(actual_columns, column)
            except EngineError as exc:
                raise EngineError(
                    f"replace_window() input is missing watermark column {column!r}"
                ) from exc
            if lower is None or upper is None:
                raise EngineError(
                    f"replace_window() requires non-null bounds for {column!r}"
                )
            try:
                if normalized.lower_operator in {">", ">="} and normalized.upper_operator in {"<", "<="}:
                    if lower > upper:
                        raise EngineError(
                            f"replace_window() lower bound exceeds upper bound for {column!r}"
                        )
            except TypeError as exc:
                raise EngineError(
                    f"replace_window() bounds for {column!r} are not comparable"
                ) from exc
        # A lazy source can be re-evaluated after the destructive delete.  Each
        # concrete engine supplies a backend-native stable representation; the
        # default keeps eager/test frames unchanged.
        stable_df = self._prepare_replace_window_input(df)
        try:
            input_empty = self.is_empty(stable_df)
            if table_name:
                self.delete_by_window_table(table_name, window=normalized, fmt=fmt)
                if input_empty:
                    return
                self.write_to_table(
                    stable_df,
                    table_name,
                    mode="append",
                    fmt=fmt,
                    partition_columns=partition_columns,
                    options=options,
                )
                return
            self.delete_by_window_path(path, window=normalized, fmt=fmt)
            if input_empty:
                return
            self.write_to_path(
                stable_df,
                path,
                mode="append",
                fmt=fmt,
                partition_columns=partition_columns,
                options=options,
            )
        finally:
            operation_failed = sys.exc_info()[0] is not None
            try:
                self._release_replace_window_input(stable_df, original=df)
            except Exception:
                # Cleanup must not hide the write/delete exception that
                # already explains a failed replacement.  If cleanup is the
                # only failure, preserve its signal for the caller.
                if not operation_failed:
                    raise

    def _prepare_replace_window_input(self, df: DF) -> DF:
        """Return input whose evaluation is stable across delete then append.

        Eager dataframes and test doubles are already stable.  Lazy engines
        override this hook with a native bounded materialization strategy;
        collecting to the Python driver is intentionally not the default.
        """

        return df

    def _release_replace_window_input(self, stable_df: DF, *, original: DF) -> None:
        """Release operation-owned native staging resources."""

        _ = stable_df, original

    @abstractmethod
    def delete_by_window_path(
        self,
        path: str,
        window: WindowSpec,
        fmt: str = "delta",
    ) -> None:
        """Delete rows in a path-based table within the value window."""

    @abstractmethod
    def delete_by_window_table(
        self,
        table_name: str,
        window: WindowSpec,
        fmt: str = "delta",
    ) -> None:
        """Delete rows in a named table within the value window."""

    def exists(
        self,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        fmt: str = "delta",
    ) -> bool:
        """Return ``True`` if the target table or path exists.

        Checks by table name first (via :meth:`table_exists_by_name`),
        then by path (via :meth:`table_exists_by_path`).  Returns ``False`` if
        neither is provided.

        Args:
            table_name: Fully qualified table name.
            path: Table file path.
        """
        if table_name:
            return self.table_exists_by_name(table_name, fmt=fmt)
        if path:
            return self.table_exists_by_path(path, fmt=fmt)
        return False

    def get_history(
        self,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        limit: int = 1,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        fmt: str = "delta",
    ) -> List[Dict[str, Any]]:
        """Return audit history for a table name (preferred) or a path.

        Args:
            table_name: Fully qualified table name.  Takes precedence over *path*.
            path: Table file path (used when *table_name* is not given).
            limit: Maximum number of history entries to return.
            start_time: If provided, only return entries whose timestamp is
                >= *start_time*.
            end_time: If provided, only return entries whose timestamp is
                <= *end_time*.
            fmt: Table format (``"delta"`` or ``"iceberg"``).

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        if table_name:
            return self.get_history_by_name(
                table_name, limit, start_time, end_time=end_time, fmt=fmt
            )
        if path:
            return self.get_history_by_path(
                path, limit, start_time, end_time=end_time, fmt=fmt
            )
        raise EngineError("get_history() requires table_name or path")

    def compact(
        self,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        fmt: str = "delta",
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Run compaction on a table name (preferred) or a path.

        Args:
            table_name: Fully qualified table name.  Takes precedence over *path*.
            path: Table file path (used when *table_name* is not given).
            fmt: Table format (``"delta"`` or ``"iceberg"``).
            options: Format-specific options for compaction sub-operations.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        if table_name:
            self.compact_by_name(table_name, fmt=fmt, options=options)
        elif path:
            self.compact_by_path(path, fmt=fmt, options=options)
        else:
            raise EngineError("compact() requires table_name or path")

    def prepare_maintenance_target(
        self, *, fmt: str, table_name: Optional[str] = None, path: Optional[str] = None,
    ):
        """Prepare a legacy qualified address; native adapters override binding.

        This concrete hook adds no requirements to existing engine subclasses.
        Destination policy has already selected the operative address.
        """
        from datacoolie.engines.contracts.maintenance import PreparedMaintenanceTarget
        if table_name:
            native = self.target_name_identity(fmt=fmt, table_name=table_name)
            if native is None:
                raise ConfigurationError("Unqualified maintenance target; native preparation is required")
            identity = f"{fmt}:table:{native[0]}:{native[1]}"
        elif path:
            identity = f"{fmt}:path:{normalize_path(path)}"
        else:
            raise ConfigurationError("Maintenance preparation requires a table or path")
        return PreparedMaintenanceTarget(fmt, table_name, path, identity)

    def maintenance_preparation(self):
        """Return an operation-scoped preparation callable with no shared cache."""
        def prepare(*, fmt, table_name=None, path=None, table_address=None):
            return self.prepare_maintenance_target(fmt=fmt, table_name=table_name, path=path)
        return prepare

    def execute_maintenance_action(self, prepared, *, action: str, retention_hours: int = 168):
        """Explicit native selection requires an engine implementation."""
        raise EngineError(f"{type(self).__name__} has no prepared action support for {action}")

    def maintenance_history(self, prepared, *, limit: int = 5, start_time=None, end_time=None):
        return self.get_history(table_name=prepared.table_name, path=prepared.path,
                                fmt=prepared.format, limit=limit, start_time=start_time,
                                end_time=end_time)

    def release_maintenance_target(self, prepared) -> None:
        """Default binding owns no session or catalog resources."""
        _ = prepared

    def cleanup(
        self,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        retention_hours: int = 168,
        fmt: str = "delta",
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Run cleanup on a table name (preferred) or a path.

        Args:
            table_name: Fully qualified table name.  Takes precedence over *path*.
            path: Table file path (used when *table_name* is not given).
            retention_hours: Minimum age in hours of files to retain.
            fmt: Table format (``"delta"`` or ``"iceberg"``).
            options: Format-specific options for cleanup sub-operations.

        Raises:
            EngineError: If neither *table_name* nor *path* is provided.
        """
        if table_name:
            self.cleanup_by_name(
                table_name, retention_hours=retention_hours, fmt=fmt, options=options
            )
        elif path:
            self.cleanup_by_path(
                path, retention_hours=retention_hours, fmt=fmt, options=options
            )
        else:
            raise EngineError("cleanup() requires table_name or path")

    # ==================================================================
    # SCD Type 2
    # ==================================================================

    def scd2_to_path(
        self,
        df: DF,
        path: str,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
        write_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """SCD Type 2 write to a path-based table.

        Tracks historical changes by closing existing current records
        (setting ``scd2_end_date``, ``scd2_is_current = false``) and
        inserting new versions with ``scd2_start_date``,
        ``scd2_is_current = true``.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not support scd2_to_path"
        )

    def scd2_to_table(
        self,
        df: DF,
        table_name: str,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
        write_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """SCD Type 2 write to a named table."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support scd2_to_table"
        )

    def scd2(
        self,
        df: DF,
        *,
        table_name: Optional[str] = None,
        path: Optional[str] = None,
        merge_keys: List[str],
        fmt: str = "delta",
        partition_columns: Optional[List[str]] = None,
        options: Optional[Dict[str, str]] = None,
        write_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """SCD Type 2 write to a table name (preferred) or a path."""
        if table_name:
            kwargs = {
                "merge_keys": merge_keys,
                "fmt": fmt,
                "partition_columns": partition_columns,
                "options": options,
            }
            if write_options is not None:
                kwargs["write_options"] = write_options
            self.scd2_to_table(df, table_name, **kwargs)
        elif path:
            kwargs = {
                "merge_keys": merge_keys,
                "fmt": fmt,
                "partition_columns": partition_columns,
                "options": options,
            }
            if write_options is not None:
                kwargs["write_options"] = write_options
            self.scd2_to_path(df, path, **kwargs)
        else:
            raise EngineError("scd2() requires table_name or path")
