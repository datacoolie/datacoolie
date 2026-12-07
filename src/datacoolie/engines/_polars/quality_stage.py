"""Bounded Parquet materialization of a writer-shaped qualification candidate."""

from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from deltalake.exceptions import DeltaError

from datacoolie.core.exceptions import ConfigurationError, EngineError
from datacoolie.engines._polars.quality_snapshot import _active_file
from datacoolie.engines._polars.type_mapping import normalize_output_frame


MAX_ROWS = 100_000
MAX_BYTES = 128 * 1024**2


def qualification_snapshot(delta_table: type, path: Path, *, version: int | None = None) -> tuple:
    """Inspect the exact retained source or the current simple append target."""
    try:
        if not path.is_dir() or path.resolve() != path or (path / "_delta_log").is_symlink():
            raise ConfigurationError("Inline qualification requires a real Delta path",
                                     details={"reason_code": "INLINE_DELTA_PATH"})
        table = delta_table(str(path), version=version)
        meta = table.metadata()
        identity = path.stat()
        transaction_log = (path / "_delta_log").stat()
        if not meta.id or (version is not None and table.version() != version):
            raise ConfigurationError("Inline snapshot identity is unavailable",
                                     details={"reason_code": "INLINE_SNAPSHOT_IDENTITY"})
        protocol = table.protocol()
        if version is None and (
            meta.partition_columns or meta.configuration or protocol.min_writer_version != 2
            or protocol.min_reader_version != 1
        ):
            raise ConfigurationError("Inline qualification requires a simple append target",
                                     details={"reason_code": "INLINE_TARGET_UNSUPPORTED"})
        active_files = []
        for uri in table.file_uris():
            active = _active_file(path, uri)
            info = active.stat()
            active_files.append((active, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns))
        return (identity.st_dev, identity.st_ino, transaction_log.st_ino, meta.id, table.version(),
                table.schema(), protocol, tuple(sorted(active_files)))
    except (DeltaError, OSError, OverflowError):
        raise ConfigurationError("Inline qualification snapshot is unavailable",
                                 details={"reason_code": "INLINE_SNAPSHOT_UNAVAILABLE"}) from None


@contextmanager
def stage_candidate(frame: pl.LazyFrame, root: Path):
    """Materialize once and keep the read handle alive for its consumers."""
    with TemporaryDirectory(prefix="inline-", dir=root) as owned_directory:
        path = Path(owned_directory) / "candidate.parquet"
        try:
            normalized = normalize_output_frame(frame, "delta")
            schema = normalized.collect_schema()
            normalized.head(MAX_ROWS + 1).sink_parquet(path, engine="streaming")
            if path.stat().st_size > MAX_BYTES:
                raise EngineError("Quality candidate exceeds the stage size limit",
                                  details={"reason_code": "INLINE_STAGE_SIZE"})
            path.chmod(0o400)
            candidate = pl.scan_parquet(path)
            if candidate.collect_schema() != schema:
                raise EngineError("Quality stage changed the candidate schema",
                                  details={"reason_code": "INLINE_STAGE_SCHEMA"})
            count = candidate.select(pl.len()).collect().item()
            if count > MAX_ROWS:
                raise EngineError("Quality candidate exceeds the stage row limit",
                                  details={"reason_code": "INLINE_STAGE_ROWS"})
        except pl.exceptions.PolarsError as exc:
            raise EngineError("Inline candidate staging failed",
                              details={"reason_code": "INLINE_CANDIDATE_ERROR"}) from exc
        try:
            yield candidate, count
        finally:
            path.chmod(0o600)
