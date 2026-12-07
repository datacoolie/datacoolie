"""Bounded Parquet materialization of a writer-shaped qualification candidate."""

from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from datacoolie.core.exceptions import EngineError
from datacoolie.engines._polars.type_mapping import normalize_output_frame


MAX_ROWS = 100_000
MAX_BYTES = 128 * 1024**2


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
