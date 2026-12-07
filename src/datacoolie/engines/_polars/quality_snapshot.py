"""Standalone Polars Quality read of a retained local Delta snapshot."""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit
from urllib.request import url2pathname

import polars as pl
from deltalake.exceptions import DeltaError, TableNotFoundError

from datacoolie.core.exceptions import EngineError
from datacoolie.core.models.quality import QualityPolicy, QualityProfile
from datacoolie.engines.contracts.quality import QualityEvaluation, QualityMode
from datacoolie.quality._semantics import EvaluationFacts


@dataclass(frozen=True, slots=True)
class AssessedSnapshot:
    table_id: str
    version: int
    facts: EvaluationFacts


def _error(code: str) -> EngineError:
    return EngineError("Unable to assess the pinned Delta snapshot", details={"reason_code": code})


def _directory_identity(path: Path) -> tuple[int, int]:
    info = path.stat()
    if not stat.S_ISDIR(info.st_mode):
        raise FileNotFoundError
    return info.st_dev, info.st_ino


def _file_identity(path: Path) -> tuple[int, int, int, int]:
    with path.open("rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise _error("SNAPSHOT_FILE_UNSUPPORTED")
        stream.read(1)
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def _active_file(root: Path, uri: str) -> Path:
    if uri.startswith("file://"):
        location = urlsplit(uri)
        if location.netloc or location.query or location.fragment:
            raise _error("SNAPSHOT_FILE_UNSUPPORTED")
        uri = url2pathname(location.path)
    path = Path(uri)
    resolved = path.resolve()
    if not path.is_absolute() or resolved != path or not resolved.is_relative_to(root):
        raise _error("SNAPSHOT_FILE_OUTSIDE_TARGET")
    if not stat.S_ISREG(resolved.stat().st_mode):
        raise _error("SNAPSHOT_FILE_UNSUPPORTED")
    return resolved


class SnapshotEvaluator(Protocol):
    def __call__(
        self, frame: pl.LazyFrame, profile: QualityProfile, policy: QualityPolicy, /, *, mode: QualityMode,
    ) -> QualityEvaluation: ...


def assess_snapshot(
    delta_table: type,
    root: Path,
    version: int,
    profile: QualityProfile,
    policy: QualityPolicy,
    evaluator: SnapshotEvaluator,
) -> AssessedSnapshot:
    """Evaluate the retained version inside the physical identity checks."""
    transaction_log = root / "_delta_log"
    try:
        if transaction_log.is_symlink():
            raise _error("SNAPSHOT_LOG_OUTSIDE_TARGET")
        identity = (_directory_identity(root), _directory_identity(transaction_log))
        table = delta_table(str(root))
    except (FileNotFoundError, TableNotFoundError):
        raise _error("TARGET_NOT_FOUND") from None
    except PermissionError:
        raise _error("TARGET_ACCESS_DENIED") from None
    except (DeltaError, OSError):
        raise _error("TARGET_UNAVAILABLE") from None

    try:
        if version != table.version():
            table.load_as_version(version)
        if table.version() != version:
            raise _error("SNAPSHOT_VERSION_UNAVAILABLE")
        table_id = table.metadata().id
    except PermissionError:
        raise _error("TARGET_ACCESS_DENIED") from None
    except (DeltaError, FileNotFoundError, OverflowError):
        raise _error("SNAPSHOT_VERSION_UNAVAILABLE") from None
    if not table_id:
        raise _error("SNAPSHOT_IDENTITY_UNAVAILABLE")

    try:
        files = {_active_file(root, uri) for uri in table.file_uris()}
        fingerprints = {path: _file_identity(path) for path in files}
        candidate = pl.scan_delta(table)
        facts = evaluator(candidate, profile, policy, mode="standalone").facts
        if (
            root.resolve() != root
            or identity != (_directory_identity(root), _directory_identity(transaction_log))
            or delta_table(str(root)).metadata().id != table_id
            or any(_file_identity(path) != fingerprint for path, fingerprint in fingerprints.items())
        ):
            raise _error("SNAPSHOT_CHANGED")
    except (FileNotFoundError, TableNotFoundError):
        raise _error("SNAPSHOT_FILE_MISSING") from None
    except PermissionError:
        raise _error("SNAPSHOT_ACCESS_DENIED") from None
    except (DeltaError, OSError, pl.exceptions.PolarsError):
        raise _error("SNAPSHOT_UNAVAILABLE") from None
    return AssessedSnapshot(table_id, version, facts)
