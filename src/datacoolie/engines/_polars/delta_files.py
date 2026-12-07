"""Physical file validation shared by Polars Delta inspection paths."""

from __future__ import annotations

import stat
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

from deltalake.exceptions import DeltaError

from datacoolie.core.exceptions import ConfigurationError, EngineError


def active_delta_file(root: Path, uri: str) -> Path:
    """Resolve one active Delta file and require it to remain inside its table."""
    if uri.startswith("file://"):
        location = urlsplit(uri)
        if location.netloc or location.query or location.fragment:
            raise EngineError(
                "Unable to assess the pinned Delta snapshot",
                details={"reason_code": "SNAPSHOT_FILE_UNSUPPORTED"},
            )
        uri = url2pathname(location.path)
    path = Path(uri)
    resolved = path.resolve()
    if not path.is_absolute() or resolved != path or not resolved.is_relative_to(root):
        raise EngineError(
            "Unable to assess the pinned Delta snapshot",
            details={"reason_code": "SNAPSHOT_FILE_OUTSIDE_TARGET"},
        )
    if not stat.S_ISREG(resolved.stat().st_mode):
        raise EngineError(
            "Unable to assess the pinned Delta snapshot",
            details={"reason_code": "SNAPSHOT_FILE_UNSUPPORTED"},
        )
    return resolved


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
            active = active_delta_file(path, uri)
            info = active.stat()
            active_files.append((active, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns))
        return (identity.st_dev, identity.st_ino, transaction_log.st_ino, meta.id, table.version(),
                table.schema(), protocol, tuple(sorted(active_files)))
    except (DeltaError, OSError, OverflowError):
        raise ConfigurationError("Inline qualification snapshot is unavailable",
                                 details={"reason_code": "INLINE_SNAPSHOT_UNAVAILABLE"}) from None
