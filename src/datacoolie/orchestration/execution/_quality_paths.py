"""Canonical local path and isolation checks for Quality output."""

from pathlib import Path

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.platforms.local_platform import LocalPlatform


def local_quality_path(platform: LocalPlatform, path: str | None) -> Path:
    if not path or "://" in path:
        raise ConfigurationError("Quality requires a local path", details={"reason_code": "QUALITY_LOCAL_PATH_REQUIRED"})
    return platform.resolve_local_path(path)


def _inode(path: Path) -> tuple[int, int] | None:
    try:
        info = path.stat()
    except FileNotFoundError:
        return None
    return info.st_dev, info.st_ino


def quality_paths_overlap(left: Path, right: Path) -> bool:
    if left.is_relative_to(right) or right.is_relative_to(left):
        return True
    for child, ancestor in ((left, right), (right, left)):
        identity = _inode(ancestor)
        if identity is not None and any(_inode(path) == identity for path in (child, *child.parents)):
            return True
    return False


def check_quality_isolation(outputs: tuple[Path, ...], protected: tuple[Path, ...]) -> None:
    for index, output in enumerate(outputs):
        if any(quality_paths_overlap(output, other) for other in (*protected, *outputs[:index])):
            raise ConfigurationError("Quality paths overlap", details={"reason_code": "QUALITY_PATH_OVERLAP"})
