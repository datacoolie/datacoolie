"""Immutable publication primitives for a trusted, qualified local Linux mount."""

from __future__ import annotations

import os
import stat
import tempfile
from pathlib import Path


class PartConflict(Exception):
    """An immutable publication name already holds different bytes."""


class _OversizeFile(OSError):
    pass


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _ensure_directory(path: Path) -> None:
    if not path.is_dir():
        _ensure_directory(path.parent)
        path.mkdir(exist_ok=True)
        sync_directory(path.parent)
    if path.resolve() != path:
        raise OSError("Quality Result directory must remain rooted")


def read_bytes(path: Path, maximum: int) -> bytes:
    if path.parent.resolve() != path.parent:
        raise OSError("Quality Result directory must remain rooted")
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise OSError("Quality Result requires a regular file")
        contents = stream.read(maximum + 1)
    if len(contents) > maximum:
        raise _OversizeFile("Quality Result file exceeds its size bound")
    return contents


def put_immutable(path: Path, content: bytes) -> None:
    """Publish completed bytes under an exclusive final name."""
    _ensure_directory(path.parent)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".quality-", delete=False) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(content)
            temporary.flush()
            os.fsync(temporary.fileno())
        try:
            os.link(temporary_path, path, follow_symlinks=False)
        except FileExistsError:
            try:
                identical = read_bytes(path, len(content)) == content
            except _OversizeFile:
                identical = False
            if not identical:
                raise PartConflict from None
        sync_directory(path.parent)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def sync_entry_tree(path: Path, root: Path) -> None:
    """Sync ancestor entries within the mount after a visible link or lost ACK."""
    if not path.is_relative_to(root):
        raise OSError("Quality Result path escapes its root")
    directory = path.parent
    device = directory.stat(follow_symlinks=False).st_dev
    while True:
        sync_directory(directory)
        parent = directory.parent
        if parent == directory or parent.stat(follow_symlinks=False).st_dev != device:
            return
        directory = parent
